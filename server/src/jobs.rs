//! Server-owned 独立任务 (jobs): accepted work that outlives the 语音轮 that asked for it.
//!
//! The 对话 agent dispatches a job through the `jobs` tool before it says the work
//! has started. Execution belongs to this module, not to a connection: the job
//! goal runs through the same model and tool registry as a background
//! completion, executions share one bounded resource with 定时执行, and the real
//! status and result stay on disk. A finished result is owed to the user until a
//! 应答 says it and the client confirms playback; until then an idle 连接 may
//! claim it, so the answer is said naturally after the turn that asked has ended
//! and is never said twice. The goal is never written to 记忆 as 听写, and a job
//! run's `jobs` call is skipped before it reaches this store, so an execution
//! cannot dispatch or read another job.
//!
//! The user's clear 取消 stops a queued or running job's local execution, and a
//! changed goal becomes a new job linked to the old one; both are decided under
//! this store's lock, so an execution that finishes at the same moment either
//! commits its result before the control or loses it. An external effect that
//! already happened is never claimed to be undone.
//!
//! A goal can turn out to need something only the user can supply. The execution
//! then asks through `ask_user` instead of guessing: the job ends as
//! `needs_input` with the reason it stopped, the question is owed to the user
//! like a result, and the slot frees at once, so no execution waits for an
//! answer. Continuing the goal with the supplied detail accepts a new job linked
//! to the stopped one; whatever the old run still had staged or would have said
//! is dropped, because it no longer owns the goal.
use crate::{
    BackgroundRun, CompletionEvent, PendingPlayback, PromptView, SessionDoubles, TurnSlot,
    execution::{ExecutionSlot, ExecutionSlots},
    memory::MemoryStore,
};
use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    fs,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
use tokio::{
    sync::{Notify, watch},
    task::JoinSet,
};
use tokio_util::sync::CancellationToken;

use crate::tasks::{Clock, TaskStore};

/// Jobs that may wait or run before a new dispatch is refused. The refusal is
/// reported to the model, so the 应答 never claims a rejected request started.
const JOB_CAPACITY: usize = 4;

/// A started job whose server stopped. Rerunning could repeat an external effect.
const INTERRUPTED: &str = "server stopped before this job finished; external actions may have taken effect; this job will not be retried";

/// A failed job is never retried for the same reason, even though the failure
/// itself may have happened before any external call.
const FAILED: &str = "external actions may have taken effect; this job will not be retried";

/// Local work stopped because the user forgot. The phrase names no goal: the
/// old text is already gone, and an external effect is not claimed undone.
const FORGOTTEN: &str = "已遗忘，旧任务已停止；已经发生的外部效果不能撤回";

/// Job lifecycle. `queued` is real waiting, `running` a started execution;
/// neither is spoken as the other. `cancelled` is terminal: the local work will
/// not run to a result, but an external effect that already happened stands.
/// `needs_input` is terminal too: the execution stopped because the goal needs
/// something only the user can supply, and it is not waiting for them.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Queued,
    Running,
    Succeeded,
    Failed,
    Interrupted,
    Cancelled,
    NeedsInput,
}

impl Status {
    fn label(self) -> &'static str {
        match self {
            Status::Queued => "queued",
            Status::Running => "running",
            Status::Succeeded => "succeeded",
            Status::Failed => "failed",
            Status::Interrupted => "interrupted",
            Status::Cancelled => "cancelled",
            Status::NeedsInput => "needs_input",
        }
    }
}

/// Job dispatch and read access for one completion. Same shape as [`crate::TaskTools`]:
/// a missing handle fails every call instead of pretending the job exists.
#[derive(Clone)]
pub struct JobTools(Arc<dyn Fn(Value) -> Result<Value, String> + Send + Sync>);
impl Default for JobTools {
    fn default() -> Self {
        Self(Arc::new(|_| {
            Err("jobs are unavailable in this context".into())
        }))
    }
}
impl std::fmt::Debug for JobTools {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("JobTools")
    }
}
impl PartialEq for JobTools {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
impl Eq for JobTools {}
impl JobTools {
    pub fn call(&self, args: Value) -> Result<Value, String> {
        (self.0)(args)
    }
    pub(crate) fn new(
        call: impl Fn(Value) -> Result<Value, String> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(call))
    }
}

/// Asking the user, from a 独立任务 execution, for information only they can
/// supply. Same shape as [`JobTools`]: a run that may not ask fails the call
/// instead of pretending it asked.
#[derive(Clone)]
pub struct AskUserTools(Arc<dyn Fn(Value) -> Result<Value, String> + Send + Sync>);
impl Default for AskUserTools {
    fn default() -> Self {
        Self(Arc::new(|_| {
            Err("only a running 独立任务 can ask the user for information".into())
        }))
    }
}
impl std::fmt::Debug for AskUserTools {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("AskUserTools")
    }
}
impl PartialEq for AskUserTools {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
impl Eq for AskUserTools {}
impl AskUserTools {
    pub fn call(&self, args: Value) -> Result<Value, String> {
        (self.0)(args)
    }
    pub(crate) fn new(
        call: impl Fn(Value) -> Result<Value, String> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(call))
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Job {
    id: String,
    goal: String,
    status: Status,
    created_at: u64,
    started_at: Option<u64>,
    finished_at: Option<u64>,
    result: Option<String>,
    error: Option<String>,
    /// The information only the user could supply, recorded by a job that
    /// stopped to ask for it.
    #[serde(default)]
    needed: Option<String>,
    /// The job this goal replaced, when the user changed the goal.
    #[serde(default)]
    replaces: Option<String>,
    /// The job that took over this goal, so both identities stay linked.
    #[serde(default)]
    replaced_by: Option<String>,
    /// Set when an explicit 遗忘 invalidated this job. The goal, result and
    /// anything still owed are already gone; a later finish or playback cannot
    /// put them back. Absent on a job accepted after that 遗忘.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    invalid_at: Option<u64>,
}

/// What `get` and `list` may show. A forgotten job keeps its identity and
/// status, but not the goal, result, error or the detail it was waiting on.
#[derive(Serialize)]
struct PublicJob<'a> {
    id: &'a str,
    #[serde(skip_serializing_if = "str::is_empty")]
    goal: &'a str,
    status: Status,
    created_at: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    started_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    finished_at: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<&'a str>,
    /// Why a `needs_input` job stopped. Absent once an explicit 遗忘 removed
    /// that reason; a later query then has only the status.
    #[serde(skip_serializing_if = "Option::is_none")]
    needed: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    replaces: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    replaced_by: Option<&'a str>,
    #[serde(skip_serializing_if = "is_false")]
    forgotten: bool,
}

fn is_false(value: &bool) -> bool {
    !*value
}

impl Job {
    fn public(&self) -> PublicJob<'_> {
        let forgotten = self.invalid_at.is_some();
        PublicJob {
            id: &self.id,
            goal: if forgotten { "" } else { &self.goal },
            status: self.status,
            created_at: self.created_at,
            started_at: self.started_at,
            finished_at: self.finished_at,
            result: if forgotten {
                None
            } else {
                self.result.as_deref()
            },
            error: if forgotten {
                None
            } else {
                self.error.as_deref()
            },
            needed: if forgotten {
                None
            } else {
                self.needed.as_deref()
            },
            replaces: if forgotten {
                None
            } else {
                self.replaces.as_deref()
            },
            replaced_by: if forgotten {
                None
            } else {
                self.replaced_by.as_deref()
            },
            forgotten,
        }
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    next_id: u64,
    jobs: Vec<Job>,
    /// Finished answers the user has not confirmed hearing yet.
    #[serde(default)]
    deliveries: Vec<Delivery>,
}

/// A finished job's 应答 text still owed to the user. Speaking it is one event:
/// an interrupted or disconnected 应答 puts back only what nobody confirmed.
/// A delivery that is gone from this list was played and confirmed.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Delivery {
    pub(crate) job: String,
    pub(crate) remaining: String,
}

struct State {
    doc: Document,
    /// Executions in flight keyed by job id, so a cancel can stop local work and
    /// the share of the background resource frees at that moment instead of when
    /// the task unwinds.
    running: HashMap<String, Running>,
    /// Jobs whose 应答 a 连接 is speaking right now. Not persisted: a stopped
    /// server leaves the answer owed, and a new delivery says it.
    speaking: HashSet<String>,
    /// Facts a running job reported that nobody has started hearing yet. A newer
    /// report for the same job replaces this one, so only the latest useful
    /// progress is left to say. Not persisted: progress belongs to the execution,
    /// which a server stop already ends as interrupted.
    progress: HashMap<String, String>,
    /// Progress a 连接 is speaking right now, with the text nobody confirmed yet.
    speaking_progress: HashMap<String, String>,
    error: Option<String>,
}

/// One running job's stop handle and its share of the bounded background
/// resource.
struct Running {
    stop: CancellationToken,
    _share: ExecutionSlot,
}

pub(crate) struct JobStore {
    path: PathBuf,
    state: Mutex<State>,
    changed: Notify,
    /// Bumped when a finished answer starts waiting, so an idle 连接 speaks it.
    deliverable: watch::Sender<u64>,
    /// Whether any job execution is running. A 连接 presents its idle state as
    /// Working without making it active, so background work never wakes the
    /// screen or covers a foreground turn.
    executing: watch::Sender<bool>,
    clock: Clock,
    /// Shared with 定时执行; neither starts while the other holds it.
    slots: Arc<ExecutionSlots>,
    /// Test-only hold before a queued job's running face is published. The job
    /// is already marked running and holds its share. Production leaves it unset,
    /// so acceptance still publishes the face immediately.
    before_start: Mutex<Option<std::sync::Arc<(tokio::sync::Notify, std::sync::atomic::AtomicBool)>>>,
}

impl JobStore {
    pub(crate) fn open(
        dir: &Path,
        clock: Clock,
        slots: Arc<ExecutionSlots>,
    ) -> std::io::Result<Self> {
        let path = dir.join("jobs.json");
        let mut doc: Document = match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(std::io::Error::other)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Document::default(),
            Err(error) => return Err(error),
        };
        let now = clock();
        let mut ids = HashSet::new();
        for job in &mut doc.jobs {
            // A forgotten job keeps its identity with the goal already removed.
            // Any other empty goal is still a damaged file.
            if (job.goal.trim().is_empty() && job.invalid_at.is_none())
                || !ids.insert(job.id.clone())
            {
                return Err(std::io::Error::other("invalid persisted job"));
            }
            let number = job
                .id
                .strip_prefix("job-")
                .and_then(|id| id.parse::<u64>().ok())
                .ok_or_else(|| std::io::Error::other("invalid persisted job identifier"))?;
            if number == 0 || number > doc.next_id {
                return Err(std::io::Error::other("inconsistent persisted job state"));
            }
            if job.invalid_at.is_some() {
                // 遗忘 already removed the goal and anything owed. A restart must
                // not turn a still-queued forgotten job back into work, nor keep
                // a forgotten result, the detail a stopped job asked for, or a
                // failure reason that a crash wrote after the invalidation. A
                // job accepted afterwards has no invalid_at.
                job.goal.clear();
                job.result = None;
                job.needed = None;
                if matches!(job.status, Status::Queued | Status::Running) {
                    job.status = Status::Cancelled;
                    job.finished_at = Some(now);
                    job.error = Some(FORGOTTEN.into());
                } else {
                    job.error = None;
                }
            } else if job.status == Status::Running {
                // A started external action may already have taken effect. Claiming
                // a retry could repeat it, so the execution ends as interrupted.
                job.status = Status::Interrupted;
                job.finished_at = Some(now);
                job.error = Some(INTERRUPTED.into());
            }
            if job.status == Status::NeedsInput
                && job.invalid_at.is_none()
                && job
                    .needed
                    .as_deref()
                    .is_none_or(|needed| needed.trim().is_empty())
            {
                return Err(std::io::Error::other(
                    "persisted job stopped without saying what it needs",
                ));
            }
        }
        let forgotten: HashSet<String> = doc
            .jobs
            .iter()
            .filter(|job| job.invalid_at.is_some())
            .map(|job| job.id.clone())
            .collect();
        doc.deliveries
            .retain(|delivery| !forgotten.contains(&delivery.job));
        let mut owed = HashSet::new();
        for delivery in &doc.deliveries {
            // Only an answer the job still owes, its result or its question, can
            // be owed, and only once.
            if delivery.remaining.trim().is_empty()
                || !owed.insert(delivery.job.clone())
                || !doc.jobs.iter().any(|job| {
                    job.id == delivery.job
                        && matches!(job.status, Status::Succeeded | Status::NeedsInput)
                })
            {
                return Err(std::io::Error::other("invalid persisted job delivery"));
            }
        }
        let store = Self {
            path,
            state: Mutex::new(State {
                doc,
                running: HashMap::new(),
                speaking: HashSet::new(),
                progress: HashMap::new(),
                speaking_progress: HashMap::new(),
                error: None,
            }),
            changed: Notify::new(),
            deliverable: watch::channel(0).0,
            executing: watch::channel(false).0,
            clock,
            slots,
            before_start: Mutex::new(None),
        };
        {
            let state = store.state.lock().expect("jobs");
            store.save(&state.doc)?;
        }
        Ok(store)
    }

    /// Publish whether a background execution is running. Called with the
    /// state lock held, so the last writer of `running` also publishes the truth.
    fn publish_execution(&self, state: &State) {
        let executing = !state.running.is_empty();
        self.executing.send_if_modified(|current| {
            if *current == executing {
                false
            } else {
                *current = executing;
                true
            }
        });
    }

    /// A 连接 watches this to keep its idle presentation on the real baseline.
    pub(crate) fn execution(&self) -> watch::Receiver<bool> {
        self.executing.subscribe()
    }

    pub(crate) fn is_executing(&self) -> bool {
        !self.state.lock().expect("jobs").running.is_empty()
    }

    fn save(&self, doc: &Document) -> std::io::Result<()> {
        let bytes = serde_json::to_vec_pretty(doc).map_err(std::io::Error::other)?;
        let tmp = self.path.with_extension("json.tmp");
        let mut file = fs::File::create(&tmp)?;
        use std::io::Write;
        file.write_all(&bytes)?;
        file.sync_all()?;
        fs::rename(tmp, &self.path)?;
        fs::File::open(self.path.parent().expect("job directory"))?.sync_all()
    }

    /// Narrow the text still owed for each finished result to what 记忆 has not
    /// confirmed as heard. 记忆 saves a 应答片段 as it is played, while this store
    /// narrows the same answer when the 应答 settles, so a server that stopped
    /// mid-answer leaves a fragment saved in one file and still owed in the
    /// other. Saying it again would repeat what the user heard; the two files
    /// cannot commit together, so recovery compares them before anything is
    /// said. Only the newest 应答 reporting a job can be ahead, and only when it
    /// really is the head of that text.
    pub(crate) async fn reconcile_deliveries(&self, memory: &MemoryStore) -> std::io::Result<()> {
        let owed: Vec<(String, String)> = {
            let state = self.state.lock().expect("jobs");
            state
                .doc
                .deliveries
                .iter()
                .map(|delivery| (delivery.job.clone(), delivery.remaining.clone()))
                .collect()
        };
        let mut heard = Vec::new();
        for (job, remaining) in owed {
            if let Some(reply) = memory.job_reply(&job).await
                && !reply.is_empty()
                && let Some(rest) = remaining.strip_prefix(&reply)
            {
                heard.push((job, rest.to_string()));
            }
        }
        if heard.is_empty() {
            return Ok(());
        }
        let mut state = self.state.lock().expect("jobs");
        let mut doc = state.doc.clone();
        for (job, remaining) in heard {
            let Some(index) = doc
                .deliveries
                .iter()
                .position(|delivery| delivery.job == job)
            else {
                continue;
            };
            if remaining.is_empty() {
                doc.deliveries.remove(index);
            } else {
                doc.deliveries[index].remaining = remaining;
            }
        }
        self.save(&doc)?;
        state.doc = doc;
        Ok(())
    }

    /// Add one accepted job to `doc`. The caller persists `doc`: nothing exists
    /// and no id is spent until that write succeeds.
    fn accept(
        &self,
        doc: &mut Document,
        goal: &str,
        replaces: Option<&str>,
    ) -> Result<String, String> {
        let goal = goal.trim();
        if goal.is_empty() {
            return Err("goal must not be empty".into());
        }
        let active = doc
            .jobs
            .iter()
            .filter(|job| matches!(job.status, Status::Queued | Status::Running))
            .count();
        if active >= JOB_CAPACITY {
            return Err(format!(
                "{JOB_CAPACITY} jobs are already waiting or running; the new job was not accepted"
            ));
        }
        let next_id = doc
            .next_id
            .checked_add(1)
            .ok_or("job identifiers exhausted")?;
        let id = format!("job-{next_id}");
        doc.next_id = next_id;
        doc.jobs.push(Job {
            id: id.clone(),
            goal: goal.to_string(),
            status: Status::Queued,
            created_at: (self.clock)(),
            started_at: None,
            finished_at: None,
            result: None,
            error: None,
            needed: None,
            replaces: replaces.map(str::to_string),
            replaced_by: None,
            invalid_at: None,
        });
        Ok(id)
    }

    /// Accept one goal. Persistence is the acceptance point: the returned id
    /// names work that will keep running, and nothing external has happened yet.
    fn start(&self, goal: &str) -> Result<Value, String> {
        let mut state = self.state.lock().expect("jobs");
        if let Some(error) = &state.error {
            return Err(format!("job storage error: {error}"));
        }
        let mut doc = state.doc.clone();
        let id = self.accept(&mut doc, goal, None)?;
        self.save(&doc).map_err(|error| {
            format!("job persistence failed: {error}; the job was not accepted")
        })?;
        state.doc = doc;
        drop(state);
        self.changed.notify_one();
        Ok(json!({"id": id, "status": Status::Queued}))
    }

    /// Stop a queued or running job. Its local execution stops before it can
    /// produce a result; an external effect that already happened stands, and a
    /// job that already finished keeps its real outcome instead of reading
    /// cancelled.
    fn cancel(&self, id: &str) -> Result<Value, String> {
        let mut state = self.state.lock().expect("jobs");
        if let Some(error) = &state.error {
            return Err(format!("job storage error: {error}"));
        }
        let current = state
            .doc
            .jobs
            .iter()
            .find(|job| job.id == id)
            .ok_or_else(|| format!("job {id} not found"))?
            .clone();
        if !matches!(current.status, Status::Queued | Status::Running) {
            return serde_json::to_value(current.public()).map_err(|error| error.to_string());
        }
        let mut doc = state.doc.clone();
        let job = doc.jobs.iter_mut().find(|job| job.id == id).expect("job");
        job.status = Status::Cancelled;
        job.finished_at = Some((self.clock)());
        self.save(&doc).map_err(|error| {
            format!("job persistence failed: {error}; the job was not cancelled")
        })?;
        let cancelled = doc
            .jobs
            .iter()
            .find(|job| job.id == id)
            .expect("cancelled job")
            .clone();
        state.doc = doc;
        state.progress.remove(id);
        let running = state.running.remove(id);
        self.publish_execution(&state);
        drop(state);
        if let Some(running) = running {
            running.stop.cancel();
        }
        self.changed.notify_one();
        serde_json::to_value(cancelled.public()).map_err(|error| error.to_string())
    }

    /// Invalidate every job that predates an explicit 遗忘, then let the caller
    /// delete the old 记忆 text. The invalidation is persisted before this
    /// returns: a failure leaves every job and its owed text unchanged, and a
    /// success stops local work before a late result or a restart can restore
    /// it. The cleared jobs are named without their goals, so the 应答 can say
    /// which work has to be asked for again without repeating what was forgotten.
    pub(crate) fn invalidate_for_forget(&self) -> Result<Value, String> {
        let mut state = self.state.lock().expect("jobs");
        if let Some(error) = &state.error {
            return Err(format!("job storage error: {error}"));
        }
        let now = (self.clock)();
        let mut doc = state.doc.clone();
        let mut cleared = Vec::new();
        for job in &mut doc.jobs {
            if job.invalid_at.is_some() {
                continue;
            }
            let active = matches!(job.status, Status::Queued | Status::Running);
            job.invalid_at = Some(now);
            job.goal.clear();
            job.result = None;
            job.needed = None;
            job.replaces = None;
            job.replaced_by = None;
            // A finished failure reason is part of the old text. Active work is
            // rewritten to the goal-free stop notice instead.
            job.error = if active { Some(FORGOTTEN.into()) } else { None };
            if active {
                job.status = Status::Cancelled;
                job.finished_at = Some(now);
            }
            cleared.push(json!({"id": job.id, "status": job.status}));
        }
        doc.deliveries.clear();
        self.save(&doc).map_err(|error| {
            format!(
                "job persistence failed: {error}; nothing was forgotten and every job is unchanged"
            )
        })?;
        state.doc = doc;
        state.progress.clear();
        state.speaking_progress.clear();
        let running: Vec<_> = state.running.drain().map(|(_, running)| running).collect();
        self.publish_execution(&state);
        drop(state);
        for running in running {
            running.stop.cancel();
        }
        self.deliverable.send_modify(|version| *version += 1);
        self.changed.notify_one();
        Ok(json!({
            "cleared": cleared,
            "external_effects": "已经发生的外部效果不能撤回",
        }))
    }

    /// Whether `id` was invalidated by an explicit 遗忘. A 应答 source and a
    /// playback confirmation for that job must not put its text back.
    pub(crate) fn is_invalid(&self, id: &str) -> bool {
        self.state
            .lock()
            .expect("jobs")
            .doc
            .jobs
            .iter()
            .any(|job| job.id == id && job.invalid_at.is_some())
    }

    /// Accept the new goal first, then invalidate the old execution. A refused or
    /// unsaved replacement leaves the old job exactly as it was, and the two
    /// identities point at each other so the agent can explain the change.
    /// Repeating the same change answers with the accepted successor; a different
    /// goal is refused by name, so it stays new work instead of being recorded as
    /// an accepted successor that runs another goal.
    ///
    /// A job that stopped to ask the user is continued the same way: it keeps its
    /// `needs_input` state and reason, and the successor carries the original goal
    /// with the supplied detail. Nothing the stopped run left behind can commit
    /// afterwards, because it no longer owns a running job.
    fn replace(&self, old: &str, goal: &str) -> Result<Value, String> {
        let mut state = self.state.lock().expect("jobs");
        if let Some(error) = &state.error {
            return Err(format!("job storage error: {error}"));
        }
        let current = state
            .doc
            .jobs
            .iter()
            .find(|job| job.id == old)
            .ok_or_else(|| format!("job {old} not found"))?
            .clone();
        if let Some(new) = current.replaced_by.clone() {
            let successor = state
                .doc
                .jobs
                .iter()
                .find(|job| job.id == new)
                .ok_or_else(|| {
                    format!(
                        "job {old} was already replaced, but its replacement {new} is not recorded"
                    )
                })?;
            if successor.goal.trim() == goal.trim() {
                return serde_json::to_value(successor.public()).map_err(|error| error.to_string());
            }
            return Err(format!(
                "job {old} was already replaced by {new} for \"{}\"; this goal was not accepted and nothing changed; use start to dispatch it",
                successor.goal
            ));
        }
        match current.status {
            Status::Queued | Status::Running | Status::NeedsInput => {}
            Status::Cancelled => {
                return Err(format!(
                    "job {old} was already cancelled; the replacement was not accepted and nothing changed"
                ));
            }
            status => {
                return Err(format!(
                    "job {old} already ended as {}; it was not replaced; report that outcome and dispatch the new goal with start",
                    status.label()
                ));
            }
        }
        let mut doc = state.doc.clone();
        let new_id = self
            .accept(&mut doc, goal, Some(old))
            .map_err(|error| format!("{error}; job {old} is unchanged"))?;
        let old_job = doc.jobs.iter_mut().find(|job| job.id == old).expect("job");
        if matches!(current.status, Status::Queued | Status::Running) {
            old_job.status = Status::Cancelled;
            old_job.finished_at = Some((self.clock)());
        }
        old_job.replaced_by = Some(new_id.clone());
        self.save(&doc).map_err(|error| {
            format!(
                "job persistence failed: {error}; the replacement was not accepted and job {old} is unchanged"
            )
        })?;
        let accepted = doc
            .jobs
            .iter()
            .find(|job| job.id == new_id)
            .expect("accepted job")
            .clone();
        state.doc = doc;
        state.progress.remove(old);
        let running = state.running.remove(old);
        self.publish_execution(&state);
        drop(state);
        if let Some(running) = running {
            running.stop.cancel();
        }
        self.changed.notify_one();
        serde_json::to_value(accepted.public()).map_err(|error| error.to_string())
    }

    /// The `ask_user` tool: the execution found the goal needs something only the
    /// user can supply. The job ends as `needs_input` with the reason, the
    /// question is owed to the user like a result, and the slot frees so nothing
    /// waits for an answer. The rest of this run owns no job any more, so its
    /// staged changes and any later text are dropped instead of being committed.
    fn ask(&self, id: &str, args: Value) -> Result<Value, String> {
        let field = |name: &str| {
            args[name]
                .as_str()
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .ok_or_else(|| format!("{name} must be a non-empty string"))
        };
        let object = args.as_object().ok_or("ask arguments must be an object")?;
        let allowed = ["question", "needed"];
        if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
            return Err(format!("unexpected argument {key} for ask_user"));
        }
        let question = field("question")?;
        let needed = field("needed")?;
        let mut state = self.state.lock().expect("jobs");
        if let Some(error) = &state.error {
            return Err(format!("job storage error: {error}"));
        }
        let current = state
            .doc
            .jobs
            .iter()
            .find(|job| job.id == id)
            .ok_or_else(|| format!("job {id} not found"))?
            .clone();
        if current.status != Status::Running {
            return Err(format!(
                "job {id} already ended as {}; the question was not recorded",
                current.status.label()
            ));
        }
        let mut doc = state.doc.clone();
        {
            let job = doc
                .jobs
                .iter_mut()
                .find(|job| job.id == id)
                .expect("running job");
            job.status = Status::NeedsInput;
            job.finished_at = Some((self.clock)());
            job.needed = Some(needed.to_string());
        }
        // The stop reason and the question commit together, so a restart cannot
        // lose what the user has not heard yet. An unheard progress fact is not
        // that answer: the question replaces it.
        doc.deliveries.push(Delivery {
            job: id.to_string(),
            remaining: question.to_string(),
        });
        self.save(&doc).map_err(|error| {
            format!("job persistence failed: {error}; the question was not recorded")
        })?;
        let asked = doc
            .jobs
            .iter()
            .find(|job| job.id == id)
            .expect("asked job")
            .clone();
        state.doc = doc;
        state.progress.remove(id);
        state.running.remove(id);
        self.publish_execution(&state);
        drop(state);
        self.changed.notify_one();
        self.deliverable.send_modify(|version| *version += 1);
        serde_json::to_value(asked.public()).map_err(|error| error.to_string())
    }

    /// The `jobs` tool. A goal this completion already started, cancelled or
    /// replaced is answered with that job while the recorded job is still queued or
    /// running, so one turn does not run the same external work twice. A job that
    /// already ended is not restored by repeating its goal, so the goal is accepted
    /// as new work.
    fn call(&self, started: &mut HashMap<String, String>, args: Value) -> Result<Value, String> {
        let field = |name: &str| {
            args[name]
                .as_str()
                .ok_or_else(|| format!("{name} must be a string"))
        };
        let object = args.as_object().ok_or("job arguments must be an object")?;
        let action = field("action")?;
        let allowed: &[&str] = match action {
            "start" => &["action", "goal"],
            "get" => &["action", "id"],
            "list" => &["action"],
            "cancel" => &["action", "id"],
            "replace" => &["action", "id", "goal"],
            "progress" => &["action", "facts"],
            _ => return Err("unknown job action".into()),
        };
        if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
            return Err(format!("unexpected argument {key} for {action}"));
        }
        match action {
            "start" => {
                let goal = field("goal")?;
                if let Some(id) = started.get(goal.trim())
                    && self.is_pending(id)
                {
                    return self.status(id);
                }
                let accepted = self.start(goal)?;
                let id = accepted["id"].as_str().expect("accepted job id");
                started.insert(goal.trim().to_string(), id.to_string());
                Ok(accepted)
            }
            "get" => self.status(field("id")?),
            "list" => {
                let state = self.state.lock().expect("jobs");
                if let Some(error) = &state.error {
                    return Err(format!("job storage error: {error}"));
                }
                let jobs: Vec<_> = state.doc.jobs.iter().map(Job::public).collect();
                serde_json::to_value(&jobs).map_err(|error| error.to_string())
            }
            "cancel" => {
                let id = field("id")?;
                let cancelled = self.cancel(id)?;
                if let Some(goal) = cancelled["goal"].as_str() {
                    started.insert(goal.to_string(), id.to_string());
                }
                Ok(cancelled)
            }
            "replace" => {
                let id = field("id")?;
                let goal = field("goal")?;
                let old = self.status(id)?;
                let accepted = self.replace(id, goal)?;
                if let Some(old_goal) = old["goal"].as_str() {
                    started.insert(old_goal.to_string(), id.to_string());
                }
                if let Some(new_id) = accepted["id"].as_str() {
                    started.insert(goal.trim().to_string(), new_id.to_string());
                }
                Ok(accepted)
            }
            "progress" => Err(
                "只有正在执行的独立任务可以用 progress 上报进展；这次对话没有上报，也没有派发新任务"
                    .into(),
            ),
            _ => Err("unknown job action".into()),
        }
    }

    /// Work a later dispatch of the same goal may be answered with: queued or
    /// running here, because a cancelled or replaced job must not be restored.
    fn is_pending(&self, id: &str) -> bool {
        let state = self.state.lock().expect("jobs");
        state
            .doc
            .jobs
            .iter()
            .any(|job| job.id == id && matches!(job.status, Status::Queued | Status::Running))
    }

    /// `get` and the repeat-dispatch answer: identity plus the committed state.
    fn status(&self, id: &str) -> Result<Value, String> {
        let state = self.state.lock().expect("jobs");
        if let Some(error) = &state.error {
            return Err(format!("job storage error: {error}"));
        }
        let job = state
            .doc
            .jobs
            .iter()
            .find(|job| job.id == id)
            .ok_or_else(|| format!("job {id} not found"))?;
        serde_json::to_value(job.public()).map_err(|error| error.to_string())
    }

    /// Hold the next queued job after it is marked running and before its
    /// Working face is published. The runner sets the flag and waits; a test
    /// releases it once the connection is idle. Production leaves it unset.
    pub(crate) fn arm_before_start(
        &self,
        pause: std::sync::Arc<(tokio::sync::Notify, std::sync::atomic::AtomicBool)>,
    ) {
        *self.before_start.lock().expect("jobs") = Some(pause);
    }

    fn start_pause(
        &self,
    ) -> Option<std::sync::Arc<(tokio::sync::Notify, std::sync::atomic::AtomicBool)>> {
        self.before_start.lock().expect("jobs").clone()
    }

    /// Claim the next queued job for execution, if the shared background
    /// resource is free. The token stops this execution when the job is
    /// cancelled, replaced, or invalidated by 遗忘. A forgotten job is not work.
    fn queued_for_start(&self) -> Result<Option<(Job, CancellationToken)>, String> {
        let mut state = self.state.lock().expect("jobs");
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        let Some(next) = state
            .doc
            .jobs
            .iter()
            .find(|job| job.status == Status::Queued && job.invalid_at.is_none())
            .cloned()
        else {
            return Ok(None);
        };
        // A busy resource keeps this job queued: it has not started.
        let Some(share) = self.slots.take() else {
            return Ok(None);
        };
        let started_at = (self.clock)();
        let mut doc = state.doc.clone();
        let job = doc
            .jobs
            .iter_mut()
            .find(|job| job.id == next.id)
            .expect("queued job");
        job.status = Status::Running;
        job.started_at = Some(started_at);
        if let Err(error) = self.save(&doc) {
            state.error = Some(error.to_string());
            return Err(error.to_string());
        }
        state.doc = doc;
        let token = CancellationToken::new();
        state.running.insert(
            next.id.clone(),
            Running {
                stop: token.clone(),
                _share: share,
            },
        );
        Ok(Some((
            Job {
                status: Status::Running,
                started_at: Some(started_at),
                ..next
            },
            token,
        )))
    }

    /// Publish the running face only while this job is still the execution.
    /// A cancel, replacement, question, or 遗忘 during the test hold already
    /// removed it, and that path published the baseline that is true now.
    fn publish_running(&self, id: &str) {
        let state = self.state.lock().expect("jobs");
        if state.running.contains_key(id) {
            self.publish_execution(&state);
        }
    }

    async fn take_next(&self) -> Result<Option<(Job, CancellationToken)>, String> {
        let Some((job, token)) = self.queued_for_start()? else {
            return Ok(None);
        };
        let pause = self.start_pause();
        if let Some(pause) = pause {
            pause.1.store(true, std::sync::atomic::Ordering::SeqCst);
            pause.0.notified().await;
            pause.1.store(false, std::sync::atomic::Ordering::SeqCst);
            self.before_start.lock().expect("jobs").take();
        }
        self.publish_running(&job.id);
        Ok(Some((job, token)))
    }

    /// Record one execution's outcome, committing its staged 人格, 档案 and 定时
    /// changes only if the job is still the running one. A cancel, a replacement
    /// or the same run's own question that reached the store first wins here under
    /// the same lock, so the late result and its staged changes are dropped
    /// instead of coming back.
    fn finish(
        &self,
        id: &str,
        outcome: Result<(String, Option<PendingPlayback>), String>,
        memory: &MemoryStore,
        tasks: &TaskStore,
    ) {
        let mut state = self.state.lock().expect("jobs");
        state.running.remove(id);
        self.publish_execution(&state);
        let forgotten = state
            .doc
            .jobs
            .iter()
            .any(|job| job.id == id && job.invalid_at.is_some());
        if forgotten
            || !state
                .doc
                .jobs
                .iter()
                .any(|job| job.id == id && job.status == Status::Running)
        {
            drop(state);
            self.changed.notify_one();
            return;
        }
        let pending = outcome.and_then(|(output, pending)| {
            if let Some(mut pending) = pending {
                pending.commit_background(memory, tasks)?;
            }
            Ok(output)
        });
        let finished_at = (self.clock)();
        // Completion replaces anything the job found but nobody heard yet. The
        // final result is owed on its own, and an in-flight progress finishes by
        // the existing 打断 and played rules.
        state.progress.remove(id);
        let mut doc = state.doc.clone();
        let answer = {
            let job = doc
                .jobs
                .iter_mut()
                .find(|job| job.id == id)
                .expect("running job");
            job.finished_at = Some(finished_at);
            match pending {
                Ok(result) => {
                    job.status = Status::Succeeded;
                    let owed = !result.trim().is_empty();
                    job.result = Some(result.clone());
                    owed.then_some(result)
                }
                Err(error) => {
                    job.status = Status::Failed;
                    job.error = Some(format!("{error}; {FAILED}"));
                    None
                }
            }
        };
        // The result and the fact that it is still owed commit together, so a
        // restart cannot lose an answer the user has not heard.
        if let Some(remaining) = &answer {
            doc.deliveries.push(Delivery {
                job: id.to_string(),
                remaining: remaining.clone(),
            });
        }
        match self.save(&doc) {
            Ok(()) => state.doc = doc,
            Err(error) => {
                tracing::error!(%error, id, "job result persistence failed");
                state.error = Some(error.to_string());
            }
        }
        drop(state);
        self.changed.notify_one();
        if answer.is_some() {
            self.deliverable.send_modify(|version| *version += 1);
        }
    }

    /// Record one fact a running execution actually found. Only what the
    /// execution reports is ever spoken; streamed preparation text and tool
    /// events stay internal. A newer report for the same job replaces a fact
    /// nobody started hearing, so the user later hears the latest useful news.
    pub(crate) fn report_progress(&self, id: &str, facts: &str) -> Result<Value, String> {
        let facts = facts.trim();
        if facts.is_empty() {
            return Err("progress must not be empty".into());
        }
        let mut state = self.state.lock().expect("jobs");
        if let Some(error) = &state.error {
            return Err(format!("job storage error: {error}"));
        }
        let running =
            state.doc.jobs.iter().any(|job| {
                job.id == id && job.status == Status::Running && job.invalid_at.is_none()
            });
        if !running {
            return Err(format!("job {id} is not running; no progress was reported"));
        }
        state.progress.insert(id.to_string(), facts.to_string());
        drop(state);
        self.deliverable.send_modify(|version| *version += 1);
        Ok(json!({ "ok": true }))
    }

    /// Wakes an idle 连接 when a finished answer or a real progress fact is
    /// waiting to be said.
    pub(crate) fn delivery_ready(&self) -> watch::Receiver<u64> {
        self.deliverable.subscribe()
    }

    /// The answer or progress one 连接 may speak now. A finished result comes
    /// before a running job's progress. Claiming is the single delivery event:
    /// two 连接, or a repeated notification, cannot say the same content twice.
    pub(crate) fn claim_delivery(&self) -> Option<Delivery> {
        let mut state = self.state.lock().expect("jobs");
        if state.error.is_some() {
            return None;
        }
        // A 遗忘 already cleared what was owed. Drop a claim that was still
        // being said, so the next idle moment cannot resume the old text.
        let invalidated: Vec<String> = state
            .doc
            .jobs
            .iter()
            .filter(|job| job.invalid_at.is_some())
            .map(|job| job.id.clone())
            .collect();
        for id in &invalidated {
            state.speaking.remove(id);
            state.speaking_progress.remove(id);
            state.progress.remove(id);
        }
        if let Some(claim) = state
            .doc
            .deliveries
            .iter()
            .find(|delivery| !state.speaking.contains(&delivery.job))
            .cloned()
        {
            state.speaking.insert(claim.job.clone());
            return Some(claim);
        }
        let job = state
            .progress
            .keys()
            .find(|job| {
                !state.speaking.contains(*job)
                    && state
                        .doc
                        .jobs
                        .iter()
                        .any(|record| &record.id == *job && record.status == Status::Running)
            })
            .cloned()?;
        let remaining = state.progress.remove(&job).expect("reported progress");
        state.speaking.insert(job.clone());
        state
            .speaking_progress
            .insert(job.clone(), remaining.clone());
        Some(Delivery { job, remaining })
    }

    /// A 连接 stopped before the whole answer was confirmed. Only the text nobody
    /// heard is still owed; empty `remaining` means all of it was played. The
    /// newest suitable 连接 is woken, because the 连接 that released the answer
    /// is no longer the one that may say it.
    pub(crate) fn release_delivery(&self, job: &str, remaining: &str) {
        self.settle_delivery(job, Some(remaining));
        self.deliverable.send_modify(|version| *version += 1);
    }

    /// The answer was played and confirmed in 记忆. It is never said again.
    pub(crate) fn finish_delivery(&self, job: &str) {
        self.settle_delivery(job, None);
    }

    /// A confirmation that arrived after 打断 narrowed the text still owed while
    /// this 连接 keeps the claim. Persist it now, so a disconnect before the
    /// next deliverable moment cannot put a heard sentence back.
    pub(crate) fn update_delivery_remaining(&self, job: &str, remaining: &str) {
        self.write_delivery(job, Some(remaining), false);
    }

    fn settle_delivery(&self, job: &str, remaining: Option<&str>) {
        self.write_delivery(job, remaining, true);
    }

    fn write_delivery(&self, job: &str, remaining: Option<&str>, release: bool) {
        let mut state = self.state.lock().expect("jobs");
        if release {
            state.speaking.remove(job);
        }
        // 遗忘 already removed this answer. A later played ack or a disconnect
        // must not write its text back into the deliveries a restart would say.
        if state
            .doc
            .jobs
            .iter()
            .any(|record| record.id == job && record.invalid_at.is_some())
        {
            state.speaking_progress.remove(job);
            state.progress.remove(job);
            return;
        }
        // A claimed progress keeps its own in-flight text even when the job's
        // final result is already waiting in `deliveries`.
        if !state.speaking_progress.contains_key(job)
            && let Some(index) = state
                .doc
                .deliveries
                .iter()
                .position(|delivery| delivery.job == job)
        {
            let remaining = remaining.map(str::trim);
            if remaining.is_some_and(|remaining| remaining == state.doc.deliveries[index].remaining)
            {
                return;
            }
            let mut doc = state.doc.clone();
            match remaining {
                Some(remaining) if !remaining.is_empty() => {
                    doc.deliveries[index].remaining = remaining.to_string();
                }
                _ => {
                    doc.deliveries.remove(index);
                }
            }
            match self.save(&doc) {
                Ok(()) => state.doc = doc,
                Err(error) => {
                    tracing::error!(%error, job, "job answer progress persistence failed");
                    state.error = Some(error.to_string());
                }
            }
            return;
        }
        // Progress was never written into `deliveries`: while it is in flight the
        // claim sits in `speaking_progress`, and a newer report waits in
        // `progress` instead of disturbing what is already being said.
        if !state.speaking_progress.contains_key(job) {
            return;
        }
        let remaining = remaining.map(str::trim);
        match remaining {
            Some(remaining) if !remaining.is_empty() && release => {
                state.speaking_progress.remove(job);
                let still_running = state
                    .doc
                    .jobs
                    .iter()
                    .any(|record| record.id == job && record.status == Status::Running);
                // A newer fact already waiting replaces this unheard tail, and a
                // finished job's old progress is never resumed after the result.
                if still_running && !state.progress.contains_key(job) {
                    state
                        .progress
                        .insert(job.to_string(), remaining.to_string());
                }
            }
            Some(remaining) if !remaining.is_empty() => {
                state
                    .speaking_progress
                    .insert(job.to_string(), remaining.to_string());
            }
            _ => {
                state.speaking_progress.remove(job);
            }
        }
    }

    /// Accept one goal without a model turn. Tests use this to stage the
    /// files a crash would reopen.
    #[cfg(test)]
    pub(crate) fn start_for_test(&self, goal: &str) -> Value {
        self.start(goal).expect("job accepted")
    }

    /// What `list` would show the model. Tests assert through this rather than
    /// the private document.
    #[cfg(test)]
    pub(crate) fn list_for_test(&self) -> Value {
        self.call(&mut HashMap::new(), json!({"action":"list"}))
            .expect("jobs listed")
    }

    /// Record a finished answer as owed, the way a successful execution would.
    /// Tests use this to reach the crash window without running a model.
    #[cfg(test)]
    pub(crate) fn finish_for_test(&self, id: &str, result: &str) {
        let mut state = self.state.lock().expect("jobs");
        let mut doc = state.doc.clone();
        let job = doc.jobs.iter_mut().find(|job| job.id == id).expect("job");
        job.status = Status::Succeeded;
        job.finished_at = Some((self.clock)());
        job.result = Some(result.to_string());
        doc.deliveries.push(Delivery {
            job: id.to_string(),
            remaining: result.to_string(),
        });
        self.save(&doc).expect("job result saved");
        state.doc = doc;
    }

    /// Give one completion's model a `jobs` handle. The handle remembers the
    /// goals this completion already dispatched, cancelled or replaced.
    pub(crate) fn attach(self: &Arc<Self>, view: PromptView) -> PromptView {
        let store = Arc::clone(self);
        let started = Arc::new(Mutex::new(HashMap::new()));
        view.with_jobs(JobTools::new(move |args| {
            store.call(&mut started.lock().expect("jobs"), args)
        }))
    }

    /// Give one job execution its `ask_user` handle. Only the execution this
    /// store started may record a question, and the store already knows the id.
    pub(crate) fn attach_ask(self: &Arc<Self>, job: &str, view: PromptView) -> PromptView {
        let store = Arc::clone(self);
        let id = job.to_string();
        view.with_ask(AskUserTools::new(move |args| store.ask(&id, args)))
    }
}

/// Run accepted jobs outside any 连接 until the server stops.
pub(crate) async fn run(
    store: Arc<JobStore>,
    tasks: Arc<TaskStore>,
    memory: Arc<MemoryStore>,
    doubles: SessionDoubles,
    cancel: CancellationToken,
) {
    let mut jobs = JoinSet::new();
    let mut released = store.slots.released();
    loop {
        if cancel.is_cancelled() {
            break;
        }
        let notified = store.changed.notified();
        loop {
            match store.take_next().await {
                Ok(Some((job, token))) => {
                    jobs.spawn(execute(
                        store.clone(),
                        tasks.clone(),
                        memory.clone(),
                        doubles.clone(),
                        job,
                        token,
                        cancel.clone(),
                    ));
                }
                Ok(None) => break,
                Err(error) => {
                    tracing::error!(%error, "job execution stopped by storage error");
                    break;
                }
            }
        }
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            _ = notified => {},
            changed = released.changed() => {
                if changed.is_err() { break; }
            }
            _ = jobs.join_next(), if !jobs.is_empty() => {},
        }
    }
    while jobs.join_next().await.is_some() {}
}

async fn execute(
    store: Arc<JobStore>,
    tasks: Arc<TaskStore>,
    memory: Arc<MemoryStore>,
    doubles: SessionDoubles,
    job: Job,
    stop: CancellationToken,
    cancel: CancellationToken,
) {
    let turns = Arc::new(TurnSlot::new());
    struct Lease(Arc<TurnSlot>);
    impl Drop for Lease {
        fn drop(&mut self) {
            self.0.cancel_older_than(1);
        }
    }
    let _lease = Lease(turns.clone());
    let execution = async {
        let mut view: PromptView = memory.view(&job.goal).await;
        // A failed 档案 recovery still has the old file. Do not hand that
        // view to the model, and do not record the run as a success.
        if let Some(error) = view.error.clone() {
            return Err(error);
        }
        view.background = Some(BackgroundRun::Job);
        let view = store.attach_ask(&job.id, view);
        let view = crate::processors::install_writer(
            0,
            view,
            turns.clone(),
            memory.clone(),
            tasks.clone(),
        );
        // The execution may report facts it already found. This handle is scoped
        // to its own job: it cannot dispatch, read or control another job.
        let progress = Arc::clone(&store);
        let job_id = job.id.clone();
        let view = view.with_jobs(JobTools::new(move |args| {
            let object = args.as_object().ok_or("job progress arguments must be an object")?;
            if object.get("action").and_then(Value::as_str) != Some("progress") {
                return Err(format!(
                    "job {job_id} is already running; it cannot dispatch, read or control jobs. Use progress to report a fact it found"
                ));
            }
            if let Some(key) = object
                .keys()
                .find(|key| !matches!(key.as_str(), "action" | "facts"))
            {
                return Err(format!("unexpected argument {key} for progress"));
            }
            let facts = object
                .get("facts")
                .and_then(Value::as_str)
                .ok_or("facts must be a string")?;
            progress.report_progress(&job_id, facts)
        }));
        let mut chunks = (doubles.complete)(job.goal.clone(), view);
        let mut output = String::new();
        while let Some(chunk) = chunks.next().await {
            if let CompletionEvent::Text(text) = chunk? {
                output.push_str(&text);
            }
        }
        Ok((output, turns.take(0)))
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {},
        // The user cancelled or replaced this job: the store already holds the
        // terminal state, so the staged changes are dropped here instead of
        // committing into a job that no longer owns them.
        _ = stop.cancelled() => {},
        // A job that stopped to ask the user also lands here: `finish` finds it is
        // no longer running and drops the rest of the run.
        result = execution => store.finish(&job.id, result, &memory, &tasks),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryStore;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    fn clock_at(now: u64) -> Clock {
        let now = Arc::new(AtomicU64::new(now));
        Arc::new(move || now.load(Ordering::SeqCst))
    }

    fn open_dir(name: &str) -> (std::path::PathBuf, Arc<JobStore>) {
        let dir = std::env::temp_dir().join(format!(
            "ursa-job-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let store = Arc::new(JobStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap());
        (dir, store)
    }

    fn list_text(store: &JobStore) -> String {
        store
            .call(&mut HashMap::new(), json!({"action":"list"}))
            .unwrap()
            .to_string()
    }

    /// Record a finished failure the way an execution would, without running one.
    fn fail(store: &JobStore, id: &str, reason: &str) {
        let mut state = store.state.lock().expect("jobs");
        let mut doc = state.doc.clone();
        let job = doc.jobs.iter_mut().find(|job| job.id == id).unwrap();
        job.status = Status::Failed;
        job.finished_at = Some((store.clock)());
        job.error = Some(reason.to_string());
        store.save(&doc).unwrap();
        state.doc = doc;
    }

    /// A finished job's failure reason is part of its text. After an explicit
    /// 遗忘 it must not be readable, while a job accepted afterwards keeps the
    /// reason of a later failure.
    #[test]
    fn forget_clears_a_finished_jobs_error_and_a_later_job_keeps_its_own() {
        let (dir, store) = open_dir("forget-error");
        store.start("查明天上海到北京的航班").unwrap();
        fail(&store, "job-1", "查询失败：航班接口超时");
        store.invalidate_for_forget().unwrap();
        let forgotten = list_text(&store);
        assert!(
            !forgotten.contains("查询失败") && !forgotten.contains("航班接口超时"),
            "a forgotten failure reason must not stay readable: {forgotten}"
        );
        assert!(!forgotten.contains("上海到北京"), "{forgotten}");

        store.start("查下周一深圳到杭州的航班").unwrap();
        fail(&store, "job-2", "新查询失败：目的地不存在");
        let later = list_text(&store);
        assert!(
            later.contains("新查询失败：目的地不存在"),
            "a job accepted after the forget keeps its own error: {later}"
        );
        assert!(!later.contains("航班接口超时"), "{later}");

        let reopened = JobStore::open(&dir, clock_at(7_000), ExecutionSlots::new()).unwrap();
        let listed = list_text(&reopened);
        assert!(!listed.contains("航班接口超时"), "{listed}");
        assert!(listed.contains("新查询失败：目的地不存在"), "{listed}");
        let _ = fs::remove_dir_all(&dir);
    }

    /// The deletion intent is durable and the memory save of that deletion
    /// landed, but replacing 档案 failed. A job accepted after the forget must
    /// not hand the still-on-disk profile to the model or finish as a success.
    #[tokio::test]
    async fn a_job_accepted_after_a_failed_profile_replacement_does_not_read_the_old_profile() {
        const OLD_FACT: &str = "旧档案事实-护照号E39281047";
        const REPLACEMENT: &str = "已移除护照号。";
        let (dir, memory) = profile_failure_memory("job-profile-read", OLD_FACT);
        let failed = forget_profile(&dir, &memory, OLD_FACT, REPLACEMENT).await;
        assert!(
            !failed.contains("forgotten"),
            "the forget must report failure, not success: {failed}"
        );
        let stored = fs::read_to_string(dir.join("memory.json")).unwrap();
        assert!(
            !stored.contains("pending_forget") && stored.contains("profile_commit"),
            "the deletion save landed and the profile replacement is still pending: {stored}"
        );
        let on_disk = fs::read_to_string(dir.join("档案")).unwrap();
        assert_eq!(on_disk, OLD_FACT, "the failed replacement leaves the old 档案");
        assert!(
            dir.join("档案.tmp").is_dir(),
            "the replacement file is the failed write"
        );

        let slots = ExecutionSlots::new();
        let jobs = Arc::new(JobStore::open(&dir, clock_at(11_000), Arc::clone(&slots)).unwrap());
        memory.attach_jobs(Arc::clone(&jobs));
        jobs.start("查明天上海到北京的航班").unwrap();
        let tasks = Arc::new(
            TaskStore::open(&dir, clock_at(11_000), Arc::clone(&slots)).unwrap(),
        );
        let (doubles, completed) = refusing_complete(OLD_FACT);
        let cancel = CancellationToken::new();
        let running = tokio::spawn(run(
            Arc::clone(&jobs),
            tasks,
            Arc::clone(&memory),
            doubles,
            cancel.clone(),
        ));
        let listed = wait_for_terminal(&jobs, "job-1").await;
        cancel.cancel();
        running.await.unwrap();

        assert!(
            !completed.load(Ordering::SeqCst),
            "complete must not run while the old 档案 is still unrecovered"
        );
        assert!(listed.contains("failed"), "the job closes as failed: {listed}");
        assert!(!listed.contains("succeeded"), "{listed}");
        let prompt = memory.view("还记得护照号吗").await;
        assert!(prompt.error.is_some(), "the prompt keeps the recovery error");
        assert!(
            !prompt.profile.contains(OLD_FACT),
            "the prompt profile must hide the old fact: {}",
            prompt.profile
        );
        let _ = fs::remove_dir_all(&dir);
    }

    fn profile_failure_memory(name: &str, fact: &str) -> (PathBuf, Arc<MemoryStore>) {
        let dir = std::env::temp_dir().join(format!(
            "ursa-profile-fail-{name}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("档案"), fact).unwrap();
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                Arc::new(|_, _, _, _| {
                    Box::pin(async {
                        Ok(r#"{"observations":[],"profile":null,"reflection":""}"#.into())
                    })
                }),
                clock_at(9_000),
            )
            .unwrap(),
        );
        let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
        memory.attach_jobs(jobs);
        (dir, memory)
    }

    async fn forget_profile(
        dir: &std::path::Path,
        memory: &Arc<MemoryStore>,
        fact: &str,
        replacement: &str,
    ) -> String {
        let source = memory
            .record_input("帮我记下护照号", &crate::turn::TurnGate::new(), 0)
            .await
            .unwrap()
            .expect("source");
        fs::create_dir(dir.join("档案.tmp")).unwrap();
        memory
            .view("")
            .await
            .memory
            .call(json!({
                "action": "forget",
                "source_ids": [source],
                "expected_profile": fact,
                "profile": replacement
            }))
            .await
            .expect_err("the blocked profile replacement is not a successful forget")
    }

    fn refusing_complete(old_fact: &'static str) -> (crate::SessionDoubles, Arc<AtomicBool>) {
        let completed = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&completed);
        let complete = Arc::new(move |goal: String, view: PromptView| {
            flag.store(true, Ordering::SeqCst);
            let leaked = view.profile.contains(old_fact);
            let _ = (goal, leaked);
            Box::pin(futures::stream::iter(std::iter::empty())) as crate::CompletionStream
        });
        let idle = Arc::new(|_: Arc<[i16]>| crate::ready(Ok(String::new())));
        let speak = Arc::new(|_: String, _: String, _: u64| crate::ready(Ok(Vec::new())));
        let summarize = Arc::new(|_: Option<String>, _: Vec<crate::FinishedTurn>, _: String, _: String| {
            crate::ready(Ok(String::new()))
        });
        (
            crate::SessionDoubles {
                transcribe: idle,
                complete,
                synthesize: speak,
                summarize,
            },
            completed,
        )
    }

    async fn wait_for_terminal(jobs: &JobStore, id: &str) -> String {
        for _ in 0..50 {
            let listed = jobs.list_for_test().to_string();
            if listed.contains(id) && !listed.contains("\"running\"") && !listed.contains("\"queued\"")
            {
                return listed;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        jobs.list_for_test().to_string()
    }
}
