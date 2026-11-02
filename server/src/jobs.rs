//! Server-owned 独立任务 (jobs): accepted work that outlives the 语音轮 that asked for it.
//!
//! The 对话 agent dispatches a job through the `jobs` tool before it says the work
//! has started. Execution belongs to this module, not to a connection: the job
//! goal runs through the same model and tool registry as a background
//! completion, a bounded number of executions run at a time, and the real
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

/// Bounded background execution for jobs. Scheduled executions get their own
/// slot today; sharing one slot is a later ticket.
const EXECUTION_SLOTS: usize = 1;

/// A started job whose server stopped. Rerunning could repeat an external effect.
const INTERRUPTED: &str = "server stopped before this job finished; external actions may have taken effect; this job will not be retried";

/// A failed job is never retried for the same reason, even though the failure
/// itself may have happened before any external call.
const FAILED: &str = "external actions may have taken effect; this job will not be retried";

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
    /// the slot frees at that moment instead of when the task unwinds.
    running: HashMap<String, CancellationToken>,
    /// Jobs whose 应答 a 连接 is speaking right now. Not persisted: a stopped
    /// server leaves the answer owed, and a new delivery says it.
    speaking: HashSet<String>,
    error: Option<String>,
}

pub(crate) struct JobStore {
    path: PathBuf,
    state: Mutex<State>,
    changed: Notify,
    /// Bumped when a finished answer starts waiting, so an idle 连接 speaks it.
    deliverable: watch::Sender<u64>,
    clock: Clock,
}

impl JobStore {
    pub(crate) fn open(dir: &Path, clock: Clock) -> std::io::Result<Self> {
        let path = dir.join("jobs.json");
        let mut doc: Document = match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(std::io::Error::other)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Document::default(),
            Err(error) => return Err(error),
        };
        let now = clock();
        let mut ids = HashSet::new();
        for job in &mut doc.jobs {
            if job.goal.trim().is_empty() || !ids.insert(job.id.clone()) {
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
            if job.status == Status::Running {
                // A started external action may already have taken effect. Claiming
                // a retry could repeat it, so the execution ends as interrupted.
                job.status = Status::Interrupted;
                job.finished_at = Some(now);
                job.error = Some(INTERRUPTED.into());
            }
            if job.status == Status::NeedsInput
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
                error: None,
            }),
            changed: Notify::new(),
            deliverable: watch::channel(0).0,
            clock,
        };
        {
            let state = store.state.lock().expect("jobs");
            store.save(&state.doc)?;
        }
        Ok(store)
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
            return serde_json::to_value(&current).map_err(|error| error.to_string());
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
        let token = state.running.remove(id);
        drop(state);
        if let Some(token) = token {
            token.cancel();
        }
        self.changed.notify_one();
        serde_json::to_value(&cancelled).map_err(|error| error.to_string())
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
                return serde_json::to_value(successor).map_err(|error| error.to_string());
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
        let token = state.running.remove(old);
        drop(state);
        if let Some(token) = token {
            token.cancel();
        }
        self.changed.notify_one();
        serde_json::to_value(&accepted).map_err(|error| error.to_string())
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
        // lose what the user has not heard yet.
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
        state.running.remove(id);
        drop(state);
        self.changed.notify_one();
        self.deliverable.send_modify(|version| *version += 1);
        serde_json::to_value(&asked).map_err(|error| error.to_string())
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
                serde_json::to_value(&state.doc.jobs).map_err(|error| error.to_string())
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
        serde_json::to_value(job).map_err(|error| error.to_string())
    }

    /// Claim the next queued job for execution, if a slot is free. The token stops
    /// this execution when the job is cancelled or replaced.
    fn take_next(&self) -> Result<Option<(Job, CancellationToken)>, String> {
        let mut state = self.state.lock().expect("jobs");
        if let Some(error) = &state.error {
            return Err(error.clone());
        }
        if state.running.len() >= EXECUTION_SLOTS {
            return Ok(None);
        }
        let Some(next) = state
            .doc
            .jobs
            .iter()
            .find(|job| job.status == Status::Queued)
            .cloned()
        else {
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
        self.save(&doc).map_err(|error| {
            state.error = Some(error.to_string());
            error.to_string()
        })?;
        state.doc = doc;
        let token = CancellationToken::new();
        state.running.insert(next.id.clone(), token.clone());
        Ok(Some((
            Job {
                status: Status::Running,
                started_at: Some(started_at),
                ..next
            },
            token,
        )))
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
        if !state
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
            if let Some(pending) = pending {
                if pending.memory_epoch != memory.epoch() {
                    return Err("memory changed during this job; staged changes discarded".into());
                }
                memory
                    .commit_texts_at(pending.memory_epoch, pending.texts)
                    .map_err(|error| {
                        format!("text commit failed: {error}; changes may be partially committed")
                    })?;
                tasks.commit(pending.tasks)?;
            }
            Ok(output)
        });
        let finished_at = (self.clock)();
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

    /// Wakes an idle 连接 when a finished answer is waiting to be said.
    pub(crate) fn delivery_ready(&self) -> watch::Receiver<u64> {
        self.deliverable.subscribe()
    }

    /// The finished answer one 连接 may speak now. Claiming is the single
    /// delivery event: two 连接, or a repeated notification, cannot say the same
    /// result twice.
    pub(crate) fn claim_delivery(&self) -> Option<Delivery> {
        let mut state = self.state.lock().expect("jobs");
        if state.error.is_some() {
            return None;
        }
        let claim = state
            .doc
            .deliveries
            .iter()
            .find(|delivery| !state.speaking.contains(&delivery.job))
            .cloned()?;
        state.speaking.insert(claim.job.clone());
        Some(claim)
    }

    /// A 连接 stopped before the whole answer was confirmed. Only the text nobody
    /// heard is still owed; empty `remaining` means all of it was played.
    pub(crate) fn release_delivery(&self, job: &str, remaining: &str) {
        self.settle_delivery(job, Some(remaining));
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
        let Some(index) = state
            .doc
            .deliveries
            .iter()
            .position(|delivery| delivery.job == job)
        else {
            return;
        };
        let remaining = remaining.map(str::trim);
        if remaining.is_some_and(|remaining| remaining == state.doc.deliveries[index].remaining) {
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
    loop {
        if cancel.is_cancelled() {
            break;
        }
        let notified = store.changed.notified();
        loop {
            match store.take_next() {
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
        view.background = Some(BackgroundRun::Job);
        let view = store.attach_ask(&job.id, view);
        let view = crate::processors::install_writer(
            0,
            view,
            turns.clone(),
            memory.clone(),
            tasks.clone(),
        );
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
