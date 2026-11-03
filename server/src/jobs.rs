//! Server-owned 独立任务 (jobs): accepted work that outlives the 语音轮 that asked for it.
//!
//! The 对话 agent dispatches a job through the `jobs` tool before it says the work
//! has started. Execution belongs to this module, not to a connection: the job
//! goal runs through the same model and tool registry as a background
//! completion, executions share one bounded resource with 定时执行, and the real
//! status and result stay on disk. A finished result is owed to the user until a
//! 应答 says it and the client confirms playback; until then an idle 连接 may
//! claim it, so the answer is said naturally after the turn that asked has ended
//! and is never said twice. A 应答 that can still speak may also read a result
//! with `get`: a result that is nearly here finishes inside that same reply, and
//! the same claim keeps it from being said again afterwards. The goal is never
//! written to 记忆 as 听写, and a job run's `jobs` call is skipped before it
//! reaches this store, so an execution cannot dispatch or read another job.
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
    BackgroundRun, CompletionEvent, JobAfterSaveHook, JobDirectorySyncHook, PendingPlayback,
    PromptView, SessionDoubles, TurnSlot,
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

/// How long a `get` waits for a result that is about to arrive, so a 应答 that can
/// still speak says a fast result in the same reply instead of leaving the turn
/// open until the work ends. This is a resource bound, not the result's lifetime:
/// when it runs out the real status is returned and the result stays owed for a
/// later ordinary 应答 or a query.
const READ_WAIT: std::time::Duration = std::time::Duration::from_secs(1);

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

/// The voice 应答 that may report a finished job in its own reply. Reading the
/// result claims the same delivery an idle 连接 would speak, so the result is said
/// once; the turn settles the claim when its reply is confirmed played, or hands
/// it back when the turn stops speaking first.
#[derive(Clone)]
pub(crate) struct TurnClaim {
    pub(crate) generation: u64,
    pub(crate) turns: Arc<TurnSlot>,
}

/// Job dispatch and read access for one completion. Same shape as [`crate::TaskTools`]:
/// a missing handle fails every call instead of pretending the job exists.
#[derive(Clone)]
pub struct JobTools(Arc<dyn Fn(Value) -> crate::BoxFuture<Result<Value, String>> + Send + Sync>);
impl Default for JobTools {
    fn default() -> Self {
        Self(Arc::new(|_| {
            Box::pin(async { Err("jobs are unavailable in this context".into()) })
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
    pub async fn call(&self, args: Value) -> Result<Value, String> {
        (self.0)(args).await
    }
    pub(crate) fn new(
        call: impl Fn(Value) -> crate::BoxFuture<Result<Value, String>> + Send + Sync + 'static,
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
    /// Durable intent written before applying any staged local change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    local_commit: Option<Vec<String>>,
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

fn uncertain_control_response(mut status: Value, id: &str) -> Value {
    status["durability"] = json!("uncertain");
    status["warning"] = json!(format!(
        "job {id} has a visible control change whose directory sync failed; query this Job and any replacement after reopening before dispatching its former goal again"
    ));
    status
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
    /// A paired memory forget has invalidated these jobs but is not yet complete.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    forget_incomplete: Option<Vec<u8>>,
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

/// What a stored answer still owes after one confirmed 应答片段. Only the
/// answer's own next sentence, said as a whole clause inside that fragment,
/// counts as heard; anything the fragment does not say stays owed, so a reply
/// that paraphrases (or merely embeds the words in a longer sentence) repeats the
/// answer later instead of dropping it.
fn unseen_tail(remaining: &str, spoken: &str) -> Option<String> {
    let sentences = crate::processors::delivery_sentences(remaining);
    let spoken = crate::processors::delivery_sentences(spoken).join("");
    let mut heard = 0;
    while heard < sentences.len() {
        if !says_whole_clause(&spoken, &sentences[heard]) {
            break;
        }
        heard += 1;
    }
    (heard > 0).then(|| sentences[heard..].join(""))
}

/// `sentence` stands on its own inside `spoken`: it is not glued to other words on
/// either side, so the fragment really said it rather than passing through it.
/// The answer's own sentence keeps its closing punctuation, which is what makes
/// this evidence the sentence was spoken instead of coincidence.
fn says_whole_clause(spoken: &str, sentence: &str) -> bool {
    if sentence.is_empty() || spoken.is_empty() {
        return false;
    }
    let mut rest = spoken;
    while let Some(at) = rest.find(sentence) {
        let before = rest[..at].chars().next_back();
        let after = rest[at + sentence.len()..].chars().next();
        if before.is_none_or(clause_break) && after.is_none_or(clause_break) {
            return true;
        }
        rest = &rest[at + sentence.len()..];
    }
    false
}

/// Characters that end a spoken clause or sentence. Quotes and hyphens are not
/// breaks: words they join are part of the same phrase.
fn clause_break(ch: char) -> bool {
    ch.is_whitespace()
        || matches!(
            ch,
            '，' | '。'
                | '、'
                | '；'
                | '：'
                | '！'
                | '？'
                | '…'
                | '—'
                | ','
                | '.'
                | '!'
                | '?'
                | ';'
                | ':'
        )
}

struct StartedJob {
    id: String,
    released: bool,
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
    /// Answers whose heard sentence is in 记忆 while the full text is still on
    /// disk. This process does not say them; the kept confirmation narrows the
    /// text once the file can be written.
    withheld: HashSet<String>,
    /// Job IDs whose forget invalidation completed with a directory sync in this process.
    durably_forgotten: HashSet<String>,
    /// Hide forget releases until the memory side of the same forget commits.
    forget_release_pending: bool,
    /// Keep dispatch closed after a failed paired memory forget until retry or reopen.
    forget_release_failed: bool,
    /// Control writes visible after a failed directory sync stay uncertain until reopen.
    uncertain_controls: HashSet<String>,
    error: Option<String>,
    /// An unverified post-rename write forbids even recovery writes until reopen.
    frozen: bool,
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
    /// Bumped when a job reaches a terminal state, so a `get` waiting for a fast
    /// result reads the real status instead of sleeping out its bound.
    settled: watch::Sender<u64>,
    clock: Clock,
    /// Shared with 定时执行; neither starts while the other holds it.
    slots: Arc<ExecutionSlots>,
    /// Session-scoped save fault hook used by the WebSocket integration harness.
    after_save: Option<JobAfterSaveHook>,
    before_dir_sync: Option<JobDirectorySyncHook>,
    /// Serializes a finishing job's local commit with an explicit memory forget.
    memory_commit: tokio::sync::Mutex<()>,
    #[cfg(test)]
    delivery_progress_attempts: std::sync::atomic::AtomicUsize,
    /// Test-only hold before a queued job's running face is published. The job
    /// is already marked running and holds its share. Production leaves it unset,
    /// so acceptance still publishes the face immediately.
    before_start:
        Mutex<Option<std::sync::Arc<(tokio::sync::Notify, std::sync::atomic::AtomicBool)>>>,
}

#[derive(Debug)]
enum SavePhase {
    BeforeRename,
    AfterRename,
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
        let forget_release_failed = doc.forget_incomplete.is_some();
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
                job.local_commit = None;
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
                job.error = Some(match &job.local_commit {
                    Some(types) if !types.is_empty() => format!(
                        "{INTERRUPTED}; 本机 {} 变更可能已经提交，不能声称回滚；请查询当前 {}，核对实际现值与此 Job 的目标",
                        types.join("/"),
                        types.join("/")
                    ),
                    _ => INTERRUPTED.into(),
                });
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
                withheld: HashSet::new(),
                durably_forgotten: HashSet::new(),
                forget_release_pending: false,
                forget_release_failed,
                uncertain_controls: HashSet::new(),
                error: None,
                frozen: false,
            }),
            changed: Notify::new(),
            deliverable: watch::channel(0).0,
            executing: watch::channel(false).0,
            settled: watch::channel(0).0,
            clock,
            slots,
            after_save: None,
            before_dir_sync: None,
            memory_commit: tokio::sync::Mutex::new(()),
            #[cfg(test)]
            delivery_progress_attempts: std::sync::atomic::AtomicUsize::new(0),
            before_start: Mutex::new(None),
        };
        {
            let state = store.state.lock().expect("jobs");
            store.save(&state.doc).map_err(|(_, error)| error)?;
        }
        Ok(store)
    }

    pub(crate) fn set_after_save(&mut self, hook: Option<JobAfterSaveHook>) {
        self.after_save = hook;
    }

    pub(crate) fn set_before_dir_sync(&mut self, hook: Option<JobDirectorySyncHook>) {
        self.before_dir_sync = hook;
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

    /// The rename is the point at which another reader can see the candidate.
    /// A directory sync failure after it leaves durability unknown.
    fn save(&self, doc: &Document) -> Result<(), (SavePhase, std::io::Error)> {
        let write = || -> std::io::Result<()> {
            let bytes = serde_json::to_vec_pretty(doc).map_err(std::io::Error::other)?;
            let tmp = self.path.with_extension("json.tmp");
            let mut file = fs::File::create(&tmp)?;
            use std::io::Write;
            file.write_all(&bytes)?;
            file.sync_all()?;
            fs::rename(tmp, &self.path)?;
            Ok(())
        };
        write().map_err(|error| (SavePhase::BeforeRename, error))?;
        let sync = || -> std::io::Result<()> {
            if let Some(hook) = &self.before_dir_sync {
                hook(&self.path)?;
            }
            #[cfg(test)]
            if let Some(hook) = BEFORE_JOB_DIR_SYNC.lock().expect("job sync hook").clone() {
                hook(&self.path)?;
            }
            fs::File::open(self.path.parent().expect("job directory"))?.sync_all()
        };
        sync().map_err(|error| (SavePhase::AfterRename, error))?;
        if let Some(hook) = &self.after_save {
            hook(&self.path);
        }
        #[cfg(test)]
        if let Some(hook) = AFTER_JOB_SAVE.lock().expect("job save hook").clone() {
            hook(&self.path);
        }
        Ok(())
    }

    /// Called under the state lock. Even an unsynced rename must become the
    /// in-memory truth before any worker or later write can touch this file.
    fn persist(&self, state: &mut State, doc: &Document) -> std::io::Result<bool> {
        if state.frozen {
            return Err(std::io::Error::other(
                "job writes stopped after an unverified rename; reopen and inspect jobs.json",
            ));
        }
        match self.save(doc) {
            Ok(()) => Ok(false),
            Err((SavePhase::BeforeRename, error)) => Err(error),
            Err((SavePhase::AfterRename, error)) => {
                let expected = serde_json::to_vec_pretty(doc).map_err(std::io::Error::other)?;
                match fs::read(&self.path) {
                    Ok(actual) if actual == expected => {
                        state.doc = doc.clone();
                        let obsolete: Vec<_> = state
                            .running
                            .keys()
                            .filter(|id| {
                                !doc.jobs
                                    .iter()
                                    .any(|job| &job.id == *id && job.status == Status::Running)
                            })
                            .cloned()
                            .collect();
                        for id in obsolete {
                            if let Some(running) = state.running.remove(&id) {
                                running.stop.cancel();
                            }
                            state.progress.remove(&id);
                        }
                        self.publish_execution(state);
                        self.changed.notify_one();
                        tracing::warn!(%error, "job file visible but directory sync failed");
                        Ok(true)
                    }
                    _ => {
                        let reason = format!(
                            "job persistence durability uncertain after rename: {error}; visible document could not be verified; job writes stopped"
                        );
                        state.error = Some(reason.clone());
                        state.frozen = true;
                        for (_, running) in state.running.drain() {
                            running.stop.cancel();
                        }
                        state.progress.clear();
                        self.publish_execution(state);
                        Err(std::io::Error::other(reason))
                    }
                }
            }
        }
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
        let owed: Vec<(String, String, Option<String>)> = {
            let state = self.state.lock().expect("jobs");
            state
                .doc
                .deliveries
                .iter()
                .map(|delivery| {
                    let result = state
                        .doc
                        .jobs
                        .iter()
                        .find(|job| job.id == delivery.job)
                        .and_then(|job| job.result.clone());
                    (delivery.job.clone(), delivery.remaining.clone(), result)
                })
                .collect()
        };
        let mut heard = Vec::new();
        for (job, remaining, result) in owed {
            if let Some(reply) = memory.confirmed_result_for_job(&job).await
                && !reply.is_empty()
            {
                // A previous progress write may already have retired the first
                // confirmed sentence. Align only at the exact stored result
                // boundary; never look for a matching substring in chat text.
                let confirmed = result
                    .as_deref()
                    .and_then(|result| result.strip_suffix(&remaining))
                    .and_then(|already_retired| reply.strip_prefix(already_retired))
                    .unwrap_or(&reply);
                if !confirmed.is_empty()
                    && let Some(rest) = remaining.strip_prefix(confirmed)
                {
                    heard.push((job, rest.to_string()));
                }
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
        self.persist(&mut state, &doc)?;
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
            local_commit: None,
        });
        Ok(id)
    }

    /// Accept one goal. Persistence is the acceptance point: the returned id
    /// names work that will keep running, and nothing external has happened yet.
    fn start(&self, goal: &str) -> Result<Value, String> {
        let mut state = self.state.lock().expect("jobs");
        if state.forget_release_pending {
            return Err(
                "job dispatch is paused while an explicit memory forget is completing".into(),
            );
        }
        if state.forget_release_failed {
            return Err(
                "job dispatch is paused because an explicit memory forget did not complete; retry the forget or reopen after memory recovery before dispatching new work".into(),
            );
        }
        if let Some(error) = &state.error {
            return Err(format!("job storage error: {error}"));
        }
        if let Some(uncertain) = state.doc.jobs.iter().find(|job| {
            job.goal.trim() == goal.trim() && state.uncertain_controls.contains(&job.id)
        }) {
            let status =
                serde_json::to_value(uncertain.public()).map_err(|error| error.to_string())?;
            return Ok(uncertain_control_response(status, &uncertain.id));
        }
        let mut doc = state.doc.clone();
        let id = self.accept(&mut doc, goal, None)?;
        let visible_unsynced = self.persist(&mut state, &doc).map_err(|error| {
            if state.frozen {
                format!(
                    "job persistence durability uncertain: {error}; query jobs.json after reopening"
                )
            } else {
                format!("job persistence failed: {error}; the job was not accepted")
            }
        })?;
        state.doc = doc;
        drop(state);
        self.changed.notify_one();
        if visible_unsynced {
            return Ok(json!({
                "id": id,
                "status": Status::Queued,
                "durability": "uncertain",
                "warning": "job is visible and accepted, but directory sync failed; query this job before dispatching again"
            }));
        }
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
            let status =
                serde_json::to_value(current.public()).map_err(|error| error.to_string())?;
            return Ok(if state.uncertain_controls.contains(id) {
                uncertain_control_response(status, id)
            } else {
                status
            });
        }
        let mut doc = state.doc.clone();
        let job = doc.jobs.iter_mut().find(|job| job.id == id).expect("job");
        job.status = Status::Cancelled;
        job.finished_at = Some((self.clock)());
        let visible_unsynced = self.persist(&mut state, &doc).map_err(|error| {
            if state.frozen {
                format!("job cancellation durability uncertain: {error}; inspect jobs.json after reopening")
            } else {
                format!("job persistence failed: {error}; the job was not cancelled")
            }
        })?;
        let cancelled = doc
            .jobs
            .iter()
            .find(|job| job.id == id)
            .expect("cancelled job")
            .clone();
        state.doc = doc;
        if visible_unsynced {
            state.uncertain_controls.insert(id.to_string());
        }
        state.progress.remove(id);
        let running = state.running.remove(id);
        self.publish_execution(&state);
        drop(state);
        if let Some(running) = running {
            running.stop.cancel();
        }
        self.changed.notify_one();
        self.settled.send_modify(|version| *version += 1);
        if visible_unsynced {
            return Err(format!(
                "job {id} is visibly cancelled; directory sync failed, so durability is uncertain; query this job after reopening"
            ));
        }
        serde_json::to_value(cancelled.public()).map_err(|error| error.to_string())
    }

    /// Invalidate every job that predates an explicit 遗忘, then let the caller
    /// delete the old 记忆 text. The invalidation is persisted before this
    /// returns: a failure leaves every job and its owed text unchanged, and a
    /// success stops local work before a late result or a restart can restore
    /// it. The cleared jobs are named without their goals, so the 应答 can say
    /// which work has to be asked for again without repeating what was forgotten.
    pub(crate) fn invalidate_for_forget(
        &self,
        forget_fingerprint: Vec<u8>,
    ) -> Result<Value, String> {
        let mut state = self.state.lock().expect("jobs");
        if let Some(error) = &state.error {
            return Err(format!("job storage error: {error}"));
        }
        let now = (self.clock)();
        let mut doc = state.doc.clone();
        doc.forget_incomplete = Some(forget_fingerprint);
        let mut cleared = Vec::new();
        for job in &mut doc.jobs {
            if job.invalid_at.is_some() {
                continue;
            }
            let active = matches!(job.status, Status::Queued | Status::Running);
            job.invalid_at = Some(now);
            job.local_commit = None;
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
        let visible_unsynced = self.persist(&mut state, &doc).map_err(|error| {
            if state.frozen {
                format!("job forget durability uncertain: {error}; inspect jobs.json after reopening")
            } else {
                format!("job persistence failed: {error}; nothing was forgotten and every job is unchanged")
            }
        })?;
        if !visible_unsynced {
            state.durably_forgotten.extend(
                doc.jobs
                    .iter()
                    .filter(|job| job.invalid_at.is_some())
                    .map(|job| job.id.clone()),
            );
        }
        state.doc = doc;
        state.forget_release_failed = true;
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
        if visible_unsynced {
            return Err("job invalidation is visible but directory sync failed; durability is uncertain; inspect jobs.json after reopening before retrying 遗忘".into());
        }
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
        if state.forget_release_pending {
            return Err(
                "job dispatch is paused while an explicit memory forget is completing".into(),
            );
        }
        if state.forget_release_failed {
            return Err(
                "job dispatch is paused because an explicit memory forget did not complete; retry the forget or reopen after memory recovery before dispatching new work".into(),
            );
        }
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
                let status =
                    serde_json::to_value(successor.public()).map_err(|error| error.to_string())?;
                return Ok(if state.uncertain_controls.contains(old) {
                    uncertain_control_response(status, old)
                } else {
                    status
                });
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
        let visible_unsynced = self.persist(&mut state, &doc).map_err(|error| {
            if state.frozen {
                format!("job replacement durability uncertain: {error}; inspect jobs.json after reopening")
            } else {
                format!("job persistence failed: {error}; the replacement was not accepted and job {old} is unchanged")
            }
        })?;
        let accepted = doc
            .jobs
            .iter()
            .find(|job| job.id == new_id)
            .expect("accepted job")
            .clone();
        state.doc = doc;
        if visible_unsynced {
            state.uncertain_controls.insert(old.to_string());
        }
        state.progress.remove(old);
        let running = state.running.remove(old);
        self.publish_execution(&state);
        drop(state);
        if let Some(running) = running {
            running.stop.cancel();
        }
        self.changed.notify_one();
        if visible_unsynced {
            let mut reported =
                serde_json::to_value(accepted.public()).map_err(|error| error.to_string())?;
            reported["durability"] = json!("uncertain");
            reported["warning"] = json!(
                "replacement is visible and the old job is cancelled, but directory sync failed; query both jobs before dispatching again"
            );
            return Ok(reported);
        }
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
        let visible_unsynced = self.persist(&mut state, &doc).map_err(|error| {
            if state.frozen {
                format!(
                    "job question durability uncertain: {error}; inspect jobs.json after reopening"
                )
            } else {
                format!("job persistence failed: {error}; the question was not recorded")
            }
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
        self.settled.send_modify(|version| *version += 1);
        if visible_unsynced {
            return Err(format!(
                "job {id} visibly needs input; directory sync failed, so durability is uncertain; query this job after reopening"
            ));
        }
        serde_json::to_value(asked.public()).map_err(|error| error.to_string())
    }

    /// The `jobs` tool. A goal this completion already started is answered with
    /// that job's current state, including a committed terminal result, so a
    /// completed external action cannot be dispatched twice in one completion.
    /// A successful cancellation, replacement, or 遗忘 releases the old goal.
    async fn call(
        &self,
        started: &mut HashMap<String, StartedJob>,
        turn: Option<&TurnClaim>,
        args: Value,
    ) -> Result<Value, String> {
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
                if let Some(previous_start) = started.get(goal.trim()) {
                    let id = &previous_start.id;
                    let mut previous = self.status(id)?;
                    let control_released = previous_start.released
                        && (previous["status"] == "cancelled"
                            || !previous["replaced_by"].is_null());
                    let forget_released = previous["forgotten"] == true
                        && self.was_durably_forgotten(id);
                    if !control_released && !forget_released {
                        if previous["status"] == "succeeded"
                            && let Some(turn) = turn
                            && !self.claim_result(&previous, id, turn)
                        {
                            // The status is real, but another 应答 owns
                            // the result's pending speech.
                            previous["result"] = Value::Null;
                        }
                        return Ok(previous);
                    }
                }
                let accepted = self.start(goal)?;
                let id = accepted["id"].as_str().expect("accepted job id");
                started.insert(goal.trim().to_string(), StartedJob { id: id.to_string(), released: false });
                Ok(accepted)
            }
            "get" => self.read(field("id")?, turn).await,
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
                let current = self.status(id)?;
                let cancelled = match self.cancel(id) {
                    Ok(cancelled) => cancelled,
                    Err(error) => {
                        if let Some(goal) = current["goal"].as_str() {
                            started.insert(
                                goal.to_string(),
                                StartedJob {
                                    id: id.to_string(),
                                    released: false,
                                },
                            );
                        }
                        return Err(error);
                    }
                };
                if let Some(goal) = cancelled["goal"].as_str() {
                    started.insert(
                        goal.to_string(),
                        StartedJob {
                            id: id.to_string(),
                            released: cancelled["status"] == "cancelled"
                                && cancelled["durability"] != "uncertain",
                        },
                    );
                }
                Ok(cancelled)
            }
            "replace" => {
                let id = field("id")?;
                let goal = field("goal")?;
                let old = self.status(id)?;
                let accepted = match self.replace(id, goal) {
                    Ok(accepted) => accepted,
                    Err(error) => {
                        if let Some(old_goal) = old["goal"].as_str() {
                            started.insert(
                                old_goal.to_string(),
                                StartedJob {
                                    id: id.to_string(),
                                    released: false,
                                },
                            );
                        }
                        return Err(error);
                    }
                };
                let definitely_replaced = accepted["durability"] != "uncertain";
                if let Some(old_goal) = old["goal"].as_str() {
                    started.insert(
                        old_goal.to_string(),
                        StartedJob {
                            id: id.to_string(),
                            released: definitely_replaced,
                        },
                    );
                }
                if let Some(new_id) = accepted["id"].as_str() {
                    started.insert(
                        goal.trim().to_string(),
                        StartedJob {
                            id: new_id.to_string(),
                            released: false,
                        },
                    );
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
        let status = serde_json::to_value(job.public()).map_err(|error| error.to_string())?;
        Ok(if state.uncertain_controls.contains(id) {
            uncertain_control_response(status, id)
        } else {
            status
        })
    }

    fn was_durably_forgotten(&self, id: &str) -> bool {
        let state = self.state.lock().expect("jobs");
        !state.forget_release_pending
            && !state.forget_release_failed
            && state.durably_forgotten.contains(id)
    }

    /// Serialize a finishing job's authorized local commit with memory forget.
    pub(crate) async fn lock_memory_commit(&self) -> tokio::sync::MutexGuard<'_, ()> {
        self.memory_commit.lock().await
    }

    /// Hide newly durable forget releases until the related memory transaction
    /// commits. This is process-local and never rolls back the job invalidation.
    pub(crate) fn begin_forget_release_hold(&self) -> Result<HashSet<String>, String> {
        let mut state = self.state.lock().expect("jobs");
        if state.forget_release_pending {
            return Err("a memory forget is already in progress".into());
        }
        state.forget_release_pending = true;
        Ok(state.durably_forgotten.clone())
    }

    /// An intent-save failure can be retried after reopen only for the same
    /// source/profile deletion represented by its opaque fingerprint.
    pub(crate) fn check_forget_retry(&self, fingerprint: &[u8]) -> Result<(), String> {
        let state = self.state.lock().expect("jobs");
        if state
            .doc
            .forget_incomplete
            .as_deref()
            .is_some_and(|expected| expected != fingerprint)
        {
            return Err(
                "a previous explicit memory forget is incomplete; retry the same recalled sources and profile change before dispatching new work".into(),
            );
        }
        Ok(())
    }

    /// Publish releases once the paired memory forget has fully committed.
    pub(crate) fn commit_forget_release_hold(&self) -> Result<(), String> {
        self.publish_recovered_forget_releases()
    }

    /// Publish release hints after memory recovery finishes a previously failed
    /// forget while this process still owns the shared commit gate.
    pub(crate) fn complete_forget_recovery(&self) -> Result<(), String> {
        self.publish_recovered_forget_releases()
    }

    fn publish_recovered_forget_releases(&self) -> Result<(), String> {
        let mut state = self.state.lock().expect("jobs");
        if state.doc.forget_incomplete.is_some() {
            let previous = state.doc.clone();
            let mut doc = previous.clone();
            doc.forget_incomplete = None;
            match self.persist(&mut state, &doc) {
                Ok(false) => {
                    state.doc = doc;
                    state.forget_release_failed = false;
                }
                Ok(true) => {
                    // Keep this process closed and retryable even though the
                    // cleared marker is visibly present; its directory sync failed.
                    state.doc = previous;
                    state.forget_release_failed = true;
                    return Err(
                        "job forget completion marker is visible but its directory sync failed; dispatch remains paused until retry or reopen".into(),
                    );
                }
                Err(error) => {
                    state.forget_release_failed = true;
                    return Err(format!(
                        "job forget completion marker could not be cleared: {error}; dispatch remains paused until retry or reopen"
                    ));
                }
            }
        } else if state.forget_release_failed {
            return Err(
                "job forget completion marker is missing; dispatch remains paused until retry or reopen".into(),
            );
        }
        let forgotten: HashSet<_> = state
            .doc
            .jobs
            .iter()
            .filter(|job| job.invalid_at.is_some())
            .map(|job| job.id.clone())
            .collect();
        state.durably_forgotten.extend(forgotten.iter().cloned());
        state
            .uncertain_controls
            .retain(|job| !forgotten.contains(job));
        state.forget_release_pending = false;
        state.forget_release_failed = false;
        Ok(())
    }

    /// Restore only release hints that predated this forget. Keep dispatch
    /// closed: invalidated jobs cannot authorize a retry until memory also commits.
    pub(crate) fn rollback_forget_release_hold(&self, previous: HashSet<String>) {
        let mut state = self.state.lock().expect("jobs");
        state.durably_forgotten = previous;
        state.forget_release_pending = false;
        state.forget_release_failed = true;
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
    /// `get` once the work is done, and a bounded wait for a result that is about
    /// to arrive. A 应答 that can still speak reads a fast result and says it in the
    /// same reply; the read claims the delivery, so an idle 连接 does not say it
    /// again. When the wait runs out the real status is the answer and the result
    /// stays owed for a later 应答.
    async fn read(&self, id: &str, turn: Option<&TurnClaim>) -> Result<Value, String> {
        let deadline = tokio::time::Instant::now() + READ_WAIT;
        let mut settled = self.settled.subscribe();
        loop {
            let job = self.status(id)?;
            if !matches!(job["status"].as_str(), Some("queued" | "running"))
                || tokio::time::Instant::now() >= deadline
            {
                // The result is here, or the wait ran out: either way this is the
                // real status, and a result it reports belongs to this 应答.
                if let Some(turn) = turn {
                    self.claim_result(&job, id, turn);
                }
                return Ok(job);
            }
            tokio::select! {
                _ = settled.changed() => {}
                _ = tokio::time::sleep_until(deadline) => {}
            }
        }
    }

    /// Claim the result for this 应答 when it can speak it. If another 应答
    /// already owns its pending delivery, its caller must not present the result
    /// as this turn's own speech. An already played result remains queryable.
    fn claim_result(&self, job: &Value, id: &str, turn: &TurnClaim) -> bool {
        if job["status"] != "succeeded"
            || job["result"]
                .as_str()
                .is_none_or(|result| result.trim().is_empty())
        {
            return true;
        }
        if self.claim_delivery_of(id) {
            if turn.turns.claim_delivery(turn.generation, id) {
                return true;
            }
            self.unclaim_delivery(id);
            return false;
        }
        let owns_result = turn.turns.owns_delivery(turn.generation, id);
        let state = self.state.lock().expect("jobs");
        owns_result || !state.speaking.contains(id)
    }

    /// Claim one job's finished answer for the 应答 that is about to say it.
    /// False when it was already played, or another 应答 is saying it now.
    fn claim_delivery_of(&self, job: &str) -> bool {
        let mut state = self.state.lock().expect("jobs");
        if state.error.is_some()
            || !state
                .doc
                .deliveries
                .iter()
                .any(|delivery| delivery.job == job)
        {
            return false;
        }
        state.speaking.insert(job.to_string())
    }

    /// The 应答 that read this result ended without the client confirming it: the
    /// answer is owed again and a later ordinary 应答 or query says it.
    pub(crate) fn unclaim_delivery(&self, job: &str) {
        let mut state = self.state.lock().expect("jobs");
        state.speaking.remove(job);
    }

    /// What this answer would still owe after `spoken`, without writing it.
    /// `None` when the fragment does not say the answer's next sentence, so the
    /// caller can record 记忆 before anything is retired.
    pub(crate) fn preview_heard_tail(&self, job: &str, spoken: &str) -> Option<String> {
        let state = self.state.lock().expect("jobs");
        let delivery = state
            .doc
            .deliveries
            .iter()
            .find(|delivery| delivery.job == job)?;
        unseen_tail(&delivery.remaining, spoken)
    }

    /// The exact leading result text `spoken` confirmed, for a durable
    /// per-Job fragment attribution even when the speech has an introduction.
    pub(crate) fn preview_heard_prefix(&self, job: &str, spoken: &str) -> Option<String> {
        let state = self.state.lock().expect("jobs");
        let remaining = &state
            .doc
            .deliveries
            .iter()
            .find(|delivery| delivery.job == job)?
            .remaining;
        let tail = unseen_tail(remaining, spoken)?;
        let canonical = crate::processors::delivery_sentences(remaining).join("");
        remaining
            .strip_suffix(&tail)
            .or_else(|| canonical.strip_suffix(&tail))
            .filter(|prefix| !prefix.is_empty())
            .map(str::to_owned)
    }

    /// The 应答 that claimed this answer finished playing. Only an answer every
    /// stored sentence of which a confirmed 应答片段 accounted for is retired;
    /// the rest stays owed and a later ordinary 应答 says it.
    pub(crate) fn settle_claimed_delivery(&self, job: &str) {
        let heard = {
            let state = self.state.lock().expect("jobs");
            state
                .doc
                .deliveries
                .iter()
                .find(|delivery| delivery.job == job)
                .is_none_or(|delivery| delivery.remaining.trim().is_empty())
        };
        if heard {
            self.finish_delivery(job);
        } else {
            self.unclaim_delivery(job);
        }
    }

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
        match self.persist(&mut state, &doc) {
            Ok(true) => {
                state.error = Some("running job durability uncertain after directory sync failure; execution stopped before external effects".into());
                return Err(state.error.clone().unwrap());
            }
            Ok(false) => {}
            Err(error) => {
                state.error = Some(error.to_string());
                return Err(error.to_string());
            }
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
    pub(crate) async fn finish(
        &self,
        id: &str,
        outcome: Result<(String, Option<PendingPlayback>), String>,
        memory: &MemoryStore,
        tasks: &TaskStore,
    ) {
        // Forget takes this gate before either memory lock; finish takes it
        // before jobs.state. The gate makes those otherwise opposite lock orders
        // mutually exclusive while preserving a single winner for local commits.
        let _memory_commit = self.memory_commit.lock().await;
        let mut state = self.state.lock().expect("jobs");
        if state.frozen {
            return;
        }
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
                let types = pending.local_commit_types();
                if !types.is_empty() {
                    if pending.memory_epoch != memory.epoch() {
                        return Err("memory changed during the run; staged changes discarded".into());
                    }
                    let mut marker = state.doc.clone();
                    marker.jobs.iter_mut().find(|job| job.id == id).expect("running job").local_commit = Some(types);
                    match self.persist(&mut state, &marker) {
                        Ok(false) => state.doc = marker,
                        Ok(true) => return Err("local commit marker is visible but directory sync failed; no local changes were applied; durability uncertain".into()),
                        Err(error) => return Err(format!("local commit marker persistence failed: {error}; no local changes were applied")),
                    }
                }
                pending.commit_background(memory, tasks)?;
            }
            Ok(output)
        });
        if state.frozen {
            drop(state);
            self.changed.notify_one();
            return;
        }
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
            job.local_commit = None;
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
        let marker_warning = local_commit_warning(
            state
                .doc
                .jobs
                .iter()
                .find(|job| job.id == id)
                .expect("running job"),
        );
        match self.persist(&mut state, &doc) {
            Ok(false) => state.doc = doc,
            Ok(true) => {
                state.doc = doc;
                state.error = Some(format!(
                    "job {id} terminal persistence durability uncertain after directory sync failure; reopen to inspect the recovered job state; do not repeat external actions{marker_warning}"
                ));
                state.frozen = true;
            }
            Err(error) => {
                tracing::error!(%error, id, "job result persistence failed");
                state.error = Some(format!(
                    "{error}; job {id} terminal save failed; external actions may have taken effect; do not retry{marker_warning}"
                ));
            }
        }
        drop(state);
        self.changed.notify_one();
        self.settled.send_modify(|version| *version += 1);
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
            .find(|delivery| {
                !state.speaking.contains(&delivery.job) && !state.withheld.contains(&delivery.job)
            })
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
                    && !state.withheld.contains(*job)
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
    /// next deliverable moment cannot put a heard sentence back. False when the
    /// write fails: the previous text stays owed, and the store stops.
    pub(crate) fn update_delivery_remaining(&self, job: &str, remaining: &str) -> bool {
        self.write_delivery(job, Some(remaining), false)
    }

    /// Put back a sentence whose progress was saved and then had to be undone
    /// because a later job in the same confirmation could not be saved. The
    /// store may already be stopped, so a failed write keeps the previous text
    /// and reports that the prefix is still missing.
    pub(crate) fn restore_heard_prefix(&self, job: &str, heard: &str) -> bool {
        let mut state = self.state.lock().expect("jobs");
        let Some(current) = state
            .doc
            .deliveries
            .iter()
            .find(|delivery| delivery.job == job)
            .map(|delivery| delivery.remaining.clone())
        else {
            return true;
        };
        if current.starts_with(heard) {
            return true;
        }
        let mut restored = heard.to_string();
        restored.push_str(&current);
        let mut doc = state.doc.clone();
        if let Some(delivery) = doc
            .deliveries
            .iter_mut()
            .find(|delivery| delivery.job == job)
        {
            delivery.remaining = restored;
        }
        // Ignore the stopped-store flag: this write is the undo of a progress
        // update that already passed it, and must be attempted on its own.
        // A failed undo is itself why the store stays stopped.
        let saved = self.persist(&mut state, &doc);
        match saved {
            Ok(_) => {
                state.doc = doc;
                true
            }
            Err(error) => {
                tracing::error!(%error, job, "已缩减的结果进度回滚失败");
                state.error = Some(error.to_string());
                false
            }
        }
    }

    /// This process must not hand out `job`'s full answer. The disk copy is left
    /// as it is: a restart still sees it, and the caller keeps the confirmation
    /// so a later attempt can narrow it once the file can be written.
    pub(crate) fn withhold_delivery(&self, job: &str) {
        let mut state = self.state.lock().expect("jobs");
        state.withheld.insert(job.to_string());
    }

    /// Whether the job file can take another progress write.
    #[cfg(test)]
    pub(crate) fn delivery_writable(&self) -> bool {
        self.state.lock().expect("jobs").error.is_none()
    }

    #[cfg(test)]
    pub(crate) fn delivery_progress_attempts(&self) -> usize {
        self.delivery_progress_attempts
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// A kept confirmation may be applied again. A stopped store still retries
    /// while an answer is withheld: that answer is the write the stop allows,
    /// and the stop lifts only after the last such answer's owed text matches.
    /// A stop with nothing withheld is not retried.
    pub(crate) fn confirmation_retry_ready(&self) -> bool {
        let state = self.state.lock().expect("jobs");
        state.error.is_none() || !state.withheld.is_empty()
    }

    /// This answer is still withheld. Other withheld answers do not count.
    pub(crate) fn delivery_withheld_job(&self, job: &str) -> bool {
        self.state.lock().expect("jobs").withheld.contains(job)
    }

    async fn withheld_heard_tail(
        &self,
        memory: &MemoryStore,
        job: &str,
        heard: &str,
    ) -> Option<(String, String)> {
        if !self.delivery_withheld_job(job) {
            return None;
        }
        let reply = memory.confirmed_result_for_job(job).await?;
        if !crate::processors::delivery_sentences(&reply)
            .iter()
            .any(|sentence| sentence == heard)
        {
            return None;
        }
        let state = self.state.lock().expect("jobs");
        let remaining = state
            .doc
            .deliveries
            .iter()
            .find(|delivery| delivery.job == job)
            .map(|delivery| delivery.remaining.clone())?;
        let result = state
            .doc
            .jobs
            .iter()
            .find(|stored| stored.id == job)
            .and_then(|stored| stored.result.clone())?;
        let tail = unseen_tail(&result, heard)?;
        (remaining == tail).then_some((result, tail))
    }

    /// A kept confirmation may find this answer already narrowed by an earlier
    /// failed multi-Job write. This checks the same durable evidence as release,
    /// without releasing the claim before the other affected Jobs are reconciled.
    pub(crate) async fn withheld_delivery_matches_heard(
        &self,
        memory: &MemoryStore,
        job: &str,
        heard: &str,
    ) -> bool {
        self.withheld_heard_tail(memory, job, heard).await.is_some()
    }

    /// The owed text is already the tail after `heard`, and a 记忆 source that
    /// still names this job kept that sentence. Release it. The stop lifts only
    /// when no other answer is still withheld. Comparing the stored result with
    /// the owed text is not enough: a job whose source was overwritten has no
    /// evidence the sentence was heard.
    pub(crate) async fn release_withheld_if_heard(
        &self,
        memory: &MemoryStore,
        job: &str,
        heard: &str,
    ) -> bool {
        let Some((result, tail)) = self.withheld_heard_tail(memory, job, heard).await else {
            return false;
        };
        let mut state = self.state.lock().expect("jobs");
        if !state.withheld.contains(job)
            || state
                .doc
                .deliveries
                .iter()
                .find(|delivery| delivery.job == job)
                .is_none_or(|delivery| delivery.remaining != tail)
            || state
                .doc
                .jobs
                .iter()
                .find(|stored| stored.id == job)
                .and_then(|stored| stored.result.as_ref())
                != Some(&result)
        {
            return false;
        }
        release_withheld(&mut state, job);
        true
    }

    fn settle_delivery(&self, job: &str, remaining: Option<&str>) {
        self.write_delivery(job, remaining, true);
    }

    /// Persist one answer's owed text. The in-memory queue changes only after
    /// the file write succeeds, so a failed write is not reported as accounted.
    /// The claim is released only on success; a stopped store keeps it so the
    /// same sentence is not handed to another 应答 while this error stands.
    fn write_delivery(&self, job: &str, remaining: Option<&str>, release: bool) -> bool {
        #[cfg(test)]
        self.delivery_progress_attempts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let mut state = self.state.lock().expect("jobs");
        if state.error.is_some() && !state.withheld.contains(job) {
            return false;
        }
        // A late confirmation cannot recreate the text an explicit 遗忘 removed.
        if state
            .doc
            .jobs
            .iter()
            .any(|record| record.id == job && record.invalid_at.is_some())
        {
            state.speaking_progress.remove(job);
            state.progress.remove(job);
            state.speaking.remove(job);
            return true;
        }
        // Progress belongs to a running execution and never changes a finished
        // answer, even if that execution finished while the fact was in flight.
        if state.speaking_progress.contains_key(job) {
            let remaining = remaining.map(str::trim);
            match remaining {
                Some(text) if !text.is_empty() && release => {
                    state.speaking_progress.remove(job);
                    let running = state
                        .doc
                        .jobs
                        .iter()
                        .any(|record| record.id == job && record.status == Status::Running);
                    if running && !state.progress.contains_key(job) {
                        state.progress.insert(job.to_string(), text.to_string());
                    }
                }
                Some(text) if !text.is_empty() => {
                    state
                        .speaking_progress
                        .insert(job.to_string(), text.to_string());
                }
                _ => {
                    state.speaking_progress.remove(job);
                }
            }
            if release {
                state.speaking.remove(job);
            }
            return true;
        }
        let Some(index) = state
            .doc
            .deliveries
            .iter()
            .position(|delivery| delivery.job == job)
        else {
            if release {
                state.speaking.remove(job);
            }
            return true;
        };
        let remaining = remaining.map(str::trim);
        if remaining.is_some_and(|text| text == state.doc.deliveries[index].remaining) {
            if release {
                state.speaking.remove(job);
            }
            release_withheld(&mut state, job);
            return true;
        }
        let mut doc = state.doc.clone();
        match remaining {
            Some(text) if !text.is_empty() => doc.deliveries[index].remaining = text.to_string(),
            _ => {
                doc.deliveries.remove(index);
            }
        }
        match self.persist(&mut state, &doc) {
            Ok(_) => {
                state.doc = doc;
                if release {
                    state.speaking.remove(job);
                }
                // A withheld answer is released after a later write confirms
                // that both stores agree about every saved sentence.
                true
            }
            Err(error) => {
                tracing::error!(%error, job, "job answer progress persistence failed");
                state.error = Some(error.to_string());
                false
            }
        }
    }

    /// Accept one goal without a model turn. Tests use this to stage the
    /// files a crash would reopen.
    #[cfg(test)]
    pub(crate) fn start_for_test(&self, goal: &str) -> Value {
        self.start(goal).expect("job accepted")
    }

    #[cfg(test)]
    pub(crate) fn start_running_for_test(&self, goal: &str) {
        self.start(goal).expect("job accepted");
        self.queued_for_start()
            .expect("job starts")
            .expect("job is queued");
    }

    /// What `list` would show the model. Tests assert through this rather than
    /// the private document.
    #[cfg(test)]
    pub(crate) fn list_for_test(&self) -> Value {
        serde_json::to_value(
            self.state
                .lock()
                .expect("jobs")
                .doc
                .jobs
                .iter()
                .map(Job::public)
                .collect::<Vec<_>>(),
        )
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
        self.persist(&mut state, &doc).expect("job result saved");
        state.doc = doc;
    }

    /// Give one completion's model a `jobs` handle. The handle remembers the
    /// goals this completion already dispatched, cancelled or replaced.
    /// Give one 应答's model a `jobs` handle. The handle remembers the goals this
    /// completion already dispatched, cancelled or replaced, and the turn it may
    /// report a finished result in.
    pub(crate) fn attach(self: &Arc<Self>, view: PromptView, turn: TurnClaim) -> PromptView {
        let store = Arc::clone(self);
        let started = Arc::new(tokio::sync::Mutex::new(HashMap::new()));
        view.with_jobs(JobTools::new(move |args| {
            let store = Arc::clone(&store);
            let started = Arc::clone(&started);
            let turn = turn.clone();
            Box::pin(async move {
                let mut started = started.lock().await;
                store.call(&mut started, Some(&turn), args).await
            })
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

fn local_commit_warning(job: &Job) -> String {
    match &job.local_commit {
        Some(types) if !types.is_empty() => format!(
            "; 本机 {} 变更可能已经提交；请查询当前 {}，核对实际现值与此 Job 的目标",
            types.join("/"),
            types.join("/")
        ),
        _ => String::new(),
    }
}

fn release_withheld(state: &mut State, job: &str) {
    if !state.withheld.remove(job) {
        return;
    }
    // The stop records that some withheld answer still disagrees with 记忆.
    // It lifts only once every withheld answer has been released, which the
    // caller does only when that answer's owed text already matches.
    if state.withheld.is_empty() && !state.frozen {
        state.error = None;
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
            let progress = Arc::clone(&progress);
            let job_id = job_id.clone();
            Box::pin(async move {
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
            })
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
        result = execution => store.finish(&job.id, result, &memory, &tasks).await,
    }
}

#[cfg(test)]
static BEFORE_JOB_DIR_SYNC: Mutex<Option<JobDirectorySyncHook>> = Mutex::new(None);

#[cfg(test)]
pub(crate) fn set_before_job_dir_sync(hook: Option<JobDirectorySyncHook>) {
    *BEFORE_JOB_DIR_SYNC.lock().expect("job sync hook") = hook;
}

#[cfg(test)]
pub(crate) static JOB_SAVE_HOOK_TEST: Mutex<()> = Mutex::new(());

#[cfg(test)]
static AFTER_JOB_SAVE: Mutex<Option<JobAfterSaveHook>> = Mutex::new(None);

#[cfg(test)]
pub(crate) fn set_after_job_save(hook: Option<JobAfterSaveHook>) {
    *AFTER_JOB_SAVE.lock().expect("job save hook") = hook;
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryStore;
    use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

    /// The file is visible after rename even if directory sync fails. The
    /// current process and a reopened process must agree about the accepted job.
    #[tokio::test]
    async fn start_after_rename_sync_failure_keeps_the_visible_job() {
        let _hook_guard = JOB_SAVE_HOOK_TEST.lock().unwrap();
        let (dir, store) = open_dir("start-dir-sync");
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                set_before_job_dir_sync(None);
            }
        }
        let _reset = Reset;
        let target = dir.join("jobs.json");
        let fail = Arc::new(AtomicBool::new(true));
        set_before_job_dir_sync(Some(Arc::new(move |path| {
            if path == target && fail.swap(false, Ordering::SeqCst) {
                return Err(std::io::Error::other("injected directory sync failure"));
            }
            Ok(())
        })));
        let mut started = HashMap::new();
        let answer = store
            .call(
                &mut started,
                None,
                json!({"action":"start", "goal":"查航班"}),
            )
            .await
            .unwrap();
        assert_eq!(answer["durability"], "uncertain", "{answer}");
        assert_eq!(answer["id"], "job-1");
        let repeated = store
            .call(
                &mut started,
                None,
                json!({"action":"start", "goal":"查航班"}),
            )
            .await
            .unwrap();
        assert_eq!(repeated["id"], "job-1", "{repeated}");
        assert_eq!(store.status("job-1").unwrap()["status"], "queued");
        assert_eq!(
            serde_json::from_slice::<Value>(&fs::read(dir.join("jobs.json")).unwrap()).unwrap()["jobs"]
                [0]["id"],
            "job-1"
        );
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                Arc::new(|_, _, _, _| Box::pin(async { Ok(String::new()) })),
                clock_at(5_000),
            )
            .unwrap(),
        );
        let tasks =
            Arc::new(TaskStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap());
        let (mut doubles, _) = refusing_complete("unused");
        let effects = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&effects);
        doubles.complete = Arc::new(move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            Box::pin(futures::stream::iter(std::iter::empty())) as crate::CompletionStream
        });
        let cancel = CancellationToken::new();
        let runner = tokio::spawn(run(
            Arc::clone(&store),
            tasks,
            memory,
            doubles,
            cancel.clone(),
        ));
        let settled = wait_for_terminal(&store, "job-1").await;
        assert!(settled.contains("succeeded"), "{settled}");
        cancel.cancel();
        runner.await.unwrap();
        assert_eq!(effects.load(Ordering::SeqCst), 1);
        let reopened = JobStore::open(&dir, clock_at(6_000), ExecutionSlots::new()).unwrap();
        assert_eq!(reopened.status("job-1").unwrap()["status"], "succeeded");
        let _ = fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn replacement_after_rename_sync_failure_fences_old_completion() {
        let _hook_guard = JOB_SAVE_HOOK_TEST.lock().unwrap();
        let (dir, store) = open_dir("replace-dir-sync");
        store.start("旧航班").unwrap();
        let (_job, token) = store.queued_for_start().unwrap().unwrap();
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                set_before_job_dir_sync(None);
            }
        }
        let _reset = Reset;
        let target = dir.join("jobs.json");
        let fail = Arc::new(AtomicBool::new(true));
        set_before_job_dir_sync(Some(Arc::new(move |path| {
            if path == target && fail.swap(false, Ordering::SeqCst) {
                return Err(std::io::Error::other("injected directory sync failure"));
            }
            Ok(())
        })));
        let replacement = store.replace("job-1", "新航班").unwrap();
        assert_eq!(replacement["durability"], "uncertain", "{replacement}");
        assert_eq!(replacement["id"], "job-2");
        assert!(token.is_cancelled());
        assert_eq!(store.status("job-1").unwrap()["status"], "cancelled");
        assert_eq!(store.status("job-2").unwrap()["status"], "queued");
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                Arc::new(|_, _, _, _| Box::pin(async { Ok(String::new()) })),
                clock_at(5_000),
            )
            .unwrap(),
        );
        let tasks =
            Arc::new(TaskStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap());
        store
            .finish("job-1", Ok(("旧结果".into(), None)), &memory, &tasks)
            .await;
        let (mut doubles, _) = refusing_complete("unused");
        let effects = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&effects);
        doubles.complete = Arc::new(move |_, _| {
            count.fetch_add(1, Ordering::SeqCst);
            Box::pin(futures::stream::iter(std::iter::empty())) as crate::CompletionStream
        });
        let cancel = CancellationToken::new();
        let runner = tokio::spawn(run(
            Arc::clone(&store),
            tasks,
            memory,
            doubles,
            cancel.clone(),
        ));
        let settled = wait_for_terminal(&store, "job-2").await;
        assert!(settled.contains("succeeded"), "{settled}");
        cancel.cancel();
        runner.await.unwrap();
        assert_eq!(effects.load(Ordering::SeqCst), 1);
        let reopened = JobStore::open(&dir, clock_at(6_000), ExecutionSlots::new()).unwrap();
        assert_eq!(reopened.status("job-1").unwrap()["status"], "cancelled");
        assert_eq!(reopened.status("job-2").unwrap()["status"], "succeeded");
        let _ = fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn uncertain_cancel_does_not_release_the_goal_in_the_same_completion() {
        let _hook_guard = JOB_SAVE_HOOK_TEST.lock().unwrap();
        let (dir, store) = open_dir("cancel-unsynced-repeat");
        let goal = "查航班";
        let mut previous_completion = HashMap::new();
        store
            .call(
                &mut previous_completion,
                None,
                json!({"action":"start", "goal":goal}),
            )
            .await
            .unwrap();
        let mut started = HashMap::new();
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                set_before_job_dir_sync(None);
            }
        }
        let _reset = Reset;
        let target = dir.join("jobs.json");
        let fail = Arc::new(AtomicBool::new(true));
        set_before_job_dir_sync(Some(Arc::new(move |path| {
            if path == target && fail.swap(false, Ordering::SeqCst) {
                return Err(std::io::Error::other("injected directory sync failure"));
            }
            Ok(())
        })));
        let error = store
            .call(&mut started, None, json!({"action":"cancel", "id":"job-1"}))
            .await
            .unwrap_err();
        assert!(error.contains("uncertain"), "{error}");
        assert_eq!(store.status("job-1").unwrap()["status"], "cancelled");
        let repeated_cancel = store
            .call(&mut started, None, json!({"action":"cancel", "id":"job-1"}))
            .await
            .unwrap();
        assert_eq!(repeated_cancel["status"], "cancelled", "{repeated_cancel}");
        assert_eq!(
            repeated_cancel["durability"], "uncertain",
            "{repeated_cancel}"
        );
        let repeated = store
            .call(&mut started, None, json!({"action":"start", "goal":goal}))
            .await
            .unwrap();
        assert_eq!(repeated["id"], "job-1", "{repeated}");
        assert_eq!(repeated["status"], "cancelled", "{repeated}");
        assert_eq!(repeated["durability"], "uncertain", "{repeated}");
        let later_completion = store
            .call(
                &mut HashMap::new(),
                None,
                json!({"action":"start", "goal":goal}),
            )
            .await
            .unwrap();
        assert_eq!(later_completion["id"], "job-1", "{later_completion}");
        assert_eq!(
            later_completion["durability"], "uncertain",
            "{later_completion}"
        );
        assert_eq!(store.state.lock().unwrap().doc.jobs.len(), 1);

        drop(previous_completion);
        drop(store);
        let reopened = JobStore::open(&dir, clock_at(6_000), ExecutionSlots::new()).unwrap();
        let accepted_after_reopen = reopened.start(goal).unwrap();
        assert_eq!(
            accepted_after_reopen["id"], "job-2",
            "{accepted_after_reopen}"
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn uncertain_replace_keeps_the_previous_goal_in_the_new_completion() {
        let _hook_guard = JOB_SAVE_HOOK_TEST.lock().unwrap();
        let (dir, store) = open_dir("replace-unsynced-cross-completion");
        let old_goal = "查航班";
        let new_goal = "查周五航班";
        let mut previous_completion = HashMap::new();
        store
            .call(
                &mut previous_completion,
                None,
                json!({"action":"start", "goal":old_goal}),
            )
            .await
            .unwrap();
        let mut started = HashMap::new();
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                set_before_job_dir_sync(None);
            }
        }
        let _reset = Reset;
        let target = dir.join("jobs.json");
        let fail = Arc::new(AtomicBool::new(true));
        set_before_job_dir_sync(Some(Arc::new(move |path| {
            if path == target && fail.swap(false, Ordering::SeqCst) {
                return Err(std::io::Error::other("injected directory sync failure"));
            }
            Ok(())
        })));
        let replacement = store
            .call(
                &mut started,
                None,
                json!({"action":"replace", "id":"job-1", "goal":new_goal}),
            )
            .await
            .unwrap();
        assert_eq!(replacement["id"], "job-2", "{replacement}");
        assert_eq!(replacement["durability"], "uncertain", "{replacement}");
        let repeated_replace = store
            .call(
                &mut started,
                None,
                json!({"action":"replace", "id":"job-1", "goal":new_goal}),
            )
            .await
            .unwrap();
        assert_eq!(repeated_replace["id"], "job-2", "{repeated_replace}");
        assert_eq!(
            repeated_replace["durability"], "uncertain",
            "{repeated_replace}"
        );

        let repeated_old = store
            .call(
                &mut started,
                None,
                json!({"action":"start", "goal":old_goal}),
            )
            .await
            .unwrap();
        assert_eq!(repeated_old["id"], "job-1", "{repeated_old}");
        assert_eq!(repeated_old["status"], "cancelled", "{repeated_old}");
        assert_eq!(repeated_old["replaced_by"], "job-2", "{repeated_old}");
        assert_eq!(repeated_old["durability"], "uncertain", "{repeated_old}");
        let later_completion = store
            .call(
                &mut HashMap::new(),
                None,
                json!({"action":"start", "goal":old_goal}),
            )
            .await
            .unwrap();
        assert_eq!(later_completion["id"], "job-1", "{later_completion}");
        assert_eq!(
            later_completion["durability"], "uncertain",
            "{later_completion}"
        );
        assert_eq!(store.state.lock().unwrap().doc.jobs.len(), 2);

        let repeated_successor = store
            .call(
                &mut started,
                None,
                json!({"action":"start", "goal":new_goal}),
            )
            .await
            .unwrap();
        assert_eq!(repeated_successor["id"], "job-2", "{repeated_successor}");
        assert_eq!(
            repeated_successor["status"], "queued",
            "{repeated_successor}"
        );
        let _ = fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn successful_replace_releases_the_old_goal_for_an_explicit_new_start() {
        let (dir, store) = open_dir("replace-repeat-success-cross-completion");
        let old_goal = "查航班";
        let mut previous_completion = HashMap::new();
        store
            .call(
                &mut previous_completion,
                None,
                json!({"action":"start", "goal":old_goal}),
            )
            .await
            .unwrap();
        let mut started = HashMap::new();
        let replacement = store
            .call(
                &mut started,
                None,
                json!({"action":"replace", "id":"job-1", "goal":"查周五航班"}),
            )
            .await
            .unwrap();
        assert_eq!(replacement["id"], "job-2", "{replacement}");
        assert!(replacement["durability"].is_null(), "{replacement}");
        let accepted = store
            .call(
                &mut started,
                None,
                json!({"action":"start", "goal":old_goal}),
            )
            .await
            .unwrap();
        assert_eq!(accepted["id"], "job-3", "{accepted}");
        let _ = fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn uncertain_forget_does_not_release_the_goal_in_the_same_completion() {
        let _hook_guard = JOB_SAVE_HOOK_TEST.lock().unwrap();
        let (dir, store) = open_dir("forget-unsynced-repeat");
        let goal = "查航班";
        let mut previous_completion = HashMap::new();
        store
            .call(
                &mut previous_completion,
                None,
                json!({"action":"start", "goal":goal}),
            )
            .await
            .unwrap();
        let mut started = HashMap::new();
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                set_before_job_dir_sync(None);
            }
        }
        let _reset = Reset;
        let target = dir.join("jobs.json");
        let fail = Arc::new(AtomicBool::new(true));
        set_before_job_dir_sync(Some(Arc::new(move |path| {
            if path == target && fail.swap(false, Ordering::SeqCst) {
                return Err(std::io::Error::other("injected directory sync failure"));
            }
            Ok(())
        })));
        let previous = store.begin_forget_release_hold().unwrap();
        let error = store.invalidate_for_forget(Vec::new()).unwrap_err();
        assert!(error.contains("uncertain"), "{error}");
        store.rollback_forget_release_hold(previous);
        let forgotten = store.status("job-1").unwrap();
        assert_eq!(forgotten["forgotten"], true, "{forgotten}");
        let blocked = store
            .call(&mut started, None, json!({"action":"start", "goal":goal}))
            .await
            .unwrap_err();
        assert!(blocked.contains("did not complete"), "{blocked}");
        assert_eq!(store.state.lock().unwrap().doc.jobs.len(), 1);
        let _ = fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn successful_cancel_releases_the_goal_in_the_same_completion() {
        let (dir, store) = open_dir("cancel-repeat-success");
        let goal = "查航班";
        let mut previous_completion = HashMap::new();
        store
            .call(
                &mut previous_completion,
                None,
                json!({"action":"start", "goal":goal}),
            )
            .await
            .unwrap();
        let mut started = HashMap::new();
        let cancelled = store
            .call(&mut started, None, json!({"action":"cancel", "id":"job-1"}))
            .await
            .unwrap();
        assert_eq!(cancelled["status"], "cancelled");
        let repeated = store
            .call(&mut started, None, json!({"action":"start", "goal":goal}))
            .await
            .unwrap();
        assert_eq!(repeated["id"], "job-2", "{repeated}");
        let _ = fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn terminal_dir_sync_failure_blocks_result_until_reopen() {
        let _hook_guard = JOB_SAVE_HOOK_TEST.lock().unwrap();
        let (dir, store) = open_dir("terminal-unsynced");
        store.start("查航班并记录座位偏好").unwrap();
        store.queued_for_start().unwrap().unwrap();
        let memory = MemoryStore::open(
            &dir,
            Arc::new(|_, _, _, _| Box::pin(async { Ok(String::new()) })),
            clock_at(5_000),
        )
        .unwrap();
        let tasks = TaskStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap();
        let turns = crate::TurnSlot::new();
        turns.begin(
            1,
            String::new(),
            String::new(),
            Default::default(),
            memory.epoch(),
        );
        turns.stage_text(1, crate::TextTarget::Profile, "靠窗座位".into());
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                set_before_job_dir_sync(None);
            }
        }
        let _reset = Reset;
        let target = dir.join("jobs.json");
        set_before_job_dir_sync(Some(Arc::new(move |path| {
            if path == target {
                let file: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
                if file["jobs"][0]["status"] == "succeeded" {
                    return Err(std::io::Error::other(
                        "injected terminal directory sync failure",
                    ));
                }
            }
            Ok(())
        })));
        store
            .finish(
                "job-1",
                Ok(("查到了航班".into(), turns.take(1))),
                &memory,
                &tasks,
            )
            .await;
        let error = store.status("job-1").unwrap_err();
        assert!(
            error.contains("job-1") && error.contains("档案") && error.contains("uncertain"),
            "{error}"
        );
        assert!(store.claim_delivery().is_none());
        assert!(store.start("再查航班").is_err());
        set_before_job_dir_sync(None);
        let reopened = JobStore::open(&dir, clock_at(6_000), ExecutionSlots::new()).unwrap();
        assert_eq!(reopened.status("job-1").unwrap()["status"], "succeeded");
        assert_eq!(reopened.claim_delivery().unwrap().remaining, "查到了航班");
        let _ = fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn unverified_rename_stops_all_job_writes_and_old_worker() {
        let _hook_guard = JOB_SAVE_HOOK_TEST.lock().unwrap();
        let (dir, store) = open_dir("unverified-dir-sync");
        store.start("旧航班").unwrap();
        let (_job, token) = store.queued_for_start().unwrap().unwrap();
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                set_before_job_dir_sync(None);
            }
        }
        let _reset = Reset;
        let target = dir.join("jobs.json");
        set_before_job_dir_sync(Some(Arc::new(move |path| {
            if path == target {
                fs::write(path, b"{unverifiable").unwrap();
                return Err(std::io::Error::other("injected failure after rename"));
            }
            Ok(())
        })));
        let error = store.replace("job-1", "新航班").unwrap_err();
        assert!(error.contains("uncertain"), "{error}");
        assert!(!error.contains("unchanged"), "{error}");
        assert!(token.is_cancelled());
        let memory = MemoryStore::open(
            &dir,
            Arc::new(|_, _, _, _| Box::pin(async { Ok(String::new()) })),
            clock_at(5_000),
        )
        .unwrap();
        let tasks = TaskStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap();
        store
            .finish("job-1", Ok(("旧结果".into(), None)), &memory, &tasks)
            .await;
        assert_eq!(fs::read(dir.join("jobs.json")).unwrap(), b"{unverifiable");
        assert!(
            store
                .start("第三个航班")
                .unwrap_err()
                .contains("storage error")
        );
        assert!(!store.is_executing());
        let _ = fs::remove_dir_all(dir);
    }

    /// A finished external query staged a 档案 change. The marker save succeeds,
    /// then the terminal write fails before rename. Recovery ties the visible
    /// 档案 to this job without claiming the final answer was saved.
    #[tokio::test]
    async fn restart_after_local_commit_and_failed_terminal_save_names_the_local_change() {
        let _hook_guard = JOB_SAVE_HOOK_TEST.lock().unwrap();
        let (dir, store) = open_dir("local-commit-terminal-failure");
        store.start("查航班并记录座位偏好").unwrap();
        let (_job, _) = store.queued_for_start().unwrap().unwrap();
        let memory = MemoryStore::open(
            &dir,
            Arc::new(|_, _, _, _| Box::pin(async { Ok(String::new()) })),
            clock_at(5_000),
        )
        .unwrap();
        let tasks = TaskStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap();
        let turns = crate::TurnSlot::new();
        turns.begin(
            1,
            String::new(),
            String::new(),
            Default::default(),
            memory.epoch(),
        );
        turns.stage_text(1, crate::TextTarget::Profile, "靠窗座位".into());
        let pending = turns.take(1).expect("staged change");
        struct Reset;
        impl Drop for Reset {
            fn drop(&mut self) {
                set_after_job_save(None);
            }
        }
        let _reset = Reset;
        let target = dir.join("jobs.json");
        set_after_job_save(Some(Arc::new(move |path| {
            if path == target {
                let file: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
                if file["jobs"][0]["local_commit"].is_array() {
                    fs::create_dir(path.with_extension("json.tmp")).unwrap();
                }
            }
        })));
        store
            .finish(
                "job-1",
                Ok(("查到了航班".into(), Some(pending))),
                &memory,
                &tasks,
            )
            .await;
        assert_eq!(fs::read_to_string(dir.join("档案")).unwrap(), "靠窗座位");
        for action in [
            json!({"action":"get", "id":"job-1"}),
            json!({"action":"list"}),
        ] {
            let error = store
                .call(&mut HashMap::new(), None, action)
                .await
                .unwrap_err();
            assert!(error.contains("job-1"), "{error}");
            assert!(error.contains("档案"), "{error}");
            assert!(error.contains("当前") && error.contains("可能"), "{error}");
        }
        fs::remove_dir(dir.join("jobs.json.tmp")).unwrap();
        set_after_job_save(None);
        let reopened = JobStore::open(&dir, clock_at(6_000), ExecutionSlots::new()).unwrap();
        let job = reopened.status("job-1").unwrap();
        assert_eq!(job["status"], "interrupted");
        assert!(job["error"].as_str().unwrap().contains("档案"), "{job}");
        assert!(job["error"].as_str().unwrap().contains("当前"), "{job}");
        let _ = fs::remove_dir_all(dir);
    }

    #[tokio::test]
    async fn failed_local_commit_marker_never_applies_the_profile() {
        let (dir, store) = open_dir("local-marker-failure");
        store.start("查航班并记录偏好").unwrap();
        store.queued_for_start().unwrap().unwrap();
        let memory = MemoryStore::open(
            &dir,
            Arc::new(|_, _, _, _| Box::pin(async { Ok(String::new()) })),
            clock_at(5_000),
        )
        .unwrap();
        let tasks = TaskStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap();
        let turns = crate::TurnSlot::new();
        turns.begin(
            1,
            String::new(),
            String::new(),
            Default::default(),
            memory.epoch(),
        );
        turns.stage_text(1, crate::TextTarget::Profile, "靠窗座位".into());
        fs::create_dir(dir.join("jobs.json.tmp")).unwrap();
        store
            .finish(
                "job-1",
                Ok(("找到航班".into(), turns.take(1))),
                &memory,
                &tasks,
            )
            .await;
        assert!(
            !dir.join("档案").exists(),
            "an unsaved marker forbids the local commit"
        );
        fs::remove_dir(dir.join("jobs.json.tmp")).unwrap();
        let reopened = JobStore::open(&dir, clock_at(6_000), ExecutionSlots::new()).unwrap();
        let job = reopened.status("job-1").unwrap();
        assert_eq!(job["status"], "interrupted");
        assert!(!job["error"].as_str().unwrap().contains("本机"));
        let _ = fs::remove_dir_all(dir);
    }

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
        store.list_for_test().to_string()
    }

    /// Record a finished failure the way an execution would, without running one.
    fn fail(store: &JobStore, id: &str, reason: &str) {
        let mut state = store.state.lock().expect("jobs");
        let mut doc = state.doc.clone();
        let job = doc.jobs.iter_mut().find(|job| job.id == id).unwrap();
        job.status = Status::Failed;
        job.finished_at = Some((store.clock)());
        job.error = Some(reason.to_string());
        store.persist(&mut state, &doc).unwrap();
        state.doc = doc;
    }

    #[tokio::test]
    async fn a_repeated_start_does_not_report_a_result_another_turn_claimed() {
        let (dir, store) = open_dir("repeat-other-claim");
        let goal = "查明天上海到北京的航班";
        let mut started = HashMap::new();
        store
            .call(&mut started, None, json!({"action":"start","goal":goal}))
            .await
            .unwrap();
        {
            let mut state = store.state.lock().expect("jobs");
            let mut doc = state.doc.clone();
            doc.jobs[0].status = Status::Succeeded;
            doc.jobs[0].result = Some("查到了 CA1234。".into());
            doc.deliveries.push(Delivery {
                job: "job-1".into(),
                remaining: "查到了 CA1234。".into(),
            });
            store.save(&doc).unwrap();
            state.doc = doc;
        }
        let other = Arc::new(TurnSlot::new());
        other.begin_delivery(1, 0);
        let other_turn = TurnClaim {
            generation: 1,
            turns: other,
        };
        let claimed = store.read("job-1", Some(&other_turn)).await.unwrap();
        assert_eq!(claimed["status"], "succeeded");
        let same_turn = store
            .call(
                &mut started,
                Some(&other_turn),
                json!({"action":"start","goal":goal}),
            )
            .await
            .unwrap();
        assert_eq!(same_turn["result"], "查到了 CA1234。");
        let current = Arc::new(TurnSlot::new());
        current.begin_delivery(2, 0);
        let current_turn = TurnClaim {
            generation: 2,
            turns: current,
        };
        let reused = store
            .call(
                &mut started,
                Some(&current_turn),
                json!({"action":"start","goal":goal}),
            )
            .await
            .unwrap();
        assert_eq!(reused["id"], "job-1");
        assert_eq!(reused["status"], "succeeded");
        assert!(
            reused["result"].is_null(),
            "another turn owns the result: {reused}"
        );
        assert_eq!(store.status("job-1").unwrap()["result"], "查到了 CA1234。");
        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn a_failed_dispatch_is_reused_until_explicit_forget_releases_its_goal() {
        let (dir, store) = open_dir("failed-repeat-forget");
        let goal = "查明天上海到北京的航班";
        let mut started = HashMap::new();
        let first = store
            .call(&mut started, None, json!({"action":"start","goal":goal}))
            .await
            .unwrap();
        assert_eq!(first["id"], "job-1");
        fail(&store, "job-1", "航班查询失败");
        let repeated = store
            .call(&mut started, None, json!({"action":"start","goal":goal}))
            .await
            .unwrap();
        assert_eq!(repeated["id"], "job-1");
        assert_eq!(repeated["status"], "failed");
        assert_eq!(repeated["error"], "航班查询失败");
        assert_eq!(store.state.lock().unwrap().doc.jobs.len(), 1);

        store.begin_forget_release_hold().unwrap();
        store.invalidate_for_forget(Vec::new()).unwrap();
        store.commit_forget_release_hold().unwrap();
        let accepted = store
            .call(&mut started, None, json!({"action":"start","goal":goal}))
            .await
            .unwrap();
        assert_eq!(accepted["id"], "job-2");
        assert_eq!(accepted["status"], "queued");
        let jobs = store.state.lock().unwrap();
        assert!(jobs.doc.jobs[0].invalid_at.is_some());
        assert_eq!(jobs.doc.jobs[1].goal, goal);
        drop(jobs);
        let _ = fs::remove_dir_all(&dir);
    }

    /// A finished job's failure reason is part of its text. After an explicit
    /// 遗忘 it must not be readable, while a job accepted afterwards keeps the
    /// reason of a later failure.
    #[test]
    fn forget_clears_a_finished_jobs_error_and_a_later_job_keeps_its_own() {
        let (dir, store) = open_dir("forget-error");
        store.start("查明天上海到北京的航班").unwrap();
        fail(&store, "job-1", "查询失败：航班接口超时");
        store.begin_forget_release_hold().unwrap();
        store.invalidate_for_forget(Vec::new()).unwrap();
        store.commit_forget_release_hold().unwrap();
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

    /// The deletion intent is durable and the memory save landed, but profile
    /// recovery failed. Restarted dispatch must remain paused until that forget recovers.
    #[tokio::test]
    async fn job_dispatch_after_failed_profile_replacement_stays_paused_and_hides_old_profile() {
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
        assert_eq!(
            on_disk, OLD_FACT,
            "the failed replacement leaves the old 档案"
        );
        assert!(
            dir.join("档案.tmp").is_dir(),
            "the replacement file is the failed write"
        );

        let slots = ExecutionSlots::new();
        let jobs = Arc::new(JobStore::open(&dir, clock_at(11_000), Arc::clone(&slots)).unwrap());
        memory.attach_jobs(Arc::clone(&jobs));
        let blocked = jobs.start("查明天上海到北京的航班").unwrap_err();
        assert!(blocked.contains("forget did not complete"), "{blocked}");
        let blocked_other = jobs.start("查询其他城市天气").unwrap_err();
        assert!(
            blocked_other.contains("forget did not complete"),
            "{blocked_other}"
        );
        assert!(jobs.list_for_test().as_array().unwrap().is_empty());
        let prompt = memory.view("还记得护照号吗").await;
        assert!(
            prompt.error.is_some(),
            "the prompt keeps the recovery error"
        );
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
        let summarize = Arc::new(
            |_: Option<String>, _: Vec<crate::FinishedTurn>, _: String, _: String| {
                crate::ready(Ok(String::new()))
            },
        );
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
            if listed.contains(id)
                && !listed.contains("\"running\"")
                && !listed.contains("\"queued\"")
            {
                return listed;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        jobs.list_for_test().to_string()
    }
}
