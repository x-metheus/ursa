//! Server-owned 独立任务 (jobs): accepted work that outlives the 语音轮 that asked for it.
//!
//! The 对话 agent dispatches a job through the `jobs` tool before it says the work
//! has started. Execution belongs to this module, not to a connection: the job
//! goal runs through the same model and tool registry as a background
//! completion, a bounded number of executions run at a time, and the real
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

/// Job lifecycle. `queued` is real waiting, `running` a started execution;
/// neither is spoken as the other. `cancelled` is terminal: the local work will
/// not run to a result, but an external effect that already happened stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Queued,
    Running,
    Succeeded,
    Failed,
    Interrupted,
    Cancelled,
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

struct State {
    doc: Document,
    /// Executions in flight keyed by job id, so a cancel can stop local work and
    /// the slot frees at that moment instead of when the task unwinds.
    running: HashMap<String, CancellationToken>,
    /// Jobs whose 应答 a 连接 is speaking right now. Not persisted: a stopped
    /// server leaves the answer owed, and a new delivery says it.
    speaking: HashSet<String>,
    /// Answers whose heard sentence is in 记忆 while the full text is still on
    /// disk. This process does not say them; the kept confirmation narrows the
    /// text once the file can be written.
    withheld: HashSet<String>,
    error: Option<String>,
}

pub(crate) struct JobStore {
    path: PathBuf,
    state: Mutex<State>,
    changed: Notify,
    /// Bumped when a finished answer starts waiting, so an idle 连接 speaks it.
    deliverable: watch::Sender<u64>,
    /// Bumped when a job reaches a terminal state, so a `get` waiting for a fast
    /// result reads the real status instead of sleeping out its bound.
    settled: watch::Sender<u64>,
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
        }
        let mut owed = HashSet::new();
        for delivery in &doc.deliveries {
            // Only a finished answer can still be owed, and only once.
            if delivery.remaining.trim().is_empty()
                || !owed.insert(delivery.job.clone())
                || !doc
                    .jobs
                    .iter()
                    .any(|job| job.id == delivery.job && job.status == Status::Succeeded)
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
                withheld: HashSet::new(),
                error: None,
            }),
            changed: Notify::new(),
            deliverable: watch::channel(0).0,
            settled: watch::channel(0).0,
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
        fs::File::open(self.path.parent().expect("job directory"))?.sync_all()?;
        // A test may break the next write only after this one has committed, so
        // one confirmation can save the first job's progress and then fail to
        // save the next job and to put the first prefix back. Production never
        // installs the hook.
        if let Some(hook) = AFTER_JOB_SAVE.lock().expect("job save hook").clone() {
            hook(&self.path);
        }
        Ok(())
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
        self.settled.send_modify(|version| *version += 1);
        serde_json::to_value(&cancelled).map_err(|error| error.to_string())
    }

    /// Accept the new goal first, then invalidate the old execution. A refused or
    /// unsaved replacement leaves the old job exactly as it was, and the two
    /// identities point at each other so the agent can explain the change.
    /// Repeating the same change answers with the accepted successor; a different
    /// goal is refused by name, so it stays new work instead of being recorded as
    /// an accepted successor that runs another goal.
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
            Status::Queued | Status::Running => {}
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
        old_job.status = Status::Cancelled;
        old_job.finished_at = Some((self.clock)());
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
        self.settled.send_modify(|version| *version += 1);
        serde_json::to_value(&accepted).map_err(|error| error.to_string())
    }

    /// The `jobs` tool. A goal this completion already started, cancelled or
    /// replaced is answered with that job while the recorded job is still queued or
    /// running, so one turn does not run the same external work twice. A job that
    /// already ended is not restored by repeating its goal, so the goal is accepted
    /// as new work.
    async fn call(
        &self,
        started: &mut HashMap<String, String>,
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
            "get" => self.read(field("id")?, turn).await,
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

    /// The result this 应答 is about to report is claimed as the same single
    /// delivery event an idle 连接 uses. A turn that already ended, or an answer
    /// another 应答 owns, says nothing, so the claim is not kept.
    fn claim_result(&self, job: &Value, id: &str, turn: &TurnClaim) {
        if job["status"] != "succeeded"
            || job["result"]
                .as_str()
                .is_none_or(|result| result.trim().is_empty())
        {
            return;
        }
        if self.claim_delivery_of(id) && !turn.turns.claim_delivery(turn.generation, id) {
            self.unclaim_delivery(id);
        }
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
    /// changes only if the job is still the running one. A cancel or replacement
    /// that reached the store first wins here under the same lock, so the late
    /// result and its staged changes are dropped instead of coming back.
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
        self.settled.send_modify(|version| *version += 1);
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
            .find(|delivery| {
                !state.speaking.contains(&delivery.job) && !state.withheld.contains(&delivery.job)
            })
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
        let saved = self.save(&doc);
        match saved {
            Ok(()) => {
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

    /// The job file can take another progress write. A stopped store cannot,
    /// so a confirmation kept for retry waits until this is true.
    pub(crate) fn delivery_writable(&self) -> bool {
        self.state.lock().expect("jobs").error.is_none()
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
        if !self.delivery_withheld_job(job) {
            return false;
        }
        let Some(reply) = memory.job_reply(job).await else {
            return false;
        };
        if !crate::processors::delivery_sentences(&reply).iter().any(|sentence| sentence == heard)
        {
            return false;
        }
        let mut state = self.state.lock().expect("jobs");
        let remaining = state
            .doc
            .deliveries
            .iter()
            .find(|delivery| delivery.job == job)
            .map(|delivery| delivery.remaining.clone());
        let result = state
            .doc
            .jobs
            .iter()
            .find(|stored| stored.id == job)
            .and_then(|stored| stored.result.clone());
        let (Some(remaining), Some(result)) = (remaining, result) else {
            return false;
        };
        let Some(tail) = unseen_tail(&result, heard) else {
            return false;
        };
        if remaining != tail {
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
        let mut state = self.state.lock().expect("jobs");
        if state.error.is_some() && !state.withheld.contains(job) {
            return false;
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
        // The owed text already is what this caller is keeping: this withheld
        // answer has caught up with the sentence 记忆 holds. Drop it from the
        // withheld set. The stop lifts only when that was the last one.
        let agrees =
            remaining.is_some_and(|remaining| remaining == state.doc.deliveries[index].remaining);
        if agrees {
            if release {
                state.speaking.remove(job);
            }
            release_withheld(&mut state, job);
            return true;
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
            Ok(()) => {
                state.doc = doc;
                if release {
                    state.speaking.remove(job);
                }
                // Changing the owed text, or retiring the answer, is not the
                // agreement that lifts the stop. A withheld answer stays
                // withheld until a later write finds the disk text already
                // matching what 记忆 kept. The stop therefore survives this
                // success while any withheld answer remains.
                true
            }
            Err(error) => {
                tracing::error!(%error, job, "job answer progress persistence failed");
                state.error = Some(error.to_string());
                false
            }
        }
    }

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
}

fn release_withheld(state: &mut State, job: &str) {
    if !state.withheld.remove(job) {
        return;
    }
    // The stop records that some withheld answer still disagrees with 记忆.
    // It lifts only once every withheld answer has been released, which the
    // caller does only when that answer's owed text already matches.
    if state.withheld.is_empty() {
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
        result = execution => store.finish(&job.id, result, &memory, &tasks),
    }
}

static AFTER_JOB_SAVE: Mutex<Option<Arc<dyn Fn(&Path) + Send + Sync>>> = Mutex::new(None);

/// Run after every successful job-file save. Tests use this to make a later
/// write fail only once an earlier progress write in the same confirmation has
/// committed. The hook stays installed until cleared, and production never
/// sets one. The path is the committed jobs file, so a test can block its temp
/// sibling without the store naming that seam.
pub(crate) fn set_after_job_save(hook: Option<Arc<dyn Fn(&Path) + Send + Sync>>) {
    *AFTER_JOB_SAVE.lock().expect("job save hook") = hook;
}
