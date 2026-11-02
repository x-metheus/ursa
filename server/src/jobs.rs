//! Server-owned 独立任务 (jobs): accepted work that outlives the 语音轮 that asked for it.
//!
//! The 对话 agent dispatches a job through the `jobs` tool before it says the work
//! has started. Execution belongs to this module, not to a connection: the job
//! goal runs through the same model and tool registry as a background
//! completion, a bounded number of executions run at a time, and the real
//! status and result stay on disk for a later 应答 to report. The goal is never
//! written to 记忆 as 听写, and a job run's `jobs` call is skipped before it reaches
//! this store, so an execution cannot dispatch or read another job.
use crate::{
    BackgroundRun, CompletionEvent, PromptView, SessionDoubles, TurnSlot, memory::MemoryStore,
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
use tokio::{sync::Notify, task::JoinSet};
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
/// neither is spoken as the other.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Queued,
    Running,
    Succeeded,
    Failed,
    Interrupted,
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
}

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    next_id: u64,
    jobs: Vec<Job>,
}

struct State {
    doc: Document,
    running: HashSet<String>,
    error: Option<String>,
}

pub(crate) struct JobStore {
    path: PathBuf,
    state: Mutex<State>,
    changed: Notify,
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
        let store = Self {
            path,
            state: Mutex::new(State {
                doc,
                running: HashSet::new(),
                error: None,
            }),
            changed: Notify::new(),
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

    /// Accept one goal. Persistence is the acceptance point: the returned id
    /// names work that will keep running, and nothing external has happened yet.
    fn start(&self, goal: &str) -> Result<Value, String> {
        let goal = goal.trim();
        if goal.is_empty() {
            return Err("goal must not be empty".into());
        }
        let mut state = self.state.lock().expect("jobs");
        if let Some(error) = &state.error {
            return Err(format!("job storage error: {error}"));
        }
        let active = state
            .doc
            .jobs
            .iter()
            .filter(|job| matches!(job.status, Status::Queued | Status::Running))
            .count();
        if active >= JOB_CAPACITY {
            return Err(format!(
                "{JOB_CAPACITY} jobs are already waiting or running; this job was not accepted"
            ));
        }
        let next_id = state
            .doc
            .next_id
            .checked_add(1)
            .ok_or("job identifiers exhausted")?;
        let id = format!("job-{next_id}");
        let mut doc = state.doc.clone();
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
        });
        self.save(&doc).map_err(|error| {
            format!("job persistence failed: {error}; the job was not accepted")
        })?;
        state.doc = doc;
        drop(state);
        self.changed.notify_one();
        Ok(json!({"id": id, "status": Status::Queued}))
    }

    /// The `jobs` tool. A second identical goal inside one completion reuses the
    /// accepted job, so one turn cannot start the same external work twice.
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
            _ => return Err("unknown job action".into()),
        };
        if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
            return Err(format!("unexpected argument {key} for {action}"));
        }
        match action {
            "start" => {
                let goal = field("goal")?;
                if let Some(id) = started.get(goal.trim()) {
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
        serde_json::to_value(job).map_err(|error| error.to_string())
    }

    /// Claim the next queued job for execution, if a slot is free.
    fn take_next(&self) -> Result<Option<Job>, String> {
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
        state.running.insert(next.id.clone());
        Ok(Some(Job {
            status: Status::Running,
            started_at: Some(started_at),
            ..next
        }))
    }

    fn finish(&self, id: &str, outcome: Result<String, String>) {
        let mut state = self.state.lock().expect("jobs");
        let finished_at = (self.clock)();
        let mut doc = state.doc.clone();
        let job = doc
            .jobs
            .iter_mut()
            .find(|job| job.id == id)
            .expect("running job");
        job.finished_at = Some(finished_at);
        match outcome {
            Ok(result) => {
                job.status = Status::Succeeded;
                job.result = Some(result);
            }
            Err(error) => {
                job.status = Status::Failed;
                job.error = Some(format!("{error}; {FAILED}"));
            }
        }
        match self.save(&doc) {
            Ok(()) => state.doc = doc,
            Err(error) => {
                tracing::error!(%error, id, "job result persistence failed");
                state.error = Some(error.to_string());
            }
        }
        state.running.remove(id);
        drop(state);
        self.changed.notify_one();
    }

    /// Give one completion's model a `jobs` handle. The handle remembers the
    /// goals this completion already dispatched.
    pub(crate) fn attach(self: &Arc<Self>, view: PromptView) -> PromptView {
        let store = Arc::clone(self);
        let started = Arc::new(Mutex::new(HashMap::new()));
        view.with_jobs(JobTools::new(move |args| {
            store.call(&mut started.lock().expect("jobs"), args)
        }))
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
                Ok(Some(job)) => {
                    jobs.spawn(execute(
                        store.clone(),
                        tasks.clone(),
                        memory.clone(),
                        doubles.clone(),
                        job,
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
        let pending = turns.take(0);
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
    };
    tokio::select! {
        biased;
        _ = cancel.cancelled() => {},
        result = execution => store.finish(&job.id, result),
    }
}
