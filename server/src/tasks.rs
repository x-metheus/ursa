//! Server-owned schedules and latest execution records. Voice mutations remain staged until played.
use crate::{
    BackgroundRun, PromptView, SessionDoubles,
    execution::{ExecutionSlot, ExecutionSlots},
    memory::MemoryStore,
    schedule::Schedule,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    fs,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use tokio::{sync::Notify, task::JoinSet};
use tokio_util::sync::CancellationToken;

pub(crate) type Clock = Arc<dyn Fn() -> u64 + Send + Sync>;
pub(crate) fn system_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock precedes Unix epoch")
        .as_millis()
        .try_into()
        .expect("system clock exceeds millisecond range")
}

/// Task-management tool scoped to one completion. Mutations are staged, reads are committed.
#[derive(Clone)]
pub struct TaskTools(Arc<dyn Fn(Value) -> Result<Value, String> + Send + Sync>);
impl Default for TaskTools {
    fn default() -> Self {
        Self(Arc::new(|_| {
            Err("scheduled tasks are unavailable in this context".into())
        }))
    }
}
impl std::fmt::Debug for TaskTools {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TaskTools")
    }
}
impl PartialEq for TaskTools {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
impl Eq for TaskTools {}
impl TaskTools {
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
struct Task {
    id: String,
    revision: u64,
    prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_id: Option<String>,
    schedule: String,
    next_run: Option<u64>,
    cancelled: bool,
    /// One trigger came due while the shared background resource was busy. It
    /// runs once that resource frees, with this task's prompt as saved then, so
    /// another due trigger of the same task adds no second execution.
    #[serde(default)]
    waiting: bool,
    latest: Option<Execution>,
    #[serde(default)]
    commit_error: Option<String>,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Execution {
    started_at: u64,
    finished_at: Option<u64>,
    status: String,
    result: Option<String>,
    error: Option<String>,
}
#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    next_id: u64,
    tasks: Vec<Task>,
}
struct State {
    doc: Document,
    reserved: u64,
    /// Executions in flight keyed by task id, each holding a share of the shared
    /// background resource until it ends.
    running: HashMap<String, ExecutionSlot>,
    /// Accepted starts wait for their visible document to become durable.
    pending_starts: Vec<(Task, ExecutionSlot)>,
    pending_finishes: Vec<FinishedTask>,
    error: Option<String>,
}
#[derive(Clone)]
struct FinishedTask {
    id: String,
    at: u64,
    result: Result<String, String>,
}
pub(crate) struct TaskStore {
    file: crate::durable::DurableFile,
    state: Mutex<State>,
    pub(crate) changed: Notify,
    clock: Clock,
    /// Shared with 独立任务; neither starts while the other holds it.
    slots: Arc<ExecutionSlots>,
}

/// What a `scheduled_tasks` read actually publishes, split by host ownership:
/// the sources that own the prompts, and the tasks whose shown latest result or
/// error came from a real execution.
pub(crate) struct TaskReadScope {
    pub(crate) definitions: Vec<String>,
    pub(crate) executed: Vec<String>,
}
#[derive(Default)]
pub(crate) struct StagedTasks {
    snapshot: Vec<Task>,
    operations: Vec<Operation>,
}
enum Operation {
    Create {
        id: String,
        schedule: String,
        prompt: String,
        source_id: Option<String>,
    },
    Update {
        id: String,
        revision: u64,
        schedule: Option<String>,
        prompt: Option<String>,
        source_id: Option<String>,
    },
    Cancel {
        id: String,
        revision: u64,
    },
}
impl StagedTasks {
    pub(crate) fn is_empty(&self) -> bool {
        self.operations.is_empty()
    }
}

impl TaskStore {
    pub(crate) fn open(
        dir: &Path,
        clock: Clock,
        slots: Arc<ExecutionSlots>,
    ) -> std::io::Result<Self> {
        let path = dir.join("tasks.json");
        let mut doc: Document = match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(std::io::Error::other)?,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Document::default(),
            Err(error) => return Err(error),
        };
        let now = clock();
        let mut ids = HashSet::new();
        for task in &mut doc.tasks {
            if task.id.is_empty() || !ids.insert(task.id.clone()) || task.prompt.trim().is_empty() {
                return Err(std::io::Error::other("invalid persisted task"));
            }
            let number = task
                .id
                .strip_prefix("task-")
                .and_then(|id| id.parse::<u64>().ok())
                .ok_or_else(|| std::io::Error::other("invalid persisted task identifier"))?;
            if number == 0 || number > doc.next_id || (task.cancelled && task.next_run.is_some()) {
                return Err(std::io::Error::other("inconsistent persisted task state"));
            }
            if let Some(latest) = &task.latest
                && !matches!(
                    latest.status.as_str(),
                    "running" | "succeeded" | "failed" | "interrupted" | "missed"
                )
            {
                return Err(std::io::Error::other("invalid persisted execution status"));
            }
            let schedule = Schedule::parse(&task.schedule).map_err(std::io::Error::other)?;
            if let Some(latest) = &mut task.latest
                && latest.status == "running"
            {
                latest.status = "interrupted".into();
                latest.finished_at = Some(now);
                latest.error = Some("server stopped before completion; external actions may have taken effect; this execution will not be retried".into());
            }
            if let Some(due) = task.next_run
                && due <= now
            {
                task.next_run = schedule.next(Some(due), now);
                // A trigger that was waiting for the shared background resource
                // is owed one run after the restart, so it is not a miss even
                // when no following trigger is left to save.
                if task.next_run.is_none() && !task.waiting {
                    task.latest = Some(Execution {
                        started_at: due,
                        finished_at: Some(now),
                        status: "missed".into(),
                        result: None,
                        error: Some("trigger missed while server was stopped".into()),
                    });
                }
            }
        }
        let store = Self {
            file: crate::durable::DurableFile::new(path.clone(), path.with_extension("json.tmp")),
            state: Mutex::new(State {
                reserved: doc.next_id,
                doc,
                running: HashMap::new(),
                pending_starts: Vec::new(),
                pending_finishes: Vec::new(),
                error: None,
            }),
            changed: Notify::new(),
            clock,
            slots,
        };
        {
            let state = store.state.lock().expect("tasks");
            store
                .file
                .replace(&serde_json::to_vec_pretty(&state.doc).map_err(std::io::Error::other)?)
                .map_err(crate::durable::WriteFailure::into_io)?;
        }
        Ok(store)
    }
    fn persist(&self, state: &mut State, doc: Document) -> std::io::Result<()> {
        let result = self.file.commit(&mut state.doc, doc);
        if let Err(error) = &result {
            state.error = Some(error.to_string());
        }
        result
    }
    fn recover(&self, state: &mut State) -> Result<(), String> {
        if state.error.is_some() {
            // The file owns verification and sync retries. A failure before
            // rename leaves the old document safe to modify again; a frozen
            // unverified replacement still rejects this retry.
            self.file
                .retry()
                .map_err(|error| format!("task storage error: {error}"))?;
            let expected =
                serde_json::to_vec_pretty(&state.doc).map_err(|error| error.to_string())?;
            if fs::read(self.file.path()).ok().as_deref() != Some(expected.as_slice()) {
                return Err("task storage error: current document could not be verified".into());
            }
            state.error = None;
        }
        while let Some(finished) = state.pending_finishes.last().cloned() {
            self.record_finish(state, &finished)
                .map_err(|error| error.to_string())?;
            state.pending_finishes.pop();
        }
        Ok(())
    }
    pub(crate) fn snapshot(&self) -> StagedTasks {
        StagedTasks {
            snapshot: self.state.lock().expect("tasks").doc.tasks.clone(),
            operations: Vec::new(),
        }
    }

    /// The host-owned content a `scheduled_tasks` read actually publishes.
    /// `definitions` own the prompts (the source that created or last edited
    /// them); `executed` names tasks whose shown latest result or error came from
    /// a real run, so the host origin graph can resolve that execution source.
    /// A missed, interrupted or still-running execution carries only scheduler
    /// status, not an execution body, so it adds no execution id. These ids come
    /// from the store, never from the model or the returned body.
    pub(crate) fn read_scope(&self, action: &str, id: Option<&str>) -> TaskReadScope {
        let state = self.state.lock().expect("tasks");
        let selected: Vec<&Task> = match action {
            "get" => id
                .and_then(|id| state.doc.tasks.iter().find(|task| task.id == id))
                .into_iter()
                .collect(),
            "list" => state.doc.tasks.iter().collect(),
            _ => Vec::new(),
        };
        let mut definitions = Vec::new();
        let mut executed = Vec::new();
        for task in selected {
            definitions.extend(task.source_id.clone());
            if task
                .latest
                .as_ref()
                .is_some_and(|latest| matches!(latest.status.as_str(), "succeeded" | "failed"))
            {
                executed.push(task.id.clone());
            }
        }
        definitions.sort_unstable();
        definitions.dedup();
        TaskReadScope {
            definitions,
            executed,
        }
    }
    #[cfg(test)]
    pub(crate) fn call(&self, staged: &mut StagedTasks, args: Value) -> Result<Value, String> {
        self.call_with_source(staged, args, None)
    }

    pub(crate) fn call_with_source(
        &self,
        staged: &mut StagedTasks,
        args: Value,
        source_id: Option<&str>,
    ) -> Result<Value, String> {
        let mut state = self.state.lock().expect("tasks");
        self.recover(&mut state)?;
        let field = |name: &str| {
            args[name]
                .as_str()
                .ok_or_else(|| format!("{name} must be a string"))
        };
        let object = args
            .as_object()
            .ok_or("scheduled task arguments must be an object")?;
        let action = field("action")?;
        let allowed: &[&str] = match action {
            "create" => &["action", "schedule", "prompt"],
            "list" => &["action"],
            "get" | "cancel" => &["action", "id"],
            "update" => &["action", "id", "schedule", "prompt"],
            _ => return Err("unknown scheduled task action".into()),
        };
        if let Some(key) = object.keys().find(|key| !allowed.contains(&key.as_str())) {
            return Err(format!("unexpected argument {key} for {action}"));
        }
        if action == "list" {
            return state
                .doc
                .tasks
                .iter()
                .map(public_task)
                .collect::<Result<Vec<_>, _>>()
                .map(Value::Array);
        }
        if action == "get" {
            let id = field("id")?;
            return public_task(
                state
                    .doc
                    .tasks
                    .iter()
                    .find(|t| t.id == id)
                    .ok_or("task not found")?,
            );
        }
        let now = (self.clock)();
        let operation = match action {
            "create" => {
                let schedule = field("schedule")?.to_string();
                let prompt = field("prompt")?.to_string();
                validate(&schedule, &prompt, now)?;
                state.reserved = state
                    .reserved
                    .checked_add(1)
                    .ok_or("task identifiers exhausted")?;
                Operation::Create {
                    id: format!("task-{}", state.reserved),
                    schedule,
                    prompt,
                    source_id: source_id.map(str::to_owned),
                }
            }
            "update" | "cancel" => {
                let id = field("id")?.to_string();
                let task = staged
                    .snapshot
                    .iter()
                    .find(|t| t.id == id)
                    .ok_or("task not found in this completion's snapshot")?;
                if action == "cancel" {
                    Operation::Cancel {
                        id,
                        revision: task.revision,
                    }
                } else {
                    let schedule = args
                        .get("schedule")
                        .map(|_| field("schedule").map(str::to_string))
                        .transpose()?;
                    let prompt = args
                        .get("prompt")
                        .map(|_| field("prompt").map(str::to_string))
                        .transpose()?;
                    if schedule.is_none() && prompt.is_none() {
                        return Err("update requires schedule or prompt".into());
                    }
                    validate(
                        schedule.as_deref().unwrap_or(&task.schedule),
                        prompt.as_deref().unwrap_or(&task.prompt),
                        now,
                    )?;
                    Operation::Update {
                        id,
                        revision: task.revision,
                        schedule,
                        prompt,
                        source_id: source_id.map(str::to_owned),
                    }
                }
            }
            _ => return Err("unknown scheduled task action".into()),
        };
        let id = match &operation {
            Operation::Create { id, .. }
            | Operation::Update { id, .. }
            | Operation::Cancel { id, .. } => id.clone(),
        };
        // Validate against this completion's own earlier staged changes as well.
        let mut preview = Document {
            tasks: staged.snapshot.clone(),
            next_id: state.reserved,
        };
        apply(&mut preview, &operation, now)?;
        staged.snapshot = preview.tasks;
        staged.operations.push(operation);
        Ok(
            json!({"id":id,"status":"staged","commit":"after playback, or successful background completion","next_run":null}),
        )
    }
    pub(crate) fn commit(&self, mut staged: StagedTasks) -> Result<(), String> {
        self.commit_pending(&mut staged)
    }

    /// A foreground final confirmation retains pre-rename failures for retry.
    /// Visible operations are consumed once; even an empty retry must sync them.
    pub(crate) fn commit_pending(&self, staged: &mut StagedTasks) -> Result<(), String> {
        let mut state = self.state.lock().expect("tasks");
        self.recover(&mut state)?;
        if staged.is_empty() {
            return Ok(());
        }
        let mut doc = state.doc.clone();
        let now = (self.clock)();
        for operation in &staged.operations {
            if let Err(error) = apply(&mut doc, operation, now) {
                let id = match operation {
                    Operation::Create { id, .. }
                    | Operation::Update { id, .. }
                    | Operation::Cancel { id, .. } => id,
                };
                let mut failed = state.doc.clone();
                if let Some(task) = failed.tasks.iter_mut().find(|task| &task.id == id) {
                    task.commit_error = Some(error.clone());
                    self.persist(&mut state, failed)
                        .map_err(|e| format!("task conflict record persistence failed: {e}"))?;
                }
                staged.operations.clear();
                return Err(error);
            }
        }
        doc.next_id = state.reserved;
        let saved = self.persist(&mut state, doc);
        if saved.is_ok() || self.file.has_pending() {
            staged.operations.clear();
        }
        saved.map_err(|e| format!("task commit failed: {e}; some other committed operations may already have taken effect"))?;
        self.changed.notify_one();
        Ok(())
    }
    /// Start the executions whose turn has come. A trigger that came due while
    /// the shared background resource was busy keeps one waiting execution, and a
    /// fresh trigger of the same task merges into it or into the execution that
    /// just started, so one task never runs twice for one pass. A running task
    /// skips its overlaps as before. Starting re-reads the saved task, so a
    /// cancelled one does not run and an edited one runs its current prompt.
    fn due(&self) -> Result<(Vec<Task>, Option<Duration>), String> {
        let now = (self.clock)();
        let mut state = self.state.lock().expect("tasks");
        self.recover(&mut state)?;
        let mut ready = Vec::new();
        for (pending, share) in std::mem::take(&mut state.pending_starts) {
            if let Some(task) = state
                .doc
                .tasks
                .iter()
                .find(|task| task.id == pending.id && !task.cancelled)
                .cloned()
            {
                state.running.insert(task.id.clone(), share);
                ready.push(task);
            }
        }
        if !ready.is_empty() {
            return Ok((ready, Some(Duration::ZERO)));
        }
        let mut doc = state.doc.clone();
        let mut starts = Vec::new();
        let mut changed = false;
        for task in &mut doc.tasks {
            if task.cancelled {
                // A cancelled task runs nothing; a stored waiting trigger is stale.
                if task.waiting {
                    task.waiting = false;
                    changed = true;
                }
                continue;
            }
            let mut resumed = false;
            if task.waiting
                && let Some(share) = self.slots.take()
            {
                // A trigger that waited for the resource starts here, with the
                // task as saved now.
                task.waiting = false;
                task.latest = Some(running(now));
                starts.push((task.clone(), share));
                changed = true;
                resumed = true;
            }
            let Some(due) = task.next_run.filter(|due| *due <= now) else {
                continue;
            };
            changed = true;
            task.next_run = Schedule::parse(&task.schedule)?.next(Some(due), now);
            if resumed || task.waiting || state.running.contains_key(&task.id) {
                // This trigger merges into the waiting, just-started or running
                // execution instead of adding a second one.
                continue;
            }
            let Some(share) = self.slots.take() else {
                task.waiting = true;
                continue;
            };
            task.latest = Some(running(now));
            starts.push((task.clone(), share));
        }
        if changed {
            if let Err(error) = self.persist(&mut state, doc) {
                if self.file.has_pending() {
                    state.pending_starts.extend(starts);
                }
                return Err(error.to_string());
            }
            for (task, share) in starts {
                state.running.insert(task.id.clone(), share);
                ready.push(task);
            }
        }
        let delay = state
            .doc
            .tasks
            .iter()
            .filter_map(|t| t.next_run)
            .min()
            .map(|due| Duration::from_millis(due.saturating_sub(now).min(1_000)));
        Ok((ready, delay))
    }
    fn finish(&self, id: &str, result: Result<String, String>) {
        let mut state = self.state.lock().expect("tasks");
        let finished = FinishedTask {
            id: id.to_owned(),
            at: (self.clock)(),
            result,
        };
        if let Err(error) = self.record_finish(&mut state, &finished) {
            tracing::error!(%error, "task result persistence failed");
            if self.file.has_pending() {
                state.pending_finishes.push(finished);
            }
        }
        state.running.remove(id);
        self.changed.notify_one();
    }

    fn record_finish(&self, state: &mut State, finished: &FinishedTask) -> std::io::Result<()> {
        let finished_at = finished.at;
        let mut doc = state.doc.clone();
        let task = doc
            .tasks
            .iter_mut()
            .find(|t| t.id == finished.id)
            .expect("running task");
        if let Some(due) = task.next_run
            && due <= finished_at
        {
            task.next_run = Schedule::parse(&task.schedule)
                .expect("validated task schedule")
                .next(Some(due), finished_at);
        }
        if let Some(latest) = &mut task.latest {
            latest.finished_at = Some(finished_at);
            match &finished.result {
                Ok(result) => {
                    latest.status = "succeeded".into();
                    latest.result = Some(result.clone());
                }
                Err(error) => {
                    latest.status = "failed".into();
                    latest.error = Some(format!(
                        "{error}; external actions may have taken effect; this execution will not be retried"
                    ));
                }
            }
        }
        self.persist(state, doc)
    }
}
/// The record of an execution that has just started.
fn running(now: u64) -> Execution {
    Execution {
        started_at: now,
        finished_at: None,
        status: "running".into(),
        result: None,
        error: None,
    }
}

fn validate(schedule: &str, prompt: &str, now: u64) -> Result<(), String> {
    if prompt.trim().is_empty() {
        return Err("prompt must not be empty".into());
    }
    Schedule::parse(schedule)?
        .next(None, now)
        .ok_or("schedule has no representable future trigger")?;
    Ok(())
}
fn public_task(task: &Task) -> Result<Value, String> {
    let mut value = serde_json::to_value(task).map_err(|error| error.to_string())?;
    value
        .as_object_mut()
        .expect("serialized task")
        .remove("source_id");
    Ok(value)
}
fn apply(doc: &mut Document, operation: &Operation, now: u64) -> Result<(), String> {
    match operation {
        Operation::Create {
            id,
            schedule,
            prompt,
            source_id,
        } => {
            validate(schedule, prompt, now)?;
            if doc.tasks.iter().any(|t| &t.id == id) {
                return Err("task identifier conflict".into());
            }
            doc.tasks.push(Task {
                id: id.clone(),
                revision: 0,
                prompt: prompt.clone(),
                source_id: source_id.clone(),
                schedule: schedule.clone(),
                next_run: Schedule::parse(schedule)?.next(None, now),
                cancelled: false,
                waiting: false,
                latest: None,
                commit_error: None,
            });
        }
        Operation::Update {
            id,
            revision,
            schedule,
            prompt,
            source_id,
        } => {
            let task = doc
                .tasks
                .iter_mut()
                .find(|t| &t.id == id)
                .ok_or("task not found")?;
            if task.revision != *revision {
                return Err(
                    "task changed since this completion began; staged update discarded".into(),
                );
            }
            if let Some(prompt) = prompt {
                if task.prompt != *prompt && source_id.is_some() {
                    task.source_id = source_id.clone();
                }
                task.prompt = prompt.clone();
            }
            if let Some(schedule) = schedule {
                task.schedule = schedule.clone();
                task.next_run = Schedule::parse(schedule)?.next(None, now);
                if task.next_run.is_none() {
                    return Err("schedule has no representable future trigger".into());
                }
                task.cancelled = false;
            }
            task.revision = task
                .revision
                .checked_add(1)
                .ok_or("task revision exhausted")?;
            task.commit_error = None;
        }
        Operation::Cancel { id, revision } => {
            let task = doc
                .tasks
                .iter_mut()
                .find(|t| &t.id == id)
                .ok_or("task not found")?;
            if task.revision != *revision {
                return Err(
                    "task changed since this completion began; staged cancellation discarded"
                        .into(),
                );
            }
            task.next_run = None;
            task.cancelled = true;
            // A trigger already waiting for the background resource must not run
            // after the user cancelled the task.
            task.waiting = false;
            task.revision = task
                .revision
                .checked_add(1)
                .ok_or("task revision exhausted")?;
            task.commit_error = None;
        }
    }
    Ok(())
}

pub(crate) async fn run(
    store: Arc<TaskStore>,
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
        let delay = match store.due() {
            Ok((starts, delay)) => {
                for task in starts {
                    let store = store.clone();
                    let memory = memory.clone();
                    let complete = doubles.complete.clone();
                    let cancel = cancel.clone();
                    jobs.spawn(async move {
                        let execution = async {
                            let mut view: PromptView = memory.view(&task.prompt).await;
                            // A failed 档案 recovery still has the old file. Do not hand that
                            // view to the model, and do not record the run as a success.
                            if let Some(error) = view.error.clone() {
                                return Err(error);
                            }
                            view.background = Some(BackgroundRun::Scheduled);
                            let (output, pending) = crate::response::background(
                                complete,
                                task.prompt,
                                view,
                                Arc::clone(&memory),
                                Arc::clone(&store),
                                crate::memory::ExecutionOrigin::Scheduled {
                                    id: task.id.clone(),
                                    revision: task.revision,
                                    parent_source_id: task.source_id.clone(),
                                },
                            )
                            .await?;
                            if let Some(mut pending) = pending {
                                pending.commit_background(&memory, &store)?;
                            }
                            Ok(output)
                        };
                        tokio::select! {
                            biased;
                            _ = cancel.cancelled() => {},
                            result = execution => store.finish(&task.id, result),
                        }
                    });
                }
                delay
            }
            Err(error) => {
                tracing::error!(%error, "task scheduling deferred by storage error");
                store
                    .file
                    .has_pending()
                    .then_some(Duration::from_millis(200))
            }
        };
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            _ = notified => {},
            changed = released.changed() => {
                if changed.is_err() { break; }
            }
            _ = async { match delay { Some(delay) => tokio::time::sleep(delay).await, None => std::future::pending().await } } => {},
            _ = jobs.join_next(), if !jobs.is_empty() => {},
        }
    }
    while jobs.join_next().await.is_some() {}
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryStore;
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

    #[tokio::test]
    async fn staged_task_sources_follow_the_prompt_and_survive_restart() {
        let dir = std::env::temp_dir().join(format!(
            "ursa-task-source-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        fs::create_dir_all(&dir).unwrap();
        let clock: Clock = Arc::new(|| 1_000_000);
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                crate::Summarize::unmeasured(Arc::new(|_, _, _, _| {
                    Box::pin(async { Ok(String::new()) })
                })),
                Arc::clone(&clock),
            )
            .unwrap(),
        );
        let store =
            Arc::new(TaskStore::open(&dir, Arc::clone(&clock), ExecutionSlots::new()).unwrap());
        let turns = Arc::new(crate::turn_state::TurnSlot::new());
        for (generation, source, args) in [
            (
                1,
                "source-create",
                json!({"action":"create","schedule":"every 1d","prompt":"first"}),
            ),
            (
                2,
                "source-time",
                json!({"action":"update","id":"task-1","schedule":"every 2d"}),
            ),
            (
                3,
                "source-prompt",
                json!({"action":"update","id":"task-1","prompt":"second"}),
            ),
        ] {
            let view = turns.prepare(
                generation,
                memory.view("").await,
                Arc::clone(&memory),
                Arc::clone(&store),
            );
            turns.set_source(generation, source.into());
            if generation == 1 {
                assert!(view.tasks.call(json!({"action":"create","schedule":"every 1d","prompt":"forged","source_id":"forged"})).is_err());
            }
            view.tasks.call(args).unwrap();
            let before: Value =
                serde_json::from_slice(&fs::read(dir.join("tasks.json")).unwrap()).unwrap();
            if generation == 1 {
                assert!(before["tasks"].as_array().unwrap().is_empty());
            }
            store.commit(turns.take(generation).unwrap().tasks).unwrap();
            let saved: Value =
                serde_json::from_slice(&fs::read(dir.join("tasks.json")).unwrap()).unwrap();
            assert_eq!(
                saved["tasks"][0]["source_id"],
                if generation == 3 {
                    "source-prompt"
                } else {
                    "source-create"
                }
            );
        }
        let reopened = TaskStore::open(&dir, clock, ExecutionSlots::new()).unwrap();
        assert_eq!(
            reopened.snapshot().snapshot[0].source_id.as_deref(),
            Some("source-prompt")
        );
        let public = reopened
            .call(
                &mut reopened.snapshot(),
                json!({"action":"get","id":"task-1"}),
            )
            .unwrap();
        assert!(public.get("source_id").is_none());
        let listed = reopened
            .call(&mut reopened.snapshot(), json!({"action":"list"}))
            .unwrap();
        assert!(listed[0].get("source_id").is_none());
        let mut internal = reopened.snapshot();
        reopened
            .call(
                &mut internal,
                json!({"action":"update","id":"task-1","prompt":"internal"}),
            )
            .unwrap();
        reopened.commit(internal).unwrap();
        let mut legacy: Value =
            serde_json::from_slice(&fs::read(dir.join("tasks.json")).unwrap()).unwrap();
        assert_eq!(legacy["tasks"][0]["source_id"], "source-prompt");
        legacy["tasks"][0]
            .as_object_mut()
            .unwrap()
            .remove("source_id");
        drop(reopened);
        fs::write(dir.join("tasks.json"), serde_json::to_vec(&legacy).unwrap()).unwrap();
        let reopened =
            TaskStore::open(&dir, Arc::new(|| 1_000_000), ExecutionSlots::new()).unwrap();
        assert!(reopened.snapshot().snapshot[0].source_id.is_none());
        let _ = fs::remove_dir_all(dir);
    }

    #[test]
    fn a_finished_result_survives_an_earlier_uncertain_write() {
        let dir = std::env::temp_dir().join(format!(
            "ursa-task-finish-sync-{}-{}",
            std::process::id(),
            system_now()
        ));
        fs::create_dir_all(&dir).unwrap();
        let now = Arc::new(AtomicU64::new(1_000_000));
        let clock: Clock = {
            let now = Arc::clone(&now);
            Arc::new(move || now.load(Ordering::SeqCst))
        };
        let store = TaskStore::open(&dir, clock, ExecutionSlots::new()).unwrap();
        let mut staged = store.snapshot();
        store
            .call(
                &mut staged,
                json!({"action":"create","schedule":"in 1s","prompt":"查航班"}),
            )
            .unwrap();
        store.commit(staged).unwrap();
        now.fetch_add(1_000, Ordering::SeqCst);
        let (starts, _) = store.due().unwrap();
        assert_eq!(starts.len(), 1);
        let mut another = store.snapshot();
        store
            .call(
                &mut another,
                json!({"action":"create","schedule":"in 1h","prompt":"稍后查天气"}),
            )
            .unwrap();
        store.file.set_before_sync(Some(Arc::new(|_| {
            Err(std::io::Error::other("sync unavailable"))
        })));
        assert!(store.commit(another).is_err());
        store.finish(&starts[0].id, Ok("航班晚点了".into()));
        store.file.set_before_sync(None);
        let mut read = store.snapshot();
        let result = store
            .call(&mut read, json!({"action":"get","id":"task-1"}))
            .unwrap();
        assert_eq!(result["latest"]["status"], "succeeded");
        assert_eq!(result["latest"]["result"], "航班晚点了");
        assert!(
            store.due().unwrap().0.is_empty(),
            "completed work is not replayed"
        );
        fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn a_visible_start_waits_for_durability_and_runs_only_once() {
        let dir = std::env::temp_dir().join(format!(
            "ursa-task-sync-{}-{}",
            std::process::id(),
            system_now()
        ));
        fs::create_dir_all(&dir).unwrap();
        let now = Arc::new(AtomicU64::new(1_000_000));
        let clock: Clock = {
            let now = Arc::clone(&now);
            Arc::new(move || now.load(Ordering::SeqCst))
        };
        let store = TaskStore::open(&dir, clock, ExecutionSlots::new()).unwrap();
        let mut staged = store.snapshot();
        store
            .call(
                &mut staged,
                json!({"action":"create","schedule":"in 1s","prompt":"查航班"}),
            )
            .unwrap();
        store.commit(staged).unwrap();
        now.fetch_add(1_000, Ordering::SeqCst);
        store.file.set_before_sync(Some(Arc::new(|_| {
            Err(std::io::Error::other("sync unavailable"))
        })));
        assert!(store.due().is_err());
        assert!(
            store.due().is_err(),
            "no execution while its start is uncertain"
        );
        store.file.set_before_sync(None);
        let (starts, _) = store.due().unwrap();
        assert_eq!(starts.len(), 1);
        assert_eq!(starts[0].prompt, "查航班");
        assert!(store.due().unwrap().0.is_empty());
        store.finish(&starts[0].id, Ok("查到了".into()));
        assert!(
            store.due().unwrap().0.is_empty(),
            "a recovered start is never replayed"
        );
        fs::remove_dir_all(dir).unwrap();
    }

    /// A restart must not turn a trigger that was waiting for the shared
    /// background resource into a missed one, even after the user changed the
    /// schedule while it waited, so that it can still run once.
    #[test]
    fn open_keeps_a_waiting_trigger_instead_of_recording_it_missed() {
        let dir = std::env::temp_dir().join(format!("ursa-task-open-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let now = Arc::new(AtomicU64::new(1_000_000));
        let clock: Clock = {
            let now = Arc::clone(&now);
            Arc::new(move || now.load(Ordering::SeqCst))
        };

        // The resource is busy, so the only trigger of an `in 1s` plan waits
        // and the plan is left with no next trigger.
        let slots = ExecutionSlots::new();
        let busy = slots.take().expect("a free execution share");
        let store = TaskStore::open(&dir, Arc::clone(&clock), Arc::clone(&slots)).unwrap();
        let mut staged = store.snapshot();
        store
            .call(
                &mut staged,
                json!({"action":"create","schedule":"in 1s","prompt":"MORNING_CHECK"}),
            )
            .unwrap();
        store.commit(staged).unwrap();
        now.fetch_add(1_000, Ordering::SeqCst);
        assert!(store.due().unwrap().0.is_empty());
        let waiting = store.snapshot().snapshot;
        assert!(waiting[0].waiting, "the trigger waits for the resource");
        assert!(waiting[0].next_run.is_none());

        // The user changes the schedule while the trigger waits, so that next
        // trigger also comes due before the server restarts.
        let mut staged = store.snapshot();
        store
            .call(
                &mut staged,
                json!({"action":"update","id":"task-1","schedule":"in 2s"}),
            )
            .unwrap();
        store.commit(staged).unwrap();
        now.fetch_add(2_000, Ordering::SeqCst);
        drop(busy);

        // After the restart the waiting trigger is still owed exactly one run,
        // not replaced by a missed record.
        let reopened = TaskStore::open(&dir, clock, ExecutionSlots::new()).unwrap();
        let task = reopened.snapshot().snapshot.remove(0);
        assert!(task.waiting, "the waiting trigger is kept");
        assert!(task.latest.is_none(), "a waiting trigger is not missed");
        let (starts, _) = reopened.due().unwrap();
        assert_eq!(starts.len(), 1, "the kept trigger starts once");
        assert_eq!(starts[0].id, "task-1");

        let _ = fs::remove_dir_all(&dir);
    }

    /// Two completions can both stage from the same saved task. The one that
    /// commits first wins; the other is a conflict, keeps the newer prompt, and
    /// stays visible after the store is reopened. Two unconfirmed voice replies
    /// can no longer reach this order: another connection's press cancels the
    /// unconfirmed answer before its staged edit can commit.
    #[test]
    fn a_stale_staged_update_cannot_overwrite_a_newer_committed_prompt() {
        const SAVED: &str = "明天上午查一次航班";
        const FRESH: &str = "改成周五上午查一次航班";
        const STALE: &str = "改成周三上午查一次航班";
        let dir = std::env::temp_dir().join(format!(
            "ursa-task-stale-commit-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let clock: Clock = Arc::new(|| 1_000_000);
        let store = TaskStore::open(&dir, Arc::clone(&clock), ExecutionSlots::new()).unwrap();

        let mut created = store.snapshot();
        store
            .call(
                &mut created,
                json!({"action":"create","schedule":"every 1d","prompt":SAVED}),
            )
            .unwrap();
        store.commit(created).unwrap();

        let mut stale = store.snapshot();
        let mut fresh = store.snapshot();
        store
            .call(
                &mut stale,
                json!({"action":"update","id":"task-1","prompt":STALE}),
            )
            .unwrap();
        store
            .call(
                &mut fresh,
                json!({"action":"update","id":"task-1","prompt":FRESH}),
            )
            .unwrap();

        store.commit(fresh).unwrap();
        let conflict = store
            .commit(stale)
            .expect_err("the older edit is discarded");
        assert!(
            conflict.contains("changed"),
            "the discarded edit names the conflict: {conflict}"
        );

        let saved = store
            .call(&mut store.snapshot(), json!({"action":"get","id":"task-1"}))
            .unwrap();
        assert_eq!(saved["prompt"], FRESH, "the newer prompt stands: {saved}");
        assert_ne!(
            saved["prompt"], STALE,
            "the stale prompt is not saved: {saved}"
        );
        let recorded = saved["commit_error"].as_str().unwrap_or_default();
        assert!(
            recorded.contains("changed"),
            "get exposes the conflict: {saved}"
        );

        drop(store);
        let reopened = TaskStore::open(&dir, clock, ExecutionSlots::new()).unwrap();
        let saved = reopened
            .call(
                &mut reopened.snapshot(),
                json!({"action":"get","id":"task-1"}),
            )
            .unwrap();
        assert_eq!(
            saved["prompt"], FRESH,
            "reopening keeps the newer prompt: {saved}"
        );
        assert_ne!(
            saved["prompt"], STALE,
            "reopening does not restore the stale prompt: {saved}"
        );
        let recorded = saved["commit_error"].as_str().unwrap_or_default();
        assert!(
            recorded.contains("changed"),
            "reopening keeps the conflict record: {saved}"
        );

        let _ = fs::remove_dir_all(&dir);
    }

    /// The deletion intent is durable and the memory save of that deletion
    /// landed, but replacing 档案 failed. A scheduled task that comes due after
    /// the forget must not hand the still-on-disk profile to the model or
    /// finish as a success.
    #[tokio::test]
    async fn a_due_task_after_a_failed_profile_replacement_does_not_read_the_old_profile() {
        const OLD_FACT: &str = "旧档案事实-护照号E39281047";
        const REPLACEMENT: &str = "已移除护照号。";
        let dir = std::env::temp_dir().join(format!(
            "ursa-task-profile-fail-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let now = Arc::new(AtomicU64::new(1_000_000));
        let clock: Clock = {
            let now = Arc::clone(&now);
            Arc::new(move || now.load(Ordering::SeqCst))
        };
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                crate::Summarize::unmeasured(Arc::new(|_, _, _, _| {
                    Box::pin(async {
                        Ok(r#"{"observations":[],"profile":null,"reflection":""}"#.into())
                    })
                })),
                Arc::clone(&clock),
            )
            .unwrap(),
        );
        memory.set_profile_for_test(OLD_FACT);
        let jobs = Arc::new(
            crate::jobs::JobStore::open(&dir, Arc::clone(&clock), ExecutionSlots::new()).unwrap(),
        );
        memory.attach_jobs(jobs.clone());
        let source = memory
            .record_input("帮我记下护照号", &crate::turn::TurnGate::new(), 0)
            .await
            .unwrap()
            .expect("source");
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        conn.execute_batch("CREATE TRIGGER reject_profile_update BEFORE UPDATE ON texts WHEN OLD.name='working_memory' BEGIN SELECT RAISE(ABORT, 'profile update blocked'); END;").unwrap();
        drop(conn);
        let failed = memory
            .view("")
            .await
            .memory
            .call(json!({
                "action": "forget",
                "source_ids": [source],
                "expected_profile": OLD_FACT,
                "profile": REPLACEMENT
            }))
            .await
            .expect_err("the blocked profile replacement is not a successful forget");
        assert!(
            !failed.contains("forgotten"),
            "the forget must report failure, not success: {failed}"
        );

        assert!(memory.checked_contents(crate::TextTarget::Profile).is_err());
        let conn = rusqlite::Connection::open_with_flags(
            dir.join("memory.sqlite3"),
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let body: String = conn
            .query_row(
                "SELECT body FROM texts WHERE name='working_memory'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let row: Value = serde_json::from_str(&body).unwrap();
        let markdown = row["markdown"].as_str().unwrap();
        let start = row["legacy_facts"]["body_start"].as_u64().unwrap() as usize;
        let end = row["legacy_facts"]["body_end"].as_u64().unwrap() as usize;
        assert_eq!(&markdown[start..end], OLD_FACT);
        assert!(!dir.join("档案").exists());
        drop(conn);
        let slots = ExecutionSlots::new();
        let tasks = Arc::new(TaskStore::open(&dir, Arc::clone(&clock), slots).unwrap());
        let mut staged = tasks.snapshot();
        tasks
            .call(
                &mut staged,
                json!({"action":"create","schedule":"in 1s","prompt":"MORNING_PROFILE_CHECK"}),
            )
            .unwrap();
        tasks.commit(staged).unwrap();
        now.fetch_add(1_000, Ordering::SeqCst);

        let completed = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&completed);
        let complete = Arc::new(move |prompt: String, view: PromptView| {
            flag.store(true, Ordering::SeqCst);
            assert!(
                !view.profile.contains(OLD_FACT),
                "the scheduled prompt must hide the old fact: {}",
                view.profile
            );
            let _ = prompt;
            Box::pin(futures::stream::iter(std::iter::empty())) as crate::CompletionStream
        });
        let doubles = crate::SessionDoubles {
            transcribe: Arc::new(|_: Arc<[i16]>| crate::ready(Ok(String::new()))),
            complete,
            synthesize: Arc::new(|_: String, _: String, _: u64| crate::ready(Ok(Vec::new()))),
            summarize: crate::Summarize::unmeasured(Arc::new(
                |_: Option<String>, _: Vec<crate::FinishedTurn>, _: String, _: String| {
                    crate::ready(Ok(String::new()))
                },
            )),
        };
        let cancel = CancellationToken::new();
        let running = tokio::spawn(run(
            Arc::clone(&tasks),
            Arc::clone(&memory),
            doubles,
            cancel.clone(),
        ));
        let listed = wait_for_task(&tasks, "task-1").await;
        cancel.cancel();
        running.await.unwrap();

        assert!(
            !completed.load(Ordering::SeqCst),
            "complete must not run while the old 档案 is still unrecovered"
        );
        assert!(
            listed.contains("failed"),
            "the task closes as failed: {listed}"
        );
        assert!(!listed.contains("succeeded"), "{listed}");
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
        assert!(jobs.has_incomplete_forget());
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        conn.execute_batch("DROP TRIGGER reject_profile_update;")
            .unwrap();
        drop(conn);
        memory.recover_attached_forget().await.unwrap();
        assert!(!jobs.has_incomplete_forget());
        assert_eq!(
            memory.checked_contents(crate::TextTarget::Profile).unwrap(),
            REPLACEMENT
        );
        assert!(!dir.join("档案").exists());
        let _ = fs::remove_dir_all(&dir);
    }

    async fn wait_for_task(tasks: &TaskStore, id: &str) -> String {
        for _ in 0..50 {
            let listed = tasks
                .call(&mut tasks.snapshot(), json!({"action":"list"}))
                .unwrap()
                .to_string();
            if listed.contains(id)
                && listed.contains("finished_at")
                && !listed.contains("\"running\"")
            {
                return listed;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        tasks
            .call(&mut tasks.snapshot(), json!({"action":"list"}))
            .unwrap()
            .to_string()
    }
}
