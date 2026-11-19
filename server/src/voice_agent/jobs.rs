//! Durable Job ownership for the Rig Agent. Every transition is written by Jobs.

mod rig_run;

use std::{
    collections::{BTreeMap, HashMap},
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};

use rig::{Agent as RigAgent, DynModel, operation, tool::rmcp::McpConnection};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, watch};
use tokio_util::sync::CancellationToken;

use super::{ConversationId, SourceRef};
use crate::durable::DurableFile;

pub(super) use rig_run::{ForegroundHandoff, JobToolOrigin, VOICE_JOB_INSTRUCTIONS};

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize, JsonSchema)]
#[serde(transparent)]
pub struct JobId(pub String);

impl JobId {
    pub(super) fn result_id(&self) -> JobResultId {
        JobResultId(format!("{self}-result"))
    }
}

impl std::fmt::Display for JobId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(transparent)]
pub struct JobResultId(pub String);

/// Identifies an originating live device connection, including across server restarts.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(transparent)]
pub struct ConnectionId(pub uuid::Uuid);

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct JobOrigin {
    pub turn: SourceRef,
    pub connection: Option<ConnectionId>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ExternalOperation {
    pub tool: String,
    pub arguments: serde_json::Value,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct JobHandoff {
    pub goal: String,
    pub verified_facts: Vec<String>,
    pub remaining_work: String,
    pub unknown_operations: Vec<ExternalOperation>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JobOutcome {
    Success { summary: String },
    Failed { summary: String },
    InsufficientInformation { summary: String },
    UncertainExternalOutcome { summary: String },
    Cancelled { summary: String },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct JobResult {
    pub id: JobResultId,
    pub finished_at_ms: i64,
    pub outcome: JobOutcome,
    pub unknown_operations: Vec<ExternalOperation>,
}

/// Published after terminal state is durable. Identity also survives through Job lookup.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct JobCompletion {
    pub job_id: JobId,
    pub origin: JobOrigin,
    pub result: JobResult,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum JobState {
    Accepted,
    Running,
    Finished { result: JobResult },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Job {
    pub id: JobId,
    pub origin: JobOrigin,
    pub accepted_at_ms: i64,
    pub handoff: JobHandoff,
    #[serde(flatten)]
    pub state: JobState,
}

#[derive(Clone, Deserialize, Serialize)]
struct Record {
    #[serde(flatten)]
    job: Job,
    // Absence of a confirmed MCP reply after this marker is an unknown effect.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    unconfirmed: BTreeMap<u64, ExternalOperation>,
}

impl Record {
    fn finish(&mut self, mut outcome: JobOutcome) -> JobCompletion {
        let mut unknown_operations = self.job.handoff.unknown_operations.clone();
        for operation in std::mem::take(&mut self.unconfirmed).into_values() {
            if !unknown_operations.contains(&operation) {
                unknown_operations.push(operation);
            }
        }
        if !unknown_operations.is_empty() {
            outcome = match outcome {
                JobOutcome::Success { summary }
                | JobOutcome::Failed { summary }
                | JobOutcome::InsufficientInformation { summary } => {
                    JobOutcome::UncertainExternalOutcome { summary }
                }
                other => other,
            };
        }
        let result = JobResult {
            id: self.job.id.result_id(),
            finished_at_ms: now_ms(),
            outcome,
            unknown_operations,
        };
        self.job.state = JobState::Finished {
            result: result.clone(),
        };
        JobCompletion {
            job_id: self.job.id.clone(),
            origin: self.job.origin.clone(),
            result,
        }
    }
}

#[derive(Default)]
struct State {
    records: Vec<Record>,
    active: HashMap<JobId, CancellationToken>,
}

struct Owner {
    file: DurableFile,
    _lock: File,
    state: Mutex<State>,
    completions: broadcast::Sender<JobCompletion>,
    active_count: watch::Sender<usize>,
}

#[derive(Clone)]
pub(super) struct Jobs(Arc<Owner>);

static OWNERS: OnceLock<Mutex<HashMap<PathBuf, Weak<Owner>>>> = OnceLock::new();

impl Jobs {
    pub(super) fn open(data: &Path) -> io::Result<Self> {
        let data = if data.as_os_str().is_empty() {
            Path::new(".")
        } else {
            data
        };
        ensure_data_dir(data)?;
        let data = data.canonicalize()?;
        // Multiple Agent handles in one process share the owner. The file lock
        // also prevents independent processes from mutating the same store.
        let mut owners = OWNERS
            .get_or_init(Mutex::default)
            .lock()
            .expect("Job owners");
        owners.retain(|_, owner| owner.strong_count() != 0);
        if let Some(owner) = owners.get(&data).and_then(Weak::upgrade) {
            return Ok(Self(owner));
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(data.join("voice-jobs.lock"))?;
        lock.try_lock().map_err(io::Error::from)?;
        let file = DurableFile::new(
            data.join("voice-jobs.json"),
            data.join("voice-jobs.json.tmp"),
        );
        let mut records: Vec<Record> = match fs::read(file.path()) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(io::Error::other)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
            Err(error) => return Err(error),
        };
        let mut recovered = false;
        for record in &mut records {
            if !matches!(record.job.state, JobState::Finished { .. }) {
                record.finish(JobOutcome::Failed {
                    summary: "The server stopped before this Job finished.".into(),
                });
                recovered = true;
            }
        }
        if recovered {
            save(&file, &records)?;
        }
        let owner = Arc::new(Owner {
            file,
            _lock: lock,
            state: Mutex::new(State {
                records,
                ..State::default()
            }),
            completions: broadcast::channel(32).0,
            active_count: watch::channel(0).0,
        });
        owners.insert(data, Arc::downgrade(&owner));
        Ok(Self(owner))
    }

    pub(super) fn register_tools(
        &self,
        rig: &RigAgent,
        model: DynModel<operation::Completion>,
        mcp: Option<McpConnection>,
    ) {
        rig_run::register(
            rig.tool_server_handle(),
            Arc::downgrade(&self.0),
            model,
            mcp,
        );
    }

    pub(super) fn lookup(&self, id: &JobId) -> Option<Job> {
        self.0
            .state
            .lock()
            .expect("Job state")
            .records
            .iter()
            .find(|record| &record.job.id == id)
            .map(|record| record.job.clone())
    }

    /// Include ongoing Jobs so a changed goal can retire their eventual result.
    pub(super) fn goals_for_connection(
        &self,
        conversation: &ConversationId,
        connection: ConnectionId,
    ) -> Vec<(JobResultId, String)> {
        self.0
            .state
            .lock()
            .expect("Job state")
            .records
            .iter()
            .map(|record| &record.job)
            .filter(|job| {
                job.origin.connection == Some(connection)
                    && &job.origin.turn.conversation == conversation
            })
            .filter_map(|job| {
                let id = match &job.state {
                    JobState::Finished { result } => {
                        if matches!(result.outcome, JobOutcome::Cancelled { .. }) {
                            return None;
                        }
                        result.id.clone()
                    }
                    _ => job.id.result_id(),
                };
                Some((id, job.handoff.goal.clone()))
            })
            .collect()
    }

    fn recent(&self) -> Vec<Job> {
        self.0
            .state
            .lock()
            .expect("Job state")
            .records
            .iter()
            .rev()
            .take(8)
            .map(|record| record.job.clone())
            .collect()
    }

    pub(super) fn completions(&self) -> broadcast::Receiver<JobCompletion> {
        self.0.completions.subscribe()
    }

    pub(super) async fn wait_for_idle(&self) {
        let _ = self
            .0
            .active_count
            .subscribe()
            .wait_for(|count| *count == 0)
            .await;
    }

    fn accept(
        &self,
        origin: JobOrigin,
        handoff: JobHandoff,
    ) -> io::Result<(Job, CancellationToken)> {
        let mut state = self.0.state.lock().expect("Job state");
        let job = Job {
            id: JobId(format!("job-{}", state.records.len() + 1)),
            origin,
            accepted_at_ms: now_ms(),
            handoff,
            state: JobState::Accepted,
        };
        let mut next = state.records.clone();
        next.push(Record {
            job: job.clone(),
            unconfirmed: BTreeMap::new(),
        });
        save(&self.0.file, &next)?;
        state.records = next;
        let token = CancellationToken::new();
        state.active.insert(job.id.clone(), token.clone());
        self.0.active_count.send_replace(state.active.len());
        tracing::info!(job = %job.id, conversation = %job.origin.turn.conversation, "Job accepted");
        Ok((job, token))
    }

    fn mark_running(&self, id: &JobId) -> io::Result<Option<()>> {
        self.update_active(id, |record| {
            record.job.state = JobState::Running;
            Some(())
        })
    }

    fn fence_dispatch(
        &self,
        id: &JobId,
        effect: u64,
        operation: ExternalOperation,
    ) -> io::Result<Option<()>> {
        self.update_active(id, |record| {
            // MCP offers no general idempotency contract. Even different arguments could
            // address the same remote operation, so fence that tool for the rest of this Job.
            let tool_has_unknown = record
                .job
                .handoff
                .unknown_operations
                .iter()
                .chain(record.unconfirmed.values())
                .any(|unknown| unknown.tool == operation.tool);
            if tool_has_unknown {
                return None;
            }
            record.unconfirmed.insert(effect, operation);
            Some(())
        })
    }

    fn confirm_effect(&self, id: &JobId, effect: u64) -> io::Result<Option<()>> {
        self.update_active(id, |record| record.unconfirmed.remove(&effect).map(|_| ()))
    }

    fn update_active<T>(
        &self,
        id: &JobId,
        change: impl FnOnce(&mut Record) -> Option<T>,
    ) -> io::Result<Option<T>> {
        let mut state = self.0.state.lock().expect("Job state");
        if !state.active.contains_key(id) {
            return Ok(None);
        }
        let mut next = state.records.clone();
        let record = next
            .iter_mut()
            .find(|record| &record.job.id == id)
            .expect("active Job record");
        let Some(result) = change(record) else {
            return Ok(None);
        };
        save(&self.0.file, &next)?;
        state.records = next;
        Ok(Some(result))
    }

    pub(super) fn cancel(&self, id: &JobId) -> io::Result<Option<Job>> {
        self.finish(
            id,
            JobOutcome::Cancelled {
                summary: "Local Job execution stopped.".into(),
            },
        )
    }

    fn finish(&self, id: &JobId, outcome: JobOutcome) -> io::Result<Option<Job>> {
        let mut state = self.0.state.lock().expect("Job state");
        let Some(index) = state.records.iter().position(|record| &record.job.id == id) else {
            return Ok(None);
        };
        if matches!(state.records[index].job.state, JobState::Finished { .. }) {
            return Ok(Some(state.records[index].job.clone()));
        }
        let cancelled = matches!(outcome, JobOutcome::Cancelled { .. });
        let mut next = state.records.clone();
        let completion = next[index].finish(outcome);
        save(&self.0.file, &next)?;
        state.records = next;
        let token = state.active.remove(id).expect("active Job token");
        if cancelled {
            token.cancel();
        }
        tracing::info!(job = %id, result = %completion.result.id.0, "Job finished");
        let _ = self.0.completions.send(completion);
        self.0.active_count.send_replace(state.active.len());
        Ok(Some(state.records[index].job.clone()))
    }

    async fn persist_result(&self, id: &JobId, token: CancellationToken, outcome: JobOutcome) {
        let mut delay = Duration::from_millis(100);
        while let Err(error) = self.finish(id, outcome.clone()) {
            tracing::warn!(job = %id, %error, "Could not save Job result");
            tokio::select! {
                _ = token.cancelled() => break,
                _ = tokio::time::sleep(delay) => (),
            }
            delay = (delay * 2).min(Duration::from_secs(10));
        }
    }
}

fn save(file: &DurableFile, records: &[Record]) -> io::Result<()> {
    // If the directory could not be synced after a visible rename, do not
    // make a previously rejected write durable as a side effect of a later one.
    if file.has_pending() {
        return Err(io::Error::other(
            "Job durability is uncertain until the server reopens the store",
        ));
    }
    let bytes = serde_json::to_vec(records).map_err(io::Error::other)?;
    match file.replace(&bytes) {
        Ok(()) => Ok(()),
        Err(error) if error.visible() => file.retry(),
        Err(error) => Err(error.into_io()),
    }
}

fn ensure_data_dir(path: &Path) -> io::Result<()> {
    if path.as_os_str().is_empty() || path.is_dir() {
        return Ok(());
    }
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    ensure_data_dir(parent)?;
    match fs::create_dir(path) {
        Ok(()) => File::open(parent)?.sync_all(),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists && path.is_dir() => {
            File::open(parent)?.sync_all()
        }
        Err(error) => Err(error),
    }
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}
