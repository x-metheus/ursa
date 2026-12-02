//! Durable state for delegated tasks and their subagent reports.

mod rig_run;

#[cfg(test)]
mod acceptance_tests;
#[cfg(test)]
#[allow(dead_code)] // Shared with the voice integration tests.
#[path = "../../tests/voice_33/fixture.rs"]
mod fixture;
#[cfg(test)]
mod report_recovery_tests;

use std::{
    collections::{BTreeMap, HashMap, hash_map::Entry},
    fs::{self, File, OpenOptions},
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock, Weak},
    time::Duration,
};

use rig::{Agent as RigAgent, DynModel, operation, tool::rmcp::McpConnection};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc, watch};
use tokio_util::sync::CancellationToken;

use super::{
    ConnectionId,
    conversations::{ConversationId, SourceRef},
};
use crate::durable::{DurableFile, RecoveryFailure, UncertainWrite, WriteFailure};

pub(super) use rig_run::{ForegroundDelegation, TaskToolOrigin, VOICE_TASK_INSTRUCTIONS};

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize, JsonSchema)]
#[serde(transparent)]
pub struct SubagentId(pub String);

impl SubagentId {
    pub(super) fn report_id(&self) -> SubagentReportId {
        SubagentReportId(format!("{self}-result"))
    }
}

impl std::fmt::Display for SubagentId {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(formatter)
    }
}

#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(transparent)]
pub struct SubagentReportId(pub String);

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct TaskOrigin {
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
pub struct TaskRequest {
    pub goal: String,
    pub verified_facts: Vec<String>,
    pub remaining_work: String,
    pub unknown_operations: Vec<ExternalOperation>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum SubagentOutcome {
    Success { summary: String },
    Failed { summary: String },
    InsufficientInformation { summary: String },
    UncertainExternalOutcome { summary: String },
    Cancelled { summary: String },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct SubagentReport {
    pub id: SubagentReportId,
    pub finished_at_ms: i64,
    pub outcome: SubagentOutcome,
    pub unknown_operations: Vec<ExternalOperation>,
}

/// Published after the subagent's report is saved.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SubagentCompletion {
    pub subagent_id: SubagentId,
    pub origin: TaskOrigin,
    pub goal: String,
    pub report: SubagentReport,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum SubagentState {
    Accepted,
    Running,
    Finished {
        #[serde(alias = "result")]
        report: SubagentReport,
    },
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Subagent {
    pub id: SubagentId,
    pub origin: TaskOrigin,
    pub accepted_at_ms: i64,
    #[serde(alias = "handoff")]
    pub request: TaskRequest,
    #[serde(flatten)]
    pub state: SubagentState,
}

#[derive(Clone, Deserialize, Serialize)]
struct Record {
    #[serde(flatten)]
    subagent: Subagent,
    // Absence of a confirmed MCP reply after this marker is an unknown effect.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    unconfirmed: BTreeMap<u64, ExternalOperation>,
}

impl Record {
    fn finish(&mut self, mut outcome: SubagentOutcome) -> SubagentCompletion {
        let mut unknown_operations = self.subagent.request.unknown_operations.clone();
        for operation in std::mem::take(&mut self.unconfirmed).into_values() {
            if !unknown_operations.contains(&operation) {
                unknown_operations.push(operation);
            }
        }
        if !unknown_operations.is_empty() {
            outcome = match outcome {
                SubagentOutcome::Success { summary }
                | SubagentOutcome::Failed { summary }
                | SubagentOutcome::InsufficientInformation { summary } => {
                    SubagentOutcome::UncertainExternalOutcome { summary }
                }
                other => other,
            };
        }
        let report = SubagentReport {
            id: self.subagent.id.report_id(),
            finished_at_ms: now_ms(),
            outcome,
            unknown_operations,
        };
        self.subagent.state = SubagentState::Finished {
            report: report.clone(),
        };
        SubagentCompletion {
            subagent_id: self.subagent.id.clone(),
            origin: self.subagent.origin.clone(),
            goal: self.subagent.request.goal.clone(),
            report,
        }
    }
}

#[derive(Default)]
struct State {
    records: Vec<Record>,
    active: HashMap<SubagentId, CancellationToken>,
    connection_reports: HashMap<ConnectionId, Weak<mpsc::UnboundedSender<SubagentCompletion>>>,
    report_commit: ReportCommit,
}

pub(super) struct ConnectionReports {
    // Keep the registration alive only while the connection's delivery queue exists.
    _sender: Arc<mpsc::UnboundedSender<SubagentCompletion>>,
    pub(super) receiver: mpsc::UnboundedReceiver<SubagentCompletion>,
}

struct PreparedReport {
    record: Record,
    completion: SubagentCompletion,
}

#[derive(Default)]
enum ReportCommit {
    #[default]
    Idle,
    // The DurableFile owns the verified replacement bytes until they are synced.
    PendingNatural(Box<PreparedReport>),
    Failed(Arc<io::Error>),
}

enum ReportAttempt {
    Done,
    WaitForOwner,
    Retry(io::Error),
}

struct Owner {
    file: DurableFile,
    _lock: File,
    state: Mutex<State>,
    // Writers take the Subagent store lock before this index. Readers take only the index.
    active_connections: Mutex<HashMap<(ConversationId, ConnectionId), usize>>,
    completions: broadcast::Sender<SubagentCompletion>,
    state_changed: watch::Sender<()>,
}

#[derive(Clone)]
pub(super) struct Subagents(Arc<Owner>);

static OWNERS: OnceLock<Mutex<HashMap<PathBuf, Weak<Owner>>>> = OnceLock::new();

impl Subagents {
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
            .expect("Subagent owners");
        owners.retain(|_, owner| owner.strong_count() != 0);
        if let Some(owner) = owners.get(&data).and_then(Weak::upgrade) {
            return Ok(Self(owner));
        }
        // Keep the existing data and lock paths so prior records remain queryable.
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
            if !matches!(record.subagent.state, SubagentState::Finished { .. }) {
                record.finish(SubagentOutcome::Failed {
                    summary: "The server stopped before the subagent finished.".into(),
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
            active_connections: Mutex::default(),
            completions: broadcast::channel(32).0,
            state_changed: watch::channel(()).0,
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

    pub(super) fn lookup(&self, id: &SubagentId) -> Option<Subagent> {
        self.0
            .state
            .lock()
            .expect("Subagent state")
            .records
            .iter()
            .find(|record| &record.subagent.id == id)
            .map(|record| record.subagent.clone())
    }

    /// Check a connection's active Subagents without taking the store lock or scanning records.
    pub(super) fn has_active_for_connection(
        &self,
        conversation: &ConversationId,
        connection: ConnectionId,
    ) -> bool {
        let key = (conversation.clone(), connection);
        self.0
            .active_connections
            .lock()
            .expect("active Subagent connections")
            .contains_key(&key)
    }

    /// Include active subagents so a changed goal can retire their eventual Report.
    pub(super) fn active_goals_for_connection(
        &self,
        conversation: &ConversationId,
        connection: ConnectionId,
    ) -> Vec<(SubagentReportId, String)> {
        self.0
            .state
            .lock()
            .expect("Subagent state")
            .records
            .iter()
            .map(|record| &record.subagent)
            .filter(|subagent| {
                subagent.origin.connection == Some(connection)
                    && &subagent.origin.turn.conversation == conversation
                    && !matches!(subagent.state, SubagentState::Finished { .. })
            })
            .map(|subagent| (subagent.id.report_id(), subagent.request.goal.clone()))
            .collect()
    }

    pub(super) fn connection_reports(&self, connection: ConnectionId) -> ConnectionReports {
        let (sender, receiver) = mpsc::unbounded_channel();
        let sender = Arc::new(sender);
        let mut state = self.0.state.lock().expect("Subagent state");
        state
            .connection_reports
            .retain(|_, sender| sender.strong_count() != 0);
        state
            .connection_reports
            .insert(connection, Arc::downgrade(&sender));
        ConnectionReports {
            _sender: sender,
            receiver,
        }
    }

    fn recent(&self) -> Vec<Subagent> {
        self.0
            .state
            .lock()
            .expect("Subagent state")
            .records
            .iter()
            .rev()
            .take(8)
            .map(|record| record.subagent.clone())
            .collect()
    }

    pub(super) fn reports(&self) -> broadcast::Receiver<SubagentCompletion> {
        self.0.completions.subscribe()
    }

    pub(super) async fn wait_for_idle(&self) -> io::Result<()> {
        let mut state_changed = self.0.state_changed.subscribe();
        loop {
            {
                let state = self.0.state.lock().expect("Subagent state");
                if let ReportCommit::Failed(error) = &state.report_commit {
                    return Err(io::Error::other(error.clone()));
                }
                if state.active.is_empty() {
                    return Ok(());
                }
            }
            wait_for_state_change(&mut state_changed).await;
        }
    }

    async fn accept_and_start(
        self,
        origin: TaskOrigin,
        request: TaskRequest,
        model: DynModel<operation::Completion>,
        mcp: Option<McpConnection>,
    ) -> io::Result<SubagentId> {
        // Dropping the foreground wait detaches the whole admission and launch.
        tokio::task::spawn_blocking(move || {
            let (subagent, cancel) = self.accept(origin, request)?;
            let id = subagent.id.clone();
            // If an explicit stop wins after acceptance, mark_running in execute
            // sees the retired task and exits before calling the model.
            tokio::spawn(rig_run::execute(self, subagent, cancel, model, mcp));
            Ok(id)
        })
        .await
        .map_err(io::Error::other)?
    }

    fn accept(
        &self,
        origin: TaskOrigin,
        request: TaskRequest,
    ) -> io::Result<(Subagent, CancellationToken)> {
        let mut state = self.0.state.lock().expect("Subagent state");
        let subagent = Subagent {
            id: SubagentId(format!("subagent-{}", state.records.len() + 1)),
            origin,
            accepted_at_ms: now_ms(),
            request,
            state: SubagentState::Accepted,
        };
        let mut next = state.records.clone();
        next.push(Record {
            subagent: subagent.clone(),
            unconfirmed: BTreeMap::new(),
        });
        self.save(&mut state, &next)?;
        state.records = next;
        let token = CancellationToken::new();
        state.active.insert(subagent.id.clone(), token.clone());
        if let Some(connection) = subagent.origin.connection {
            let key = (subagent.origin.turn.conversation.clone(), connection);
            let mut active = self
                .0
                .active_connections
                .lock()
                .expect("active Subagent connections");
            *active.entry(key).or_default() += 1;
        }
        tracing::info!(subagent = %subagent.id, conversation = %subagent.origin.turn.conversation, "Task accepted");
        Ok((subagent, token))
    }

    async fn mark_running(&self, id: &SubagentId) -> io::Result<Option<()>> {
        self.update_active(id, |record| {
            record.subagent.state = SubagentState::Running;
            Some(())
        })
        .await
    }

    async fn fence_dispatch(
        &self,
        id: &SubagentId,
        effect: u64,
        operation: ExternalOperation,
    ) -> io::Result<Option<()>> {
        self.update_active(id, |record| {
            // MCP offers no general idempotency contract. Even different arguments could
            // address the same remote operation, so fence that tool for the rest of this task.
            let tool_has_unknown = record
                .subagent
                .request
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
        .await
    }

    async fn confirm_effect(&self, id: &SubagentId, effect: u64) -> io::Result<Option<()>> {
        self.update_active(id, |record| record.unconfirmed.remove(&effect).map(|_| ()))
            .await
    }

    async fn update_active<T>(
        &self,
        id: &SubagentId,
        change: impl FnOnce(&mut Record) -> Option<T>,
    ) -> io::Result<Option<T>> {
        let mut state_changed = self.0.state_changed.subscribe();
        loop {
            {
                let mut state = self.0.state.lock().expect("Subagent state");
                if !state.active.contains_key(id) {
                    return Ok(None);
                }
                if !matches!(state.report_commit, ReportCommit::PendingNatural(_)) {
                    let mut next = state.records.clone();
                    let record = next
                        .iter_mut()
                        .find(|record| &record.subagent.id == id)
                        .expect("active Subagent record");
                    let Some(result) = change(record) else {
                        return Ok(None);
                    };
                    self.save(&mut state, &next)?;
                    state.records = next;
                    return Ok(Some(result));
                }
            }
            wait_for_state_change(&mut state_changed).await;
        }
    }

    pub(super) fn stop(&self, id: &SubagentId) -> io::Result<Option<Subagent>> {
        self.finish(
            id,
            SubagentOutcome::Cancelled {
                summary: "Local subagent execution stopped.".into(),
            },
        )
    }

    fn finish(&self, id: &SubagentId, outcome: SubagentOutcome) -> io::Result<Option<Subagent>> {
        let mut state = self.0.state.lock().expect("Subagent state");
        let Some(index) = state
            .records
            .iter()
            .position(|record| &record.subagent.id == id)
        else {
            return Ok(None);
        };
        if matches!(
            state.records[index].subagent.state,
            SubagentState::Finished { .. }
        ) {
            return Ok(Some(state.records[index].subagent.clone()));
        }
        let cancelled = matches!(outcome, SubagentOutcome::Cancelled { .. });
        let mut next = state.records.clone();
        let completion = next[index].finish(outcome);
        self.save(&mut state, &next)?;
        state.records = next;
        self.publish_report(&mut state, completion, cancelled);
        Ok(Some(state.records[index].subagent.clone()))
    }

    fn save(&self, state: &mut State, next: &[Record]) -> io::Result<()> {
        match &state.report_commit {
            ReportCommit::Idle => (),
            ReportCommit::PendingNatural(_) => {
                return Err(io::Error::other("a Report still needs directory sync"));
            }
            ReportCommit::Failed(error) => return Err(io::Error::other(error.clone())),
        }
        let result = save(&self.0.file, next);
        if let Err(error) = &result
            && UncertainWrite::is(error)
        {
            self.fail_commit(state, io::Error::other(error.to_string()));
        }
        result
    }

    fn fail_commit(&self, state: &mut State, error: io::Error) {
        state.report_commit = ReportCommit::Failed(Arc::new(error));
        self.0.state_changed.send_replace(());
    }

    fn publish_report(&self, state: &mut State, completion: SubagentCompletion, cancelled: bool) {
        let id = &completion.subagent_id;
        let token = state.active.remove(id).expect("active Subagent token");
        if cancelled {
            token.cancel();
        }
        tracing::info!(subagent = %id, report = %completion.report.id.0, "Subagent finished");
        if let Some(connection) = completion.origin.connection {
            // Publish to the inbox before deactivating the connection entry so a
            // Voice turn that sees no active Subagent can already drain the Report.
            if let Some(sender) = state
                .connection_reports
                .get(&connection)
                .and_then(Weak::upgrade)
            {
                let _ = sender.send(completion.clone());
            }
            let key = (completion.origin.turn.conversation.clone(), connection);
            let mut active = self
                .0
                .active_connections
                .lock()
                .expect("active Subagent connections");
            match active.entry(key) {
                Entry::Occupied(count) if *count.get() == 1 => {
                    count.remove();
                }
                Entry::Occupied(mut count) if *count.get() > 1 => *count.get_mut() -= 1,
                _ => {
                    // A leftover entry can only make try_pass_through decline
                    // the fast path and scan the authoritative Subagent records.
                    tracing::error!(subagent = %id, connection = %connection.0,
                        "Missing or zero active connection count on Report publication");
                }
            }
        }
        let _ = self.0.completions.send(completion);
        self.0.state_changed.send_replace(());
    }

    async fn persist_report(
        &self,
        id: &SubagentId,
        token: CancellationToken,
        outcome: SubagentOutcome,
    ) {
        let mut state_changed = self.0.state_changed.subscribe();
        let mut prepared = None;
        let mut delay = Duration::from_millis(100);
        loop {
            let attempt = {
                let mut state = self.0.state.lock().expect("Subagent state");
                match self.try_commit_report(&mut state, id, &outcome, &mut prepared) {
                    Ok(attempt) => attempt,
                    Err(error) => {
                        tracing::error!(subagent = %id, %error, "Subagent report could not be committed");
                        let error =
                            io::Error::other(format!("Could not commit Report for {id}: {error}"));
                        self.fail_commit(&mut state, error);
                        return;
                    }
                }
            };
            match attempt {
                ReportAttempt::Done => return,
                ReportAttempt::WaitForOwner => tokio::select! {
                    _ = token.cancelled() => return,
                    _ = wait_for_state_change(&mut state_changed) => (),
                },
                ReportAttempt::Retry(error) => {
                    tracing::warn!(subagent = %id, %error, "Could not save subagent report");
                    tokio::select! {
                        _ = token.cancelled() => return,
                        _ = tokio::time::sleep(delay) => (),
                    }
                    delay = (delay * 2).min(Duration::from_secs(10));
                }
            }
        }
    }

    fn try_commit_report(
        &self,
        state: &mut State,
        id: &SubagentId,
        outcome: &SubagentOutcome,
        prepared: &mut Option<PreparedReport>,
    ) -> io::Result<ReportAttempt> {
        if matches!(state.report_commit, ReportCommit::Failed(_)) || !state.active.contains_key(id)
        {
            return Ok(ReportAttempt::Done);
        }
        let index = state
            .records
            .iter()
            .position(|record| &record.subagent.id == id)
            .expect("active Subagent record");
        if let ReportCommit::PendingNatural(pending) = &state.report_commit {
            if &pending.completion.subagent_id != id {
                return Ok(ReportAttempt::WaitForOwner);
            }
            return match self.0.file.retry_pending() {
                Ok(()) => {
                    let ReportCommit::PendingNatural(pending) =
                        std::mem::take(&mut state.report_commit)
                    else {
                        unreachable!("owned pending Report");
                    };
                    state.records[index] = pending.record;
                    self.publish_report(state, pending.completion, false);
                    Ok(ReportAttempt::Done)
                }
                Err(RecoveryFailure::DirectorySync(error)) => Ok(ReportAttempt::Retry(error)),
                Err(RecoveryFailure::Frozen(error)) => Err(error),
            };
        }
        let staged = prepared.get_or_insert_with(|| {
            let mut record = state.records[index].clone();
            let completion = record.finish(outcome.clone());
            PreparedReport { record, completion }
        });
        // Rebuild from current records if the last attempt failed before renaming.
        let mut next = state.records.clone();
        next[index].clone_from(&staged.record);
        let bytes = serde_json::to_vec(&next).map_err(io::Error::other)?;
        match self.0.file.replace(&bytes) {
            Ok(()) => {
                let prepared = prepared.take().expect("prepared Report");
                state.records[index] = prepared.record;
                self.publish_report(state, prepared.completion, false);
                Ok(ReportAttempt::Done)
            }
            Err(WriteFailure::BeforeRename(error)) => Ok(ReportAttempt::Retry(error)),
            Err(WriteFailure::DirectorySync(error)) => {
                let prepared = prepared.take().expect("prepared Report");
                state.report_commit = ReportCommit::PendingNatural(Box::new(prepared));
                Ok(ReportAttempt::Retry(error))
            }
            Err(failure @ WriteFailure::Blocked(_)) => Err(failure.into_io()),
        }
    }
}

async fn wait_for_state_change(state_changed: &mut watch::Receiver<()>) {
    state_changed
        .changed()
        .await
        .expect("Subagent owner is alive");
}

fn save(file: &DurableFile, records: &[Record]) -> io::Result<()> {
    let bytes = serde_json::to_vec(records).map_err(io::Error::other)?;
    file.replace_or_restore(&bytes)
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

#[cfg(test)]
mod tests {
    use super::*;
    use rig::{completion::Message, conversation::Conversation};
    use serde_json::json;

    #[test]
    fn legacy_request_and_report_keep_their_ids() {
        let data = tempfile::tempdir().unwrap();
        let message_id = Conversation::default().push(Message::user("Check the archive"));
        let origin = TaskOrigin {
            turn: SourceRef::new(&ConversationId::default(), message_id),
            connection: None,
        };
        let legacy_id = SubagentId("job-1".into());
        let records = json!([{
            "id": legacy_id,
            "origin": origin,
            "accepted_at_ms": 100,
            "handoff": {
                "goal": "Check the archive",
                "verified_facts": [],
                "remaining_work": "Read the station history",
                "unknown_operations": []
            },
            "status": "finished",
            "result": {
                "id": "job-1-result",
                "finished_at_ms": 200,
                "outcome": {"kind": "success", "summary": "Archived reading: 12"},
                "unknown_operations": []
            }
        }]);
        fs::write(data.path().join("voice-jobs.json"), records.to_string()).unwrap();

        let subagents = Subagents::open(data.path()).unwrap();
        let legacy = subagents.lookup(&legacy_id).unwrap();
        assert_eq!(legacy.request.goal, "Check the archive");
        let SubagentState::Finished { report } = &legacy.state else {
            panic!("expected a saved report");
        };
        assert_eq!(report.id.0, "job-1-result");
        assert_eq!(
            report.outcome,
            SubagentOutcome::Success {
                summary: "Archived reading: 12".into()
            }
        );

        let (new, _) = subagents.accept(origin, legacy.request.clone()).unwrap();
        assert_eq!(new.id.0, "subagent-2");
        subagents.stop(&new.id).unwrap();
        drop(subagents);
        let reopened = Subagents::open(data.path()).unwrap();
        assert_eq!(reopened.lookup(&legacy_id), Some(legacy));
    }
}
