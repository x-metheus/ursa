//! Formal messages projected from the one authoritative 原话 store.
//!
//! Sources and acknowledged segments already commit in one SQLite transaction.
//! Projecting those rows avoids a duplicate transcript and preserves the append
//! contract: one segment, source bookkeeping and the commit sequence only.

pub(crate) mod range;
pub(crate) mod window;
pub use range::{HistoryFragment, HistoryRangeCursor, HistoryRangePage};
pub use window::{
    HistoryBoundary, HistorySelection, HistoryWindow, UnconfirmedCall, UnconfirmedCalls,
};

use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::{MemorySource, MemoryStore, SourceState, Value, invalid, json};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "channel", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum ExecutionOrigin {
    Job {
        id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_source_id: Option<String>,
    },
    Scheduled {
        id: String,
        revision: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        parent_source_id: Option<String>,
    },
}

impl ExecutionOrigin {
    pub(crate) fn parent_source_id(&self) -> Option<&str> {
        match self {
            Self::Job {
                parent_source_id, ..
            }
            | Self::Scheduled {
                parent_source_id, ..
            } => parent_source_id.as_deref(),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct ToolScope {
    pub(crate) source_id: String,
    pub(crate) run: u64,
    pub(crate) epoch: u64,
}

#[derive(Clone, Debug)]
pub(crate) enum ToolEvent {
    Request {
        call_id: String,
        tool: String,
        arguments: Value,
    },
    Finish {
        call_id: String,
        outcome: HistoryOutcome,
    },
}

/// How a recorded tool call ended.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum HistoryOutcome {
    /// The tool returned a result.
    Succeeded { result: Value },
    /// The tool failed; `error` is the host's error report.
    Failed { error: Value },
    /// The call was cancelled; `external_effects` says what it may have done.
    Cancelled { external_effects: String },
}

/// A Working Memory snapshot a tool call carried.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WorkingMemoryRef {
    pub resource: String,
    pub version: u64,
}

/// What a tool call actually read, supplied by the host that served it. This is
/// the only dependency the store may use to remove a tool pair when its source
/// or its Working Memory snapshot is forgotten. It is never inferred from the
/// stored payload, so an unrelated external result that merely quotes an id is
/// preserved, and a genuine read is removed whatever shape its output took.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ToolRefs {
    /// Sources the host projected or read for this call.
    pub sources: Vec<String>,
    /// The Working Memory snapshot this call carried, if any.
    pub working_memory: Option<WorkingMemoryRef>,
}

impl ToolRefs {
    /// Whether the call read no source and no Working Memory snapshot.
    pub fn is_empty(&self) -> bool {
        self.sources.is_empty() && self.working_memory.is_none()
    }

    /// Adds one source the host read for this call.
    pub fn source(mut self, id: impl Into<String>) -> Self {
        self.sources.push(id.into());
        self
    }

    /// Records the Working Memory snapshot the call carried.
    pub fn working_memory(mut self, resource: impl Into<String>, version: u64) -> Self {
        self.working_memory = Some(WorkingMemoryRef {
            resource: resource.into(),
            version,
        });
        self
    }
}

/// Host-only access to formal messages. Source and forget epoch are captured
/// by the server; writing facts never grants permission to execute a tool.
#[derive(Clone, Default)]
pub struct MessageHistory {
    run: u64,
    source_id: Option<String>,
    legacy: bool,
    handler: Option<HistoryCall>,
    selected_snapshot: Option<Arc<HistoryWindow>>,
    observation_selected: bool,
    explicit_selection: bool,
}

type HistoryCall =
    Arc<dyn Fn(u64, HistoryCommand) -> crate::BoxFuture<Result<Value, String>> + Send + Sync>;

pub(crate) enum HistoryCommand {
    Read { after: Option<Value>, limit: usize },
    Window(HistorySelection, bool),
    ReadRanges(Option<HistoryBoundary>, usize),
    ReadMessage(String, Option<HistoryRangeCursor>, usize),
    Write(ToolEvent, ToolRefs),
}

impl std::fmt::Debug for MessageHistory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MessageHistory")
    }
}

impl MessageHistory {
    pub(crate) fn with_selected_snapshot(mut self, snapshot: HistoryWindow) -> Self {
        self.selected_snapshot = Some(Arc::new(snapshot));
        self.observation_selected = true;
        self.explicit_selection = false;
        self
    }

    pub(crate) fn with_selection_from(mut self, other: &Self) -> Self {
        self.selected_snapshot = other.selected_snapshot.clone();
        self.observation_selected = other.observation_selected;
        self.explicit_selection = other.explicit_selection;
        self
    }

    /// Whether the host's default history selection is still in effect.
    pub fn uses_default_window(&self) -> bool {
        self.observation_selected && !self.explicit_selection
    }

    /// Whether this history was selected for the observation request.
    pub fn observation_selected(&self) -> bool {
        self.observation_selected
    }

    pub(crate) fn from_handler(
        source_id: Option<String>,
        legacy: bool,
        handler: impl Fn(u64, HistoryCommand) -> crate::BoxFuture<Result<Value, String>>
        + Send
        + Sync
        + 'static,
    ) -> Self {
        Self {
            run: 0,
            source_id,
            legacy,
            handler: Some(Arc::new(handler)),
            selected_snapshot: None,
            observation_selected: false,
            explicit_selection: false,
        }
    }

    /// Bind the runtime owner's identity. Zero is an unbound reader and is
    /// rejected by writes. The source and epoch remain immutable.
    pub fn for_run(&self, run: u64) -> Self {
        Self {
            run,
            ..self.clone()
        }
    }

    /// Snapshot pagination: an intervening commit requires a fresh first page.
    /// Page count and serialized response are bounded by server policy.
    pub async fn page(&self, after: Option<Value>, limit: usize) -> Result<Value, String> {
        self.call(HistoryCommand::Read { after, limit }).await
    }

    /// Read a bounded incremental range without activating its candidate.
    pub async fn read_ranges(
        &self,
        after: Option<HistoryBoundary>,
        max_tokens: usize,
    ) -> Result<HistoryRangePage, String> {
        let value = self
            .call(HistoryCommand::ReadRanges(after, max_tokens))
            .await?;
        serde_json::from_value(value).map_err(|e| e.to_string())
    }

    /// Read one message independently of global observation coverage.
    pub async fn read_message(
        &self,
        message_id: &str,
        after: Option<&HistoryRangeCursor>,
        max_tokens: usize,
    ) -> Result<HistoryRangePage, String> {
        let value = self
            .call(HistoryCommand::ReadMessage(
                message_id.into(),
                after.cloned(),
                max_tokens,
            ))
            .await?;
        serde_json::from_value(value).map_err(|e| e.to_string())
    }

    /// Selected request snapshot, if loaded by PromptView.
    pub fn selected_snapshot(&self) -> Option<&Arc<HistoryWindow>> {
        self.selected_snapshot.as_ref()
    }

    /// Reads the formal message window the selection names.
    pub async fn window(&self, selection: HistorySelection) -> Result<HistoryWindow, String> {
        self.load_window(selection, false).await
    }

    async fn load_window(
        &self,
        selection: HistorySelection,
        exclude_current_user: bool,
    ) -> Result<HistoryWindow, String> {
        let value = self
            .call(HistoryCommand::Window(selection, exclude_current_user))
            .await?;
        serde_json::from_value(value).map_err(|e| e.to_string())
    }

    /// Durably save a request. False means that identity already exists and
    /// must never be interpreted as permission to execute the call again.
    pub async fn request(
        &self,
        call_id: &str,
        tool: &str,
        arguments: Value,
    ) -> Result<bool, String> {
        self.request_with_refs(call_id, tool, arguments, ToolRefs::default())
            .await
    }

    /// Record a request together with what the host actually read for it.
    pub async fn request_with_refs(
        &self,
        call_id: &str,
        tool: &str,
        arguments: Value,
        refs: ToolRefs,
    ) -> Result<bool, String> {
        let saved = self
            .call(HistoryCommand::Write(
                ToolEvent::Request {
                    call_id: call_id.into(),
                    tool: tool.into(),
                    arguments,
                },
                refs,
            ))
            .await?;
        saved
            .get("created")
            .and_then(Value::as_bool)
            .ok_or_else(|| "invalid tool history acknowledgement".into())
    }

    /// Save the actual terminal fact. Failure here does not imply that an
    /// external effect did not happen and must never trigger tool execution.
    pub async fn finish(&self, call_id: &str, outcome: HistoryOutcome) -> Result<(), String> {
        self.finish_with_refs(call_id, outcome, ToolRefs::default())
            .await
    }

    /// Record the terminal fact together with what the host actually read.
    pub async fn finish_with_refs(
        &self,
        call_id: &str,
        outcome: HistoryOutcome,
        refs: ToolRefs,
    ) -> Result<(), String> {
        self.call(HistoryCommand::Write(
            ToolEvent::Finish {
                call_id: call_id.into(),
                outcome,
            },
            refs,
        ))
        .await
        .map(|_| ())
    }

    /// Host-only source metadata; this is neither a model parameter nor permission.
    pub fn source_id(&self) -> Option<&str> {
        self.source_id.as_deref()
    }

    /// Whether the backing store predates formal message history.
    pub fn is_legacy(&self) -> bool {
        self.legacy
    }

    async fn call(&self, command: HistoryCommand) -> Result<Value, String> {
        let handler = self
            .handler
            .as_ref()
            .ok_or_else(|| "message history scope is unavailable".to_string())?;
        handler(self.run, command).await
    }
}

impl crate::PromptView {
    /// Replaces the request's formal history with the selected window.
    pub async fn load_history(mut self, selection: HistorySelection) -> Result<Self, String> {
        let mut history = self.memory.history();
        history.selected_snapshot = Some(Arc::new(history.load_window(selection, true).await?));
        history.explicit_selection = true;
        self.memory = self.memory.with_history(history);
        Ok(self)
    }

    /// The same source/epoch-bound capability carried by MemoryTools into the
    /// host ToolContext. It is not a model-facing tool or an instruction.
    pub fn history(&self) -> MessageHistory {
        self.memory.history()
    }
}

impl MemoryStore {
    pub(crate) async fn execution_history(
        self: &Arc<Self>,
        origin: ExecutionOrigin,
        expected_epoch: u64,
    ) -> Result<MessageHistory, String> {
        let jobs = self.jobs.lock().expect("jobs").clone();
        let _commit = match &jobs {
            Some(jobs) => Some(jobs.lock_memory_commit().await),
            None => None,
        };
        let mut doc = self.doc.lock().await;
        let _text = self.text_commit.lock().expect("memory text");
        if !self.direct.accepts_tool_facts() {
            return Err("message history write scope is unavailable".into());
        }
        if doc.pending_forget.is_some()
            || doc.forget_recovery_marker
            || jobs
                .as_ref()
                .is_some_and(|jobs| jobs.has_incomplete_forget())
        {
            return Err(
                "memory forget recovery is incomplete; execution history was not saved".into(),
            );
        }
        super::forget::recover(self, &mut doc)
            .map_err(|e| format!("memory recovery failed: {e}"))?;
        if doc.generation != expected_epoch {
            return Err("message history scope is stale".into());
        }
        if origin
            .parent_source_id()
            .is_some_and(|parent| !doc.sources.iter().any(|source| source.id == parent))
        {
            return Err("execution history parent source is stale or missing".into());
        }
        self.store.retry().map_err(|e| e.to_string())?;
        if !self.store.supports_history().map_err(|e| e.to_string())? {
            return Ok(self.history_for(None, expected_epoch).for_run(1));
        }
        let mut next = doc.clone();
        let id = format!("source-{}", next.next_id);
        next.next_id = next
            .next_id
            .checked_add(1)
            .ok_or_else(|| "memory ID exhausted".to_string())?;
        next.sources.push(MemorySource {
            id: id.clone(),
            at_ms: (self.clock)(),
            heard: String::new(),
            reply: String::new(),
            revision: 1,
            state: SourceState::Completed,
            segments: Vec::new(),
            job: None,
            jobs: Vec::new(),
        });
        // Coverage here applies only to the empty 原话, not to tool parts.
        next.observed.insert(id.clone());
        self.store
            .commit_execution(&mut doc, next, &id, &origin, expected_epoch)
            .map_err(|e| e.to_string())?;
        Ok(self.history_for(Some(id), expected_epoch).for_run(1))
    }

    pub(crate) async fn source_exists_at_epoch(
        &self,
        source: &str,
        epoch: u64,
    ) -> Result<bool, String> {
        let doc = self.doc.lock().await;
        if doc.generation != epoch || doc.pending_forget.is_some() || doc.forget_recovery_marker {
            return Err("forget continuation is stale".into());
        }
        Ok(doc.sources.iter().any(|item| item.id == source))
    }

    /// Test-only convenience wrapper; production recall/forget goes through
    /// [`Self::record_tool_with_refs`] with the refs the host actually read.
    #[cfg(test)]
    pub(crate) async fn record_tool(
        &self,
        scope: &ToolScope,
        event: ToolEvent,
    ) -> Result<Value, String> {
        self.record_tool_with_refs(scope, event, ToolRefs::default())
            .await
    }

    /// Record a tool fact together with what the host actually read for it.
    pub(crate) async fn record_tool_with_refs(
        &self,
        scope: &ToolScope,
        event: ToolEvent,
        refs: ToolRefs,
    ) -> Result<Value, String> {
        let jobs = self.jobs.lock().expect("jobs").clone();
        let _commit = match &jobs {
            Some(jobs) => Some(jobs.lock_memory_commit().await),
            None => None,
        };
        let mut doc = self.doc.lock().await;
        let _text = self.text_commit.lock().expect("memory text");
        // Finish any recorded memory forget before judging the state. A tool pair
        // is host truth about what this run actually did, so it is recorded while
        // the paired Job hold keeps new dispatch and old results closed; refusing
        // it would abort the very turn that has to report the failed forget. The
        // direct registry's own `valid()` is what closes old results and new
        // dispatch, so this write does not need that latch.
        super::forget::recover(self, &mut doc)
            .map_err(|e| format!("memory recovery failed: {e}"))?;
        if !self.direct.accepts_history_facts() {
            return Err("message history write scope is unavailable".into());
        }
        if doc.pending_forget.is_some() || doc.forget_recovery_marker {
            return Err("memory forget recovery is incomplete; tool history was not saved".into());
        }
        if doc.generation != scope.epoch
            || !doc
                .sources
                .iter()
                .any(|source| source.id == scope.source_id)
        {
            return Err("tool history source or epoch is stale".into());
        }
        if scope.run == 0 || scope.run > i64::MAX as u64 {
            return Err("invalid tool run".into());
        }
        let (call_id, tool) = match &event {
            ToolEvent::Request { call_id, tool, .. } => (call_id, Some(tool)),
            ToolEvent::Finish { call_id, .. } => (call_id, None),
        };
        if call_id.is_empty()
            || call_id.len() > 512
            || tool.is_some_and(|s| s.is_empty() || s.len() > 512)
        {
            return Err("invalid tool call identity or name".into());
        }
        self.store.retry().map_err(|e| e.to_string())?;
        let phase = match event {
            ToolEvent::Request { .. } => "request",
            ToolEvent::Finish { .. } => "result",
        };
        let (created, status) = self.store.record_tool(scope, &event, (self.clock)(), &refs).map_err(|error| {
            let sqlite_code = error.get_ref().and_then(|source| source.downcast_ref::<rusqlite::Error>()).and_then(rusqlite::Error::sqlite_error_code);
            tracing::warn!(event="tool_history_write_failed", component="message_history", source_id=%scope.source_id, run=scope.run, call_id=%call_id, phase, io_kind=?error.kind(), ?sqlite_code, "tool message persistence failed");
            format!("tool history persistence failed: {error}; external effects may already have occurred")
        })?;
        Ok(json!({"created": created, "status": status}))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Position {
    pub(super) sequence: u64,
    pub(super) source: u64,
    pub(super) message: u8,
}

impl Position {
    pub(super) fn valid(self) -> bool {
        self.sequence > 0
            && self.sequence <= i64::MAX as u64
            && self.source > 0
            && self.source <= i64::MAX as u64
            && self.message <= 3
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Cursor {
    pub(super) position: Position,
    pub(super) snapshot: u64,
}

impl Cursor {
    pub(super) fn valid(self) -> bool {
        self.position.valid() && self.snapshot > 0 && self.snapshot <= i64::MAX as u64
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Role {
    User,
    Assistant,
    Tool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub(super) struct Message {
    id: String,
    source_id: String,
    position: Position,
    role: Role,
    at_ms: u64,
    revision: u64,
    source_state: SourceState,
    parts: Vec<Part>,
    #[serde(skip_serializing_if = "Option::is_none")]
    job: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    jobs: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin: Option<ExecutionOrigin>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
enum Part {
    Text(TextPart),
    Tool(Value),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct TextPart {
    text: String,
    at_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    playback_id: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    jobs: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    #[serde(default)]
    result_prefixes: Vec<String>,
}

/// A model-visible page value. Legacy generated prefixes attribute old
/// playback; they are not additional heard words or model metadata, so the
/// page drops them exactly like the range reader. Coverage fingerprints still
/// read the stored part, which keeps the field.
pub(super) fn page_value(message: &Message) -> Result<Value, String> {
    let mut value = serde_json::to_value(message).map_err(|error| error.to_string())?;
    if let Some(parts) = value["parts"].as_array_mut() {
        for part in parts {
            if let Some(object) = part.as_object_mut() {
                object.remove("result_prefixes");
            }
        }
    }
    Ok(value)
}

pub(super) struct ToolMessage {
    pub(super) origin: Option<ExecutionOrigin>,
    pub(super) run: u64,
    pub(super) call_id: String,
    pub(super) tool: String,
    pub(super) arguments: Value,
    pub(super) outcome: HistoryOutcome,
    pub(super) sequence: u64,
    pub(super) at_ms: u64,
}

impl Message {
    pub(super) fn from_source(
        source: MemorySource,
        role: Role,
        sequence: u64,
    ) -> std::io::Result<Self> {
        let number = source
            .id
            .strip_prefix("source-")
            .and_then(|number| number.parse::<u64>().ok())
            .filter(|number| *number > 0 && *number <= i64::MAX as u64)
            .ok_or_else(|| invalid("message history source has no stable sequence"))?;
        let (suffix, message, parts) = match role {
            Role::User if !source.heard.is_empty() => (
                "user",
                0,
                vec![Part::Text(TextPart {
                    text: source.heard,
                    at_ms: source.at_ms,
                    playback_id: None,
                    jobs: None,
                    result_prefixes: Vec::new(),
                })],
            ),
            Role::Assistant if !source.reply.is_empty() => (
                "assistant",
                1,
                source
                    .segments
                    .into_iter()
                    .map(|segment| {
                        Part::Text(TextPart {
                            text: segment.text,
                            at_ms: segment.at_ms,
                            playback_id: segment.playback_id,
                            jobs: segment.jobs,
                            result_prefixes: segment.result_prefixes,
                        })
                    })
                    .collect(),
            ),
            _ => return Err(invalid("message history entry has no recorded content")),
        };
        Ok(Self {
            id: format!("{}:{suffix}", source.id),
            source_id: source.id,
            position: Position {
                sequence,
                source: number,
                message,
            },
            role,
            at_ms: match parts.first() {
                Some(Part::Text(part)) => part.at_ms,
                _ => source.at_ms,
            },
            revision: source.revision,
            source_state: source.state,
            parts,
            job: source.job,
            jobs: source.jobs,
            origin: None,
        })
    }

    pub(super) fn from_tool(
        source: MemorySource,
        record: ToolMessage,
        result: bool,
    ) -> std::io::Result<Self> {
        let ToolMessage {
            origin,
            run,
            call_id,
            tool,
            arguments,
            outcome,
            sequence,
            at_ms,
        } = record;
        let number = source
            .id
            .strip_prefix("source-")
            .and_then(|n| n.parse::<u64>().ok())
            .filter(|n| *n > 0 && *n <= i64::MAX as u64)
            .ok_or_else(|| invalid("message history source has no stable sequence"))?;
        let call_hex: String = call_id
            .as_bytes()
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        let pair_id = format!("{}:{run}:{call_hex}", source.id);
        let part = if result {
            json!({"type":"tool_result", "pair_id":pair_id, "call_id":call_id, "tool":tool, "outcome":outcome, "delivery":"not_spoken"})
        } else {
            json!({"type":"tool_call", "pair_id":pair_id, "call_id":call_id, "tool":tool, "arguments":arguments, "delivery":"not_spoken"})
        };
        Ok(Self {
            id: format!("{pair_id}:{}", if result { "result" } else { "call" }),
            source_id: source.id,
            position: Position {
                sequence,
                source: number,
                message: if result { 3 } else { 2 },
            },
            role: if result { Role::Tool } else { Role::Assistant },
            at_ms,
            revision: 1,
            source_state: source.state,
            parts: vec![Part::Tool(part)],
            job: match &origin {
                Some(ExecutionOrigin::Job { id, .. }) => Some(id.clone()),
                _ => source.job,
            },
            jobs: source.jobs,
            origin,
        })
    }

    pub(super) fn position(&self) -> Position {
        self.position
    }
}

#[cfg(test)]
mod metadata_tests {
    use super::*;

    #[tokio::test]
    async fn message_history_source_metadata_survives_run_binding() {
        let unavailable = MessageHistory::default();
        assert_eq!(unavailable.source_id(), None);
        assert!(!unavailable.is_legacy());
        assert!(unavailable.for_run(1).page(None, 1).await.is_err());

        let history = MessageHistory::from_handler(Some("source-1".into()), true, |run, _| {
            Box::pin(async move { Ok(json!({"run": run})) })
        });
        let bound = history.for_run(7);
        assert_eq!(history.source_id(), Some("source-1"));
        assert_eq!(bound.source_id(), history.source_id());
        assert!(bound.is_legacy());
        assert_eq!(bound.page(None, 1).await.unwrap()["run"], 7);
    }
}

#[cfg(test)]
mod tests;
