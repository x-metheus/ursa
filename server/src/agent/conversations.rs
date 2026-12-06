use std::{
    fmt,
    fs::{self, File, OpenOptions, TryLockError},
    io,
    path::{Path, PathBuf},
    str::FromStr,
};

use rig::{
    completion::Message,
    conversation::{Author, AuthorKind, Conversation, Entry, EntryRef, MessageId, RequestId},
    message::{AssistantContent, UserContent},
};
use rig_memory::{DirStore, Files, SessionError, Store};
use serde::{Deserialize, Serialize};

use super::{
    AgentError,
    background_results::{BackgroundResultId, ResultSegment},
    history_writeback::SettlementId,
    message_history,
    observations::{self, Observation, Observations},
    subagents::SubagentReportId,
};

mod deletion;

const LOG_PREFIX: &str = "conversation-";
const LOG_SUFFIX: &str = ".jsonl";
const SUBAGENT_REPORT_AUTHOR: &str = "ursa-subagent-report";
const SCHEDULED_EXECUTION_AUTHOR: &str = "ursa-scheduled-execution";
const SETTLEMENT_AUTHOR: &str = "ursa-history-settlement";

/// Stable within the single user's data directory and independent of device connections.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct ConversationId(String);

impl Default for ConversationId {
    fn default() -> Self {
        Self("default".into())
    }
}

impl FromStr for ConversationId {
    type Err = io::Error;

    fn from_str(value: &str) -> io::Result<Self> {
        if value.is_empty()
            || value.len() > 64
            || !value.bytes().all(|byte| {
                byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_')
            })
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "conversation ID must be 1–64 lowercase letters, digits, hyphens or underscores",
            ));
        }
        Ok(Self(value.into()))
    }
}

impl TryFrom<String> for ConversationId {
    type Error = io::Error;

    fn try_from(value: String) -> io::Result<Self> {
        value.parse()
    }
}

impl From<ConversationId> for String {
    fn from(id: ConversationId) -> Self {
        id.0
    }
}

impl fmt::Display for ConversationId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(formatter)
    }
}

impl ConversationId {
    fn log_name(&self) -> String {
        format!("{LOG_PREFIX}{self}")
    }
}

/// A reference to one original entry in the user's Rig sessions.
#[derive(Clone, Debug, Deserialize, Eq, Hash, PartialEq, Serialize)]
pub struct SourceRef {
    pub conversation: ConversationId,
    pub message_id: MessageId,
}

impl SourceRef {
    pub(super) fn new(conversation: &ConversationId, message_id: MessageId) -> Self {
        Self {
            conversation: conversation.clone(),
            message_id,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize)]
pub struct Original {
    pub source: SourceRef,
    pub message: Message,
    /// The result whose automatic delivery generated this Message History entry.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub background_result: Option<BackgroundResultId>,
}

impl Original {
    fn from_entry(conversation: &ConversationId, entry: EntryRef<'_>) -> Self {
        Self {
            source: SourceRef::new(conversation, entry.id),
            message: entry.message.clone(),
            background_result: entry.author.and_then(background_result_id),
        }
    }
}

// Separate author namespaces let each result kind keep its original ID verbatim.
fn background_result_author(result: &BackgroundResultId) -> Author {
    let (name, id) = match result {
        BackgroundResultId::SubagentReport(id) => (SUBAGENT_REPORT_AUTHOR, id.0.clone()),
        BackgroundResultId::ScheduledExecution(id) => (SCHEDULED_EXECUTION_AUTHOR, id.to_string()),
    };
    Author {
        request: Some(RequestId(id)),
        ..Author::plugin(name)
    }
}

fn background_result_id(author: &Author) -> Option<BackgroundResultId> {
    let AuthorKind::Plugin(name) = &author.kind else {
        return None;
    };
    let RequestId(id) = author.request.as_ref()?;
    match name.as_str() {
        SUBAGENT_REPORT_AUTHOR => Some(BackgroundResultId::SubagentReport(SubagentReportId(
            id.clone(),
        ))),
        SCHEDULED_EXECUTION_AUTHOR => id.parse().ok().map(BackgroundResultId::ScheduledExecution),
        _ => None,
    }
}

/// Message History lives solely in Rig's logs. The Agent owns its mutations.
#[derive(Clone)]
pub(super) struct Sessions {
    store: DirStore,
    root: PathBuf,
}

/// Keeps visible originals stable across work that depends on them.
pub(super) struct VisibleConversations {
    sessions: Sessions,
    _visibility: File,
}

/// Holds one Conversation's write ownership and the visibility of all its inputs.
pub(super) struct ConversationWriter {
    id: ConversationId,
    visible: VisibleConversations,
    _writer: File,
    history: Conversation,
}

impl Sessions {
    pub(super) fn open(data_dir: &Path) -> Result<Self, SessionError> {
        let sessions = Self::peek(data_dir.join("voice-sessions"))?;
        fs::create_dir_all(sessions.turn_locks())?;
        fs::create_dir_all(sessions.observation_locks())?;
        open_or_create_lock_file(&sessions.visibility_lock())?;
        Ok(sessions)
    }

    /// A read-only view of the same store. Unlike `open`, nothing is created.
    pub(super) fn peek(root: impl Into<PathBuf>) -> Result<Self, SessionError> {
        let root = root.into();
        Ok(Self {
            store: DirStore::open(&root)?,
            root,
        })
    }

    fn turn_locks(&self) -> PathBuf {
        self.root.join("turn-locks")
    }

    /// The store directory, which identifies this deployment's sessions to a cache.
    pub(super) fn root(&self) -> &Path {
        &self.root
    }

    /// The log file Rig keeps a session's Message History in.
    ///
    /// Only a cache version stamp reads this layout; every read and write still
    /// goes through [`Sessions::load`] and [`Sessions::save`].
    pub(super) fn log_path(&self, id: &ConversationId) -> PathBuf {
        // Rig's directory store keeps logs in `logs/{name}.jsonl`.
        self.root
            .join("logs")
            .join(format!("{}{LOG_SUFFIX}", id.log_name()))
    }

    /// The path of a name passed to [`Sessions::store`] file reads and writes.
    pub(super) fn file_path(&self, name: &str) -> PathBuf {
        // Rig's directory store keeps other files in `files/{name}`.
        self.root.join("files").join(name)
    }

    fn observation_locks(&self) -> PathBuf {
        self.root.join("observation-locks")
    }

    fn visibility_lock(&self) -> PathBuf {
        self.root.join("visibility.lock")
    }

    // Rig guards individual writes. Hold ownership across the whole turn or deletion.
    pub(super) fn lock_turn(&self, id: &ConversationId) -> io::Result<File> {
        let file = open_or_create_lock_file(&self.turn_locks().join(format!("{id}.lock")))?;
        lock_file(file, false)
    }

    pub(super) fn lock_observations(&self, id: &ConversationId) -> io::Result<File> {
        let file = open_or_create_lock_file(&self.observation_locks().join(format!("{id}.lock")))?;
        lock_file(file, false)
    }

    // Separate from writer ownership so a turn may call Recall while holding its turn lock.
    pub(super) fn lock_visibility(&self, shared: bool) -> io::Result<File> {
        let file = OpenOptions::new()
            .read(true)
            .write(!shared)
            .open(self.visibility_lock())?;
        lock_file(file, shared)
    }

    pub(super) fn visible(&self) -> io::Result<VisibleConversations> {
        Ok(VisibleConversations {
            sessions: self.clone(),
            _visibility: self.lock_visibility(true)?,
        })
    }

    pub(super) fn writer(&self, id: ConversationId) -> Result<ConversationWriter, AgentError> {
        self.writer_from(id, |sessions, id| Ok((sessions.load(id)?, ())))
            .map(|(writer, ())| writer)
    }

    /// Load or revalidate a snapshot only after taking write and visibility ownership.
    pub(super) fn writer_from<T>(
        &self,
        id: ConversationId,
        load: impl FnOnce(&Self, &ConversationId) -> Result<(Conversation, T), AgentError>,
    ) -> Result<(ConversationWriter, T), AgentError> {
        let writer = self.lock_turn(&id)?;
        let visible = self.visible()?;
        if self.pending_deletion(&id)?.is_some() {
            return Err(unfinished_deletion());
        }
        let (history, state) = load(self, &id)?;
        Ok((
            ConversationWriter {
                id,
                visible,
                _writer: writer,
                history,
            },
            state,
        ))
    }

    pub(super) fn history(&self, id: &ConversationId) -> Result<Vec<Original>, AgentError> {
        Ok(originals(id, &self.visible()?.required(id)?).collect())
    }

    pub(super) fn original(&self, source: &SourceRef) -> Result<Option<Original>, AgentError> {
        let visible = self.visible()?;
        let history = visible.required(&source.conversation)?;
        Ok(original(&history, source))
    }

    pub(super) fn observations(&self, id: &ConversationId) -> Result<Vec<Observation>, AgentError> {
        let visible = self.visible()?;
        let history = visible.required(id)?;
        Ok(Observations::load(self, id, &history)?.into_public())
    }

    pub(super) async fn delete_message(
        &self,
        source: SourceRef,
        observer: &rig::Agent,
    ) -> Result<bool, AgentError> {
        let sessions = self.clone();
        let deletion =
            tokio::task::spawn_blocking(move || deletion::Deletion::begin(sessions, source))
                .await??;
        let Some(mut deletion) = deletion else {
            return Ok(false);
        };
        deletion.rebuild_observations(observer).await?;
        tokio::task::spawn_blocking(move || deletion.finish()).await??;
        Ok(true)
    }

    pub(super) fn read_observations(&self, id: &ConversationId) -> io::Result<Vec<u8>> {
        self.store.read_file(&observations::file(id))
    }

    pub(super) fn write_observations(&self, id: &ConversationId, bytes: &[u8]) -> io::Result<()> {
        self.store.write_file(&observations::file(id), bytes)
    }

    /// Read and validate the Rig log for a protected reader or a discardable cache candidate.
    pub(super) fn load(&self, id: &ConversationId) -> Result<Conversation, AgentError> {
        let history = rig_memory::load(&self.store, &id.log_name())?;
        message_history::validate(&history)?;
        Ok(history)
    }

    fn conversations(&self) -> io::Result<Vec<ConversationId>> {
        self.store
            .logs()?
            .iter()
            .filter_map(|name| name.strip_prefix(LOG_PREFIX))
            .map(str::parse)
            .collect()
    }
}

impl VisibleConversations {
    fn required(&self, id: &ConversationId) -> Result<Conversation, AgentError> {
        self.snapshot(id)?.ok_or_else(unfinished_deletion)
    }

    pub(super) fn snapshot(&self, id: &ConversationId) -> Result<Option<Conversation>, AgentError> {
        if self.sessions.pending_deletion(id)?.is_some() {
            return Ok(None);
        }
        self.sessions.load(id).map(Some)
    }

    pub(super) fn includes(
        &self,
        id: &ConversationId,
        history: &Conversation,
    ) -> Result<bool, AgentError> {
        Ok(self
            .snapshot(id)?
            .is_some_and(|current| current.lineage() == history.lineage()))
    }

    pub(super) fn original(&self, source: &SourceRef) -> Result<Option<Original>, AgentError> {
        Ok(self
            .snapshot(&source.conversation)?
            .and_then(|history| original(&history, source)))
    }

    pub(super) fn originals(&self) -> Result<Vec<Original>, AgentError> {
        let mut result = Vec::new();
        for id in self.sessions.conversations()? {
            if let Some(history) = self.snapshot(&id)? {
                result.extend(originals(&id, &history));
            }
        }
        Ok(result)
    }
}

impl ConversationWriter {
    pub(super) fn id(&self) -> &ConversationId {
        &self.id
    }

    pub(super) fn sessions(&self) -> &Sessions {
        &self.visible.sessions
    }

    pub(super) fn history(&self) -> &Conversation {
        &self.history
    }

    pub(super) fn into_visible(self) -> VisibleConversations {
        self.visible
    }

    pub(super) fn save_input(&mut self, input: Message) -> Result<SourceRef, AgentError> {
        let id = self.history.push(input);
        self.save()?;
        Ok(SourceRef::new(&self.id, id))
    }

    pub(super) fn save_reply(
        &mut self,
        messages: Vec<Message>,
        acknowledgment: Option<&str>,
    ) -> Result<(), AgentError> {
        self.history.extend(messages);
        if let Some(text) = acknowledgment {
            self.history.push(Message::assistant(text));
        }
        message_history::validate(&self.history)?;
        self.save()
    }

    /// Apply one observed segment or tool batch under the Conversation writer lock.
    pub(super) fn save_settlement(
        &mut self,
        id: &SettlementId,
        messages: &[Message],
    ) -> Result<bool, AgentError> {
        if self.history.index_of(id.input().message_id).is_none() {
            return Ok(false);
        }
        let author = Author {
            request: Some(RequestId(id.storage_key())),
            ..Author::plugin(SETTLEMENT_AUTHOR)
        };
        if self
            .history
            .entries()
            .any(|entry| entry.author == Some(&author))
        {
            return Ok(false);
        }
        // One Rig change keeps the call and result together even if the log append is torn.
        let end = self.history.messages().len();
        let entries = messages
            .iter()
            .map(|message| Entry::new(message.clone()).by(author.clone()));
        self.history.splice(end..end, entries, author.clone());
        message_history::validate(&self.history)?;
        self.save()?;
        Ok(true)
    }

    /// Store each generated result once per Conversation using its stable origin ID.
    pub(super) fn save_background<'a>(
        &mut self,
        segments: impl IntoIterator<Item = &'a ResultSegment>,
    ) -> Result<(), AgentError> {
        let mut appended = false;
        for segment in segments {
            let author = background_result_author(&segment.id);
            let already_saved = self.history.entries().any(|entry| {
                entry.author.is_some_and(|saved| {
                    saved.kind == author.kind && saved.request == author.request
                })
            });
            if !already_saved {
                self.history
                    .push(Entry::new(Message::assistant(segment.text.clone())).by(author));
                appended = true;
            }
        }
        if appended {
            self.save()?;
        }
        Ok(())
    }

    fn save(&mut self) -> Result<(), AgentError> {
        Ok(rig_memory::save(
            &self.visible.sessions.store,
            &self.id.log_name(),
            &mut self.history,
        )?)
    }
}

fn unfinished_deletion() -> AgentError {
    io::Error::other("this conversation has an unfinished message deletion").into()
}

fn originals<'a>(
    id: &'a ConversationId,
    history: &'a Conversation,
) -> impl Iterator<Item = Original> + 'a {
    history
        .entries()
        .map(|entry| Original::from_entry(id, entry))
}

fn original(history: &Conversation, source: &SourceRef) -> Option<Original> {
    history
        .entries()
        .find(|entry| entry.id == source.message_id)
        .map(|entry| Original::from_entry(&source.conversation, entry))
}

fn open_or_create_lock_file(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)
}

fn lock_file(file: File, shared: bool) -> io::Result<File> {
    let result = if shared {
        file.try_lock_shared()
    } else {
        file.try_lock()
    };
    match result {
        Ok(()) => Ok(file),
        Err(TryLockError::WouldBlock) => Err(io::Error::new(
            io::ErrorKind::WouldBlock,
            "Agent memory is busy",
        )),
        Err(TryLockError::Error(error)) => Err(error),
    }
}

/// Text usable as data by the observer and by Recall. Provider reasoning and
/// opaque wire items stay out of their requests.
pub(super) fn searchable_text(message: &Message) -> String {
    match message {
        Message::User { content } => content
            .iter()
            .filter_map(|part| match part {
                UserContent::Text(text) => Some(text.text.clone()),
                UserContent::ToolResult(result) => {
                    let output: Vec<_> = result
                        .content
                        .iter()
                        .filter_map(|item| {
                            item.as_text()
                                .map(str::to_owned)
                                .or_else(|| item.as_json().map(ToString::to_string))
                        })
                        .collect();
                    Some(format!("{}: {}", result.name, output.join("\n")))
                }
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Message::Assistant(assistant) => assistant
            .content
            .iter()
            .filter_map(|part| match part {
                AssistantContent::Text(text) => Some(text.text.clone()),
                AssistantContent::ToolCall(call) => Some(format!(
                    "{} {}",
                    call.function.name,
                    serde_json::to_string(&call.function.arguments).expect("JSON arguments")
                )),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Message::System { .. } => String::new(),
    }
}

pub(super) fn text_chunks(text: &str, max_bytes: usize) -> impl Iterator<Item = &str> {
    let mut remaining = text;
    std::iter::from_fn(move || {
        if remaining.is_empty() {
            return None;
        }
        let (chunk, tail) = remaining.split_at(remaining.floor_char_boundary(max_bytes));
        remaining = tail;
        Some(chunk)
    })
}
