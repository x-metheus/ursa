use std::{
    fmt,
    fs::{self, File, OpenOptions, TryLockError},
    io,
    path::{Path, PathBuf},
    str::FromStr,
};

use rig::{
    completion::Message,
    conversation::{Conversation, MessageId},
    message::{AssistantContent, UserContent},
};
use rig_memory::{DirStore, SessionError, Store};
use serde::{Deserialize, Serialize};

const LOG_PREFIX: &str = "conversation-";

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
    pub(super) fn log_name(&self) -> String {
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
}

/// Message History lives solely in Rig's logs. The Agent owns its mutations.
#[derive(Clone)]
pub(super) struct Sessions {
    pub(super) store: DirStore,
    pub(super) root: PathBuf,
}

impl Sessions {
    pub(super) fn open(data_dir: &Path) -> Result<Self, SessionError> {
        let root = data_dir.join("voice-sessions");
        Ok(Self {
            store: DirStore::open(&root)?,
            root,
        })
    }

    pub(super) fn turn_locks(&self) -> PathBuf {
        self.root.join("turn-locks")
    }

    // Rig guards individual writes. Hold ownership across the whole turn or deletion.
    pub(super) fn lock_turn(&self, id: &ConversationId) -> io::Result<File> {
        lock_file(&self.turn_locks().join(format!("{id}.lock")), false)
    }

    pub(super) fn lock_observations(&self, id: &ConversationId) -> io::Result<File> {
        lock_file(
            &self
                .root
                .join("observation-locks")
                .join(format!("{id}.lock")),
            false,
        )
    }

    // Separate from writer ownership so a turn may call Recall while holding its turn lock.
    pub(super) fn lock_visibility(&self, shared: bool) -> io::Result<File> {
        lock_file(&self.root.join("visibility.lock"), shared)
    }

    pub(super) fn load(&self, id: &ConversationId) -> Result<Conversation, SessionError> {
        rig_memory::load(&self.store, &id.log_name())
    }

    pub(super) fn save(
        &self,
        id: &ConversationId,
        history: &mut Conversation,
    ) -> Result<(), SessionError> {
        rig_memory::save(&self.store, &id.log_name(), history)
    }

    pub(super) fn history(&self, id: &ConversationId) -> Result<Vec<Original>, SessionError> {
        Ok(self
            .load(id)?
            .entries()
            .map(|entry| Original {
                source: SourceRef::new(id, entry.id),
                message: entry.message.clone(),
            })
            .collect())
    }

    pub(super) fn original(&self, source: &SourceRef) -> Result<Option<Original>, SessionError> {
        let history = self.load(&source.conversation)?;
        Ok(history
            .index_of(source.message_id)
            .and_then(|index| history.messages().get(index))
            .map(|message| Original {
                source: source.clone(),
                message: (**message).clone(),
            }))
    }

    pub(super) fn conversations(&self) -> io::Result<Vec<ConversationId>> {
        self.store
            .logs()?
            .iter()
            .filter_map(|name| name.strip_prefix(LOG_PREFIX))
            .map(str::parse)
            .collect()
    }
}

fn lock_file(path: &Path, shared: bool) -> io::Result<File> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let file = OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path)?;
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
