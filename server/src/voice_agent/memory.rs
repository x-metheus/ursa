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
}

/// Message History lives solely in Rig's logs. Only the Agent turn loop appends to them.
#[derive(Clone)]
pub(super) struct Sessions {
    pub(super) store: DirStore,
    turn_locks: PathBuf,
}

impl Sessions {
    pub(super) fn open(data_dir: &Path) -> Result<Self, SessionError> {
        let dir = data_dir.join("voice-sessions");
        Ok(Self {
            store: DirStore::open(&dir)?,
            turn_locks: dir.join("turn-locks"),
        })
    }

    // Rig guards each append. Hold ownership across both saves and any observation write.
    pub(super) fn lock_turn(&self, id: &ConversationId) -> io::Result<File> {
        fs::create_dir_all(&self.turn_locks)?;
        let lock = OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(self.turn_locks.join(format!("{id}.lock")))?;
        match lock.try_lock() {
            Ok(()) => Ok(lock),
            Err(TryLockError::WouldBlock) => Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                "this conversation already has an active writer",
            )),
            Err(TryLockError::Error(error)) => Err(error),
        }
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
