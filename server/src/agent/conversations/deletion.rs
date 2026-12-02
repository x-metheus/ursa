use std::{
    collections::HashSet,
    fs::{self, File},
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use rig::{
    Agent as RigAgent,
    completion::Message,
    conversation::{Author, Change, Conversation, Entry, MessageId},
    message::{ToolResultContent, UserContent},
};
use rig_memory::{Files, LogRecord, MemoryStore, Store};

use crate::agent::{
    AgentError, message_history,
    observations::{self, Observations},
};

use super::{ConversationId, Sessions, SourceRef};

/// Owns the conversation writer lock until the purge finishes or is left for retry.
pub(super) struct Deletion {
    _turn: File,
    sessions: Sessions,
    source: SourceRef,
    history: Conversation,
    observations: Observations,
    observations_changed: bool,
}

impl Deletion {
    pub(super) fn begin(sessions: Sessions, source: SourceRef) -> Result<Option<Self>, AgentError> {
        let id = &source.conversation;
        let turn = sessions.lock_turn(id)?;
        let pending = sessions.pending_deletion(id)?;
        if pending.is_some_and(|pending| pending != source.message_id) {
            return Err(io::Error::other(
                "retry the pending deletion before deleting another message",
            )
            .into());
        }

        let log = id.log_name();
        let old_len = match sessions.store.read_log(&log) {
            Ok(bytes) => bytes.len() as u64,
            Err(error) if error.kind() == io::ErrorKind::NotFound && pending.is_none() => {
                return Ok(None);
            }
            Err(error) => return Err(error.into()),
        };
        let mut history = sessions.load(id)?;
        let replacement = match history.index_of(source.message_id) {
            Some(index) => {
                remove_entry(&mut history, index)?;
                Some(encode_reset(&sessions, &log, &mut history)?)
            }
            // A pending deletion with an absent source is already past the log replacement.
            None if pending.is_some() => None,
            None => return Ok(None),
        };
        if pending.is_none() {
            // Drain earlier reads before publishing the fence. New reads will skip or reject
            // this conversation until finish clears it, even through another Agent.
            let _visibility = sessions.lock_visibility(false)?;
            sessions.mark_deletion(&source)?;
        }
        File::open(sessions.turn_locks())?.sync_all()?;
        if let Some(bytes) = replacement {
            sessions.store.replace_log(&log, old_len, &bytes)?;
        }
        File::open(sessions.root.join("logs"))?.sync_all()?;
        let history = sessions.load(id)?;
        let observations = Observations::read(&sessions, id)?;
        Ok(Some(Self {
            _turn: turn,
            sessions,
            source,
            history,
            observations,
            observations_changed: false,
        }))
    }

    pub(super) async fn rebuild_observations(
        &mut self,
        observer: &RigAgent,
    ) -> Result<(), AgentError> {
        self.observations_changed = self
            .observations
            .rebuild(observer, &self.source.conversation, &self.history)
            .await?;
        Ok(())
    }

    pub(super) fn finish(self) -> Result<(), AgentError> {
        let id = &self.source.conversation;
        if self.observations_changed {
            self.observations.save(&self.sessions, id)?;
        }
        let root = &self.sessions.root;
        // A numbered part has no destination in its name. Acquire the DirStore writer
        // lock before sweeping so every numbered part we see is a crash remnant.
        // DirStore writes above acquire this same lock internally.
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join(".rig-memory.lock"))?;
        lock.lock()?;

        let files = root.join("files");
        let observation = observations::file(id);
        sync_if_present(&files.join(&observation))?;
        purge_parts(&files.join("observations"), |_| false)?;
        purge_parts(&root.join("logs"), |_| false)?;
        let recovery_prefix = format!("{}-", id.log_name());
        purge_parts(&files.join("recovered"), |name| {
            is_recovery_file(name, &recovery_prefix)
        })?;
        sync_if_present(&files)?;

        // The marker is the last removal. If it reappears after a crash, the purge is idempotent.
        let marker = self.sessions.marker(id);
        fs::remove_file(marker)?;
        File::open(self.sessions.turn_locks())?.sync_all()?;
        Ok(())
    }
}

impl Sessions {
    fn marker(&self, id: &ConversationId) -> PathBuf {
        self.turn_locks().join(format!("{id}.deleting"))
    }

    pub(in crate::agent::conversations) fn pending_deletion(
        &self,
        id: &ConversationId,
    ) -> Result<Option<MessageId>, AgentError> {
        match fs::read(self.marker(id)) {
            Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error.into()),
        }
    }

    fn mark_deletion(&self, source: &SourceRef) -> Result<(), AgentError> {
        let marker = self.marker(&source.conversation);
        let part = marker.with_extension("deleting.tmp");
        File::open(&self.root)?.sync_all()?;
        let mut file = File::create(&part)?;
        file.write_all(&serde_json::to_vec(&source.message_id)?)?;
        file.sync_all()?;
        Ok(fs::rename(part, marker)?)
    }
}

fn encode_reset(
    sessions: &Sessions,
    log: &str,
    history: &mut Conversation,
) -> Result<Vec<u8>, AgentError> {
    let staged = MemoryStore::default();
    rig_memory::save(&staged, log, history)?;
    let audit = rig_memory::history(&staged, log)?;
    if !matches!(&audit[..], [(_, LogRecord::Change(record))] if matches!(record.change, Change::Reset { .. }))
        || rig_memory::load(&staged, log)? != *history
    {
        return Err(
            io::Error::other("Rig failed to encode the sanitized conversation as a reset").into(),
        );
    }
    // Rig names blobs by content. Every retained blob in the new log was read from this store.
    for name in staged.files()? {
        if staged.read_file(&name)? != sessions.store.read_file(&name)? {
            return Err(io::Error::other("a retained Rig blob changed during deletion").into());
        }
    }
    Ok(staged.read_log(log)?)
}

fn remove_entry(history: &mut Conversation, index: usize) -> Result<(), AgentError> {
    let by = Author::plugin("ursa-message-deletion");
    if let Message::Assistant(reply) = history.messages()[index].as_ref()
        && reply.tool_calls().next().is_some()
    {
        let exchanges =
            message_history::exchanges(history.messages().iter().map(Arc::as_ref).enumerate());
        let answers: HashSet<_> = exchanges
            .into_iter()
            .filter(|exchange| exchange.call.message == index)
            .map(|exchange| exchange.result)
            .collect();
        let entries = (0..history.messages().len())
            .filter(|&at| at != index)
            .filter_map(|at| {
                let mut entry = history.entry(at)?;
                if let Message::User { content } = entry.message.as_ref()
                    && answers.iter().any(|answer| answer.message == at)
                {
                    let mut retained = content.clone();
                    message_history::retain_parts(&mut retained, at, &answers);
                    if retained.is_empty() {
                        return None;
                    }
                    entry.message = Arc::new(Message::User { content: retained });
                }
                Some(entry)
            })
            .collect();
        history.set_entries(entries, by);
    } else {
        let replacement = match history.messages()[index].as_ref() {
            Message::User { content } => deleted_results(content),
            _ => None,
        }
        .or_else(|| {
            // Keep the stored replies on either side distinct during model replay.
            let is_reply = |at| {
                matches!(
                    history.messages().get(at).map(Arc::as_ref),
                    Some(Message::Assistant(_))
                )
            };
            (index.checked_sub(1).is_some_and(is_reply) && is_reply(index + 1))
                .then(|| Message::system("A previous message was deleted."))
        });
        history.splice(index..=index, replacement.map(Entry::new), by);
    }
    Ok(message_history::validate(history)?)
}

fn deleted_results(content: &[UserContent]) -> Option<Message> {
    let results: Vec<_> = content
        .iter()
        .filter_map(|item| match item {
            UserContent::ToolResult(result) => {
                let mut result = result.clone();
                result.content = vec![ToolResultContent::text("This tool result was deleted.")];
                result.is_error = true;
                Some(result)
            }
            _ => None,
        })
        .collect();
    (!results.is_empty()).then(|| Message::tool_results(results))
}

fn purge_parts(directory: &Path, matches_conversation: impl Fn(&str) -> bool) -> io::Result<()> {
    let files = match fs::read_dir(directory) {
        Ok(files) => files,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    for entry in files {
        let entry = entry?;
        if entry.file_name().to_str().is_some_and(|name| {
            name.strip_suffix(".rig-part").is_some_and(|number| {
                !number.is_empty() && number.bytes().all(|byte| byte.is_ascii_digit())
            }) || matches_conversation(name)
        }) {
            remove_if_present(&entry.path())?;
        }
    }
    File::open(directory)?.sync_all()
}

// Torn tails have no reliable MessageId. Match this log's committed sidecars
// (recovered/<log>-<sha256>.part).
fn is_recovery_file(name: &str, log_prefix: &str) -> bool {
    let Some(tail) = name.strip_prefix(log_prefix) else {
        return false;
    };
    tail.strip_suffix(".part").is_some_and(|digest| {
        digest.len() == 64
            && digest
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    })
}

fn remove_if_present(path: &Path) -> io::Result<()> {
    match fs::remove_file(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

fn sync_if_present(path: &Path) -> io::Result<()> {
    match File::open(path) {
        Ok(file) => file.sync_all(),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}
