//! Protected Message History and prompt preparation for a foreground turn.

use std::{fs::File, mem, sync::Arc, time::Instant};

use rig::{completion::Message, conversation::Conversation};
use rig_memory::SessionError;
use tokio::task::spawn_blocking;
use tracing::Span;

use super::{
    AgentError, Persona,
    background_results::ResultSegment,
    conversations::{ConversationId, Sessions, SourceRef},
    observations::Observations,
    working_memory::WorkingMemory,
};

/// Owns the turn and visibility locks for a prepared turn through reply publication.
pub(super) struct TurnContext {
    store: Arc<LockedStore>,
    history: Conversation,
    previous_len: usize,
}

/// The model input and its context, assembled from the protected snapshot.
pub(super) struct TurnPrompt {
    pub(super) source: SourceRef,
    pub(super) preamble: String,
    pub(super) messages: Vec<Message>,
    pub(super) explicit_revision: Option<u64>,
}

impl TurnContext {
    /// Protect the turn, commit its input, and prepare its model context.
    pub(super) async fn prepare(
        sessions: &Sessions,
        id: &ConversationId,
        input: Message,
        preamble: &str,
        working_memory: &WorkingMemory,
        persona: &Persona,
        started_at: Instant,
    ) -> Result<(Self, TurnPrompt), AgentError> {
        let sessions = sessions.clone();
        let id = id.clone();
        let mut preamble = preamble.to_owned();
        let working_memory = working_memory.clone();
        let persona = persona.clone();
        let span = Span::current();
        spawn_blocking(move || {
            let _span = span.enter();
            let store = LockedStore::acquire(sessions, id)?;
            let mut history = store.sessions.load(&store.id)?;
            let previous_len = history.messages().len();
            let input_id = history.push(input);
            store.sessions.save(&store.id, &mut history)?;
            tracing::debug!(target: "ursa::voice", elapsed_ms = started_at.elapsed().as_millis(), "input saved to history");

            let observation_started = Instant::now();
            let observations = Observations::load(&store.sessions, &store.id, &history)?;
            tracing::debug!(target: "ursa::voice", elapsed_ms = observation_started.elapsed().as_millis(), "saved observations loaded");
            let explicit_revision = working_memory.add_prompt_context(&mut preamble, &persona)?;
            let messages = observations.apply(&mut preamble, &history, previous_len);
            let prompt = TurnPrompt {
                source: SourceRef::new(&store.id, input_id),
                preamble,
                messages,
                explicit_revision,
            };
            let context = Self {
                store: Arc::new(store),
                history,
                previous_len,
            };
            Ok((context, prompt))
        })
        .await?
    }

    /// The Message History preceding this turn's input, for background relatedness.
    pub(super) fn previous_messages(&self) -> &[Arc<Message>] {
        &self.history.messages()[..self.previous_len]
    }

    /// Publish selected background segments under this turn's locks.
    pub(super) async fn append_background_segments(
        &mut self,
        segments: &[ResultSegment],
    ) -> Result<(), AgentError> {
        let segments = segments.to_vec();
        self.write_history(move |store, history| {
            store
                .sessions
                .append_background_segments(&store.id, history, &segments)
        })
        .await
    }

    /// Publish the reply history while the turn still owns both locks.
    pub(super) async fn save_reply(
        &mut self,
        messages: Vec<Message>,
        acknowledgment: Option<&str>,
        started_at: Instant,
    ) -> Result<(), AgentError> {
        self.history.extend(messages);
        if let Some(text) = acknowledgment {
            self.history.push(Message::assistant(text));
        }
        let save_started = Instant::now();
        let saved = self
            .write_history(|store, history| store.sessions.save(&store.id, history))
            .await;
        tracing::debug!(target: "ursa::voice", elapsed_ms = save_started.elapsed().as_millis(),
            ok = saved.is_ok(), turn_ms = started_at.elapsed().as_millis(), "reply history saved");
        saved
    }

    /// Publish a standalone background segment with the same lock order as a turn.
    pub(super) async fn save_background_segment(
        sessions: &Sessions,
        id: &ConversationId,
        segment: &ResultSegment,
    ) -> Result<(), AgentError> {
        let sessions = sessions.clone();
        let id = id.clone();
        let segment = segment.clone();
        spawn_blocking(move || {
            let store = LockedStore::acquire(sessions, id)?;
            let mut history = store.sessions.load(&store.id)?;
            Ok(store.sessions.append_background_segments(
                &store.id,
                &mut history,
                std::slice::from_ref(&segment),
            )?)
        })
        .await?
    }

    async fn write_history(
        &mut self,
        write: impl FnOnce(&LockedStore, &mut Conversation) -> Result<(), SessionError> + Send + 'static,
    ) -> Result<(), AgentError> {
        let mut history = mem::take(&mut self.history);
        // Keep both locks with a dispatched write even if its awaiting task is dropped.
        let store = Arc::clone(&self.store);
        let (history, saved) = spawn_blocking(move || {
            let saved = write(&store, &mut history);
            (history, saved)
        })
        .await?;
        self.history = history;
        Ok(saved?)
    }
}

struct LockedStore {
    // Fields drop in order, releasing visibility before the turn lock.
    _visibility: File,
    _turn: File,
    sessions: Sessions,
    id: ConversationId,
}

impl LockedStore {
    fn acquire(sessions: Sessions, id: ConversationId) -> Result<Self, AgentError> {
        let turn = sessions.lock_turn(&id)?;
        // A turn may use Recall across conversations. Publish its transcript before
        // a deletion can fence any of the originals the turn could use.
        let visibility = sessions.lock_visibility(true)?;
        sessions.check_available(&id)?;
        Ok(Self {
            _visibility: visibility,
            _turn: turn,
            sessions,
            id,
        })
    }
}
