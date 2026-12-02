//! Protected Message History and prompt preparation for a foreground turn.

use std::{
    fs::File,
    mem,
    sync::Arc,
    time::{Duration, Instant},
};

use rig::{completion::Message, conversation::Conversation};
use rig_memory::SessionError;
use tokio::task::spawn_blocking;
use tracing::Span;

use super::{
    AgentError, SpokenTurn,
    background_results::ResultSegment,
    conversations::{ConversationId, Sessions, SourceRef},
    turn_cache::{HistorySnapshot, TurnCache, TurnCandidate},
    working_memory::{ProfilePrompt, WorkingMemory},
};

/// Owns the locks that protect prewarm revalidation and the turn through reply publication.
pub(super) struct TurnContext {
    store: Arc<LockedStore>,
    cache: Arc<TurnCache>,
    history: HistorySnapshot,
    previous_len: usize,
}

/// The model input and its context, assembled from the protected snapshot.
pub(super) struct TurnPrompt {
    pub(super) source: SourceRef,
    pub(super) profile: Arc<ProfilePrompt>,
    pub(super) observation_preamble: String,
    pub(super) messages: Vec<Message>,
    pub(super) input_persistence: Duration,
    pub(super) context_projection: Duration,
}

impl TurnContext {
    /// Protect the turn, commit its input, and prepare its model context.
    pub(super) async fn prepare(
        sessions: &Sessions,
        request: &SpokenTurn,
        input: Message,
        working_memory: &WorkingMemory,
        cache: &Arc<TurnCache>,
        candidate: Option<TurnCandidate>,
        started_at: Instant,
    ) -> Result<(Self, TurnPrompt), AgentError> {
        let sessions = sessions.clone();
        let id = request.conversation.clone();
        let working_memory = working_memory.clone();
        let cache = Arc::clone(cache);
        let cancel = request.cancel.clone();
        let span = Span::current();
        spawn_blocking(move || {
            let _span = span.enter();
            let store = LockedStore::acquire(sessions, id)?;
            let persistence_started = Instant::now();
            // Discard a cancelled recording's snapshot before it can seed history.
            // The submitted turn still commits its own input.
            let candidate = candidate.filter(|candidate| {
                !cancel.is_cancelled() && candidate.belongs_to(&store.sessions, &store.id)
            });
            let mut history = cache.history(&store.sessions, &store.id, candidate.as_ref())?;
            // An append only adds entries, so a candidate's memory stays valid only when it was
            // read at the history version this turn has before its own append.
            let candidate = candidate.filter(|candidate| {
                !cancel.is_cancelled() && candidate.recorded_at(&history)
            });
            let previous_len = history.conversation.messages().len();
            let input_id = history.conversation.push(input);
            store.sessions.save(&store.id, &mut history.conversation)?;
            cache.history_appended(&store.sessions, &store.id, &mut history);
            let input_persistence = persistence_started.elapsed();
            tracing::debug!(target: "ursa::voice", elapsed_ms = started_at.elapsed().as_millis(),
                persistence_ms = input_persistence.as_millis(), "input saved to history");

            let observation_started = Instant::now();
            let observations = cache.observations(&store.sessions, &store.id, &history, candidate.as_ref())?;
            tracing::debug!(target: "ursa::voice", elapsed_ms = observation_started.elapsed().as_millis(), "saved observations loaded");
            let profile = cache.working_memory(working_memory.path(), candidate.as_ref())?;
            let projection_started = Instant::now();
            let mut observation_preamble = String::new();
            let messages = observations.observations.apply(
                &mut observation_preamble,
                &history.conversation,
                previous_len,
            );
            let context_projection = projection_started.elapsed();
            tracing::debug!(target: "ursa::voice", projection_ms = context_projection.as_millis(),
                messages = messages.len(), "context projected");
            let prompt = TurnPrompt {
                source: SourceRef::new(&store.id, input_id),
                profile,
                observation_preamble,
                messages,
                input_persistence,
                context_projection,
            };
            let context = Self {
                store: Arc::new(store),
                cache,
                history,
                previous_len,
            };
            Ok((context, prompt))
        })
        .await?
    }

    /// The Message History preceding this turn's input, for background relatedness.
    pub(super) fn previous_messages(&self) -> &[Arc<Message>] {
        &self.history.conversation.messages()[..self.previous_len]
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
        self.history.conversation.extend(messages);
        if let Some(text) = acknowledgment {
            self.history.conversation.push(Message::assistant(text));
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
        let cache = Arc::clone(&self.cache);
        let (history, saved) = spawn_blocking(move || {
            let saved = write(&store, &mut history.conversation);
            if saved.is_ok() {
                cache.history_appended(&store.sessions, &store.id, &mut history);
            }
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
