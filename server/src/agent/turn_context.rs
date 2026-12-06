//! Protected Message History and prompt preparation for a foreground turn.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use rig::completion::Message;
use tokio::task::spawn_blocking;
use tracing::Span;

use super::{
    AgentError, SpokenTurn,
    background_results::{ResultDelivery, ResultSegment},
    conversations::{ConversationWriter, Sessions, SourceRef, VisibleConversations},
    turn_cache::{HistorySnapshot, HistoryVersion, TurnCache, TurnCandidate},
    working_memory::{ProfilePrompt, WorkingMemory},
};

/// Owns the locks for prewarm revalidation, input, and any direct history writes.
pub(super) struct TurnContext {
    writer: Option<ConversationWriter>,
    cache: Arc<TurnCache>,
    version: Option<HistoryVersion>,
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
        mut candidate: Option<TurnCandidate>,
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
            let persistence_started = Instant::now();
            let (mut writer, version) = sessions.writer_from(id, |sessions, id| {
                // A cancelled recording cannot seed history. Its submitted input still commits.
                let recorded = candidate.as_ref().filter(|candidate| {
                    !cancel.is_cancelled() && candidate.belongs_to(sessions, id)
                });
                let HistorySnapshot { conversation, version } = cache.history(sessions, id, recorded)?;
                Ok((conversation, version))
            })?;
            // An append only adds entries. Observations from a candidate must have been read
            // against the same protected history that this turn is about to extend.
            candidate = candidate.filter(|candidate| {
                !cancel.is_cancelled()
                    && candidate.belongs_to(writer.sessions(), writer.id())
                    && candidate.recorded_at(version)
            });
            let previous_len = writer.history().messages().len();
            let source = writer.save_input(input)?;
            let version = cache.history_appended(writer.sessions(), writer.id(), writer.history(), version);
            let input_persistence = persistence_started.elapsed();
            tracing::debug!(target: "ursa::voice", elapsed_ms = started_at.elapsed().as_millis(),
                persistence_ms = input_persistence.as_millis(), "input saved to history");

            let observation_started = Instant::now();
            let observations = cache.observations(
                writer.sessions(), writer.id(), writer.history(), version, candidate.as_ref(),
            )?;
            tracing::debug!(target: "ursa::voice", elapsed_ms = observation_started.elapsed().as_millis(), "saved observations loaded");
            let profile = cache.working_memory(working_memory.path(), candidate.as_ref())?;
            let projection_started = Instant::now();
            let mut observation_preamble = String::new();
            let messages = observations.observations.apply(
                &mut observation_preamble,
                writer.history(),
                previous_len,
            );
            let context_projection = projection_started.elapsed();
            tracing::debug!(target: "ursa::voice", projection_ms = context_projection.as_millis(),
                messages = messages.len(), "context projected");
            let prompt = TurnPrompt {
                source,
                profile,
                observation_preamble,
                messages,
                input_persistence,
                context_projection,
            };
            Ok((Self { writer: Some(writer), cache, version, previous_len }, prompt))
        })
        .await?
    }

    /// The Message History preceding this turn's input, for background relatedness.
    pub(super) fn previous_messages(&self) -> &[Arc<Message>] {
        let writer = self
            .writer
            .as_ref()
            .expect("turn owns its Conversation writer");
        &writer.history().messages()[..self.previous_len]
    }

    /// Publish selected background segments under this turn's locks.
    pub(super) async fn prepare_background_segments(
        &mut self,
        results: &ResultDelivery,
        segments: Vec<ResultSegment>,
    ) -> Result<Vec<ResultSegment>, AgentError> {
        let results = results.clone();
        self.write_history(move |writer| results.prepare_segments(writer, &segments))
            .await
    }

    /// Release write ownership for playback settlements and keep the model's inputs visible.
    pub(super) fn release_writer(&mut self) -> VisibleConversations {
        self.writer
            .take()
            .expect("turn owns its Conversation writer")
            .into_visible()
    }

    /// Publish the text-mode reply while the turn still owns both locks.
    pub(super) async fn save_reply(
        &mut self,
        messages: Vec<Message>,
        acknowledgment: Option<&str>,
        started_at: Instant,
    ) -> Result<(), AgentError> {
        let acknowledgment = acknowledgment.map(str::to_owned);
        let save_started = Instant::now();
        let saved = self
            .write_history(move |writer| writer.save_reply(messages, acknowledgment.as_deref()))
            .await;
        tracing::debug!(target: "ursa::voice", elapsed_ms = save_started.elapsed().as_millis(),
            ok = saved.is_ok(), turn_ms = started_at.elapsed().as_millis(), "reply history saved");
        saved
    }

    /// Publish a standalone background segment with the same lock order as a turn.
    pub(super) async fn prepare_background_segment(
        sessions: &Sessions,
        results: &ResultDelivery,
        segment: ResultSegment,
    ) -> Result<Vec<ResultSegment>, AgentError> {
        let sessions = sessions.clone();
        let results = results.clone();
        spawn_blocking(move || {
            let mut writer = sessions.writer(results.conversation.clone())?;
            results.prepare_segments(&mut writer, std::slice::from_ref(&segment))
        })
        .await?
    }

    async fn write_history<T: Send + 'static>(
        &mut self,
        write: impl FnOnce(&mut ConversationWriter) -> Result<T, AgentError> + Send + 'static,
    ) -> Result<T, AgentError> {
        // The dispatched write owns both locks even if its awaiting task is dropped.
        let mut writer = self
            .writer
            .take()
            .expect("turn owns its Conversation writer");
        let cache = Arc::clone(&self.cache);
        let previous = self.version;
        let (writer, version, saved) = spawn_blocking(move || {
            let saved = write(&mut writer);
            let version = if saved.is_ok() {
                cache.history_appended(writer.sessions(), writer.id(), writer.history(), previous)
            } else {
                None
            };
            (writer, version, saved)
        })
        .await?;
        self.writer = Some(writer);
        self.version = version;
        saved
    }
}
