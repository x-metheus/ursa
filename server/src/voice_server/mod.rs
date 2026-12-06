//! Voice Server owns push-to-talk, speech I/O and playback acknowledgment.

#[cfg(test)]
mod memory_transport;
#[cfg(test)]
mod session_tests;
mod transport;
mod turn_coordinator;
mod websocket_transport;

use std::{
    future::pending,
    pin::Pin,
    sync::Arc,
    task::Poll,
    time::{Duration, Instant},
};

use futures::{
    Stream, StreamExt,
    future::BoxFuture,
    stream::{self, FuturesUnordered},
};
use protocol::voice::{DeviceEvent, DownlinkAudio, TurnEpoch, TurnOrigin, UplinkAudio, VoiceEvent};
use tokio::{
    net::TcpListener,
    sync::{OwnedSemaphorePermit, Semaphore, mpsc},
    time,
};
use tokio_util::sync::{CancellationToken, DropGuard};
use tracing::{Instrument, Span};

use crate::agent::{
    Agent, BackgroundResultId, ConnectionId, ConversationId, Delivery, DeliveryPoint,
    DeliverySource, Preheat, Reply, ResultDelivery, ResultSegment, SpokenTurn,
};

use self::{
    transport::{
        DeviceTransport, DownlinkFrame, PlaybackWrite, TransportError, UplinkEvent, UplinkFrame,
        WRITE_CONTROL_HEADROOM,
    },
    turn_coordinator::{Decision, Event, Terminal, TranscriptOutcome, TurnCoordinator},
    websocket_transport::WebSocketTransport,
};

/// Allow 160 ms of provider PCM per segment and bound the number of tiny blocks.
const SYNTHESIS_AUDIO_QUEUE_SAMPLES: usize = 8 * protocol::SAMPLES_PER_FRAME;
const SYNTHESIS_AUDIO_QUEUE_BLOCKS: usize = 32;

/// Leave room in the device's 500 ms playback buffer for prebuffering and jitter.
const PLAYBACK_HEADROOM: Duration = Duration::from_millis(200);

fn pcm_duration(samples: u64) -> Duration {
    let rate = u64::from(protocol::SAMPLE_RATE_HZ);
    let nanos = (samples % rate) * 1_000_000_000 / rate;
    Duration::new(samples / rate, nanos as u32)
}

/// Text increments queued for one synthesis session. The provider sends one
/// protocol frame per increment and drains this queue as it writes, so 256
/// increments is far more than one spoken sentence and a full queue means the
/// provider has stalled.
const SYNTHESIS_TEXT_QUEUE_INCREMENTS: usize = 256;

/// Uplink PCM frames accepted from the device before transcription must catch
/// up: 256 frames of `protocol::FRAME_MS` is 5.12 s of recorded audio.
const RECORDING_QUEUE_FRAMES: usize = 256;

/// Playback acknowledgment budget beyond the audio a segment sent: time for the
/// device to drain its buffer, play the tail, and report it.
const ACK_DRAIN_MARGIN: Duration = Duration::from_secs(2);

/// Bound the sockets awaiting an HTTP Upgrade independently of the live device.
const MAX_PENDING_UPGRADES: usize = 16;

/// Ordered 16 kHz mono signed 16-bit little-endian PCM frames. Dropping the
/// sender finishes the recording.
pub type RecordingAudio = mpsc::Receiver<Vec<u8>>;

/// Start streaming transcription for one recording and resolve with its final text.
pub type Transcribe = Arc<dyn Fn(RecordingAudio) -> Transcript + Send + Sync>;
type Transcript = BoxFuture<'static, Result<String, SpeechError>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SpeechErrorKind {
    Connect,
    Timeout,
    Truncated,
    Protocol,
    Permanent,
}

/// A speech failure and whether a fresh session may succeed after it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SpeechError {
    pub kind: SpeechErrorKind,
    pub message: String,
}

impl SpeechError {
    pub fn new(kind: SpeechErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }

    pub fn is_retryable(&self) -> bool {
        matches!(
            self.kind,
            SpeechErrorKind::Connect | SpeechErrorKind::Timeout | SpeechErrorKind::Truncated
        )
    }
}

impl std::fmt::Display for SpeechError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for SpeechError {}

/// Context for a single spoken segment.
#[derive(Clone, Debug, Default)]
pub struct SynthesisContext {
    pub connection: Option<ConnectionId>,
    /// Epoch of the device turn requesting this segment, when present.
    pub epoch: Option<TurnEpoch>,
    /// The user's words for this turn, available for prosody context.
    pub turn_text: String,
    /// Monotonic ID of this spoken segment.
    pub segment: u64,
}

/// Stage or cause of a synthesis failure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SynthesisErrorKind {
    Connect,
    FirstAudio,
    Stall,
    Finish,
    Protocol,
    Provider,
}

/// Failure reported by a synthesis session, including truncated audio.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SynthesisError {
    pub kind: SynthesisErrorKind,
    pub message: String,
}

impl SynthesisError {
    /// Construct a failure with a category and diagnostic detail.
    pub fn new(kind: SynthesisErrorKind, message: impl Into<String>) -> Self {
        Self {
            kind,
            message: message.into(),
        }
    }
}

impl std::fmt::Display for SynthesisError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let kind = match self.kind {
            SynthesisErrorKind::Connect => "connect",
            SynthesisErrorKind::FirstAudio => "first audio",
            SynthesisErrorKind::Stall => "stall",
            SynthesisErrorKind::Finish => "finish",
            SynthesisErrorKind::Protocol => "protocol",
            SynthesisErrorKind::Provider => "provider",
        };
        write!(f, "{kind}: {}", self.message)
    }
}

impl std::error::Error for SynthesisError {}

/// Ordered 16 kHz mono PCM. Dropping the stream cancels synthesis.
pub type SynthesisStream = Pin<Box<dyn Stream<Item = Result<Vec<i16>, SynthesisError>> + Send>>;

/// Text to speak or the explicit end of the segment's text input.
#[derive(Debug)]
pub enum SynthesisInput {
    Text(String),
    Finish,
}

type PcmBlock = Result<Vec<i16>, SynthesisError>;

/// Provider output for one synthesis session. PCM reserves capacity by sample
/// count before enqueueing, and large blocks are sent in downlink-sized pieces.
#[derive(Clone)]
pub struct SynthesisOutput {
    audio: mpsc::Sender<(PcmBlock, OwnedSemaphorePermit)>,
    samples: Arc<Semaphore>,
}

impl SynthesisOutput {
    pub async fn send(&self, block: PcmBlock) -> Result<(), mpsc::error::SendError<PcmBlock>> {
        if let Ok(pcm) = &block
            && pcm.len() > protocol::SAMPLES_PER_FRAME
        {
            for samples in pcm.chunks(protocol::SAMPLES_PER_FRAME) {
                if self.send_block(Ok(samples.to_vec())).await.is_err() {
                    return Err(mpsc::error::SendError(block));
                }
            }
            return Ok(());
        }
        self.send_block(block).await
    }

    async fn send_block(&self, block: PcmBlock) -> Result<(), mpsc::error::SendError<PcmBlock>> {
        let samples = block.as_ref().map_or(0, Vec::len) as u32;
        let permit = tokio::select! {
            biased;
            () = self.audio.closed() => return Err(mpsc::error::SendError(block)),
            permit = self.samples.clone().acquire_many_owned(samples) => {
                permit.expect("synthesis sample budget remains open")
            }
        };
        self.audio
            .send((block, permit))
            .await
            .map_err(|mpsc::error::SendError((block, _))| mpsc::error::SendError(block))
    }

    pub fn is_closed(&self) -> bool {
        self.audio.is_closed()
    }
}

/// One logical spoken segment with independently streaming text and audio.
#[must_use]
pub struct SynthesisSession {
    input: SynthesisText,
    pub audio: SynthesisStream,
}

/// Bounded text input owned by one synthesis session.
struct SynthesisText(mpsc::Sender<SynthesisInput>);

impl SynthesisText {
    /// Queue text without blocking playback. Unavailable input fails the segment.
    fn speak(&self, text: String) -> Result<(), SynthesisError> {
        if !text.is_empty() {
            self.0
                .try_send(SynthesisInput::Text(text))
                .map_err(|error| match error {
                    mpsc::error::TrySendError::Full(_) => SynthesisError::new(
                        SynthesisErrorKind::Stall,
                        "synthesis text queue is full",
                    ),
                    mpsc::error::TrySendError::Closed(_) => SynthesisError::new(
                        SynthesisErrorKind::Protocol,
                        "synthesis text queue is closed",
                    ),
                })?;
        }
        Ok(())
    }

    fn finish(self) {
        let _ = self.0.try_send(SynthesisInput::Finish);
    }
}

impl SynthesisSession {
    /// Start a synthesis task whose lifetime is tied to the audio stream.
    pub fn spawn<F>(
        run: impl FnOnce(mpsc::Receiver<SynthesisInput>, SynthesisOutput) -> F + Send + 'static,
    ) -> Self
    where
        F: Future<Output = Result<(), SynthesisError>> + Send + 'static,
    {
        let (input, text) = mpsc::channel(SYNTHESIS_TEXT_QUEUE_INCREMENTS);
        let (output, mut audio) = mpsc::channel(SYNTHESIS_AUDIO_QUEUE_BLOCKS);
        let output = SynthesisOutput {
            audio: output,
            samples: Arc::new(Semaphore::new(SYNTHESIS_AUDIO_QUEUE_SAMPLES)),
        };
        let cancel = CancellationToken::new();
        let cancel_on_drop = cancel.clone().drop_guard();
        let mut task = Some(tokio::spawn(async move {
            tokio::select! {
                biased;
                () = cancel.cancelled() => Ok(()),
                result = async { run(text, output).await } => result,
            }
        }));
        let mut failure = None;
        let audio = Box::pin(stream::poll_fn(move |cx| {
            let _guard = &cancel_on_drop;
            if let Some(running) = &mut task
                && let Poll::Ready(result) = Pin::new(running).poll(cx)
            {
                task = None;
                audio.close();
                failure = match result {
                    Ok(result) => result.err(),
                    Err(error) => Some(SynthesisError::new(
                        SynthesisErrorKind::Finish,
                        format!("synthesis task ended abnormally: {error}"),
                    )),
                };
            }
            match audio.poll_recv(cx) {
                Poll::Ready(Some((block, _))) => Poll::Ready(Some(block)),
                Poll::Ready(None) if task.is_none() => Poll::Ready(failure.take().map(Err)),
                _ => Poll::Pending,
            }
        }));
        Self {
            input: SynthesisText(input),
            audio,
        }
    }

    /// Queue a readable text increment. Empty increments are ignored.
    ///
    /// Returns a synthesis failure when the provider cannot accept the text.
    pub fn speak(&self, text: impl Into<String>) -> Result<(), SynthesisError> {
        self.input.speak(text.into())
    }

    /// End text input once and keep receiving audio until the provider finishes.
    pub fn finish(self) -> SynthesisStream {
        self.input.finish();
        self.audio
    }
}

/// Open a single spoken segment with its synthesis context.
pub type OpenSynthesis = Arc<dyn Fn(SynthesisContext) -> SynthesisSession + Send + Sync>;

/// Serve one Conversation, replacing its live device after each validated Upgrade.
///
/// # Errors
/// Returns an error if the TCP listener cannot accept a connection.
pub async fn serve(
    listener: TcpListener,
    agent: Agent,
    conversation: ConversationId,
    transcribe: Transcribe,
    open_synthesis: OpenSynthesis,
) -> std::io::Result<()> {
    let mut upgrades = FuturesUnordered::new();
    let mut active = None;
    loop {
        tokio::select! {
            biased;
            Some(upgrade) = upgrades.next(), if !upgrades.is_empty() => {
                let Some(transport) = upgrade else { continue };
                let connection = transport.correlation_id();
                // Only this loop polls sessions. Dropping the previous session
                // revokes its events and cancels its turn before the new session
                // can run, without waiting for the old socket or a close handshake.
                if let Some((previous, run)) = active.take() {
                    drop(run);
                    tracing::debug!(target: "ursa::voice", connection = %previous,
                        replacement = %connection, "device connection replaced");
                }
                active = Some((connection, Box::pin(session(
                    transport, &agent, &conversation, &transcribe, &open_synthesis,
                ))));
            }
            Some((connection, result)) = async {
                let (connection, run) = active.as_mut()?;
                Some((*connection, run.await))
            }, if active.is_some() => {
                active = None;
                if let Err(error) = result {
                    tracing::debug!(target: "ursa::voice", %connection, %error, "device disconnected");
                }
            }
            accepted = listener.accept(), if upgrades.len() < MAX_PENDING_UPGRADES => {
                let (tcp, _) = accepted?;
                upgrades.push(WebSocketTransport::accept(tcp));
            }
        }
    }
}

/// The live device connection one session speaks through.
struct LiveConnection {
    trace_id: ConnectionId,
    results: ResultDelivery,
}

impl LiveConnection {
    fn open(agent: &Agent, conversation: &ConversationId, correlation_id: uuid::Uuid) -> Self {
        let id = ConnectionId(correlation_id);
        Self {
            trace_id: id,
            results: agent.result_delivery(conversation.clone(), id),
        }
    }
}

/// Delivery facts for the spoken segments the next model turn reports.
/// They survive intermediary announcement turns, and a turn cancelled before it
/// reaches the model still reports them.
#[derive(Default)]
struct DeliveryLedger {
    pending: Vec<Delivery>,
}

impl DeliveryLedger {
    /// The facts a foreground turn that is starting reports.
    fn pending(&self) -> Vec<Delivery> {
        self.pending.clone()
    }

    /// End the current phase and retain its playback facts for the next foreground turn.
    fn finish_playback(&mut self, phase: &mut Phase, span: &Span) {
        let Phase::Reply(playback) = std::mem::replace(phase, Phase::Idle) else {
            return;
        };
        playback.log_abandoned_result(span);
        if playback.announcement {
            self.pending.extend(playback.facts);
        } else if !playback.facts.is_empty() {
            self.pending = playback.facts;
        }
    }
}

struct TurnTiming {
    epoch: TurnEpoch,
    span: Span,
    started_at: Instant,
    submitted_at: Option<Instant>,
}

impl TurnTiming {
    fn new(parent: &Span, connection: ConnectionId, epoch: TurnEpoch, started_at: Instant) -> Self {
        Self {
            epoch,
            span: tracing::debug_span!(target: "ursa::voice", parent: parent, "voice_turn", connection = %connection.0, epoch = u64::from(epoch)),
            started_at,
            submitted_at: None,
        }
    }

    fn since_submit_ms(&self) -> Option<u64> {
        self.submitted_at.map(|at| at.elapsed().as_millis() as u64)
    }
}

type ReplyRequest = BoxFuture<'static, Result<mpsc::Receiver<Reply>, &'static str>>;

enum Phase {
    Idle,
    Recording(Recording),
    Transcribing {
        transcript: Transcript,
        preheat: Preheat,
    },
    StartingReply {
        request: ReplyRequest,
        cancel_on_drop: DropGuard,
        turn_text: String,
        announcement: bool,
    },
    Reply(Box<Playback>),
}

struct Recording {
    audio: mpsc::Sender<Vec<u8>>,
    transcript: Transcript,
    preheat: Preheat,
}

impl Recording {
    fn start(transcribe: &Transcribe, span: &Span, preheat: Preheat) -> Self {
        let (audio, incoming) = mpsc::channel(RECORDING_QUEUE_FRAMES);
        Self {
            audio,
            transcript: Box::pin(transcribe(incoming).instrument(span.clone())),
            preheat,
        }
    }

    fn push(&mut self, frame: Vec<u8>) -> Result<(), &'static str> {
        self.audio
            .try_send(frame)
            .map_err(|_| "recording audio queue unavailable")
    }

    fn finish(self) -> (Transcript, Preheat) {
        // Tell the running provider to send its terminal packet by closing its input.
        drop(self.audio);
        (self.transcript, self.preheat)
    }
}

struct Playback {
    span: Span,
    replies: mpsc::Receiver<Reply>,
    _cancel_on_drop: DropGuard,
    turn_text: String,
    announcement: bool,
    facts: Vec<Delivery>,
    segment: SegmentPlayback,
    queued: Option<QueuedReply>,
    related_request: Option<(ReplyRequest, DropGuard)>,
}

enum QueuedReply {
    Prepared(SegmentAudio),
    Background(ResultSegment),
    Failed,
}

struct SegmentAudio {
    id: u64,
    source: DeliverySource,
    point: DeliveryPoint,
    input: Option<SynthesisText>,
    audio: stream::Peekable<SynthesisStream>,
    started_at: Instant,
    prefetched_at: Option<Duration>,
    write_started: Option<Instant>,
    playback_tail: Option<time::Instant>,
    audio_frames: u64,
    audio_samples: u64,
}

impl SegmentAudio {
    /// Open synthesis and queue the first text increment before starting playback.
    fn new(
        next_segment: &mut u64,
        text: String,
        source: DeliverySource,
        turn_text: &str,
        connection: ConnectionId,
        epoch: TurnEpoch,
        open_synthesis: &OpenSynthesis,
    ) -> Result<Self, SynthesisError> {
        let id = *next_segment;
        *next_segment += 1;
        let started_at = Instant::now();
        let session = open_synthesis(SynthesisContext {
            connection: Some(connection),
            epoch: Some(epoch),
            turn_text: turn_text.to_owned(),
            segment: id,
        });
        session.speak(text)?;
        let SynthesisSession { input, audio } = session;
        Ok(Self {
            id,
            source,
            point: DeliveryPoint::Selected,
            input: Some(input),
            audio: audio.peekable(),
            started_at,
            prefetched_at: None,
            write_started: None,
            playback_tail: None,
            audio_frames: 0,
            audio_samples: 0,
        })
    }

    async fn next_audio(&mut self) -> Option<PcmBlock> {
        if self.write_started.is_some() {
            return pending().await;
        }
        if let Some(tail) = self.playback_tail
            && let Some(Ok(samples)) = Pin::new(&mut self.audio).peek().await
        {
            let wait_until = tail + pcm_duration(samples.len() as u64);
            if let Some(ready_at) = wait_until.checked_sub(PLAYBACK_HEADROOM)
                && ready_at > time::Instant::now()
            {
                time::sleep_until(ready_at).await;
            }
        }
        self.audio.next().await
    }

    fn end_input(&mut self) {
        if let Some(input) = self.input.take() {
            input.finish();
        }
    }
}

enum SegmentPlayback {
    Idle,
    Streaming {
        segment: SegmentAudio,
    },
    /// Synthesis finished. A matching acknowledgment is valid once SegmentEnd is written.
    AwaitingAcknowledgment {
        segment: u64,
        source: DeliverySource,
        started_at: Instant,
        sent_at: Option<time::Instant>,
        audio_frames: u64,
        audio_samples: u64,
    },
}

impl SegmentPlayback {
    async fn next(&mut self, span: &Span) -> Work {
        let Self::Streaming { segment } = self else {
            return pending().await;
        };
        match segment.next_audio().await {
            Some(Ok(samples)) => Work::Audio(samples),
            Some(Err(error)) => {
                tracing::warn!(target: "ursa::voice", parent: span, segment = segment.id, %error, "speech synthesis failed");
                Work::Failed("synthesis")
            }
            None if segment.input.is_some() => Work::Failed("synthesis_truncated"),
            None if segment.audio_samples != 0 => Work::AudioEnded,
            None => Work::Failed("synthesis_empty"),
        }
    }
}

impl Playback {
    fn new(
        replies: mpsc::Receiver<Reply>,
        cancel_on_drop: DropGuard,
        turn_text: String,
        span: Span,
    ) -> Self {
        Self {
            span,
            replies,
            _cancel_on_drop: cancel_on_drop,
            turn_text,
            announcement: false,
            facts: Vec::new(),
            segment: SegmentPlayback::Idle,
            queued: None,
            related_request: None,
        }
    }

    async fn next(&mut self, results: &ResultDelivery) -> Work {
        if let Some((request, _)) = &mut self.related_request {
            return Work::RelatedReplyStarted(request.await);
        }
        if matches!(self.segment, SegmentPlayback::Idle) {
            return match self.queued.take() {
                Some(QueuedReply::Prepared(segment)) => Work::PlayPrepared(segment),
                Some(QueuedReply::Background(segment)) => Work::PlayReport(segment),
                Some(QueuedReply::Failed) => Work::Failed("agent"),
                None => match self.replies.recv().await {
                    Some(Reply::Background(segment)) => Work::PlayReport(segment),
                    Some(Reply::Failed) => Work::Failed("agent"),
                    Some(reply) => Work::Reply(reply),
                    None => results.next_related().map_or(Work::Done, Work::Announce),
                },
            };
        }
        let current_input_open = matches!(&self.segment,
            SegmentPlayback::Streaming { segment } if segment.input.is_some());
        let prepared_input_open = matches!(&self.queued,
            Some(QueuedReply::Prepared(segment)) if segment.input.is_some());
        // Once the lookahead is full, later replies stay in the Agent's queue until the ACK.
        // Keep draining that bounded queue while a segment is still accepting text.
        // A closed Agent channel without a segment end means the turn failed mid-speech: fail
        // instead of waiting for text that will never finish the open synthesis session.
        tokio::select! {
            work = self.segment.next(&self.span) => work,
            Some(reply) = async {
                self.replies.recv().await.or_else(|| {
                    (current_input_open || prepared_input_open).then_some(Reply::Failed)
                })
            }, if self.queued.is_none() || current_input_open || prepared_input_open => {
                if current_input_open && matches!(reply, Reply::Failed) {
                    Work::Failed("agent")
                } else {
                    Work::Reply(reply)
                }
            }
            work = Self::prefetch(&mut self.queued) => work,
        }
    }

    fn input_segment(&mut self) -> Option<&mut SegmentAudio> {
        if let SegmentPlayback::Streaming { segment } = &mut self.segment
            && segment.input.is_some()
        {
            return Some(segment);
        }
        match &mut self.queued {
            Some(QueuedReply::Prepared(segment)) if segment.input.is_some() => Some(segment),
            _ => None,
        }
    }

    fn play(&mut self, mut audio: SegmentAudio) {
        debug_assert!(matches!(self.segment, SegmentPlayback::Idle));
        audio.point = DeliveryPoint::Delivering;
        self.facts.push(Delivery {
            segment: audio.id,
            source: audio.source.clone(),
            point: audio.point,
        });
        self.segment = SegmentPlayback::Streaming { segment: audio };
    }

    fn audio_queued(&mut self, started: Instant) {
        let SegmentPlayback::Streaming { segment } = &mut self.segment else {
            unreachable!("PCM is queued only while streaming");
        };
        debug_assert!(segment.write_started.is_none());
        segment.write_started = Some(started);
    }

    /// Apply write completion and return the total samples for a newly written segment end.
    fn written(&mut self, write: PlaybackWrite, turn: &TurnTiming) -> Option<u64> {
        let now = time::Instant::now();
        match (&mut self.segment, write) {
            (
                SegmentPlayback::Streaming { segment },
                PlaybackWrite::Audio {
                    epoch,
                    segment: id,
                    samples,
                },
            ) if epoch == turn.epoch && segment.id == id => {
                let started = segment.write_started.take()?;
                // A delayed write drains the previous lead. Only completed writes
                // contribute, so stalls cannot accumulate a backlog of ready PCM.
                let tail = segment.playback_tail.map_or(now, |tail| tail.max(now));
                segment.playback_tail = Some(tail + pcm_duration(samples as u64));
                segment.audio_frames += 1;
                segment.audio_samples += samples as u64;
                if segment.point < DeliveryPoint::FirstAudioWritten {
                    segment.point = DeliveryPoint::FirstAudioWritten;
                    self.facts
                        .last_mut()
                        .expect("active segment has delivery facts")
                        .point = segment.point;
                    let after = segment
                        .prefetched_at
                        .unwrap_or(started - segment.started_at);
                    tracing::debug!(target: "ursa::voice", parent: &turn.span, segment = id,
                        first_segment = self.facts.len() == 1, pcm_samples = samples,
                        ttfa_ms = after.as_millis(), send_ms = started.elapsed().as_millis(),
                        since_button_up_ms = turn.since_submit_ms(), "first audio sent");
                }
            }
            (
                SegmentPlayback::AwaitingAcknowledgment {
                    segment,
                    started_at,
                    sent_at,
                    audio_samples,
                    ..
                },
                PlaybackWrite::SegmentEnd { epoch, segment: id },
            ) if epoch == turn.epoch && *segment == id && sent_at.is_none() => {
                *sent_at = Some(now);
                tracing::debug!(target: "ursa::voice", parent: &turn.span, segment = id,
                    stream_ms = started_at.elapsed().as_millis(), "segment end sent");
                return Some(*audio_samples);
            }
            _ => {} // A write that was already in flight can finish after interruption.
        }
        None
    }

    /// The current segment whose audio ended and now needs its `SegmentEnd`.
    fn streaming_segment(&self) -> Option<u64> {
        match &self.segment {
            SegmentPlayback::Streaming { segment } => Some(segment.id),
            _ => None,
        }
    }

    fn end_segment(&mut self) {
        let SegmentPlayback::Streaming { segment } = &self.segment else {
            unreachable!("SegmentEnd is queued only after streaming");
        };
        debug_assert!(segment.write_started.is_none());
        self.segment = SegmentPlayback::AwaitingAcknowledgment {
            segment: segment.id,
            source: segment.source.clone(),
            started_at: segment.started_at,
            sent_at: None,
            audio_frames: segment.audio_frames,
            audio_samples: segment.audio_samples,
        };
    }

    async fn prefetch(queued: &mut Option<QueuedReply>) -> Work {
        if let Some(QueuedReply::Prepared(segment)) = queued
            && segment.prefetched_at.is_none()
        {
            let ready = Pin::new(&mut segment.audio)
                .peek()
                .await
                .is_some_and(Result::is_ok);
            let after = segment.started_at.elapsed();
            segment.prefetched_at = Some(after);
            return Work::Prefetched {
                segment: segment.id,
                after,
                ready,
            };
        }
        pending().await
    }

    fn acknowledge(&mut self, id: u64) -> Option<(Duration, u64, Option<BackgroundResultId>)> {
        let SegmentPlayback::AwaitingAcknowledgment {
            segment,
            source,
            sent_at: Some(sent_at),
            audio_frames,
            ..
        } = &self.segment
        else {
            return None;
        };
        if id != *segment {
            return None;
        }
        self.facts
            .last_mut()
            .expect("active segment has delivery facts")
            .point = DeliveryPoint::Acknowledged;
        let result = match source {
            DeliverySource::Reply(_) => None,
            DeliverySource::Result(result) => Some(result.clone()),
        };
        let acknowledged = (sent_at.elapsed(), *audio_frames, result);
        self.segment = SegmentPlayback::Idle;
        Some(acknowledged)
    }

    fn log_abandoned_result(&self, span: &Span) {
        let (segment, source) = match &self.segment {
            SegmentPlayback::Idle => return,
            SegmentPlayback::Streaming { segment } => (segment.id, &segment.source),
            SegmentPlayback::AwaitingAcknowledgment {
                segment, source, ..
            } => (*segment, source),
        };
        if let DeliverySource::Result(result) = source {
            tracing::debug!(target: "ursa::voice", parent: span, segment, ?result, "Abandoned background result delivery");
        }
    }
}

enum Work {
    Transcript(Result<String, SpeechError>),
    ReplyStarted(Result<mpsc::Receiver<Reply>, &'static str>),
    RelatedReplyStarted(Result<mpsc::Receiver<Reply>, &'static str>),
    Reply(Reply),
    PlayPrepared(SegmentAudio),
    PlayReport(ResultSegment),
    Prefetched {
        segment: u64,
        after: Duration,
        ready: bool,
    },
    Announce(ResultSegment),
    Audio(Vec<i16>),
    AudioEnded,
    Done,
    Failed(&'static str),
}

impl Phase {
    async fn next(&mut self, results: &ResultDelivery) -> Work {
        match self {
            Phase::Idle => match results.next_idle() {
                Some(segment) => Work::Announce(segment),
                None => pending().await,
            },
            Phase::Recording(recording) => Work::Transcript(recording.transcript.as_mut().await),
            Phase::Transcribing { transcript, .. } => Work::Transcript(transcript.await),
            Phase::StartingReply { request, .. } => Work::ReplyStarted(request.await),
            Phase::Reply(playback) => playback.next(results).await,
        }
    }
}

async fn session(
    mut transport: impl DeviceTransport,
    agent: &Agent,
    conversation: &ConversationId,
    transcribe: &Transcribe,
    open_synthesis: &OpenSynthesis,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let connection = LiveConnection::open(agent, conversation, transport.correlation_id());
    let connection_span = tracing::debug_span!(target: "ursa::voice", "voice_connection", connection = %connection.trace_id.0, conversation = %conversation);
    tracing::debug!(target: "ursa::voice", parent: &connection_span, "device connected");
    let completions = agent.background_results(&connection.results).fuse();
    futures::pin_mut!(completions);
    let clock = time::Instant::now();
    let mut turns = TurnCoordinator::default();
    let mut phase = Phase::Idle;
    let mut ledger = DeliveryLedger::default();
    let mut next_segment = 1;
    let mut timing: Option<TurnTiming> = None;
    loop {
        let ack_deadline = turns.ack_deadline();
        let can_advance = !matches!(phase, Phase::Idle | Phase::Reply(_))
            || transport.write_room() > WRITE_CONTROL_HEADROOM;
        tokio::select! {
            biased;
            () = async { time::sleep_until(clock + ack_deadline.expect("ACK deadline")).await }, if ack_deadline.is_some() => {
                if let Decision::End { epoch, terminal } = turns.apply(Event::Tick, clock.elapsed()) {
                    let turn = timing.take().expect("timed-out turn has timing");
                    tracing::warn!(target: "ursa::voice", parent: &turn.span, "playback acknowledgment timed out");
                    finish_turn(&mut transport, &mut phase, &mut ledger, &turn, epoch, terminal)?;
                }
            }
            uplink = transport.recv() => match uplink? {
                Some(UplinkEvent::Frame(UplinkFrame::Control(event))) => {
                    let ack = match event {
                        DeviceEvent::PlaybackAck { epoch, segment } => Some((epoch, segment)),
                        _ => None,
                    };
                    let decision = turns.apply(Event::Control(event), clock.elapsed());
                    match decision {
                        Decision::StartRecording { epoch, preempted, interrupted } => {
                            let pressed_at = Instant::now();
                            if let Some(previous) = preempted {
                                let turn = timing.as_ref().expect("preempted turn has timing");
                                let message = match phase {
                                    Phase::Transcribing { .. } => "transcription interrupted",
                                    Phase::Reply(_) | Phase::StartingReply { .. } => "playback interrupted",
                                    _ => "recording interrupted",
                                };
                                let (segment, unconfirmed_count) = match &phase {
                                    Phase::Reply(playback) => (
                                        playback.facts.last().map(|fact| fact.segment),
                                        playback.facts.iter().filter(|fact| !fact.is_confirmed()).count(),
                                    ),
                                    _ => (None, 0),
                                };
                                finish_turn(&mut transport, &mut phase, &mut ledger, turn, previous, Terminal::Ended)?;
                                tracing::debug!(target: "ursa::voice", parent: &turn.span,
                                    interrupting_epoch = u64::from(epoch), ?interrupted, segment,
                                    unconfirmed_count, signal_ms = pressed_at.elapsed().as_millis(),
                                    since_button_up_ms = turn.since_submit_ms(), "{message}");
                            }
                            let turn = TurnTiming::new(&connection_span, connection.trace_id, epoch, pressed_at);
                            tracing::debug!(target: "ursa::voice", parent: &turn.span, "button down");
                            let preheat = agent.preheat(conversation.clone());
                            phase = Phase::Recording(Recording::start(transcribe, &turn.span, preheat));
                            tracing::debug!(target: "ursa::voice", parent: &turn.span, "transcription started");
                            write_control(&mut transport, VoiceEvent::TurnStarted { epoch, origin: TurnOrigin::User })?;
                            tracing::debug!(target: "ursa::voice", parent: &turn.span,
                                elapsed_ms = pressed_at.elapsed().as_millis(), "recording signal sent");
                            timing = Some(turn);
                        }
                        Decision::SubmitRecording { bytes } => {
                            let Phase::Recording(recording) = std::mem::replace(&mut phase, Phase::Idle) else {
                                unreachable!("only recording can be submitted");
                            };
                            let turn = timing.as_mut().expect("recording has timing");
                            turn.submitted_at = Some(Instant::now());
                            tracing::debug!(target: "ursa::voice", parent: &turn.span,
                                bytes, recording_ms = turn.started_at.elapsed().as_millis(), "button up");
                            connection.results.await_input();
                            let (transcript, preheat) = recording.finish();
                            phase = Phase::Transcribing { transcript, preheat };
                        }
                        Decision::Acknowledge { segment } => {
                            let Phase::Reply(playback) = &mut phase else { unreachable!("only a reply has playback") };
                            let turn = timing.as_ref().expect("playback has timing");
                            let (after, sent_audio_frames, result) = playback.acknowledge(segment)
                                .expect("coordinator accepted only a written segment end");
                            if let Some(result) = result {
                                tracing::debug!(target: "ursa::voice", parent: &turn.span, segment, ?result, "Confirmed background result delivery");
                            }
                            tracing::debug!(target: "ursa::voice", parent: &turn.span, segment,
                                ack_ms = after.as_millis(), sent_audio_frames, "playback acknowledged");
                        }
                        Decision::End { epoch, terminal } => {
                            let turn = timing.take().expect("ending turn has timing");
                            finish_turn(&mut transport, &mut phase, &mut ledger, &turn, epoch, terminal)?;
                        }
                        Decision::Ignore => {
                            if let Some((epoch, segment)) = ack {
                                tracing::debug!(target: "ursa::voice", parent: &connection_span,
                                    epoch = u64::from(epoch), segment, "playback acknowledgment ignored");
                            }
                        },
                        _ => unreachable!("unexpected control decision"),
                    }
                }
                Some(UplinkEvent::Frame(UplinkFrame::Audio(bytes))) => {
                    let Some(epoch) = UplinkAudio::epoch(&bytes) else { continue };
                    let pcm = UplinkAudio::decode(&bytes).ok().map(|audio| audio.pcm);
                    let mut decision = turns.apply(Event::RecordingAudio { epoch, bytes: pcm.map(|pcm| pcm.len()) }, clock.elapsed());
                    if decision == Decision::PushRecording {
                        let Phase::Recording(recording) = &mut phase else { unreachable!("PCM requires a recording") };
                        if let Err(reason) = recording.push(pcm.expect("accepted PCM has been validated").to_vec()) {
                            let turn = timing.as_ref().expect("recording has timing");
                            tracing::debug!(target: "ursa::voice", parent: &turn.span, reason, "recording failed");
                            decision = turns.apply(Event::Finish { epoch, terminal: Terminal::Failed }, clock.elapsed());
                        }
                    }
                    if let Decision::End { epoch, terminal } = decision {
                        connection.results.await_input();
                        let turn = timing.take().expect("ending turn has timing");
                        finish_turn(&mut transport, &mut phase, &mut ledger, &turn, epoch, terminal)?;
                    }
                }
                Some(UplinkEvent::Written(write)) => {
                    if let Phase::Reply(playback) = &mut phase
                        && let Some(samples) = playback.written(write, timing.as_ref().expect("playback has timing"))
                        && let PlaybackWrite::SegmentEnd { epoch, segment } = write
                    {
                        let decision = turns.apply(Event::SegmentEndWritten { epoch, segment, samples }, clock.elapsed());
                        debug_assert_eq!(decision, Decision::AwaitAcknowledgment);
                    }
                }
                Some(UplinkEvent::Writable) => {},
                None => {
                    tracing::debug!(target: "ursa::voice", parent: &connection_span, "device connection ended");
                    transport.close().await?;
                    return Ok(());
                }
            },
            Some(()) = completions.next() => {},
            work = phase.next(&connection.results), if can_advance => match work {
                Work::Transcript(result) => {
                    let turn = timing.as_ref().expect("transcription has timing");
                    let has_text = result.as_ref().is_ok_and(|text| !text.trim().is_empty());
                    let outcome = match &result {
                        Ok(_) if has_text => TranscriptOutcome::Text,
                        Ok(_) => TranscriptOutcome::Empty,
                        Err(error) => {
                            tracing::warn!(parent: &turn.span, %error, kind = ?error.kind,
                                retryable = error.is_retryable(), "speech transcription failed");
                            TranscriptOutcome::Failed
                        }
                    };
                    tracing::debug!(target: "ursa::voice", parent: &turn.span, ?outcome, has_text,
                        elapsed_ms = turn.since_submit_ms(), "transcription finished");
                    match turns.apply(Event::Transcript { epoch: turn.epoch, outcome }, clock.elapsed()) {
                        Decision::StartReply => {
                            let Phase::Transcribing { preheat, .. } = std::mem::replace(&mut phase, Phase::Idle) else {
                                unreachable!("only submitted transcripts can start replies");
                            };
                            let text = result.expect("reply requires final transcript text");
                            let cancel = CancellationToken::new();
                            let request = SpokenTurn::delivering(
                                connection.results.clone(), text.clone(), ledger.pending(), cancel.clone(),
                            ).with_preheat(preheat);
                            let agent = agent.clone();
                            phase = Phase::StartingReply {
                                request: Box::pin(async move { agent.ask(request).await }.instrument(turn.span.clone())),
                                cancel_on_drop: cancel.drop_guard(),
                                turn_text: text,
                                announcement: false,
                            };
                        }
                        Decision::End { epoch, terminal } => {
                            if matches!(phase, Phase::Recording(_)) {
                                connection.results.await_input();
                            }
                            let turn = timing.take().expect("ending turn has timing");
                            finish_turn(&mut transport, &mut phase, &mut ledger, &turn, epoch, terminal)?;
                        }
                        _ => unreachable!("unexpected transcript decision"),
                    }
                }
                Work::ReplyStarted(result) => {
                    let turn = timing.as_ref().expect("reply has timing");
                    match result {
                        Ok(replies) => {
                            let Phase::StartingReply { cancel_on_drop, turn_text, announcement, .. } =
                                std::mem::replace(&mut phase, Phase::Idle) else { unreachable!() };
                            let mut playback = Playback::new(replies, cancel_on_drop, turn_text, turn.span.clone());
                            playback.announcement = announcement;
                            phase = Phase::Reply(Box::new(playback));
                        }
                        Err(error) => {
                            tracing::warn!(target: "ursa::voice", parent: &turn.span, error, "agent reply failed to start");
                            fail_playback(&mut transport, &mut phase, &mut ledger, &mut turns, turn, clock.elapsed(), "agent")?;
                            timing = None;
                        }
                    }
                }
                Work::RelatedReplyStarted(result) => {
                    let turn = timing.as_ref().expect("reply has timing");
                    match result {
                        Ok(replies) => {
                            let Phase::Reply(playback) = &mut phase else { unreachable!() };
                            let (_, cancel_on_drop) = playback.related_request.take().expect("related reply request");
                            playback.replies = replies;
                            playback._cancel_on_drop = cancel_on_drop;
                        }
                        Err(error) => {
                            tracing::warn!(target: "ursa::voice", parent: &turn.span, error, "agent reply failed to start");
                            fail_playback(&mut transport, &mut phase, &mut ledger, &mut turns, turn, clock.elapsed(), "agent")?;
                            timing = None;
                        }
                    }
                }
                Work::Announce(segment) => {
                    let cancel = CancellationToken::new();
                    let agent = agent.clone();
                    let results = connection.results.clone();
                    let request_cancel = cancel.clone();
                    let request = async move {
                        agent.announce_background_result(&results, segment, request_cancel).await
                    };
                    if let Phase::Reply(playback) = &mut phase {
                        let span = timing.as_ref().expect("reply has timing").span.clone();
                        playback.related_request = Some((Box::pin(request.instrument(span)), cancel.drop_guard()));
                    } else {
                        let Decision::StartProactive { epoch } = turns.apply(Event::StartProactive, clock.elapsed()) else {
                            // The connection exhausted its proactive epoch range.
                            transport.close().await?;
                            return Ok(());
                        };
                        let turn = TurnTiming::new(&connection_span, connection.trace_id, epoch, Instant::now());
                        write_control(&mut transport, VoiceEvent::TurnStarted { epoch, origin: TurnOrigin::Proactive })?;
                        tracing::debug!(target: "ursa::voice", parent: &turn.span, "idle announcement started");
                        phase = Phase::StartingReply {
                            request: Box::pin(request.instrument(turn.span.clone())),
                            cancel_on_drop: cancel.drop_guard(),
                            turn_text: String::new(),
                            announcement: true,
                        };
                        timing = Some(turn);
                    }
                }
                Work::Reply(reply) => {
                    let failure = 'reply: {
                        let Phase::Reply(playback) = &mut phase else { unreachable!() };
                        match reply {
                            Reply::Segment { text, source } => {
                                if let Some(segment) = playback.input_segment() {
                                    if let Err(error) = segment.input.as_ref().expect("segment accepts text").speak(text) {
                                        let segment = segment.id;
                                        tracing::warn!(target: "ursa::voice", parent: &playback.span, segment, %error, "speech synthesis failed");
                                        break 'reply Some("synthesis");
                                    }
                                } else {
                                    let turn = timing.as_ref().expect("playback has timing");
                                    let current = matches!(playback.segment, SegmentPlayback::Idle);
                                    let message = if current { "synthesis started" } else { "synthesis started ahead of playback" };
                                    let segment = next_segment;
                                    tracing::debug!(target: "ursa::voice", parent: &turn.span, segment,
                                        since_button_up_ms = turn.since_submit_ms(), "{message}");
                                    let audio = match SegmentAudio::new(
                                        &mut next_segment, text, DeliverySource::Reply(source), &playback.turn_text,
                                        connection.trace_id, turn.epoch, open_synthesis,
                                    ) {
                                        Ok(audio) => audio,
                                        Err(error) => {
                                            tracing::warn!(target: "ursa::voice", parent: &turn.span, segment, %error, "speech synthesis failed");
                                            break 'reply Some("synthesis");
                                        }
                                    };
                                    if current {
                                        start_segment(playback, audio, &mut turns, turn.epoch, clock.elapsed());
                                    } else {
                                        playback.queued = Some(QueuedReply::Prepared(audio));
                                    }
                                }
                            }
                            Reply::SegmentEnd => {
                                if let Some(segment) = playback.input_segment() {
                                    segment.end_input();
                                }
                            }
                            Reply::Background(segment) => playback.queued = Some(QueuedReply::Background(segment)),
                            Reply::Failed => playback.queued = Some(QueuedReply::Failed),
                        }
                        None
                    };
                    if let Some(stage) = failure {
                        let turn = timing.as_ref().expect("playback has timing");
                        fail_playback(&mut transport, &mut phase, &mut ledger, &mut turns, turn, clock.elapsed(), stage)?;
                        timing = None;
                    }
                }
                Work::Prefetched { segment, after, ready } => {
                    let turn = timing.as_ref().expect("playback has timing");
                    tracing::debug!(target: "ursa::voice", parent: &turn.span, segment,
                        synthesis_ms = after.as_millis(), ready, "next segment synthesis reached first audio");
                }
                Work::PlayPrepared(audio) => {
                    let Phase::Reply(playback) = &mut phase else { unreachable!() };
                    let turn = timing.as_ref().expect("playback has timing");
                    start_segment(playback, audio, &mut turns, turn.epoch, clock.elapsed());
                }
                Work::PlayReport(ResultSegment { id, text, .. }) => {
                    let Phase::Reply(playback) = &mut phase else { unreachable!() };
                    // Reports are claimed only at point 2, when they become the current segment.
                    let Some(result) = connection.results.take_for_segment(&id) else { continue };
                    let turn = timing.as_ref().expect("playback has timing");
                    let segment = next_segment;
                    tracing::debug!(target: "ursa::voice", parent: &turn.span, segment,
                        ?result, since_button_up_ms = turn.since_submit_ms(), "synthesis started");
                    match SegmentAudio::new(
                        &mut next_segment, text, DeliverySource::Result(result), &playback.turn_text,
                        connection.trace_id, turn.epoch, open_synthesis,
                    ) {
                        Ok(mut audio) => {
                            audio.end_input();
                            start_segment(playback, audio, &mut turns, turn.epoch, clock.elapsed());
                        }
                        Err(error) => {
                            tracing::warn!(target: "ursa::voice", parent: &turn.span, segment, %error, "speech synthesis failed");
                            fail_playback(&mut transport, &mut phase, &mut ledger, &mut turns, turn, clock.elapsed(), "synthesis")?;
                            timing = None;
                        }
                    }
                }
                Work::Audio(samples) => {
                    let turn = timing.as_ref().expect("playback has timing");
                    if samples.is_empty() {
                        fail_playback(&mut transport, &mut phase, &mut ledger, &mut turns, turn, clock.elapsed(), "missing_samples")?;
                        timing = None;
                        continue;
                    }
                    let Phase::Reply(playback) = &mut phase else { unreachable!() };
                    let segment = playback.streaming_segment().expect("active segment");
                    let started = Instant::now();
                    let audio = DownlinkAudio { epoch: turn.epoch, segment, samples };
                    if let Err(error) = transport.write(DownlinkFrame::Audio(audio)) {
                        tracing::warn!(target: "ursa::voice", parent: &turn.span, segment, %error, "audio write failed");
                        fail_playback(&mut transport, &mut phase, &mut ledger, &mut turns, turn, clock.elapsed(), "audio_write")?;
                        timing = None;
                        continue;
                    }
                    playback.audio_queued(started);
                }
                Work::AudioEnded => {
                    let turn = timing.as_ref().expect("playback has timing");
                    let Phase::Reply(playback) = &mut phase else { unreachable!() };
                    let Some(segment) = playback.streaming_segment() else {
                        unreachable!("audio ended for a segment that was not streaming");
                    };
                    if let Err(error) = write_control(&mut transport, VoiceEvent::SegmentEnd { epoch: turn.epoch, segment }) {
                        tracing::warn!(target: "ursa::voice", parent: &turn.span, segment, %error, "segment end write failed");
                        fail_playback(&mut transport, &mut phase, &mut ledger, &mut turns, turn, clock.elapsed(), "segment_end_write")?;
                        timing = None;
                        continue;
                    }
                    playback.end_segment();
                }
                Work::Done => {
                    let turn = timing.take().expect("playback has timing");
                    tracing::debug!(target: "ursa::voice", parent: &turn.span, outcome = "ok",
                        since_button_up_ms = turn.since_submit_ms(), "voice turn finished");
                    let Decision::End { epoch, terminal } = turns.apply(Event::Finish {
                        epoch: turn.epoch, terminal: Terminal::Ended,
                    }, clock.elapsed()) else { unreachable!("only an active turn finishes") };
                    finish_turn(&mut transport, &mut phase, &mut ledger, &turn, epoch, terminal)?;
                }
                Work::Failed(stage) => {
                    let turn = timing.as_ref().expect("playback has timing");
                    fail_playback(&mut transport, &mut phase, &mut ledger, &mut turns, turn, clock.elapsed(), stage)?;
                    timing = None;
                }
            }
        }
    }
}

/// Queue a control event without silently dropping queued PCM from an active segment.
/// Callers that interrupt or fail playback discard queued audio explicitly first.
fn write_control(
    transport: &mut impl DeviceTransport,
    event: VoiceEvent,
) -> Result<(), TransportError> {
    transport.write(DownlinkFrame::Control(event))
}

fn start_segment(
    playback: &mut Playback,
    audio: SegmentAudio,
    turns: &mut TurnCoordinator,
    epoch: TurnEpoch,
    now: Duration,
) {
    let decision = turns.apply(
        Event::StartSegment {
            epoch,
            segment: audio.id,
        },
        now,
    );
    debug_assert_eq!(decision, Decision::StartSegment);
    playback.play(audio);
}

fn finish_turn(
    transport: &mut impl DeviceTransport,
    phase: &mut Phase,
    ledger: &mut DeliveryLedger,
    turn: &TurnTiming,
    epoch: TurnEpoch,
    terminal: Terminal,
) -> Result<(), TransportError> {
    ledger.finish_playback(phase, &turn.span);
    transport.discard_queued_playback();
    write_control(transport, terminal.event(epoch))
}

fn fail_playback(
    transport: &mut impl DeviceTransport,
    phase: &mut Phase,
    ledger: &mut DeliveryLedger,
    turns: &mut TurnCoordinator,
    turn: &TurnTiming,
    now: Duration,
    stage: &'static str,
) -> Result<(), TransportError> {
    tracing::debug!(target: "ursa::voice", parent: &turn.span, outcome = stage, "voice turn failed");
    let Decision::End { epoch, terminal } = turns.apply(
        Event::Finish {
            epoch: turn.epoch,
            terminal: Terminal::Failed,
        },
        now,
    ) else {
        unreachable!("playback failure requires an active turn");
    };
    finish_turn(transport, phase, ledger, turn, epoch, terminal)
}
