//! 服务端 for one WebSocket 会话.
//!
//! Uplink binary frames are 20 ms PCM. Flowcat's `MockVad` (volume gate, no ONNX)
//! plus `VadProcessor` marks 停说 after [`STOP_SILENCE`] of silence. The utterance
//! is then 听写, completed, split into sentences, and 合成 back down the same socket.
//!
//! `build_cascaded_pipeline` speaks only when the whole 应答 is finished. This
//! server composes the cascaded pieces itself and places
//! `TextAggregatorProcessor<SimpleTextAggregator>` in front of `TtsProcessor` so
//! the first sentence can play before the rest of the completion arrives.
//!
//! Speech onset while that 应答 is still being sent is 打断. Flowcat broadcasts
//! `Interruption` and bumps the barge-in flag; the socket task sends
//! [`protocol::clear_text`] before 停说 and drops the rest of that playback. The
//! in-flight completion is cancelled, so it is not stored as a finished turn.

mod memory;
mod processors;
mod services;

use std::net::SocketAddr;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use flowcat_core::agent::text_filter::{SimpleTextAggregator, TextAggregatorProcessor};
use flowcat_core::audio::{MockVad, VadProcessor};
use flowcat_core::pipeline::{Pipeline, PipelineTask, PipelineTaskParams};
use flowcat_core::processor::FrameProcessor;
use flowcat_core::processor::frame::{AudioFrame, Frame, VadParams};
use flowcat_core::service::adapters::{LlmProcessor, SttProcessor, TtsProcessor};
use futures::{SinkExt, Stream, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

/// Silence after speech that ends the utterance (停说).
///
/// Passed to Flowcat `MockVad` as `VadParams::stop_secs`. 300 ms is inside the
/// 200–400 ms range. At 20 ms frames that is 15 zero frames after speech.
pub const STOP_SILENCE: std::time::Duration = std::time::Duration::from_millis(300);

/// Speech onset that counts as 打断.
///
/// Passed to Flowcat `MockVad` as `VadParams::start_secs`. On this board the
/// 喇叭 and the 麦克风 share a cavity, so the residual the AEC leaves behind
/// still crosses the volume gate. Measured on the flashed 1.85B with the
/// uplink PCM that the server actually receives, the longest residual run was
/// 2 frames of 32 ms (64 ms). Near-end speech holds the gate for 520 ms or
/// more. 280 ms (14 frames of 20 ms) sits between them and still lands before
/// 停说 (300 ms). 60 ms was inside the residual and cleared playback after
/// about half a second of every 应答.
pub const ONSET_SPEECH: std::time::Duration = std::time::Duration::from_millis(280);

/// Stream of 应答 text chunks from the completion double.
/// `Err` is a cloud failure. The session stays up and reports that error.
pub type CompletionStream = Pin<Box<dyn Stream<Item = Result<String, String>> + Send>>;

/// One 听写 and the 应答 that followed it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FinishedTurn {
    pub heard: String,
    pub reply: String,
}

/// 人格 and 档案, in characters. A longer tool call does not write.
pub const TEXT_CHAR_LIMIT: usize = 1000;

/// Which text a tool call replaces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextTarget {
    Persona,
    Profile,
}

const TEXT_FILES: [(TextTarget, &str); 2] =
    [(TextTarget::Persona, "人格"), (TextTarget::Profile, "档案")];

impl TextTarget {
    pub fn name(self) -> &'static str {
        TEXT_FILES
            .iter()
            .find(|(target, _)| *target == self)
            .map(|(_, name)| *name)
            .expect("文本")
    }

    pub fn parse(name: &str) -> Option<Self> {
        TEXT_FILES
            .iter()
            .find(|(_, known)| *known == name)
            .map(|(target, _)| *target)
    }

    pub(crate) fn index(self) -> usize {
        TEXT_FILES
            .iter()
            .position(|(target, _)| *target == self)
            .expect("文本")
    }
}

/// What a tool call did with one whole-text replace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOutcome {
    /// Held until playback finishes without 打断.
    Staged,
    /// Longer than the limit. `current` is the text still in effect.
    OverLimit { current: String },
}

/// Handle the 应答 tool uses to replace 人格 or 档案.
#[derive(Clone)]
pub struct TextWriter(Arc<dyn Fn(TextTarget, &str) -> WriteOutcome + Send + Sync>);

impl Default for TextWriter {
    fn default() -> Self {
        Self(Arc::new(|_target, _body| WriteOutcome::Staged))
    }
}

impl std::fmt::Debug for TextWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TextWriter")
    }
}

impl PartialEq for TextWriter {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for TextWriter {}

impl TextWriter {
    pub fn write(&self, target: TextTarget, body: &str) -> WriteOutcome {
        (self.0)(target, body)
    }
}

/// What the text model sees besides the new 听写.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PromptView {
    pub summary: Option<String>,
    pub recent: Vec<FinishedTurn>,
    pub retrieved: Vec<String>,
    /// 人格 text, or empty when that file is missing.
    pub persona: String,
    /// 档案 text, or empty when that file is missing.
    pub profile: String,
    writer: TextWriter,
}

/// In-process doubles for 听写, completion, and 合成. They do not open sockets.
/// 记忆 is the server's, loaded from the directory passed to [`bind`].
#[derive(Clone)]
pub struct SessionDoubles {
    /// PCM of one utterance → 听写 text, or the cloud error. Does not stop the process.
    pub transcribe: Arc<dyn Fn(&[i16]) -> Result<String, String> + Send + Sync>,
    /// New 听写 and the loaded 记忆 → streamed 应答. Does not write 记忆.
    /// A chunk `Err` is a cloud failure.
    pub complete: Arc<dyn Fn(&str, &PromptView) -> CompletionStream + Send + Sync>,
    /// One sentence → 16 kHz mono PCM, or the cloud error. Does not stop the process.
    pub synthesize: Arc<dyn Fn(&str) -> Result<Vec<i16>, String> + Send + Sync>,
    /// Previous summary, the 听写 and 应答 that just fell out of the latest
    /// 20 messages, and the current 人格 and 档案 → the one summary to store.
    /// Not called when nothing fell out. This call cannot write those texts.
    /// A cloud failure leaves the previous summary in place.
    pub summarize: Arc<
        dyn Fn(Option<&str>, &[FinishedTurn], &str, &str) -> Result<String, String> + Send + Sync,
    >,
    /// 应答 or 听写 text → a vector, or an error. Tests supply this; it does not
    /// call the network.
    pub embed: Arc<dyn Fn(&str) -> Result<Vec<f32>, String> + Send + Sync>,
}

impl PromptView {
    /// Replace 人格 or 档案. The server keeps the new text until playback
    /// finishes without 打断.
    pub fn write(&self, target: TextTarget, body: &str) -> WriteOutcome {
        self.writer.write(target, body)
    }

    pub fn writer(&self) -> TextWriter {
        self.writer.clone()
    }

    pub(crate) fn with_writer(
        mut self,
        writer: Arc<dyn Fn(TextTarget, &str) -> WriteOutcome + Send + Sync>,
    ) -> Self {
        self.writer = TextWriter(writer);
        self
    }
}

/// The 应答 in flight on one connection. Staged when its text ends, taken when
/// that text is ready to wait out playback, dropped on 打断.
pub(crate) struct TurnSlot {
    inner: Mutex<TurnInner>,
}

struct TurnInner {
    state: TurnState,
    texts: StagedTexts,
    /// File contents when this 应答 started, so a later edit is kept.
    origins: [String; 2],
}

enum TurnState {
    Idle,
    Staged(FinishedTurn),
}

/// 人格 and 档案 writes held for one 应答.
#[derive(Default)]
pub(crate) struct StagedTexts {
    slots: [Option<StagedText>; 2],
}

impl StagedTexts {
    pub(crate) fn take(&mut self, target: TextTarget) -> Option<StagedText> {
        self.slots[target.index()].take()
    }

    fn is_empty(&self) -> bool {
        self.slots.iter().all(Option::is_none)
    }
}

pub(crate) struct StagedText {
    pub(crate) body: String,
    pub(crate) origin: String,
}

/// A finished 应答, if it said anything, plus the text writes that commit with it.
pub(crate) struct PendingPlayback {
    pub(crate) turn: Option<FinishedTurn>,
    pub(crate) texts: StagedTexts,
}

impl TurnSlot {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(TurnInner {
                state: TurnState::Idle,
                texts: StagedTexts::default(),
                origins: [String::new(), String::new()],
            }),
        }
    }

    /// Remember the files as they are at the start of this 应答.
    pub(crate) fn begin(&self, persona: String, profile: String) {
        self.inner.lock().expect("文本").origins = [persona, profile];
    }

    pub(crate) fn stage(&self, turn: FinishedTurn) {
        self.inner.lock().expect("记忆").state = TurnState::Staged(turn);
    }

    /// Last successful write for `target` this turn replaces the body.
    /// The origin stays the file from [`begin`](Self::begin).
    pub(crate) fn stage_text(&self, target: TextTarget, body: String) {
        let mut inner = self.inner.lock().expect("文本");
        let origin = inner.origins[target.index()].clone();
        match &mut inner.texts.slots[target.index()] {
            Some(existing) => existing.body = body,
            empty => *empty = Some(StagedText { body, origin }),
        }
    }

    /// Body staged this turn, if a write already succeeded.
    pub(crate) fn staged_body(&self, target: TextTarget) -> Option<String> {
        let inner = self.inner.lock().expect("文本");
        inner.texts.slots[target.index()]
            .as_ref()
            .map(|text| text.body.clone())
    }

    /// The 应答 text has ended. The caller holds it until playback finishes.
    /// A write still commits when the spoken 应答 was empty.
    pub(crate) fn take(&self) -> Option<PendingPlayback> {
        let mut inner = self.inner.lock().expect("记忆");
        let texts = std::mem::take(&mut inner.texts);
        let turn = match std::mem::replace(&mut inner.state, TurnState::Idle) {
            TurnState::Staged(turn) => Some(turn),
            TurnState::Idle => None,
        };
        let wrote = !texts.is_empty();
        if turn.is_none() && !wrote {
            None
        } else {
            Some(PendingPlayback { turn, texts })
        }
    }

    /// 打断. A staged 应答 and its text writes are discarded.
    pub(crate) fn cancel(&self) -> Option<FinishedTurn> {
        let mut inner = self.inner.lock().expect("记忆");
        inner.state = TurnState::Idle;
        inner.texts = StagedTexts::default();
        None
    }
}

/// Server bound on the address passed to [`bind`].
pub struct BoundSession {
    pub local_addr: SocketAddr,
    cancel: CancellationToken,
    join: Option<JoinHandle<()>>,
}

impl BoundSession {
    /// Stop accepting connections and close open sessions.
    pub async fn shutdown(mut self) {
        self.cancel.cancel();
        if let Some(join) = self.join.take() {
            let _ = join.await;
        }
    }
}

impl Drop for BoundSession {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(join) = self.join.take() {
            join.abort();
        }
    }
}

/// Bind the session server and return its local address plus a shutdown handle.
///
/// `memory_dir` is created if needed. 记忆 is read and written there.
/// `bind_addr` is the numeric `ip:port` to listen on. Port `0` is ephemeral.
pub async fn bind(
    doubles: SessionDoubles,
    memory_dir: impl AsRef<Path>,
    bind_addr: &str,
) -> std::io::Result<BoundSession> {
    let memory = Arc::new(memory::MemoryStore::open(
        memory_dir.as_ref(),
        Arc::clone(&doubles.summarize),
        Arc::clone(&doubles.embed),
    )?);
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    let cancel = CancellationToken::new();
    let cancel_loop = cancel.clone();
    let join = tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = cancel_loop.cancelled() => break,
                accepted = listener.accept() => {
                    let Ok((socket, _)) = accepted else { break };
                    let doubles = doubles.clone();
                    let memory = Arc::clone(&memory);
                    let cancel = cancel_loop.clone();
                    tokio::spawn(async move {
                        session(socket, doubles, memory, cancel).await;
                    });
                }
            }
        }
    });
    Ok(BoundSession {
        local_addr,
        cancel,
        join: Some(join),
    })
}

fn pipeline_params() -> PipelineTaskParams {
    PipelineTaskParams {
        audio_in_sample_rate: protocol::SAMPLE_RATE_HZ,
        audio_out_sample_rate: protocol::SAMPLE_RATE_HZ,
        idle_timeout: None,
        cancel_on_idle: false,
        ..PipelineTaskParams::default()
    }
}

/// Build one connection's pipeline.
fn build_pipeline(
    doubles: SessionDoubles,
    memory: Arc<memory::MemoryStore>,
    downlink: mpsc::UnboundedSender<processors::DownlinkMessage>,
    interrupt: Arc<AtomicU64>,
    interrupt_notify: Arc<Notify>,
    suppress: Arc<AtomicBool>,
    turns: Arc<TurnSlot>,
) -> Pipeline {
    let mut vad_params = VadParams::default();
    vad_params.start_secs = ONSET_SPEECH.as_secs_f32();
    vad_params.stop_secs = STOP_SILENCE.as_secs_f32();
    // Amplitude 8000 is speech; a window of zeros is silence.
    vad_params.min_volume = 0.5;
    let vad = MockVad::with_params(
        protocol::SAMPLE_RATE_HZ,
        protocol::SAMPLES_PER_FRAME,
        vad_params,
    );
    let processors: Vec<Box<dyn FrameProcessor>> = vec![
        Box::new(
            VadProcessor::new(vad, protocol::SAMPLES_PER_FRAME)
                .with_interrupt_flag(Arc::clone(&interrupt))
                .with_interrupt_notify(interrupt_notify),
        ),
        processors::utterance_gate(),
        Box::new(SttProcessor::new(doubles.transcript())),
        Box::new(
            LlmProcessor::new(doubles.completion(Arc::clone(&turns), Arc::clone(&memory)))
                .with_interrupt_flag(interrupt),
        ),
        Box::new(TextAggregatorProcessor::new(
            "sentences",
            SimpleTextAggregator::new(),
        )),
        processors::speak_sentence(),
        Box::new(TtsProcessor::new(doubles.synthesis())),
        processors::downlink(downlink, suppress, turns, memory),
    ];
    Pipeline::new(processors)
}

fn protocol_frame(samples: &[i16]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(samples.len() * 2);
    for sample in samples {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

fn decode_frame(bytes: &[u8]) -> Option<Vec<i16>> {
    if bytes.len() != protocol::FRAME_BYTES {
        return None;
    }
    Some(
        bytes
            .chunks_exact(2)
            .map(|chunk| i16::from_le_bytes([chunk[0], chunk[1]]))
            .collect(),
    )
}

/// When audio already sent to the client finishes playing.
///
/// Frames that arrive while earlier audio is still queued extend that end.
/// A frame that arrives after the queue would have drained is measured from
/// its own send time. Anchoring the whole utterance on the first frame makes
/// a slow synthesis look already finished, so memory would be written while
/// the speaker is still playing.
struct PlaybackClock {
    ends_at: Option<tokio::time::Instant>,
}

impl PlaybackClock {
    fn new() -> Self {
        Self { ends_at: None }
    }

    fn clear(&mut self) {
        self.ends_at = None;
    }

    fn deadline(&self) -> Option<tokio::time::Instant> {
        self.ends_at
    }

    /// `now` is when this frame is written to the socket.
    fn note_frame(&mut self, now: tokio::time::Instant, samples: usize) {
        if samples == 0 {
            return;
        }
        let duration = samples_duration(samples);
        let base = self.ends_at.filter(|end| *end > now).unwrap_or(now);
        self.ends_at = Some(base + duration);
    }
}

fn samples_duration(samples: usize) -> std::time::Duration {
    let nanos =
        (samples as u128).saturating_mul(1_000_000_000) / u128::from(protocol::SAMPLE_RATE_HZ);
    std::time::Duration::from_nanos(u64::try_from(nanos).unwrap_or(u64::MAX))
}

async fn commit_playback(memory: &memory::MemoryStore, pending: PendingPlayback) {
    if let Some(turn) = pending.turn {
        memory.append(turn).await;
    }
    memory.commit_texts(pending.texts);
}

async fn session(
    socket: TcpStream,
    doubles: SessionDoubles,
    memory: Arc<memory::MemoryStore>,
    cancel: CancellationToken,
) {
    let peer = socket.peer_addr().ok();
    let Ok(ws) = tokio_tungstenite::accept_async(socket).await else {
        tracing::warn!(?peer, "会话握手失败");
        return;
    };
    tracing::info!(?peer, "会话接入");
    let (down_tx, mut down_rx) = mpsc::unbounded_channel();
    let interrupt = Arc::new(AtomicU64::new(0));
    let interrupt_notify = Arc::new(Notify::new());
    let suppress = Arc::new(AtomicBool::new(false));
    let turns = Arc::new(TurnSlot::new());
    let pipeline = build_pipeline(
        doubles,
        Arc::clone(&memory),
        down_tx.clone(),
        Arc::clone(&interrupt),
        Arc::clone(&interrupt_notify),
        Arc::clone(&suppress),
        turns,
    );
    let task = PipelineTask::new(pipeline, pipeline_params(), vec![]);
    let queue = task.queue_sender();
    let pipe_cancel = task.cancel_token();
    let pipe = tokio::spawn(async move {
        if let Err(err) = task.run().await {
            tracing::error!(%err, "voice pipeline");
        }
    });

    // The frame-path Interruption sits behind the in-flight completion. Vad's
    // notify fires at speech onset, so clear goes out before 停说. An uplink
    // `interrupt` text frame notifies the same reactor.
    let clear_tx = down_tx;
    let suppress_now = Arc::clone(&suppress);
    let clear_signal = Arc::clone(&interrupt_notify);
    let reactor = tokio::spawn(async move {
        loop {
            clear_signal.notified().await;
            suppress_now.store(true, Ordering::SeqCst);
            if clear_tx.send(processors::DownlinkMessage::Clear).is_err() {
                break;
            }
        }
    });

    let (mut write, mut read) = ws.split();
    let mut bot_playback = false;
    let mut hearing = false;
    let mut playback = PlaybackClock::new();
    let mut pending_turn: Option<PendingPlayback> = None;
    loop {
        // Rebased onto the last frame when a later chunk arrives after the
        // client would have underrun.
        let playback_deadline = pending_turn.as_ref().and_then(|_| playback.deadline());
        tokio::select! {
            _ = cancel.cancelled() => break,
            incoming = read.next() => {
                match incoming {
                    Some(Ok(Message::Binary(payload))) => {
                        let Some(pcm) = decode_frame(&payload) else {
                            tracing::warn!(bytes = payload.len(), "上行帧长度不对");
                            continue;
                        };
                        let speech = pcm.iter().any(|sample| sample.unsigned_abs() > 800);
                        if speech && !hearing {
                            tracing::info!(?peer, "收到语音");
                        }
                        hearing = speech;
                        let frame = Frame::InputAudio(Arc::new(AudioFrame::mono(
                            pcm,
                            protocol::SAMPLE_RATE_HZ,
                        )));
                        if queue.send(frame).is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if write.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Text(text))) => {
                        let trimmed = text.trim();
                        if trimmed == protocol::FINISH_TEXT || trimmed == r#"{"type":"finish"}"# {
                            suppress.store(false, Ordering::SeqCst);
                            if queue
                                .send(processors::utterance_wake(processors::UtteranceControl::Finish))
                                .is_err()
                            {
                                break;
                            }
                        } else if trimmed == protocol::INTERRUPT_TEXT
                            || trimmed == r#"{"type":"interrupt"}"#
                        {
                            suppress.store(true, Ordering::SeqCst);
                            interrupt.fetch_add(1, Ordering::SeqCst);
                            interrupt_notify.notify_one();
                            if queue
                                .send(processors::utterance_wake(
                                    processors::UtteranceControl::Interrupt,
                                ))
                                .is_err()
                            {
                                break;
                            }
                            if queue.send(Frame::Interruption).is_err() {
                                break;
                            }
                        } else {
                            tracing::debug!(%text, "忽略上行文本");
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(other)) => {
                        tracing::debug!(?other, "忽略上行消息");
                    }
                    Some(Err(err)) => {
                        tracing::warn!(%err, "上行读取失败");
                        break;
                    }
                }
            }
            outgoing = down_rx.recv() => {
                match outgoing {
                    Some(processors::DownlinkMessage::Pcm(frame)) => {
                        if suppress.load(Ordering::SeqCst) {
                            continue;
                        }
                        if !bot_playback {
                            bot_playback = true;
                            tracing::info!(?peer, "开始播放");
                            // Arm Vad's barge-in gate before the client can answer
                            // this frame with speech. The head queue is ordered, so
                            // this lands before that speech.
                            if queue.send(Frame::BotStartedSpeaking).is_err() {
                                break;
                            }
                        }
                        if write.send(Message::Binary(frame.clone().into())).await.is_err() {
                            break;
                        }
                        playback.note_frame(tokio::time::Instant::now(), frame.len() / 2);
                    }
                    Some(processors::DownlinkMessage::Clear) => {
                        tracing::info!(?peer, "清空播放");
                        pending_turn = None;
                        playback.clear();
                        bot_playback = false;
                        let _ = queue.send(Frame::BotStoppedSpeaking);
                        if write
                            .send(Message::Text(protocol::clear_text().into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Some(processors::DownlinkMessage::AudioEnded(turn)) => {
                        if suppress.load(Ordering::SeqCst) {
                            tracing::info!(?peer, "打断已发生，应答不记入记忆");
                        } else if let Some(turn) = turn {
                            pending_turn = Some(turn);
                            if playback.deadline().is_none() {
                                if let Some(pending) = pending_turn.take() {
                                    commit_playback(&memory, pending).await;
                                }
                            }
                        }
                    }
                    None => break,
                }
            }
            _ = tokio::time::sleep_until(
                playback_deadline.unwrap_or_else(tokio::time::Instant::now),
            ), if playback_deadline.is_some() => {
                tracing::info!(?peer, "应答播完");
                if let Some(pending) = pending_turn.take() {
                    commit_playback(&memory, pending).await;
                }
                playback.clear();
                if bot_playback {
                    bot_playback = false;
                    let _ = queue.send(Frame::BotStoppedSpeaking);
                }
            }
        }
    }

    tracing::info!(?peer, "会话结束");
    reactor.abort();
    pipe_cancel.cancel();
    pipe.abort();
}

#[cfg(test)]
mod playback_deadline_tests {
    use super::{PlaybackClock, samples_duration};

    fn frame() -> usize {
        protocol::SAMPLES_PER_FRAME
    }

    #[test]
    fn late_frame_is_measured_from_its_own_send_time() {
        let mut clock = PlaybackClock::new();
        let first = tokio::time::Instant::now();
        clock.note_frame(first, frame());

        // The next chunk arrives after the audio already sent would have ended.
        let last = first + std::time::Duration::from_millis(500);
        clock.note_frame(last, frame());
        let deadline = clock.deadline().expect("deadline");

        let anchored_on_first = first + samples_duration(frame() * 2);
        assert!(
            anchored_on_first < last,
            "fixture: the old first-frame deadline would already have passed"
        );
        assert_eq!(deadline, last + samples_duration(frame()));
        assert!(
            deadline > last,
            "the last frame is still playing, so memory must not be committed yet"
        );
    }

    #[test]
    fn burst_frames_extend_the_queue_instead_of_restarting() {
        let mut clock = PlaybackClock::new();
        let first = tokio::time::Instant::now();
        clock.note_frame(first, frame());
        let second = first + std::time::Duration::from_millis(1);
        clock.note_frame(second, frame());

        assert_eq!(
            clock.deadline().expect("deadline"),
            first + samples_duration(frame() * 2),
            "frames sent while the client is still buffered play out from the first"
        );
    }
}
