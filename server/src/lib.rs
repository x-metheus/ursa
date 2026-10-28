//! 服务端 for one WebSocket 会话.
//!
//! Uplink binary frames are 20 ms PCM. Flowcat's `MockVad` (volume gate, no ONNX)
//! plus `VadProcessor` marks 停说 after [`STOP_SILENCE`] of silence. The utterance
//! is then 听写, completed, split into sentences, and 合成 back down the same socket.
//!
//! Every cloud stage is a future the pipeline awaits inside a `select!` on
//! [`turn::TurnGate`], so 打断 drops the wait instead of waiting for the provider
//! to answer or to send its next chunk. Frames carry the generation they were
//! produced under, so a result already queued cannot reach the next 应答.
//!
//! A 应答 is written to 记忆 only after the client reports it played everything
//! up to that 应答's `audio_end` marker. There is no timer.

pub mod audio;
pub mod context;
mod memory;
mod processors;
mod schedule;
pub mod tasks;
mod turn;
pub use memory::{MemorySource, MemoryTools};
pub use tasks::TaskTools;
pub mod volcengine;

use std::future::Future;
use std::net::SocketAddr;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;

use flowcat_core::audio::{MockVad, VadProcessor};
use flowcat_core::pipeline::{Pipeline, PipelineTask, PipelineTaskParams};
use flowcat_core::processor::FrameProcessor;
use flowcat_core::processor::frame::{AudioFrame, Frame, VadParams};
use futures::{SinkExt, Stream, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use turn::TurnGate;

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

/// A future returned by a [`SessionDoubles`] cloud call.
///
/// Dropping it drops the local request. Over these HTTP APIs that cancels our
/// wait and our output, not the provider's own work or billing.
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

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
    /// Held until the client reports that 应答 played out.
    Staged,
    /// The completion predates an explicit forget and may no longer stage writes.
    Stale,
    /// Longer than the limit. `current` is the text still in effect.
    OverLimit { current: String },
}

/// Handle the 应答 tool uses to replace 人格 or 档案.
#[derive(Clone)]
pub struct TextWriter {
    write: Arc<dyn Fn(TextTarget, &str) -> WriteOutcome + Send + Sync>,
    refresh_profile: Arc<dyn Fn(&str, &str) -> Result<(), String> + Send + Sync>,
}

impl Default for TextWriter {
    fn default() -> Self {
        Self {
            write: Arc::new(|_target, _body| WriteOutcome::Staged),
            refresh_profile: Arc::new(|_, _| Ok(())),
        }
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
        (self.write)(target, body)
    }

    /// Adopt a profile snapshot produced by foreground memory compaction.
    pub fn refresh_profile(&self, previous: &str, current: &str) -> Result<(), String> {
        (self.refresh_profile)(previous, current)
    }
}

/// What the text model sees besides the new 听写.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PromptView {
    pub summary: Option<String>,
    pub recent: Vec<FinishedTurn>,
    pub retrieved: Vec<String>,
    pub recent_sources: Vec<MemorySource>,
    pub unobserved_source_ids: Vec<String>,
    /// A durable read or required compaction failed; do not claim memory is empty.
    pub error: Option<String>,
    memory_epoch: u64,
    memory: MemoryTools,
    /// 人格 text, or empty when that file is missing.
    pub persona: String,
    /// 档案 text, or empty when that file is missing.
    pub profile: String,
    /// Scheduled completions execute without synthesis or playback.
    pub background: bool,
    tasks: TaskTools,
    writer: TextWriter,
}

/// In-process doubles for 听写, completion, 合成, and observation extraction. They do not
/// open sockets. 记忆 is the server's, loaded from the directory passed to [`bind`].
///
/// Every call is a future: the pipeline awaits it inside a 打断-aware `select!`,
/// so dropping the future is how a 打断 cancels the wait.
#[derive(Clone)]
pub struct SessionDoubles {
    /// PCM of one utterance → 听写 text, or the cloud error. Does not stop the process.
    pub transcribe: Arc<dyn Fn(Arc<[i16]>) -> BoxFuture<Result<String, String>> + Send + Sync>,
    /// New 听写 and the loaded 记忆 → streamed 应答. Does not write 记忆.
    /// A chunk `Err` is a cloud failure.
    pub complete: Arc<dyn Fn(String, PromptView) -> CompletionStream + Send + Sync>,
    /// One sentence of the 应答, and the 听写 it answers, → 16 kHz mono PCM,
    /// or the cloud error. Does not stop the process. The 听写 is not spoken;
    /// a 火山引擎 合成 request sends it as `context_texts`. The `u64` is the
    /// turn number, sent as `section_id` so the sentences of one 应答 stay together.
    pub synthesize:
        Arc<dyn Fn(String, String, u64) -> BoxFuture<Result<Vec<i16>, String>> + Send + Sync>,
    /// Previous structured observations/source envelope, newly acknowledged
    /// turns, current 人格 and 档案 -> structured observation/profile extraction.
    /// Background failure retains raw sources for a later retry.
    pub summarize: Arc<
        dyn Fn(
                Option<String>,
                Vec<FinishedTurn>,
                String,
                String,
            ) -> BoxFuture<Result<String, String>>
            + Send
            + Sync,
    >,
}

/// A future that is already finished, so a test double stays one line.
pub fn ready<T: Send + 'static>(value: T) -> BoxFuture<T> {
    Box::pin(std::future::ready(value))
}

/// [`ready`] behind a one-argument double that answers at once.
///
/// The field type is still the async contract; this only spares fixtures from
/// writing `Box::pin(async move { .. })`. A fixture that keeps a provider
/// unanswered writes the async closure out.
pub fn sync1<A, R>(
    answer: impl Fn(A) -> R + Send + Sync + 'static,
) -> Arc<dyn Fn(A) -> BoxFuture<R> + Send + Sync>
where
    A: Send + 'static,
    R: Send + 'static,
{
    Arc::new(move |input| ready(answer(input)))
}
/// [`sync1`] for 合成, which takes the sentence, the 听写, and the turn number.
pub fn sync3<A, B, C, R>(
    answer: impl Fn(A, B, C) -> R + Send + Sync + 'static,
) -> Arc<dyn Fn(A, B, C) -> BoxFuture<R> + Send + Sync>
where
    A: Send + 'static,
    B: Send + 'static,
    C: Send + 'static,
    R: Send + 'static,
{
    Arc::new(move |a, b, c| ready(answer(a, b, c)))
}

/// [`sync1`] for the 摘要 double, which takes four arguments.
pub fn sync4<A, B, C, D, R>(
    answer: impl Fn(A, B, C, D) -> R + Send + Sync + 'static,
) -> Arc<dyn Fn(A, B, C, D) -> BoxFuture<R> + Send + Sync>
where
    A: Send + 'static,
    B: Send + 'static,
    C: Send + 'static,
    D: Send + 'static,
    R: Send + 'static,
{
    Arc::new(move |a, b, c, d| ready(answer(a, b, c, d)))
}

impl PromptView {
    /// Replace 人格 or 档案. The server keeps the new text until the client
    /// reports that playback finished.
    pub fn write(&self, target: TextTarget, body: &str) -> WriteOutcome {
        self.writer.write(target, body)
    }

    pub fn writer(&self) -> TextWriter {
        self.writer.clone()
    }

    pub fn tasks(&self) -> TaskTools {
        self.tasks.clone()
    }

    pub fn memory(&self) -> MemoryTools {
        self.memory.clone()
    }

    pub fn memory_epoch(&self) -> u64 {
        self.memory_epoch
    }

    pub(crate) fn with_tasks(mut self, tasks: TaskTools) -> Self {
        self.tasks = tasks;
        self
    }

    pub(crate) fn with_writer(
        mut self,
        writer: Arc<dyn Fn(TextTarget, &str) -> WriteOutcome + Send + Sync>,
        refresh_profile: Arc<dyn Fn(&str, &str) -> Result<(), String> + Send + Sync>,
    ) -> Self {
        self.writer = TextWriter {
            write: writer,
            refresh_profile,
        };
        self
    }
}

/// The 应答 in flight on one connection: the finished turn and the text writes
/// held until the client reports that 应答 played out.
pub(crate) struct TurnSlot {
    inner: Mutex<TurnInner>,
}

struct TurnInner {
    /// The 应答 these staged writes belong to. A late writer from an older
    /// provider task cannot touch the current turn.
    owner: Option<u64>,
    state: TurnState,
    texts: StagedTexts,
    tasks: tasks::StagedTasks,
    /// File contents when this 应答 started, so a later edit is kept.
    origins: [String; 2],
    memory_epoch: u64,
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
    pub(crate) tasks: tasks::StagedTasks,
    pub(crate) memory_epoch: u64,
}

impl TurnSlot {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(TurnInner {
                owner: None,
                state: TurnState::Idle,
                texts: StagedTexts::default(),
                tasks: tasks::StagedTasks::default(),
                origins: [String::new(), String::new()],
                memory_epoch: 0,
            }),
        }
    }

    /// Start staging for `generation`. Anything left from an older 应答 is
    /// dropped here, so a failed or interrupted turn cannot commit later.
    pub(crate) fn begin(
        &self,
        generation: u64,
        persona: String,
        profile: String,
        tasks: tasks::StagedTasks,
        memory_epoch: u64,
    ) {
        let mut inner = self.inner.lock().expect("文本");
        inner.owner = Some(generation);
        inner.state = TurnState::Idle;
        inner.texts = StagedTexts::default();
        inner.tasks = tasks;
        inner.origins = [persona, profile];
        inner.memory_epoch = memory_epoch;
    }

    pub(crate) fn stage(&self, generation: u64, turn: FinishedTurn) {
        let mut inner = self.inner.lock().expect("记忆");
        if inner.owner == Some(generation) {
            inner.state = TurnState::Staged(turn);
        }
    }

    /// Last successful write for `target` this turn replaces the body.
    /// The origin stays the file from [`begin`](Self::begin).
    pub(crate) fn stage_text(&self, generation: u64, target: TextTarget, body: String) {
        let mut inner = self.inner.lock().expect("文本");
        if inner.owner != Some(generation) {
            return;
        }
        let origin = inner.origins[target.index()].clone();
        match &mut inner.texts.slots[target.index()] {
            Some(existing) => existing.body = body,
            empty => *empty = Some(StagedText { body, origin }),
        }
    }

    pub(crate) fn refresh_profile_origin(
        &self,
        generation: u64,
        previous: &str,
        current: &str,
    ) -> Result<(), String> {
        let mut inner = self.inner.lock().expect("文本");
        if inner.owner != Some(generation) {
            return Err("completion is no longer active; profile refresh discarded".into());
        }
        let index = TextTarget::Profile.index();
        if inner.origins[index] != previous || inner.texts.slots[index].is_some() {
            return Err("profile snapshot changed or already has a staged write".into());
        }
        inner.origins[index] = current.to_owned();
        Ok(())
    }

    pub(crate) fn task_call(
        &self,
        generation: u64,
        store: &tasks::TaskStore,
        args: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        let mut inner = self.inner.lock().expect("tasks");
        if inner.owner != Some(generation) {
            return Err("completion is no longer active; task operation discarded".into());
        }
        store.call(&mut inner.tasks, args)
    }

    /// Body staged this turn, if a write already succeeded.
    pub(crate) fn staged_body(&self, generation: u64, target: TextTarget) -> Option<String> {
        let inner = self.inner.lock().expect("文本");
        if inner.owner != Some(generation) {
            return None;
        }
        inner.texts.slots[target.index()]
            .as_ref()
            .map(|text| text.body.clone())
    }

    /// The 应答 text has ended. The caller holds it until the client acks.
    /// A write still commits when the spoken 应答 was empty.
    pub(crate) fn take(&self, generation: u64) -> Option<PendingPlayback> {
        let mut inner = self.inner.lock().expect("记忆");
        if inner.owner != Some(generation) {
            return None;
        }
        inner.owner = None;
        let texts = std::mem::take(&mut inner.texts);
        let tasks = std::mem::take(&mut inner.tasks);
        let turn = match std::mem::replace(&mut inner.state, TurnState::Idle) {
            TurnState::Staged(turn) => Some(turn),
            TurnState::Idle => None,
        };
        let wrote = !texts.is_empty() || !tasks.is_empty();
        if turn.is_none() && !wrote {
            None
        } else {
            Some(PendingPlayback {
                turn,
                texts,
                tasks,
                memory_epoch: inner.memory_epoch,
            })
        }
    }

    /// 打断, or a provider failure: staged work of any 应答 but the live one is
    /// dropped. The generation is monotonic, so `live` is the only one that may
    /// still commit; an older provider task cannot write over it.
    pub(crate) fn cancel_older_than(&self, live: u64) {
        let mut inner = self.inner.lock().expect("记忆");
        if inner.owner == Some(live) {
            return;
        }
        inner.owner = None;
        inner.state = TurnState::Idle;
        inner.texts = StagedTexts::default();
        inner.tasks = tasks::StagedTasks::default();
    }
}

/// Server bound on the address passed to [`bind`].
pub struct BoundSession {
    pub local_addr: SocketAddr,
    cancel: CancellationToken,
    join: Option<JoinHandle<()>>,
    memory: Arc<memory::MemoryStore>,
    tasks_job: Option<JoinHandle<()>>,
}

impl BoundSession {
    /// Stop accepting connections and close open sessions, then wait for the
    /// 摘要 and index work an ack already started.
    pub async fn shutdown(mut self) {
        self.cancel.cancel();
        if let Some(join) = self.join.take() {
            let _ = join.await;
        }
        if let Some(job) = self.tasks_job.take() {
            let _ = job.await;
        }
        self.memory.quiesce().await;
    }
}

impl Drop for BoundSession {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(join) = self.join.take() {
            join.abort();
        }
        if let Some(job) = self.tasks_job.take() {
            job.abort();
        }
        // Background folds hold their own `Arc` of the store, so dropping the
        // session would otherwise leave them writing to the same files.
        self.memory.abort_maintenance();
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
    bind_with_clock(doubles, memory_dir, bind_addr, Arc::new(tasks::system_now)).await
}

/// Bind the production service with a supplied Unix-millisecond clock.
pub async fn bind_with_clock(
    doubles: SessionDoubles,
    memory_dir: impl AsRef<Path>,
    bind_addr: &str,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
) -> std::io::Result<BoundSession> {
    let memory = Arc::new(memory::MemoryStore::open(
        memory_dir.as_ref(),
        Arc::clone(&doubles.summarize),
        Arc::clone(&clock),
    )?);
    let tasks = Arc::new(tasks::TaskStore::open(memory_dir.as_ref(), clock)?);
    let bound_memory = Arc::clone(&memory);
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    let cancel = CancellationToken::new();
    let cancel_loop = cancel.clone();
    let tasks_job = tokio::spawn(tasks::run(
        tasks.clone(),
        memory.clone(),
        doubles.clone(),
        cancel.clone(),
    ));
    let join = tokio::spawn(async move {
        let mut sessions = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _ = cancel_loop.cancelled() => break,
                _ = sessions.join_next(), if !sessions.is_empty() => {},
                accepted = listener.accept() => {
                    let Ok((socket, _)) = accepted else { break };
                    let doubles = doubles.clone();
                    let memory = Arc::clone(&memory);
                    let tasks = tasks.clone();
                    let cancel = cancel_loop.clone();
                    sessions.spawn(async move {
                        session(socket, doubles, memory, tasks, cancel).await;
                    });
                }
            }
        }
        while sessions.join_next().await.is_some() {}
    });
    Ok(BoundSession {
        local_addr,
        cancel,
        join: Some(join),
        memory: bound_memory,
        tasks_job: Some(tasks_job),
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
    gate: Arc<TurnGate>,
    turns: Arc<TurnSlot>,
    tasks: Arc<tasks::TaskStore>,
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
        Box::new(VadProcessor::new(vad, protocol::SAMPLES_PER_FRAME)),
        processors::utterance_gate(Arc::clone(&gate)),
        processors::listen(Arc::clone(&doubles.transcribe), Arc::clone(&gate)),
        processors::answer(
            Arc::clone(&doubles.complete),
            Arc::clone(&memory),
            Arc::clone(&turns),
            Arc::clone(&gate),
            tasks,
        ),
        processors::speak_sentences(Arc::clone(&doubles.synthesize), Arc::clone(&gate)),
        processors::downlink(downlink, gate, turns),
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

/// A 应答 the socket has announced and is waiting to have acknowledged.
struct Unacked {
    id: u64,
    generation: u64,
    pending: PendingPlayback,
}

async fn session(
    socket: TcpStream,
    doubles: SessionDoubles,
    memory: Arc<memory::MemoryStore>,
    tasks: Arc<tasks::TaskStore>,
    cancel: CancellationToken,
) {
    let peer = socket.peer_addr().ok();
    let ws = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        result = tokio_tungstenite::accept_async(socket) => match result {
            Ok(ws) => ws,
            Err(_) => { tracing::warn!(?peer, "会话握手失败"); return; }
        },
    };
    tracing::info!(?peer, "会话接入");
    let (down_tx, mut down_rx) = mpsc::unbounded_channel();
    let gate = Arc::new(TurnGate::new());
    let turns = Arc::new(TurnSlot::new());
    let pipeline = build_pipeline(
        doubles,
        Arc::clone(&memory),
        down_tx,
        Arc::clone(&gate),
        Arc::clone(&turns),
        tasks.clone(),
    );
    let task = PipelineTask::new(pipeline, pipeline_params(), vec![]);
    let queue = task.queue_sender();
    let pipe_cancel = task.cancel_token();
    let pipe = tokio::spawn(async move {
        if let Err(err) = task.run().await {
            tracing::error!(%err, "voice pipeline");
        }
    });
    // A session can be aborted by the owning JoinSet before reaching its tail.
    struct PipelineGuard(tokio::task::AbortHandle);
    impl Drop for PipelineGuard {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let _pipeline_guard = PipelineGuard(pipe.abort_handle());

    let (mut write, mut read) = ws.split();
    let mut cancel_rx = gate.cancelled();
    let mut bot_playback = false;
    let mut hearing = false;
    let mut next_id = 0u64;
    let mut unacked: Option<Unacked> = None;
    // The generation the client has been told to clear. A newer one must not
    // send PCM before its `clear`, even if the wake is still queued.
    let mut cleared = gate.generation();
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            changed = cancel_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                // 打断. Nothing from the old 应答 may commit or keep playing.
                tracing::info!(?peer, "清空播放");
                cleared = gate.generation();
                unacked = None;
                turns.cancel_older_than(cleared);
                if bot_playback {
                    bot_playback = false;
                    let _ = queue.send(Frame::BotStoppedSpeaking);
                }
                if write
                    .send(Message::Text(protocol::clear_text().into()))
                    .await
                    .is_err()
                {
                    break;
                }
            }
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
                        if trimmed == protocol::FINISH_TEXT {
                            if queue
                                .send(processors::utterance_wake(processors::UtteranceControl::Finish))
                                .is_err()
                            {
                                break;
                            }
                        } else if trimmed == protocol::INTERRUPT_TEXT {
                            gate.cancel();
                            // Ahead of the PCM this press starts, so that audio
                            // is collected under the new turn.
                            if queue
                                .send(processors::utterance_press(
                                    processors::UtteranceControl::Interrupt,
                                ))
                                .is_err()
                            {
                                break;
                            }
                        } else if let Some(id) = protocol::parse_played(trimmed) {
                            // Only the 应答 still waiting for this exact id, from
                            // the generation that produced it, may commit.
                            let current = gate.generation();
                            let matched = unacked
                                .as_ref()
                                .is_some_and(|waiting| waiting.id == id && waiting.generation == current);
                            if matched {
                                let waiting = unacked.take().expect("应答");
                                gate.end_turn(waiting.generation);
                                tracing::info!(?peer, id, "播放完成");
                                let pending = waiting.pending;
                                let committed = match memory.commit_playback_at(pending.memory_epoch, pending.turn, pending.texts).await {
                                    Ok(()) => true,
                                    Err(error) => {
                                        tracing::error!(%error, "播放记录或文本提交失败");
                                        false
                                    }
                                };
                                if committed && pending.memory_epoch == memory.epoch()
                                    && let Err(error) = tasks.commit(pending.tasks) {
                                    tracing::error!(%error, "定时任务变更未提交");
                                }
                                if bot_playback {
                                    bot_playback = false;
                                    let _ = queue.send(Frame::BotStoppedSpeaking);
                                }
                            } else {
                                tracing::info!(?peer, id, "忽略过期或重复的播放确认");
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
                    Some(processors::DownlinkMessage::Pcm { generation, bytes }) => {
                        if generation != gate.generation() {
                            continue;
                        }
                        // Old audio was playing or awaited an ack, and a new turn
                        // is speaking: the client must drop it before this one.
                        // Nothing to clear at the start of a turn that never sent
                        // audio, so a fresh connection does not clear first.
                        if generation != cleared && (bot_playback || unacked.is_some()) {
                            unacked = None;
                            turns.cancel_older_than(generation);
                            if bot_playback {
                                bot_playback = false;
                                let _ = queue.send(Frame::BotStoppedSpeaking);
                            }
                            if write
                                .send(Message::Text(protocol::clear_text().into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                        }
                        cleared = generation;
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
                        if write.send(Message::Binary(bytes.into())).await.is_err() {
                            break;
                        }
                    }
                    Some(processors::DownlinkMessage::AudioEnded { generation, pending }) => {
                        if generation != gate.generation() {
                            continue;
                        }
                        next_id += 1;
                        let id = next_id;
                        tracing::info!(?peer, id, "应答已交付，等播放确认");
                        unacked = Some(Unacked { id, generation, pending });
                        if write
                            .send(Message::Text(protocol::audio_end_text(id).into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Some(processors::DownlinkMessage::Aborted { generation }) => {
                        if generation != gate.generation() {
                            continue;
                        }
                        // No `audio_end`: there is no complete 应答 to ack.
                        tracing::info!(?peer, "应答没有交付，不提交记忆");
                        if bot_playback {
                            bot_playback = false;
                            let _ = queue.send(Frame::BotStoppedSpeaking);
                        }
                    }
                    None => break,
                }
            }
        }
    }

    gate.cancel();
    turns.cancel_older_than(u64::MAX);
    tracing::info!(?peer, "会话结束");
    pipe_cancel.cancel();
    pipe.abort();
    let _ = pipe.await;
}
