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

/// Stream of 应答 text chunks from the completion double.
pub type CompletionStream = Pin<Box<dyn Stream<Item = String> + Send>>;

/// One 听写 and the 应答 that followed it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FinishedTurn {
    pub heard: String,
    pub reply: String,
}

/// What the text model sees besides the new 听写.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PromptView {
    pub summary: Option<String>,
    pub recent: Vec<FinishedTurn>,
    pub retrieved: Vec<String>,
}

/// In-process doubles for 听写, completion, and 合成. They do not open sockets.
/// 记忆 is the server's, loaded from the directory passed to [`bind`].
#[derive(Clone)]
pub struct SessionDoubles {
    /// PCM of one utterance → 听写 text.
    pub transcribe: Arc<dyn Fn(&[i16]) -> String + Send + Sync>,
    /// New 听写 and the loaded 记忆 → streamed 应答. Does not write 记忆.
    pub complete: Arc<dyn Fn(&str, &PromptView) -> CompletionStream + Send + Sync>,
    /// One sentence → 16 kHz mono PCM.
    pub synthesize: Arc<dyn Fn(&str) -> Vec<i16> + Send + Sync>,
    /// Previous summary and the 听写 and 应答 that just fell out of the latest
    /// 20 messages → the one summary to store. Not called when nothing fell out.
    pub summarize: Arc<dyn Fn(Option<&str>, &[FinishedTurn]) -> String + Send + Sync>,
    /// 应答 or 听写 text → a vector, or an error. Tests supply this; it does not
    /// call the network.
    pub embed: Arc<dyn Fn(&str) -> Result<Vec<f32>, String> + Send + Sync>,
}

/// The 应答 in flight on one connection. Staged when its text ends, kept when
/// playback finishes, dropped on 打断.
pub(crate) struct TurnSlot {
    state: Mutex<TurnState>,
}

enum TurnState {
    Idle,
    Staged(FinishedTurn),
    Kept(FinishedTurn),
}

impl TurnSlot {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(TurnState::Idle),
        }
    }

    pub(crate) fn stage(&self, turn: FinishedTurn) {
        *self.state.lock().expect("记忆") = TurnState::Staged(turn);
    }

    /// Playback of the staged 应答 finished. The caller writes it into 记忆.
    pub(crate) fn keep(&self) -> Option<FinishedTurn> {
        let mut state = self.state.lock().expect("记忆");
        match std::mem::replace(&mut *state, TurnState::Idle) {
            TurnState::Staged(turn) => {
                *state = TurnState::Kept(turn.clone());
                Some(turn)
            }
            other => {
                *state = other;
                None
            }
        }
    }

    /// 打断. A staged 应答 is discarded. A kept 应答 is returned so the caller
    /// can take it back out of 记忆.
    pub(crate) fn cancel(&self) -> Option<FinishedTurn> {
        let mut state = self.state.lock().expect("记忆");
        match std::mem::replace(&mut *state, TurnState::Idle) {
            TurnState::Kept(turn) => Some(turn),
            TurnState::Staged(_) | TurnState::Idle => None,
        }
    }
}

/// Server bound on 127.0.0.1 with an ephemeral port.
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
pub async fn bind(
    doubles: SessionDoubles,
    memory_dir: impl AsRef<Path>,
) -> std::io::Result<BoundSession> {
    let memory = Arc::new(memory::MemoryStore::open(
        memory_dir.as_ref(),
        Arc::clone(&doubles.summarize),
        Arc::clone(&doubles.embed),
    )?);
    let listener = TcpListener::bind("127.0.0.1:0").await?;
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
    vad_params.start_secs = protocol::FRAME_MS as f32 / 1_000.0;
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
    let task = PipelineTask::new(
        build_pipeline(
            doubles,
            memory,
            down_tx.clone(),
            Arc::clone(&interrupt),
            Arc::clone(&interrupt_notify),
            Arc::clone(&suppress),
            turns,
        ),
        pipeline_params(),
        vec![],
    );
    let queue = task.queue_sender();
    let pipe_cancel = task.cancel_token();
    let pipe = tokio::spawn(async move {
        if let Err(err) = task.run().await {
            tracing::error!(%err, "voice pipeline");
        }
    });

    // The frame-path Interruption sits behind the in-flight completion. Vad's
    // notify fires at speech onset, so clear goes out before 停说.
    let clear_tx = down_tx;
    let suppress_now = Arc::clone(&suppress);
    let reactor = tokio::spawn(async move {
        loop {
            interrupt_notify.notified().await;
            suppress_now.store(true, Ordering::SeqCst);
            if clear_tx.send(processors::DownlinkMessage::Clear).is_err() {
                break;
            }
        }
    });

    let (mut write, mut read) = ws.split();
    let mut bot_playback = false;
    let mut hearing = false;
    loop {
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
                        if write.send(Message::Binary(frame.into())).await.is_err() {
                            break;
                        }
                    }
                    Some(processors::DownlinkMessage::Clear) => {
                        tracing::info!(?peer, "清空播放");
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
                    Some(processors::DownlinkMessage::ReplyFinished) => {
                        tracing::info!(?peer, "应答播完");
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

    tracing::info!(?peer, "会话结束");
    reactor.abort();
    pipe_cancel.cancel();
    pipe.abort();
}
