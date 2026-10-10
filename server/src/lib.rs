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

mod processors;
mod services;

use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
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

/// In-process doubles for 听写, completion, and 合成. They do not open sockets.
#[derive(Clone)]
pub struct SessionDoubles {
    /// PCM of one utterance → 听写 text.
    pub transcribe: Arc<dyn Fn(&[i16]) -> String + Send + Sync>,
    /// Current 听写 → streamed 应答 text.
    pub complete: Arc<dyn Fn(&str) -> CompletionStream + Send + Sync>,
    /// One sentence → 16 kHz mono PCM.
    pub synthesize: Arc<dyn Fn(&str) -> Vec<i16> + Send + Sync>,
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
pub async fn bind(doubles: SessionDoubles) -> std::io::Result<BoundSession> {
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
                    let cancel = cancel_loop.clone();
                    tokio::spawn(async move {
                        session(socket, doubles, cancel).await;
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
    downlink: mpsc::UnboundedSender<processors::DownlinkMessage>,
    interrupt: Arc<AtomicU64>,
    interrupt_notify: Arc<Notify>,
    suppress: Arc<AtomicBool>,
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
        Box::new(LlmProcessor::new(doubles.completion()).with_interrupt_flag(interrupt)),
        Box::new(TextAggregatorProcessor::new(
            "sentences",
            SimpleTextAggregator::new(),
        )),
        processors::speak_sentence(),
        Box::new(TtsProcessor::new(doubles.synthesis())),
        processors::downlink(downlink, suppress),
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

async fn session(socket: TcpStream, doubles: SessionDoubles, cancel: CancellationToken) {
    let Ok(ws) = tokio_tungstenite::accept_async(socket).await else {
        return;
    };
    let (down_tx, mut down_rx) = mpsc::unbounded_channel();
    let interrupt = Arc::new(AtomicU64::new(0));
    let interrupt_notify = Arc::new(Notify::new());
    let suppress = Arc::new(AtomicBool::new(false));
    let task = PipelineTask::new(
        build_pipeline(
            doubles,
            down_tx.clone(),
            Arc::clone(&interrupt),
            Arc::clone(&interrupt_notify),
            Arc::clone(&suppress),
        ),
        pipeline_params(),
        vec![],
    );
    let queue = task.queue_sender();
    let pipe_cancel = task.cancel_token();
    let pipe = tokio::spawn(async move {
        if let Err(err) = task.run().await {
            eprintln!("voice pipeline: {err}");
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
    loop {
        tokio::select! {
            _ = cancel.cancelled() => break,
            incoming = read.next() => {
                match incoming {
                    Some(Ok(Message::Binary(payload))) => {
                        let Some(pcm) = decode_frame(&payload) else { continue };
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
                    Some(Ok(_)) => {}
                    Some(Err(_)) => break,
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

    reactor.abort();
    pipe_cancel.cancel();
    pipe.abort();
}
