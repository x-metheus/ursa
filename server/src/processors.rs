//! Glue around Flowcat's cascaded processors.
//!
//! `VadProcessor<MockVad>` decides 停说. `UtteranceGate` holds uplink PCM until
//! that edge, then hands one utterance to `SttProcessor`. `TextAggregatorProcessor`
//! emits `Frame::Text` at a sentence boundary; `TtsProcessor` speaks `TtsSpeak`
//! and `LlmText`, so `SpeakSentence` turns each aggregated sentence into
//! `TtsSpeak` before 合成.
//!
//! During playback, Flowcat's `Interruption` (and the shared suppress flag set
//! at the same barge-in) stops further 合成 from reaching the socket.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use flowcat_core::Result;
use flowcat_core::processor::frame::{AudioFrame, Frame};
use flowcat_core::processor::{Envelope, FrameProcessor, Link};
use tokio::sync::mpsc;

use crate::memory::MemoryStore;
use crate::protocol_frame;
use crate::{FinishedTurn, TurnSlot};

/// What the socket task should send for one pipeline event.
pub(crate) enum DownlinkMessage {
    /// One 20 ms playback frame.
    Pcm(Vec<u8>),
    /// `{"type":"clear"}` — drop audio the client has not played.
    Clear,
    /// The 应答 text has ended. The socket remembers it after that audio
    /// has finished playing, and not before.
    AudioEnded(Option<crate::PendingPlayback>),
}

struct UtteranceGate {
    speaking: bool,
    pcm: Vec<i16>,
}

impl UtteranceGate {
    fn new() -> Self {
        Self {
            speaking: false,
            pcm: Vec::new(),
        }
    }

    async fn release(&mut self, link: &Link) {
        let pcm = std::mem::take(&mut self.pcm);
        if pcm.iter().any(|sample| *sample != 0) {
            link.push_down(Frame::InputAudio(Arc::new(AudioFrame::mono(
                pcm,
                protocol::SAMPLE_RATE_HZ,
            ))))
            .await;
        }
    }
}

#[async_trait]
impl FrameProcessor for UtteranceGate {
    fn name(&self) -> &str {
        "utterance"
    }

    async fn process_frame(&mut self, env: Envelope, link: &Link) -> Result<()> {
        let forward = match &env.frame {
            Frame::UserStartedSpeaking => {
                self.speaking = true;
                true
            }
            Frame::InputAudio(audio) => {
                if self.speaking {
                    self.pcm.extend_from_slice(&audio.pcm);
                }
                false
            }
            Frame::UserStoppedSpeaking => {
                self.speaking = false;
                self.release(link).await;
                true
            }
            _ => true,
        };
        if forward {
            link.push(env.meta, env.frame, env.direction).await;
        }
        Ok(())
    }
}

struct SpeakSentence;

#[async_trait]
impl FrameProcessor for SpeakSentence {
    fn name(&self) -> &str {
        "speak-sentence"
    }

    async fn process_frame(&mut self, env: Envelope, link: &Link) -> Result<()> {
        if let Frame::Text(text) = &env.frame {
            link.push_down(Frame::TtsSpeak {
                text: text.clone(),
                append_to_context: Some(false),
            })
            .await;
            return Ok(());
        }
        link.push(env.meta, env.frame, env.direction).await;
        Ok(())
    }
}

struct Downlink {
    pending: Vec<i16>,
    tx: mpsc::UnboundedSender<DownlinkMessage>,
    /// Set at 打断. Further PCM of the cancelled 应答 is not sent. Cleared when
    /// the next 应答 starts (`LlmResponseStart`), so that reply can play.
    suppress: Arc<AtomicBool>,
    turns: Arc<TurnSlot>,
    memory: Arc<MemoryStore>,
}

impl Downlink {
    fn new(
        tx: mpsc::UnboundedSender<DownlinkMessage>,
        suppress: Arc<AtomicBool>,
        turns: Arc<TurnSlot>,
        memory: Arc<MemoryStore>,
    ) -> Self {
        Self {
            pending: Vec::new(),
            tx,
            suppress,
            turns,
            memory,
        }
    }

    async fn forget(&self, turn: FinishedTurn) {
        self.memory.forget(&turn).await;
    }

    fn push_pcm(&mut self, pcm: &[i16]) {
        if self.suppress.load(Ordering::SeqCst) {
            self.pending.clear();
            return;
        }
        self.pending.extend_from_slice(pcm);
        while self.pending.len() >= protocol::SAMPLES_PER_FRAME {
            if self.suppress.load(Ordering::SeqCst) {
                self.pending.clear();
                return;
            }
            let frame: Vec<i16> = self.pending.drain(..protocol::SAMPLES_PER_FRAME).collect();
            self.send(&frame);
        }
        if self.suppress.load(Ordering::SeqCst) {
            self.pending.clear();
            return;
        }
        if !self.pending.is_empty() {
            self.pending.resize(protocol::SAMPLES_PER_FRAME, 0);
            let frame: Vec<i16> = self.pending.drain(..).collect();
            self.send(&frame);
        }
    }

    fn send(&self, samples: &[i16]) {
        let _ = self.tx.send(DownlinkMessage::Pcm(protocol_frame(samples)));
    }
}

#[async_trait]
impl FrameProcessor for Downlink {
    fn name(&self) -> &str {
        "downlink"
    }

    async fn on_interruption(&mut self) -> Result<()> {
        tracing::info!("打断");
        self.suppress.store(true, Ordering::SeqCst);
        self.pending.clear();
        if let Some(turn) = self.turns.cancel() {
            tracing::info!(heard = %turn.heard, reply = %turn.reply, "打断，应答不记入记忆");
            self.forget(turn).await;
        }
        Ok(())
    }

    async fn process_frame(&mut self, env: Envelope, link: &Link) -> Result<()> {
        match &env.frame {
            Frame::LlmResponseStart => {
                self.pending.clear();
                self.suppress.store(false, Ordering::SeqCst);
            }
            Frame::OutputAudio(audio) => {
                if self.suppress.load(Ordering::SeqCst) {
                    self.pending.clear();
                } else {
                    self.push_pcm(&audio.pcm);
                }
            }
            Frame::LlmResponseEnd => {
                if self.suppress.load(Ordering::SeqCst) {
                    if let Some(turn) = self.turns.cancel() {
                        tracing::info!(heard = %turn.heard, reply = %turn.reply, "打断，应答不记入记忆");
                        self.forget(turn).await;
                    }
                } else if let Some(pending) = self.turns.take() {
                    if let Some(turn) = &pending.turn {
                        tracing::info!(heard = %turn.heard, reply = %turn.reply, "应答文本结束，等播放完");
                    }
                    let _ = self.tx.send(DownlinkMessage::AudioEnded(Some(pending)));
                }
            }
            _ => {}
        }
        link.push(env.meta, env.frame, env.direction).await;
        Ok(())
    }
}

pub(crate) fn utterance_gate() -> Box<dyn FrameProcessor> {
    Box::new(UtteranceGate::new())
}

pub(crate) fn speak_sentence() -> Box<dyn FrameProcessor> {
    Box::new(SpeakSentence)
}

pub(crate) fn downlink(
    tx: mpsc::UnboundedSender<DownlinkMessage>,
    suppress: Arc<AtomicBool>,
    turns: Arc<TurnSlot>,
    memory: Arc<MemoryStore>,
) -> Box<dyn FrameProcessor> {
    Box::new(Downlink::new(tx, suppress, turns, memory))
}
