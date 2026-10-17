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

use std::any::Any;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use flowcat_core::Result;
use flowcat_core::processor::frame::{AudioFrame, CustomFrame, Frame, FrameClass};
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

/// A 对讲模式 button event from the socket task.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum UtteranceControl {
    Finish,
    Interrupt,
}

/// Shorter than 200 ms of audio, and no sample above the speech level: the
/// button was tapped, not held. `Finish` drops it without running 听写.
const MIN_UTTERANCE_SAMPLES: usize = 10 * protocol::SAMPLES_PER_FRAME;

/// Absolute sample value above which a frame counts as speech. Matches the
/// socket task's "收到语音" check.
const SPEECH_LEVEL: u16 = 800;

/// True when `pcm` is too short and too quiet to be an utterance.
fn is_negligible(pcm: &[i16]) -> bool {
    pcm.len() < MIN_UTTERANCE_SAMPLES
        && !pcm
            .iter()
            .any(|sample| sample.unsigned_abs() > SPEECH_LEVEL)
}

/// Ordered wake for the control channel.
///
/// The socket task queues this frame right after sending an [`UtteranceControl`]
/// into its channel. Frames and controls travel on different channels, so
/// draining the controls per audio frame could `Finish` an utterance before all
/// of its PCM arrived. This frame is queued behind that PCM; when the gate sees
/// it, every earlier uplink frame has already been collected.
#[derive(Debug)]
pub(crate) struct UtteranceWake(pub(crate) UtteranceControl);

impl UtteranceWake {
    const NAME: &'static str = "utterance-wake";
}

impl CustomFrame for UtteranceWake {
    fn frame_class(&self) -> FrameClass {
        FrameClass::System
    }

    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

pub(crate) fn utterance_wake(control: UtteranceControl) -> Frame {
    Frame::Custom(Arc::new(UtteranceWake(control)))
}

struct UtteranceGate {
    speaking: bool,
    /// A button is held: PCM is collected until `Finish`, and a VAD pause
    /// during the hold does not end the utterance.
    button_mode: bool,
    pcm: Vec<i16>,
}

impl UtteranceGate {
    fn new() -> Self {
        Self {
            speaking: false,
            button_mode: false,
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

    /// The button was released. Hand the collected PCM to 听写 at once: no
    /// 300 ms 静音门限, and the 停说 frame makes SttProcessor flush its tail.
    async fn finish(&mut self, link: &Link) {
        self.button_mode = false;
        self.speaking = false;
        if is_negligible(&self.pcm) {
            self.pcm.clear();
            return;
        }
        self.release(link).await;
        link.push_down(Frame::UserStoppedSpeaking).await;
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
                if self.button_mode || self.speaking {
                    self.pcm.extend_from_slice(&audio.pcm);
                }
                false
            }
            Frame::UserStoppedSpeaking => {
                if self.button_mode {
                    // A pause during a button hold is not 停说; only `Finish` is.
                    false
                } else {
                    self.speaking = false;
                    self.release(link).await;
                    true
                }
            }
            Frame::Custom(custom) if custom.name() == UtteranceWake::NAME => {
                if let Some(wake) = custom.as_any().downcast_ref::<UtteranceWake>() {
                    match wake.0 {
                        UtteranceControl::Interrupt => {
                            self.button_mode = true;
                            self.speaking = true;
                            self.pcm.clear();
                        }
                        UtteranceControl::Finish => {
                            self.finish(link).await;
                        }
                    }
                }
                false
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
    interrupted: bool,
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
            interrupted: false,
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
        // A short tail stays buffered and joins the next chunk.
        self.emit_frames(false);
    }

    /// Zero-pad leftover samples. Only `LlmResponseEnd` calls this.
    fn flush_tail(&mut self) {
        if self.suppress.load(Ordering::SeqCst) {
            self.pending.clear();
            return;
        }
        self.emit_frames(true);
    }

    fn emit_frames(&mut self, align_tail: bool) {
        while self.pending.len() >= protocol::SAMPLES_PER_FRAME {
            if self.suppress.load(Ordering::SeqCst) {
                self.pending.clear();
                return;
            }
            let frame: Vec<i16> = self.pending.drain(..protocol::SAMPLES_PER_FRAME).collect();
            self.send(&frame);
        }
        if !align_tail || self.pending.is_empty() {
            return;
        }
        if self.suppress.load(Ordering::SeqCst) {
            self.pending.clear();
            return;
        }
        self.pending.resize(protocol::SAMPLES_PER_FRAME, 0);
        let frame = std::mem::take(&mut self.pending);
        self.send(&frame);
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
        self.interrupted = true;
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
            Frame::UserStoppedSpeaking => {
                self.interrupted = false;
            }
            Frame::LlmResponseStart => {
                self.pending.clear();
                if !self.interrupted {
                    self.suppress.store(false, Ordering::SeqCst);
                }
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
                    self.pending.clear();
                    if let Some(turn) = self.turns.cancel() {
                        tracing::info!(heard = %turn.heard, reply = %turn.reply, "打断，应答不记入记忆");
                        self.forget(turn).await;
                    }
                } else {
                    self.flush_tail();
                    if let Some(pending) = self.turns.take() {
                        if let Some(turn) = &pending.turn {
                            tracing::info!(heard = %turn.heard, reply = %turn.reply, "应答文本结束，等播放完");
                        }
                        let _ = self.tx.send(DownlinkMessage::AudioEnded(Some(pending)));
                    }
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

#[cfg(test)]
mod tests {
    use super::*;

    fn test_downlink() -> (Downlink, mpsc::UnboundedReceiver<DownlinkMessage>) {
        let dir = std::env::temp_dir().join(format!(
            "ursa-downlink-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                Arc::new(|_previous, _fallen, _persona, _profile| Ok(String::new())),
                Arc::new(|_text| Ok(vec![1.0])),
            )
            .expect("memory"),
        );
        let (tx, rx) = mpsc::unbounded_channel();
        let downlink = Downlink::new(
            tx,
            Arc::new(AtomicBool::new(false)),
            Arc::new(TurnSlot::new()),
            memory,
        );
        (downlink, rx)
    }

    fn drain_pcm(rx: &mut mpsc::UnboundedReceiver<DownlinkMessage>) -> Vec<Vec<i16>> {
        let mut frames = Vec::new();
        while let Ok(message) = rx.try_recv() {
            match message {
                DownlinkMessage::Pcm(bytes) => frames.push(decode_pcm(&bytes)),
                DownlinkMessage::Clear | DownlinkMessage::AudioEnded(_) => {
                    panic!("framing emitted a non-pcm message");
                }
            }
        }
        frames
    }

    fn decode_pcm(bytes: &[u8]) -> Vec<i16> {
        bytes
            .chunks_exact(2)
            .map(|chunk| i16::from_le_bytes([chunk[0], chunk[1]]))
            .collect()
    }

    #[test]
    fn streaming_chunks_join_without_padding_until_response_end() {
        let (mut downlink, mut rx) = test_downlink();
        let ones = vec![1i16; 100];
        let twos = vec![2i16; 50];
        downlink.push_pcm(&ones);
        downlink.push_pcm(&twos);
        assert!(
            drain_pcm(&mut rx).is_empty(),
            "a short chunk must stay buffered, not be padded with silence"
        );

        let threes = vec![3i16; 200];
        downlink.push_pcm(&threes);
        let frames = drain_pcm(&mut rx);
        assert_eq!(frames.len(), 1);
        let mut joined = ones.clone();
        joined.extend_from_slice(&twos);
        joined.extend_from_slice(&threes[..170]);
        assert_eq!(frames[0], joined);
        assert!(
            frames[0].iter().all(|sample| *sample != 0),
            "the joined frame must not contain a silence pad"
        );

        // Same call `LlmResponseEnd` makes: align only the final leftover.
        downlink.flush_tail();
        let frames = drain_pcm(&mut rx);
        assert_eq!(frames.len(), 1);
        let mut tail = vec![3i16; 30];
        tail.resize(protocol::SAMPLES_PER_FRAME, 0);
        assert_eq!(frames[0], tail);
        assert!(downlink.pending.is_empty());
    }

    #[test]
    fn exact_frame_is_not_padded_again_when_the_response_ends() {
        let (mut downlink, mut rx) = test_downlink();
        downlink.push_pcm(&vec![7i16; protocol::SAMPLES_PER_FRAME]);
        let frames = drain_pcm(&mut rx);
        assert_eq!(frames, vec![vec![7i16; protocol::SAMPLES_PER_FRAME]]);

        downlink.flush_tail();
        assert!(
            drain_pcm(&mut rx).is_empty(),
            "an exact frame has no tail to pad"
        );
    }
}
