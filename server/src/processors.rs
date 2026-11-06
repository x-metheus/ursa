//! The pipeline stages this server owns, and the frames between them.
//!
//! Flowcat supplies the VAD, the frame runtime, the sentence aggregator, and the
//! barge-in broadcast. 听写, 应答, and 合成 are this server's own processors,
//! because each one has to be awaited under the same [`TurnGate`] number:
//! Flowcat's `SttService`/`LlmService`/`TtsService` adapters only notice a 打断
//! between chunks (their interrupt flag is polled after `next().await`), and
//! their trait methods take a bare string, so the 应答 a sentence belongs to
//! could not travel with it.
//!
//! One number is taken at speech onset and travels in every frame of that turn
//! (`Heard` → `HeardText` → `AnswerText`/`AnswerEnd` → `PlaybackAudio`). A stage
//! drops its work when the number is no longer live, so nothing produced for a
//! cancelled 应答 can be mistaken for the next one. The gate marks the turn busy
//! from onset, and `replying` from its 听写 on, until the client confirms
//! playback, so a 打断 can always cancel a stage that is still waiting while a
//! VAD edge during capture is still the same utterance.

use std::any::Any;
use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use flowcat_core::Result;
use flowcat_core::agent::text_filter::{SimpleTextAggregator, TextAggregator};
use flowcat_core::processor::frame::{CustomFrame, Frame, FrameClass};
use flowcat_core::processor::{Envelope, FrameProcessor, Link};
use futures::StreamExt;
use tokio::sync::mpsc;

use crate::memory::MemoryStore;
use crate::turn::TurnGate;
use crate::{
    BoxFuture, CompletionStream, FinishedTurn, PendingPlayback, PromptView, TurnSlot,
    protocol_frame,
};

type Synthesize = Arc<
    dyn Fn(String, String, u64) -> BoxFuture<std::result::Result<Vec<i16>, String>> + Send + Sync,
>;

async fn announce_failure(
    gate: &TurnGate,
    generation: u64,
    synthesize: &Synthesize,
    tx: &mpsc::UnboundedSender<DownlinkMessage>,
    source_id: Option<String>,
    memory_epoch: u64,
    text: &str,
    heard: &str,
) {
    if !gate.begin_failure_notice(generation) {
        return;
    }
    let result = tokio::select! {
        biased;
        _ = gate.stale(generation) => return,
        result = synthesize(text.to_owned(), heard.to_owned(), generation) => result,
    };
    match result {
        Ok(pcm) if !pcm.is_empty() && generation == gate.generation() => {
            let _ = tx.send(DownlinkMessage::FailureNotice {
                generation,
                pcm,
                text: text.to_owned(),
                source_id,
                memory_epoch,
            });
        }
        _ => {
            gate.end_turn(generation);
            gate.present(generation, protocol::BusinessState::Error, false);
        }
    }
}

/// One collected utterance, tagged with the turn it was spoken in.
#[derive(Debug)]
pub(crate) struct Heard {
    pub(crate) generation: u64,
    pub(crate) pcm: Arc<[i16]>,
    pub(crate) mode: &'static str,
}

/// The 听写 of one utterance, in the same turn.
#[derive(Debug)]
pub(crate) struct HeardText {
    pub(crate) generation: u64,
    pub(crate) text: String,
}

/// One chunk of 应答 text, in the same turn.
#[derive(Debug)]
pub(crate) struct AnswerText {
    pub(crate) generation: u64,
    pub(crate) text: String,
}

#[derive(Debug)]
pub(crate) struct AnswerBoundary {
    pub(crate) generation: u64,
}

/// The 应答 text ended. Its audio, if any, is complete after this.
#[derive(Debug)]
pub(crate) struct AnswerEnd {
    pub(crate) generation: u64,
    /// The 听写 this 应答 answers. A tail sentence still waiting to be spoken uses it.
    pub(crate) heard: String,
}

/// One sentence of a 应答 that reports a finished 独立任务, instead of answering
/// 听写. It joins the same aggregation, 合成 and playback as any other 应答 text.
#[derive(Debug)]
pub(crate) struct DeliveryText {
    pub(crate) generation: u64,
    pub(crate) text: String,
}

/// The last sentence of that 应答, with the whole text it reports for 记忆.
#[derive(Debug)]
pub(crate) struct DeliveryEnd {
    pub(crate) generation: u64,
    pub(crate) reply: String,
}

/// One sentence's 合成 audio.
#[derive(Debug)]
pub(crate) struct PlaybackAudio {
    pub(crate) generation: u64,
    pub(crate) pcm: Vec<i16>,
    pub(crate) text: String,
}

/// A provider refused part of this turn. Preserve confirmed speech and mark
/// the source failed; no final success marker or staged changes may commit.
#[derive(Debug)]
pub(crate) struct ResponseFailed {
    pub(crate) generation: u64,
    pub(crate) announce: bool,
}

macro_rules! custom_frame {
    ($name:ident, $class:expr) => {
        impl CustomFrame for $name {
            fn frame_class(&self) -> FrameClass {
                $class
            }

            fn name(&self) -> &'static str {
                stringify!($name)
            }

            fn as_any(&self) -> &dyn Any {
                self
            }
        }
    };
}

custom_frame!(Heard, FrameClass::Data);
custom_frame!(HeardText, FrameClass::Data);
custom_frame!(AnswerText, FrameClass::Data);
custom_frame!(AnswerBoundary, FrameClass::Data);
custom_frame!(AnswerEnd, FrameClass::Control);
custom_frame!(DeliveryText, FrameClass::Data);
custom_frame!(DeliveryEnd, FrameClass::Control);
custom_frame!(PlaybackAudio, FrameClass::Data);
custom_frame!(ResponseFailed, FrameClass::Control);

/// What the socket task should send for one pipeline event.
pub(crate) enum DownlinkMessage {
    /// One 20 ms playback frame of the 应答 produced under `generation`.
    Pcm {
        generation: u64,
        bytes: Vec<u8>,
    },
    SegmentEnded {
        generation: u64,
        text: String,
    },
    FailureNotice {
        generation: u64,
        pcm: Vec<i16>,
        text: String,
        source_id: Option<String>,
        memory_epoch: u64,
    },
    /// The 应答 text and all its audio are done. The socket sends `audio_end`
    /// and holds `pending` until the client acks it.
    AudioEnded {
        generation: u64,
        pending: PendingPlayback,
    },
    /// The 应答 failed or said nothing, so no `audio_end` goes out and nothing
    /// is written to 记忆. Releases the bot floor.
    Aborted {
        generation: u64,
    },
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
/// it, every earlier uplink frame has already been collected. It is `Control`,
/// not `System`, so it cannot overtake buffered audio in the normal channel.
#[derive(Debug)]
pub(crate) struct UtteranceWake(pub(crate) UtteranceControl);

custom_frame!(UtteranceWake, FrameClass::Control);

pub(crate) fn utterance_wake(control: UtteranceControl) -> Frame {
    Frame::Custom(Arc::new(UtteranceWake(control)))
}

/// One sentence of a finished 独立任务's 应答, queued by the socket task.
pub(crate) fn delivery_text(generation: u64, text: impl Into<String>) -> Frame {
    Frame::Custom(Arc::new(DeliveryText {
        generation,
        text: text.into(),
    }))
}

/// The end of that 应答.
pub(crate) fn delivery_end(generation: u64, reply: impl Into<String>) -> Frame {
    Frame::Custom(Arc::new(DeliveryEnd {
        generation,
        reply: reply.into(),
    }))
}

/// The sentences one stored 独立任务 result is spoken in. A delivery queues them
/// in order, one 应答片段 each, so a played ack names the part of the answer the
/// user has heard.
pub(crate) fn delivery_sentences(text: &str) -> Vec<String> {
    let mut aggregate = SimpleTextAggregator::new();
    let mut sentences = aggregate.aggregate(&spoken_chars(text));
    if let Some(tail) = aggregate.flush() {
        sentences.push(tail);
    }
    sentences
        .iter()
        .map(|sentence| spoken_reply(sentence))
        .filter(|sentence| !sentence.is_empty())
        .collect()
}

/// A button press, ahead of the PCM it starts. The press must reach the gate
/// before the audio the client sends after it, so it takes the system channel
/// the audio itself travels on; `Finish` cannot do that, because it must wait
/// for that audio to be collected first.
#[derive(Debug)]
pub(crate) struct UtterancePress(pub(crate) UtteranceControl);

custom_frame!(UtterancePress, FrameClass::System);

pub(crate) fn utterance_press(control: UtteranceControl) -> Frame {
    Frame::Custom(Arc::new(UtterancePress(control)))
}

struct UtteranceGate {
    gate: Arc<TurnGate>,
    /// Tells the socket task that the user started a turn here, so another
    /// 连接 saying a result can stop and this 连接 becomes the newest place to
    /// say the next one.
    user: mpsc::UnboundedSender<()>,
    speaking: bool,
    /// The turn this utterance belongs to, taken at onset or button press.
    generation: u64,
    /// This utterance already has its turn; a second onset is the same speech.
    turn_open: bool,
    /// A button is held: PCM is collected until `Finish`, and a VAD pause
    /// during the hold does not end the utterance.
    button_mode: bool,
    pcm: Vec<i16>,
}

impl UtteranceGate {
    fn new(gate: Arc<TurnGate>, user: mpsc::UnboundedSender<()>) -> Self {
        let generation = gate.generation();
        Self {
            gate,
            user,
            speaking: false,
            generation,
            turn_open: false,
            button_mode: false,
            pcm: Vec::new(),
        }
    }

    /// 停说. Hand the collected PCM on, tagged with the turn it was spoken in.
    /// Silence is not an utterance, so it ends the turn instead.
    async fn release(&mut self, link: &Link, mode: &'static str) {
        let pcm = std::mem::take(&mut self.pcm);
        if !pcm.iter().any(|sample| *sample != 0) {
            self.gate.end_turn(self.generation);
            return;
        }
        let generation = self.generation;
        // From here the turn is being worked on, not captured: speech during a
        // hung 听写 is 打断 of it, not the same utterance continuing.
        self.gate.begin_reply(generation);
        link.push_down(Frame::Custom(Arc::new(Heard {
            generation,
            pcm: pcm.into(),
            mode,
        })))
        .await;
    }

    /// The button was released. Hand the collected PCM to 听写 at once: no
    /// 300 ms 静音门限.
    async fn finish(&mut self, link: &Link) {
        self.button_mode = false;
        self.speaking = false;
        if is_negligible(&self.pcm) {
            self.pcm.clear();
            self.gate.end_turn(self.generation);
            return;
        }
        self.release(link, "button").await;
    }

    /// Speech onset starts an utterance's turn, or is 打断 if a 应答 is already
    /// under way (from 听写 through 合成 and delivery until the client confirms
    /// playback). VAD only broadcasts `Interruption` once the bot holds the
    /// floor; this covers the rest.
    ///
    /// A held button owns capture: its `Interrupt` already started the turn, and
    /// the VAD's own rising edge is that same press, not a barge-in.
    /// A button press: capture starts now, under a new turn.
    fn press(&mut self, control: UtteranceControl) {
        match control {
            UtteranceControl::Interrupt => {
                self.button_mode = true;
                self.speaking = true;
                self.pcm.clear();
                self.generation = self.gate.begin_turn();
                self.turn_open = true;
                self.user_present();
            }
            UtteranceControl::Finish => {
                self.turn_open = false;
            }
        }
    }

    async fn onset(&mut self, link: &Link) {
        if self.button_mode || self.turn_open {
            return;
        }
        if self.gate.interruptible() && self.gate.cancel() {
            tracing::info!("生成中的应答被打断");
            link.broadcast(Frame::Interruption).await;
        }
        // This utterance is a new turn, with its own number.
        self.generation = self.gate.begin_turn();
        self.turn_open = true;
        self.user_present();
    }

    fn user_present(&self) {
        let _ = self.user.send(());
    }
}

#[async_trait]
impl FrameProcessor for UtteranceGate {
    fn name(&self) -> &str {
        "utterance"
    }

    /// A 打断 reached this stage. It never discards audio already collected for
    /// an utterance still being captured: a held button owns its press, and a
    /// VAD edge during that same press is not a second 打断. Only an utterance
    /// whose turn is gone is dropped.
    async fn on_interruption(&mut self) -> Result<()> {
        if self.button_mode || self.turn_open {
            return Ok(());
        }
        self.pcm.clear();
        self.speaking = false;
        self.turn_open = false;
        self.generation = self.gate.generation();
        Ok(())
    }

    async fn process_frame(&mut self, env: Envelope, link: &Link) -> Result<()> {
        if let Frame::Custom(custom) = &env.frame
            && let Some(press) = custom.as_any().downcast_ref::<UtterancePress>()
        {
            self.press(press.0);
            return Ok(());
        }
        let forward = match &env.frame {
            Frame::UserStartedSpeaking => {
                self.onset(link).await;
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
                    self.turn_open = false;
                    self.release(link, "realtime").await;
                    true
                }
            }
            Frame::Custom(custom) if custom.name() == "UtteranceWake" => {
                if let Some(wake) = custom.as_any().downcast_ref::<UtteranceWake>() {
                    match wake.0 {
                        UtteranceControl::Interrupt => {
                            self.button_mode = true;
                            self.speaking = true;
                            self.pcm.clear();
                            self.generation = self.gate.begin_turn();
                            self.turn_open = true;
                            self.user_present();
                        }
                        UtteranceControl::Finish => {
                            self.turn_open = false;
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

/// 听写 one utterance, cancellable while the provider is still working.
struct Listen {
    transcribe:
        Arc<dyn Fn(Arc<[i16]>) -> BoxFuture<std::result::Result<String, String>> + Send + Sync>,
    gate: Arc<TurnGate>,
    memory: Arc<MemoryStore>,
    turns: Arc<TurnSlot>,
    synthesize: Synthesize,
    tx: mpsc::UnboundedSender<DownlinkMessage>,
    options: crate::SessionOptions,
}

#[async_trait]
impl FrameProcessor for Listen {
    fn name(&self) -> &str {
        "listen"
    }

    async fn process_frame(&mut self, env: Envelope, link: &Link) -> Result<()> {
        let Frame::Custom(custom) = &env.frame else {
            return Ok(());
        };
        if custom.as_any().is::<DeliveryText>() || custom.as_any().is::<DeliveryEnd>() {
            // A finished job's answer has no 听写 to take; it goes straight on.
            link.push(env.meta, env.frame, env.direction).await;
            return Ok(());
        }
        let Some(heard) = custom.as_any().downcast_ref::<Heard>() else {
            return Ok(());
        };
        let generation = heard.generation;
        if generation != self.gate.generation() {
            tracing::info!("听写已过期，丢弃");
            return Ok(());
        }
        let pcm = Arc::clone(&heard.pcm);
        if let Some(samples) = &self.options.voice_samples
            && let Err(error) = samples.record(&pcm, heard.mode)
        {
            tracing::error!(%error, "声纹样本保存失败");
        }
        tracing::info!(samples = pcm.len(), "开始听写");
        self.gate
            .present(generation, protocol::BusinessState::Thinking, true);
        let mut attempt = 0;
        let text = loop {
            let result = tokio::select! {
                biased;
                _ = self.gate.stale(generation) => return Ok(()),
                text = (self.transcribe)(Arc::clone(&pcm)) => text,
            };
            match result {
                Err(error)
                    if crate::retry::is_transient(&error)
                        && attempt
                            < self
                                .options
                                .max_retries
                                .unwrap_or(crate::retry::MAX_RETRIES) =>
                {
                    attempt += 1;
                    self.gate
                        .present(generation, protocol::BusinessState::Error, true);
                    tokio::select! {
                        biased;
                        _ = self.gate.stale(generation) => return Ok(()),
                        _ = tokio::time::sleep(std::time::Duration::from_millis(250 * attempt as u64)) => {}
                    }
                    self.gate
                        .present(generation, protocol::BusinessState::Thinking, true);
                }
                result => break result,
            }
        };
        if generation != self.gate.generation() {
            tracing::info!("听写结果已过期");
            return Ok(());
        }
        let text = match text {
            Ok(text) => text,
            Err(err) => {
                tracing::error!(%err, "听写失败");
                link.push_error(format!("stt: {err}"), false).await;
                self.gate.fail(generation);
                announce_failure(
                    &self.gate,
                    generation + 1,
                    &self.synthesize,
                    &self.tx,
                    None,
                    self.memory.epoch(),
                    "刚才没能听清，请再说一次。",
                    "",
                )
                .await;
                return Ok(());
            }
        };
        if text.trim().is_empty() {
            tracing::info!("听写为空");
            self.gate.end_turn(generation);
            return Ok(());
        }
        tracing::info!(characters = text.chars().count(), "听写完成");
        self.gate.begin_reply(generation);
        let text = if let Some(correct) = &self.options.correct {
            tokio::select! {
                biased;
                _ = self.gate.stale(generation) => {
                    tracing::info!(generation, "听写纠错已取消");
                    return Ok(());
                },
                text = correct(text) => text,
            }
        } else {
            text
        };
        if generation != self.gate.generation() {
            return Ok(());
        }
        if let Some(id) = self.turns.take_source_older_than(generation) {
            if let Err(error) = self
                .memory
                .finish_source(&id, crate::SourceState::Interrupted)
                .await
            {
                link.push_error(format!("memory: {error}"), false).await;
                self.gate.end_turn(generation);
                return Ok(());
            }
        }
        let source_id = match self
            .memory
            .record_input(&text, &self.gate, generation)
            .await
        {
            Ok(Some(id)) => id,
            Ok(None) => return Ok(()),
            Err(error) => {
                tracing::error!(%error, "最终听写保存失败");
                link.push_error(format!("memory: {error}"), false).await;
                self.gate.end_turn(generation);
                return Ok(());
            }
        };
        self.turns.set_source(generation, source_id.clone());
        if generation != self.gate.generation() {
            if let Err(error) = self
                .memory
                .finish_source(&source_id, crate::SourceState::Interrupted)
                .await
            {
                link.push_error(format!("memory: {error}"), false).await;
            }
            return Ok(());
        }
        link.push_down(Frame::Custom(Arc::new(HeardText { generation, text })))
            .await;
        Ok(())
    }
}

/// Run the 应答, cancellable at every await, and stage the finished turn.
struct Answer {
    complete: Arc<dyn Fn(String, PromptView) -> CompletionStream + Send + Sync>,
    memory: Arc<MemoryStore>,
    turns: Arc<TurnSlot>,
    gate: Arc<TurnGate>,
    tasks: Arc<crate::tasks::TaskStore>,
    jobs: Arc<crate::jobs::JobStore>,
}

impl Answer {
    /// Stream one 应答. `Err` is a provider failure; the turn is not staged.
    async fn stream(
        &self,
        generation: u64,
        heard: &str,
        link: &Link,
    ) -> std::result::Result<String, String> {
        let source_id = self.turns.source(generation);
        let view = tokio::select! {
            biased;
            _ = self.gate.stale(generation) => return Ok(String::new()),
            view = self.memory.view_for(heard, source_id.as_deref()) => view,
        };
        if generation != self.gate.generation() {
            return Ok(String::new());
        }
        let view = install_writer(
            generation,
            view,
            Arc::clone(&self.turns),
            Arc::clone(&self.memory),
            Arc::clone(&self.tasks),
        );
        // A finished job this 应答 reads can be said in this same reply, and the
        // turn settles or hands back the delivery the read claimed.
        let view = self.jobs.attach(
            view,
            crate::jobs::TurnClaim {
                generation,
                turns: Arc::clone(&self.turns),
            },
        );
        let mut chunks = (self.complete)(heard.to_string(), view);
        let mut reply = String::new();
        let mut tools = HashSet::new();
        loop {
            let next = tokio::select! {
                biased;
                _ = self.gate.stale(generation) => return Ok(reply),
                next = chunks.next() => next,
            };
            let Some(chunk) = next else {
                break;
            };
            let text = match chunk {
                Ok(crate::CompletionEvent::Text(text)) => spoken_chars(&text),
                Ok(crate::CompletionEvent::Boundary) => {
                    link.push_down(Frame::Custom(Arc::new(AnswerBoundary { generation })))
                        .await;
                    continue;
                }
                Ok(crate::CompletionEvent::ToolStarted { id }) => {
                    tools.insert(id);
                    self.gate.set_working(generation, true);
                    continue;
                }
                Ok(crate::CompletionEvent::ToolFinished { id }) => {
                    tools.remove(&id);
                    self.gate.set_working(generation, !tools.is_empty());
                    continue;
                }
                Ok(crate::CompletionEvent::Retrying) => {
                    self.gate.resume_processing(generation);
                    continue;
                }
                Err(err) => return Err(err),
            };
            if text.is_empty() {
                continue;
            }
            reply.push_str(&text);
            link.push_down(Frame::Custom(Arc::new(AnswerText { generation, text })))
                .await;
        }
        Ok(reply)
    }
}

#[async_trait]
impl FrameProcessor for Answer {
    fn name(&self) -> &str {
        "answer"
    }

    async fn process_frame(&mut self, env: Envelope, link: &Link) -> Result<()> {
        let Frame::Custom(custom) = &env.frame else {
            return Ok(());
        };
        if let Some(delivery) = custom.as_any().downcast_ref::<DeliveryText>() {
            // A finished job's answer is already written; it only has to be said.
            // Each sentence ends one 应答片段, so a played ack names what the user
            // has heard and a later delivery says only the rest. 遗忘 makes the
            // turn stale before this frame is read, so it is not synthesized.
            let generation = delivery.generation;
            if generation != self.gate.generation() {
                return Ok(());
            }
            let text = spoken_chars(&delivery.text);
            if text.is_empty() {
                return Ok(());
            }
            link.push_down(Frame::Custom(Arc::new(AnswerText { generation, text })))
                .await;
            link.push_down(Frame::Custom(Arc::new(AnswerBoundary { generation })))
                .await;
            return Ok(());
        }
        if let Some(end) = custom.as_any().downcast_ref::<DeliveryEnd>() {
            let generation = end.generation;
            if generation != self.gate.generation() {
                return Ok(());
            }
            let reply = spoken_reply(&end.reply);
            if reply.is_empty() {
                tracing::info!("交付的结果没有可说的话");
            } else {
                self.turns.stage(
                    generation,
                    FinishedTurn {
                        heard: String::new(),
                        reply,
                    },
                );
            }
            link.push_down(Frame::Custom(Arc::new(AnswerEnd {
                generation,
                heard: String::new(),
            })))
            .await;
            return Ok(());
        }
        let Some(heard) = custom.as_any().downcast_ref::<HeardText>() else {
            return Ok(());
        };
        let generation = heard.generation;
        if generation != self.gate.generation() {
            tracing::info!("应答已过期，丢弃");
            return Ok(());
        }
        tracing::info!(generation, "开始应答");
        link.push_down(Frame::Custom(Arc::clone(custom))).await;
        let reply = match self.stream(generation, &heard.text, link).await {
            Ok(reply) => reply,
            Err(err) => {
                // No complete 应答: `Downlink` drops the staged turn and text,
                // and no `audio_end` is announced for it.
                tracing::error!(%err, "应答失败");
                link.push_error(format!("llm: {err}"), false).await;
                // `Downlink` owns the failure: it drops the staged turn and text
                // and invalidates the generation, so this producer stops too.
                link.push_down(Frame::Custom(Arc::new(ResponseFailed {
                    generation,
                    announce: true,
                })))
                .await;
                return Ok(());
            }
        };
        if generation != self.gate.generation() {
            tracing::info!("应答被打断，不记入记忆");
            return Ok(());
        }
        let reply = spoken_reply(&reply);
        if reply.is_empty() {
            tracing::info!("应答为空");
        } else {
            tracing::info!(characters = reply.chars().count(), "应答结束");
            self.turns.stage(
                generation,
                FinishedTurn {
                    heard: heard.text.clone(),
                    reply,
                },
            );
        }
        link.push_down(Frame::Custom(Arc::new(AnswerEnd {
            generation,
            heard: heard.text.clone(),
        })))
        .await;
        Ok(())
    }
}

/// Splits the 应答 into sentences and awaits 合成 for each, in order.
///
/// 合成 returns a whole sentence's PCM at once, so this buffers per sentence and
/// only the wait is cancellable.
struct SpeakSentences {
    aggregate: SimpleTextAggregator,
    synthesize: Arc<
        dyn Fn(String, String, u64) -> BoxFuture<std::result::Result<Vec<i16>, String>>
            + Send
            + Sync,
    >,
    gate: Arc<TurnGate>,
    /// The 应答 whose text is arriving, and whether it already failed. A text
    /// from another turn starts a new buffer, so an unfinished sentence of a
    /// cancelled 应答 is never spoken with the next one's words.
    turn: Option<(u64, bool)>,
    /// 听写 of the 应答 being spoken. Every sentence of that 应答 uses the same one.
    heard: String,
    /// Transient 合成 retries for one sentence.
    max_retries: usize,
}

impl SpeakSentences {
    /// `false` when this sentence could not be spoken, which leaves the 应答
    /// without its complete audio.
    async fn speak(&self, generation: u64, heard: &str, text: &str, link: &Link) -> bool {
        let text = spoken_reply(text);
        if text.is_empty() {
            return true;
        }
        tracing::info!(characters = text.chars().count(), "开始合成");
        let mut attempt = 0;
        let pcm = loop {
            let result = tokio::select! {
                biased;
                _ = self.gate.stale(generation) => return true,
                pcm = (self.synthesize)(text.clone(), heard.to_string(), generation) => pcm,
            };
            match result {
                Err(error) if crate::retry::is_transient(&error) && attempt < self.max_retries => {
                    attempt += 1;
                    self.gate
                        .present(generation, protocol::BusinessState::Error, true);
                    tokio::select! {
                        biased;
                        _ = self.gate.stale(generation) => return true,
                        _ = tokio::time::sleep(std::time::Duration::from_millis(250 * attempt as u64)) => {}
                    }
                    self.gate.resume_processing(generation);
                }
                result => break result,
            }
        };
        let pcm = match pcm {
            Ok(pcm) => pcm,
            Err(err) => {
                tracing::error!(%err, "合成失败");
                link.push_error(format!("tts: {err}"), false).await;
                return false;
            }
        };
        if generation != self.gate.generation() {
            return true;
        }
        if pcm.is_empty() {
            // Asked to speak a sentence and got no audio: the 应答 would be
            // incomplete, so it must not be stored as if it played.
            tracing::error!("合成结果为空");
            return false;
        }
        tracing::info!(samples = pcm.len(), "合成完成");
        link.push_down(Frame::Custom(Arc::new(PlaybackAudio {
            generation,
            pcm,
            text,
        })))
        .await;
        true
    }

    async fn fail(&mut self, generation: u64, link: &Link) {
        if let Some((_turn, failed)) = &mut self.turn {
            *failed = true;
        }
        self.aggregate.reset();
        link.push_down(Frame::Custom(Arc::new(ResponseFailed {
            generation,
            announce: false,
        })))
        .await;
    }
}

#[async_trait]
impl FrameProcessor for SpeakSentences {
    fn name(&self) -> &str {
        "speak-sentences"
    }

    async fn on_interruption(&mut self) -> Result<()> {
        self.aggregate.reset();
        self.turn = None;
        self.heard.clear();
        Ok(())
    }

    async fn process_frame(&mut self, env: Envelope, link: &Link) -> Result<()> {
        let Frame::Custom(custom) = &env.frame else {
            return Ok(());
        };
        if let Some(heard) = custom.as_any().downcast_ref::<HeardText>() {
            if heard.generation == self.gate.generation() {
                self.aggregate.reset();
                self.turn = Some((heard.generation, false));
                self.heard.clone_from(&heard.text);
            }
            return Ok(());
        }
        if let Some(text) = custom.as_any().downcast_ref::<AnswerText>() {
            let generation = text.generation;
            if generation != self.gate.generation() {
                // Text of a cancelled 应答: never let it join this one's buffer.
                return Ok(());
            }
            let failed = match self.turn {
                Some((known, failed)) if known == generation => failed,
                _ => {
                    self.aggregate.reset();
                    self.turn = Some((generation, false));
                    false
                }
            };
            if failed || generation != self.gate.generation() {
                return Ok(());
            }
            for sentence in self.aggregate.aggregate(&text.text) {
                if !self.speak(generation, &self.heard, &sentence, link).await {
                    self.fail(generation, link).await;
                    return Ok(());
                }
            }
            return Ok(());
        }
        if let Some(boundary) = custom.as_any().downcast_ref::<AnswerBoundary>() {
            let generation = boundary.generation;
            if generation == self.gate.generation()
                && !matches!(self.turn, Some((known, true)) if known == generation)
                && let Some(tail) = self.aggregate.flush()
                && !tail.is_empty()
                && !self.speak(generation, &self.heard, &tail, link).await
            {
                self.fail(generation, link).await;
            }
            return Ok(());
        }
        if let Some(end) = custom.as_any().downcast_ref::<AnswerEnd>() {
            let generation = end.generation;
            let failed = matches!(self.turn, Some((known, true)) if known == generation);
            let heard = if self.heard.is_empty() {
                end.heard.clone()
            } else {
                std::mem::take(&mut self.heard)
            };
            if !failed
                && let Some(tail) = self.aggregate.flush()
                && !tail.is_empty()
                && !self.speak(generation, &heard, &tail, link).await
            {
                self.fail(generation, link).await;
                return Ok(());
            }
            self.turn = None;
            self.heard.clear();
            if !failed {
                link.push(env.meta, env.frame, env.direction).await;
            }
            return Ok(());
        }
        if let Some(failed) = custom.as_any().downcast_ref::<ResponseFailed>() {
            // Drop the half-built sentence of that 应答 only; a newer one keeps
            // its own buffer.
            if self
                .turn
                .is_none_or(|(known, _)| known == failed.generation)
            {
                self.aggregate.reset();
                self.turn = None;
                self.heard.clear();
            }
            link.push(env.meta, env.frame, env.direction).await;
        }
        Ok(())
    }
}

/// Frames audio to one 20 ms cadence and reports when the 应答 is whole.
struct Downlink {
    pending: Vec<i16>,
    tx: mpsc::UnboundedSender<DownlinkMessage>,
    gate: Arc<TurnGate>,
    turns: Arc<TurnSlot>,
    memory: Arc<MemoryStore>,
    synthesize: Synthesize,
    /// The 应答 these bytes belong to.
    generation: Option<u64>,
}

impl Downlink {
    fn new(
        tx: mpsc::UnboundedSender<DownlinkMessage>,
        gate: Arc<TurnGate>,
        turns: Arc<TurnSlot>,
        memory: Arc<MemoryStore>,
        synthesize: Synthesize,
    ) -> Self {
        Self {
            pending: Vec::new(),
            tx,
            gate,
            turns,
            memory,
            synthesize,
            generation: None,
        }
    }

    fn push_pcm(&mut self, generation: u64, pcm: &[i16]) {
        self.pending.extend_from_slice(pcm);
        self.emit_frames(generation, false);
    }

    /// Zero-pad the final PCM frame of each independently confirmed sentence.
    fn flush_tail(&mut self, generation: u64) {
        self.emit_frames(generation, true);
    }

    fn emit_frames(&mut self, generation: u64, align_tail: bool) {
        while self.pending.len() >= protocol::SAMPLES_PER_FRAME {
            let frame: Vec<i16> = self.pending.drain(..protocol::SAMPLES_PER_FRAME).collect();
            self.send(generation, &frame);
        }
        if !align_tail || self.pending.is_empty() {
            return;
        }
        self.pending.resize(protocol::SAMPLES_PER_FRAME, 0);
        let frame = std::mem::take(&mut self.pending);
        self.send(generation, &frame);
    }

    fn send(&self, generation: u64, samples: &[i16]) {
        let _ = self.tx.send(DownlinkMessage::Pcm {
            generation,
            bytes: protocol_frame(samples),
        });
    }

    /// This 应答 cannot be delivered whole: drop its staged turn and text, and
    /// invalidate the turn so nothing it still emits is mistaken for the next.
    async fn abort(&mut self, generation: u64, announce: bool) {
        // A failure reported for a turn already replaced (by a later turn, or by
        // this very failure a second time) says nothing about the turn now
        // streaming, whose bytes must stay untouched.
        if generation != self.gate.generation() {
            return;
        }
        self.pending.clear();
        self.generation = None;
        let source_id = self.turns.source(generation);
        let memory_epoch = self
            .turns
            .source_epoch(generation)
            .unwrap_or_else(|| self.memory.epoch());
        if let Some(id) = self.turns.source(generation)
            && let Err(error) = self
                .memory
                .finish_source(&id, crate::SourceState::Failed)
                .await
        {
            tracing::error!(%error, "失败状态保存失败");
        }
        if generation != self.gate.generation() {
            return;
        }
        self.gate.fail(generation);
        let live = self.gate.generation();
        self.turns.cancel_older_than(live);
        let _ = self.tx.send(DownlinkMessage::Aborted { generation: live });
        if announce {
            announce_failure(
                &self.gate,
                generation + 1,
                &self.synthesize,
                &self.tx,
                source_id,
                memory_epoch,
                "刚才处理没能完成，请再试一次。",
                "",
            )
            .await;
        }
    }
}

#[async_trait]
impl FrameProcessor for Downlink {
    fn name(&self) -> &str {
        "downlink"
    }

    async fn on_interruption(&mut self) -> Result<()> {
        tracing::info!("打断");
        self.pending.clear();
        self.generation = None;
        self.turns.cancel_older_than(self.gate.generation());
        Ok(())
    }

    async fn process_frame(&mut self, env: Envelope, _link: &Link) -> Result<()> {
        let Frame::Custom(custom) = &env.frame else {
            return Ok(());
        };
        if let Some(audio) = custom.as_any().downcast_ref::<PlaybackAudio>() {
            // Audio of a cancelled 应答 is dropped without touching the bytes
            // of the turn that replaced it.
            if audio.generation != self.gate.generation() {
                return Ok(());
            }
            let generation = audio.generation;
            // A partial frame left by an earlier 应答 must not be joined to this
            // one's audio.
            if self.generation != Some(generation) {
                self.pending.clear();
                self.generation = Some(generation);
            }
            self.push_pcm(generation, &audio.pcm);
            self.flush_tail(generation);
            let _ = self.tx.send(DownlinkMessage::SegmentEnded {
                generation,
                text: audio.text.clone(),
            });
            return Ok(());
        }
        if let Some(end) = custom.as_any().downcast_ref::<AnswerEnd>() {
            // An 应答 with no audio at all still ends here: its marker lets the
            // client confirm right away and the staged write commit.
            if end.generation != self.gate.generation() {
                self.pending.clear();
                self.generation = None;
                return Ok(());
            }
            let generation = end.generation;
            self.flush_tail(generation);
            match self.turns.take(generation) {
                Some(pending) => {
                    if let Some(turn) = &pending.turn {
                        tracing::info!(
                            heard = %turn.heard,
                            reply = %turn.reply,
                            "应答文本结束，等客户端确认播放完"
                        );
                    } else {
                        tracing::info!("应答只有文本写入，等客户端确认");
                    }
                    // The turn stays active until the client confirms playback:
                    // speech during those bytes is still 打断.
                    let _ = self.tx.send(DownlinkMessage::AudioEnded {
                        generation,
                        pending,
                    });
                }
                // Nothing to acknowledge, so no `audio_end` goes out and
                // nothing is written to 记忆.
                None => {
                    tracing::info!("应答没有可提交的内容");
                    if let Some(id) = self.turns.source(generation)
                        && let Err(error) = self
                            .memory
                            .finish_source(&id, crate::SourceState::Completed)
                            .await
                    {
                        tracing::error!(%error, "完成状态保存失败");
                    }
                    self.gate.end_turn(generation);
                    let _ = self.tx.send(DownlinkMessage::Aborted { generation });
                }
            }
            self.generation = None;
            return Ok(());
        }
        if let Some(failed) = custom.as_any().downcast_ref::<ResponseFailed>() {
            self.abort(failed.generation, failed.announce).await;
        }
        Ok(())
    }
}

pub(crate) fn utterance_gate(
    gate: Arc<TurnGate>,
    user: mpsc::UnboundedSender<()>,
) -> Box<dyn FrameProcessor> {
    Box::new(UtteranceGate::new(gate, user))
}

pub(crate) fn listen(
    transcribe: Arc<
        dyn Fn(Arc<[i16]>) -> BoxFuture<std::result::Result<String, String>> + Send + Sync,
    >,
    gate: Arc<TurnGate>,
    memory: Arc<MemoryStore>,
    turns: Arc<TurnSlot>,
    synthesize: Synthesize,
    tx: mpsc::UnboundedSender<DownlinkMessage>,
    options: crate::SessionOptions,
) -> Box<dyn FrameProcessor> {
    Box::new(Listen {
        transcribe,
        gate,
        memory,
        turns,
        synthesize,
        tx,
        options,
    })
}

pub(crate) fn answer(
    complete: Arc<dyn Fn(String, PromptView) -> CompletionStream + Send + Sync>,
    memory: Arc<MemoryStore>,
    turns: Arc<TurnSlot>,
    gate: Arc<TurnGate>,
    tasks: Arc<crate::tasks::TaskStore>,
    jobs: Arc<crate::jobs::JobStore>,
) -> Box<dyn FrameProcessor> {
    Box::new(Answer {
        complete,
        memory,
        turns,
        gate,
        tasks,
        jobs,
    })
}

pub(crate) fn speak_sentences(
    synthesize: Arc<
        dyn Fn(String, String, u64) -> BoxFuture<std::result::Result<Vec<i16>, String>>
            + Send
            + Sync,
    >,
    gate: Arc<TurnGate>,
    max_retries: usize,
) -> Box<dyn FrameProcessor> {
    Box::new(SpeakSentences {
        aggregate: SimpleTextAggregator::new(),
        synthesize,
        gate,
        turn: None,
        heard: String::new(),
        max_retries,
    })
}

pub(crate) fn downlink(
    tx: mpsc::UnboundedSender<DownlinkMessage>,
    gate: Arc<TurnGate>,
    turns: Arc<TurnSlot>,
    memory: Arc<MemoryStore>,
    synthesize: Synthesize,
) -> Box<dyn FrameProcessor> {
    Box::new(Downlink::new(tx, gate, turns, memory, synthesize))
}

/// The 应答 tool's writer: stage the text until the client confirms playback.
pub(crate) fn install_writer(
    generation: u64,
    view: PromptView,
    turns: Arc<TurnSlot>,
    memory: Arc<MemoryStore>,
    tasks: Arc<crate::tasks::TaskStore>,
) -> PromptView {
    let memory_epoch = view.memory_epoch();
    turns.begin(
        generation,
        view.persona.clone(),
        view.profile.clone(),
        tasks.snapshot(),
        memory_epoch,
    );
    let task_turns = turns.clone();
    let task_memory = memory.clone();
    let view = view.with_tasks(crate::TaskTools::new(move |args| {
        if task_memory.epoch() != memory_epoch {
            return Err("memory changed during this completion; task operation discarded".into());
        }
        task_turns.task_call(generation, &tasks, args)
    }));
    let refresh_turns = turns.clone();
    let refresh_memory = memory.clone();
    view.with_writer(
        Arc::new(move |target, body| {
            if memory.epoch() != memory_epoch {
                return crate::WriteOutcome::Stale;
            }
            if body.chars().count() > crate::TEXT_CHAR_LIMIT {
                let current = turns
                    .staged_body(generation, target)
                    .unwrap_or_else(|| memory.contents(target));
                return crate::WriteOutcome::OverLimit { current };
            }
            turns.stage_text(generation, target, body.to_string());
            crate::WriteOutcome::Staged
        }),
        Arc::new(move |previous, current| {
            if refresh_memory.epoch() != memory_epoch {
                return Err("memory changed during context preparation".into());
            }
            refresh_turns.refresh_profile_origin(generation, previous, current)
        }),
    )
}

/// Letters, numbers, and spoken punctuation. Markdown marks and emoji are not read aloud.
fn spoken_chars(text: &str) -> String {
    text.chars()
        .filter(|ch| {
            ch.is_alphanumeric()
                || ch.is_whitespace()
                || matches!(
                    ch,
                    '，' | '。'
                        | '！'
                        | '？'
                        | '、'
                        | '；'
                        | '：'
                        | ','
                        | '.'
                        | '!'
                        | '?'
                        | '\''
                        | '"'
                        | '-'
                        | '—'
                        | '…'
                )
        })
        .collect()
}

fn spoken_reply(text: &str) -> String {
    spoken_chars(text)
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
}

#[cfg(test)]
mod tests {
    use super::spoken_reply;

    #[test]
    fn spoken_reply_drops_markdown_and_emoji() {
        assert_eq!(spoken_reply("哈喽！👋 你好呀。"), "哈喽！ 你好呀。");
        assert_eq!(spoken_reply("**Good morning.**"), "Good morning.");
        assert_eq!(spoken_reply("### 1."), "1.");
        assert_eq!(spoken_reply("😊"), "");
    }
}
