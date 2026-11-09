//! What each pipeline stage does with the frames it is given.
//!
//! Every case runs the real processor inside a `flowcat_core` pipeline and reads
//! what reached the far end: a 听写 provider double and a 合成 provider double
//! stand in for the cloud, and nothing here calls a private step directly. Frame
//! classes are what keep a case deterministic — `System` frames share one FIFO
//! channel, `Data`/`Control` frames share the other — so a barrier frame that the
//! stage forwards unchanged proves everything queued before it was handled.

use super::*;

use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use flowcat_core::pipeline::{Pipeline, PipelineTask, PipelineTaskParams};
use flowcat_core::processor::frame::AudioFrame;
use futures::StreamExt;
use tokio::sync::Notify;

use crate::{Complete, SynthesisStream};

/// The far end of a test pipeline: records every frame that arrives.
struct Tail {
    frames: mpsc::UnboundedSender<Frame>,
}

#[async_trait]
impl FrameProcessor for Tail {
    fn name(&self) -> &str {
        "tail"
    }

    async fn process_frame(&mut self, env: Envelope, link: &Link) -> Result<()> {
        let _ = self.frames.send(env.frame.clone());
        link.push(env.meta, env.frame, env.direction).await;
        Ok(())
    }
}

/// A running pipeline plus what came out of it.
struct Harness {
    queue: mpsc::UnboundedSender<Frame>,
    incoming: mpsc::UnboundedReceiver<Frame>,
    seen: Vec<Frame>,
    task: tokio::task::JoinHandle<()>,
}

impl Harness {
    fn start(mut stages: Vec<Box<dyn FrameProcessor>>) -> Self {
        let (frames, incoming) = mpsc::unbounded_channel();
        stages.push(Box::new(Tail { frames }));
        let params = PipelineTaskParams {
            idle_timeout: None,
            cancel_on_idle: false,
            ..PipelineTaskParams::default()
        };
        let task = PipelineTask::new(Pipeline::new(stages), params, Vec::new());
        let queue = task.queue_sender();
        let task = tokio::spawn(async move {
            task.run().await.expect("the test pipeline runs");
        });
        Self {
            queue,
            incoming,
            seen: Vec::new(),
            task,
        }
    }

    async fn push(&self, frame: Frame) {
        self.queue
            .send(frame)
            .expect("the test pipeline is still running");
    }

    async fn push_audio(&self, pcm: &[i16]) {
        let audio = AudioFrame::mono(pcm.to_vec(), protocol::SAMPLE_RATE_HZ);
        self.push(Frame::InputAudio(Arc::new(audio))).await;
    }

    /// The next frame to reach the tail; a case that hangs fails here.
    async fn next(&mut self) -> Frame {
        let frame = tokio::time::timeout(Duration::from_secs(5), self.incoming.recv())
            .await
            .expect("a downstream frame arrives")
            .expect("the test pipeline is still running");
        self.seen.push(frame.clone());
        frame
    }

    /// Receive until `done` holds, so every frame produced before it is in `seen`.
    async fn until(&mut self, mut done: impl FnMut(&Frame) -> bool) {
        while !done(&self.next().await) {}
    }

    fn take(&mut self) -> Vec<Frame> {
        std::mem::take(&mut self.seen)
    }

    /// `UserSpeaking` is a system-class frame the utterance gate forwards
    /// unchanged, so its arrival proves every earlier uplink frame was collected.
    async fn utterance_ack(&mut self) {
        self.push(Frame::UserSpeaking).await;
        self.until(|frame| matches!(frame, Frame::UserSpeaking))
            .await;
    }

    /// `Text` and `UtteranceWake` share the normal channel, so this arrival
    /// proves a wake queued before it was handled.
    async fn wake_ack(&mut self) {
        self.push(Frame::Text("ack".into())).await;
        self.until(|frame| matches!(frame, Frame::Text(_))).await;
    }

    async fn finish(self) {
        let _ = self.queue.send(Frame::End { reason: None });
        let _ = tokio::time::timeout(Duration::from_secs(5), self.task).await;
    }
}

fn frame_of<T: 'static>(frame: &Frame) -> Option<&T> {
    match frame {
        Frame::Custom(custom) => custom.as_any().downcast_ref::<T>(),
        _ => None,
    }
}

fn of<T: 'static>(frames: &[Frame]) -> Vec<&T> {
    frames.iter().filter_map(frame_of).collect()
}

fn custom(frame: impl CustomFrame) -> Frame {
    Frame::Custom(Arc::new(frame))
}

fn heard_frame(generation: u64, pcm: Vec<i16>) -> Frame {
    custom(Heard {
        generation,
        pcm: pcm.into(),
        mode: "realtime",
    })
}

fn heard_text_frame(generation: u64, text: &str) -> Frame {
    custom(HeardText {
        generation,
        text: text.to_string(),
        direct: None,
    })
}

fn answer_text_frame(generation: u64, text: &str) -> Frame {
    custom(AnswerText {
        generation,
        text: text.to_string(),
    })
}

fn playback_chunk_frame(generation: u64, pcm: Vec<i16>) -> Frame {
    custom(PlaybackChunk { generation, pcm })
}

fn playback_sentence_end_frame(generation: u64, text: &str) -> Frame {
    custom(PlaybackSentenceEnd {
        generation,
        text: text.to_string(),
    })
}

fn answer_end_frame(generation: u64, heard: &str) -> Frame {
    custom(AnswerEnd {
        generation,
        heard: heard.to_string(),
    })
}

/// A directory of this process's own, removed when the case ends.
struct TempDir(std::path::PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let dir = std::env::temp_dir().join(format!(
            "ursa-processors-{tag}-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("the case gets a directory");
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn clock() -> crate::tasks::Clock {
    Arc::new(|| 1_000_000)
}

fn memory_at(dir: &std::path::Path) -> Arc<MemoryStore> {
    Arc::new(
        MemoryStore::open(
            dir,
            crate::Summarize::unmeasured(Arc::new(|_, _, _, _| {
                Box::pin(async { Ok(String::new()) })
            })),
            clock(),
        )
        .expect("the memory store opens"),
    )
}

fn stores_at(dir: &std::path::Path) -> crate::Stores {
    let clock = clock();
    let slots = crate::execution::ExecutionSlots::new();
    let jobs = Arc::new(
        crate::jobs::JobStore::open(dir, Arc::clone(&clock), Arc::clone(&slots))
            .expect("the job store opens"),
    );
    let memory = memory_at(dir);
    memory.attach_jobs(Arc::clone(&jobs));
    crate::Stores {
        memory,
        tasks: Arc::new(
            crate::tasks::TaskStore::open(dir, clock, slots).expect("the task store opens"),
        ),
        jobs,
        connections: Arc::new(crate::Connections::new()),
    }
}

fn downlink_channel() -> (
    mpsc::UnboundedSender<DownlinkMessage>,
    mpsc::UnboundedReceiver<DownlinkMessage>,
) {
    mpsc::unbounded_channel()
}

async fn next_message(rx: &mut mpsc::UnboundedReceiver<DownlinkMessage>) -> DownlinkMessage {
    tokio::time::timeout(Duration::from_secs(5), rx.recv())
        .await
        .expect("a downlink message arrives")
        .expect("the downlink channel stays open")
}

fn message_name(message: &DownlinkMessage) -> &'static str {
    match message {
        DownlinkMessage::Pcm { .. } => "Pcm",
        DownlinkMessage::SegmentEnded { .. } => "SegmentEnded",
        DownlinkMessage::FailureNotice { .. } => "FailureNotice",
        DownlinkMessage::AudioEnded { .. } => "AudioEnded",
        DownlinkMessage::Aborted { .. } => "Aborted",
    }
}

fn transcribe_ok(text: &'static str, calls: Arc<AtomicUsize>) -> Transcribe {
    Arc::new(move |_pcm: Arc<[i16]>| {
        calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { Ok(text.to_string()) })
    })
}

fn transcribe_err(message: &'static str) -> Transcribe {
    Arc::new(move |_pcm: Arc<[i16]>| Box::pin(async move { Err(message.to_string()) }))
}

fn synthesize_pcm(pcm: Vec<i16>) -> Synthesize {
    Arc::new(move |_text: String, _heard: String, _generation: u64| {
        let pcm = pcm.clone();
        Box::pin(async move { Ok(pcm) })
    })
}

fn synthesize_err(message: &'static str) -> Synthesize {
    Arc::new(move |_text: String, _heard: String, _generation: u64| {
        Box::pin(async move { Err(message.to_string()) })
    })
}

/// 合成 that records what it was asked to say, in order.
fn synthesize_logged(log: Arc<std::sync::Mutex<Vec<(String, u64)>>>) -> Synthesize {
    Arc::new(move |text: String, _heard: String, generation: u64| {
        log.lock()
            .expect("the 合成 log")
            .push((text.clone(), generation));
        Box::pin(async move { Ok(vec![7i16; 8]) })
    })
}

/// Chunked 合成 that yields `chunks` in order and then ends normally.
fn synthesize_chunks(chunks: Vec<Vec<i16>>) -> StreamingSynthesize {
    Arc::new(move |_text: String, _heard: String, _generation: u64| {
        Box::pin(futures::stream::iter(chunks.clone().into_iter().map(Ok))) as SynthesisStream
    })
}

/// Chunked 合成 that yields `chunks` and then the cloud error, counting calls.
fn synthesize_chunks_then_err(
    chunks: Vec<Vec<i16>>,
    error: &'static str,
    calls: Arc<AtomicUsize>,
) -> StreamingSynthesize {
    Arc::new(move |_text: String, _heard: String, _generation: u64| {
        calls.fetch_add(1, Ordering::SeqCst);
        let items: Vec<std::result::Result<Vec<i16>, String>> = chunks
            .clone()
            .into_iter()
            .map(Ok)
            .chain(std::iter::once(Err(error.to_string())))
            .collect();
        Box::pin(futures::stream::iter(items)) as SynthesisStream
    })
}

/// Chunked 合成 that fails transiently first and succeeds on the retry.
fn synthesize_transient_once(calls: Arc<AtomicUsize>) -> StreamingSynthesize {
    Arc::new(move |_text: String, _heard: String, _generation: u64| {
        let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
        if first {
            Box::pin(futures::stream::iter(std::iter::once(Err(
                crate::retry::transient("tts busy"),
            )))) as SynthesisStream
        } else {
            Box::pin(futures::stream::iter(std::iter::once(Ok(vec![4i16; 8])))) as SynthesisStream
        }
    })
}

/// Chunked 合成 that yields `first`, waits for `release`, then yields `rest`.
fn synthesize_gated(first: Vec<i16>, rest: Vec<i16>, release: Arc<Notify>) -> StreamingSynthesize {
    Arc::new(move |_text: String, _heard: String, _generation: u64| {
        let release = Arc::clone(&release);
        let head = futures::stream::once({
            let first = first.clone();
            async move { Ok(first) }
        });
        let tail = futures::stream::once({
            let rest = rest.clone();
            async move {
                release.notified().await;
                Ok(rest)
            }
        });
        Box::pin(head.chain(tail)) as SynthesisStream
    })
}

fn completing(
    events: Vec<std::result::Result<crate::CompletionEvent, String>>,
    calls: Arc<AtomicUsize>,
) -> Complete {
    Arc::new(move |_heard: String, _view: PromptView| {
        calls.fetch_add(1, Ordering::SeqCst);
        Box::pin(futures::stream::iter(events.clone()))
    })
}

// ---------------------------------------------------------------------------
// UtteranceGate — "utterance"
// ---------------------------------------------------------------------------

/// A VAD start opens exactly one turn; 停说 hands the PCM on under that number.
#[tokio::test]
async fn a_vad_utterance_hands_off_its_pcm_under_the_turn_it_started() {
    let gate = Arc::new(TurnGate::new());
    let mut harness = Harness::start(vec![utterance_gate(Arc::clone(&gate))]);
    harness.push(Frame::UserStartedSpeaking).await;
    harness.push_audio(&[2000i16; 320]).await;
    harness.push_audio(&[2100i16; 320]).await;
    harness.push_audio(&[2200i16; 320]).await;
    harness.push(Frame::UserStoppedSpeaking).await;
    harness
        .until(|frame| frame_of::<Heard>(frame).is_some())
        .await;
    let seen = harness.take();
    let handed = of::<Heard>(&seen);
    assert_eq!(handed.len(), 1, "one utterance, one handoff");
    assert_eq!(
        handed[0].generation, 1,
        "the turn number taken at onset, not the one before it"
    );
    assert_eq!(handed[0].generation, gate.generation());
    assert_eq!(handed[0].mode, "realtime");
    assert_eq!(handed[0].pcm.len(), 3 * protocol::SAMPLES_PER_FRAME);
    assert_eq!(&handed[0].pcm[..320], [2000i16; 320]);
    assert_eq!(&handed[0].pcm[640..], [2200i16; 320]);
    assert!(
        !gate.is_idle(),
        "the turn stays open while 听写 and 应答 run"
    );
    harness.finish().await;
}

/// 采集 starts at onset: audio before it belongs to nothing.
#[tokio::test]
async fn input_audio_outside_capture_is_not_collected() {
    let gate = Arc::new(TurnGate::new());
    let mut harness = Harness::start(vec![utterance_gate(Arc::clone(&gate))]);
    harness.push_audio(&[2000i16; 320]).await;
    harness.push_audio(&[2000i16; 320]).await;
    harness.utterance_ack().await;
    harness.push(Frame::UserStartedSpeaking).await;
    harness.push_audio(&[2500i16; 320]).await;
    harness.push(Frame::UserStoppedSpeaking).await;
    harness
        .until(|frame| frame_of::<Heard>(frame).is_some())
        .await;
    let seen = harness.take();
    let handed = of::<Heard>(&seen);
    assert_eq!(handed.len(), 1);
    assert_eq!(
        handed[0].pcm.len(),
        protocol::SAMPLES_PER_FRAME,
        "only the frame spoken after onset counts"
    );
    assert_eq!(&handed[0].pcm[..], [2500i16; 320]);
    harness.finish().await;
}

/// A held button owns 采集: a VAD pause during the hold is not 停说.
#[tokio::test]
async fn a_held_button_ignores_a_vad_pause_and_finishes_on_the_wake() {
    let gate = Arc::new(TurnGate::new());
    let mut harness = Harness::start(vec![utterance_gate(Arc::clone(&gate))]);
    harness
        .push(utterance_press(UtteranceControl::Interrupt))
        .await;
    harness.push_audio(&[2000i16; 320]).await;
    harness.utterance_ack().await;
    harness.push(Frame::UserStartedSpeaking).await;
    harness.push(Frame::UserStoppedSpeaking).await;
    harness.utterance_ack().await;
    harness.push_audio(&[2600i16; 320]).await;
    harness.utterance_ack().await;
    harness.push(utterance_wake(UtteranceControl::Finish)).await;
    harness
        .until(|frame| frame_of::<Heard>(frame).is_some())
        .await;
    let seen = harness.take();
    let handed = of::<Heard>(&seen);
    assert_eq!(handed.len(), 1, "the VAD pause did not end the utterance");
    assert_eq!(handed[0].mode, "button");
    assert_eq!(
        handed[0].pcm.len(),
        2 * protocol::SAMPLES_PER_FRAME,
        "both halves of the hold were collected"
    );
    assert_eq!(handed[0].generation, gate.generation());
    harness.finish().await;
}

/// Tapped, not held: too short and too quiet to be an utterance.
#[tokio::test]
async fn a_button_tap_below_the_speech_level_ends_the_turn_without_handoff() {
    let gate = Arc::new(TurnGate::new());
    let mut harness = Harness::start(vec![utterance_gate(Arc::clone(&gate))]);
    harness
        .push(utterance_press(UtteranceControl::Interrupt))
        .await;
    harness.push_audio(&[120i16; 320]).await;
    harness.utterance_ack().await;
    harness.push(utterance_wake(UtteranceControl::Finish)).await;
    harness.wake_ack().await;
    let seen = harness.take();
    assert!(of::<Heard>(&seen).is_empty(), "a tap must not start 听写");
    assert!(gate.is_idle(), "the turn ended instead");
    harness.finish().await;
}

/// All-zero PCM is 静音, not speech, so 停说 ends the turn with nothing to hand on.
#[tokio::test]
async fn silent_pcm_ends_the_turn_without_handoff() {
    let gate = Arc::new(TurnGate::new());
    let mut harness = Harness::start(vec![utterance_gate(Arc::clone(&gate))]);
    harness.push(Frame::UserStartedSpeaking).await;
    harness.push_audio(&[0i16; 320]).await;
    harness.push(Frame::UserStoppedSpeaking).await;
    harness.utterance_ack().await;
    let seen = harness.take();
    assert!(of::<Heard>(&seen).is_empty(), "silence is not an utterance");
    assert!(gate.is_idle());
    harness.finish().await;
}

/// 打断 never discards audio of an utterance still being captured.
#[tokio::test]
async fn an_interruption_keeps_the_pcm_of_an_utterance_still_being_captured() {
    let gate = Arc::new(TurnGate::new());
    let mut harness = Harness::start(vec![utterance_gate(Arc::clone(&gate))]);
    harness.push(Frame::UserStartedSpeaking).await;
    harness.push_audio(&[2000i16; 320]).await;
    harness.utterance_ack().await;
    harness.push(Frame::Interruption).await;
    harness.utterance_ack().await;
    harness.push_audio(&[2700i16; 320]).await;
    harness.push(Frame::UserStoppedSpeaking).await;
    harness
        .until(|frame| frame_of::<Heard>(frame).is_some())
        .await;
    let seen = harness.take();
    let handed = of::<Heard>(&seen);
    assert_eq!(handed.len(), 1);
    assert_eq!(
        handed[0].pcm.len(),
        2 * protocol::SAMPLES_PER_FRAME,
        "the audio collected before the 打断 is still this utterance's"
    );
    harness.finish().await;
}

// ---------------------------------------------------------------------------
// Listen — "listen"
// ---------------------------------------------------------------------------

/// A `Heard` from a turn that is already gone is dropped before any provider call.
#[tokio::test]
async fn a_stale_heard_frame_is_dropped_without_transcribing() {
    let dir = TempDir::new("listen-stale");
    let gate = Arc::new(TurnGate::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut harness = Harness::start(vec![listen(
        transcribe_ok("你好。", Arc::clone(&calls)),
        Arc::clone(&gate),
        memory_at(dir.path()),
        Arc::new(TurnSlot::new()),
        synthesize_pcm(vec![1; 4]),
        downlink_channel().0,
        crate::SessionOptions::default(),
    )]);
    harness
        .push(heard_frame(gate.generation() + 7, vec![2000; 320]))
        .await;
    harness.push(delivery_end(gate.generation(), "标记")).await;
    harness
        .until(|frame| frame_of::<DeliveryEnd>(frame).is_some())
        .await;
    let seen = harness.take();
    assert_eq!(calls.load(Ordering::SeqCst), 0, "no 听写 was started");
    assert!(of::<HeardText>(&seen).is_empty());
    harness.finish().await;
}

/// The live turn's `Heard` becomes `HeardText` for the same number.
#[tokio::test]
async fn a_live_heard_frame_produces_heard_text() {
    let dir = TempDir::new("listen-live");
    let gate = Arc::new(TurnGate::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut harness = Harness::start(vec![listen(
        transcribe_ok("今天很好。", Arc::clone(&calls)),
        Arc::clone(&gate),
        memory_at(dir.path()),
        Arc::new(TurnSlot::new()),
        synthesize_pcm(vec![1; 4]),
        downlink_channel().0,
        crate::SessionOptions::default(),
    )]);
    let generation = gate.generation();
    harness.push(heard_frame(generation, vec![2000; 320])).await;
    harness.push(delivery_end(generation, "标记")).await;
    harness
        .until(|frame| frame_of::<DeliveryEnd>(frame).is_some())
        .await;
    let seen = harness.take();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let produced = of::<HeardText>(&seen);
    assert_eq!(produced.len(), 1);
    assert_eq!(produced[0].generation, generation);
    assert_eq!(produced[0].text, "今天很好。");
    assert!(produced[0].direct.is_none());
    harness.finish().await;
}

/// A refused 听写 abandons the turn and asks the user to say it again.
#[tokio::test]
async fn a_transcription_failure_abandons_the_turn_and_asks_again() {
    let dir = TempDir::new("listen-failure");
    let gate = Arc::new(TurnGate::new());
    let (tx, mut messages) = downlink_channel();
    let mut harness = Harness::start(vec![listen(
        transcribe_err("stt: rejected"),
        Arc::clone(&gate),
        memory_at(dir.path()),
        Arc::new(TurnSlot::new()),
        synthesize_pcm(vec![3; 6]),
        tx,
        crate::SessionOptions::default(),
    )]);
    harness
        .push(heard_frame(gate.generation(), vec![2000; 320]))
        .await;
    match next_message(&mut messages).await {
        DownlinkMessage::FailureNotice {
            generation,
            pcm,
            text,
            source_id,
            ..
        } => {
            assert_eq!(generation, 1, "the notice belongs to the turn after it");
            assert_eq!(pcm, vec![3; 6]);
            assert_eq!(text, "刚才没能听清，请再说一次。");
            assert_eq!(source_id, None);
        }
        other => panic!("expected a failure notice, got {}", message_name(&other)),
    }
    assert_eq!(gate.generation(), 1, "the failed turn is no longer live");
    assert!(
        !gate.is_idle(),
        "the failure notice owns the floor while it is spoken"
    );
    assert!(harness.take().is_empty(), "no 听写 result goes on");
    harness.finish().await;
}

/// Nothing worth 听写: "   " ends the turn instead of answering it.
#[tokio::test]
async fn an_empty_transcription_ends_the_turn_without_heard_text() {
    let dir = TempDir::new("listen-empty");
    let gate = Arc::new(TurnGate::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut harness = Harness::start(vec![listen(
        transcribe_ok("   ", Arc::clone(&calls)),
        Arc::clone(&gate),
        memory_at(dir.path()),
        Arc::new(TurnSlot::new()),
        synthesize_pcm(vec![1; 4]),
        downlink_channel().0,
        crate::SessionOptions::default(),
    )]);
    let generation = gate.generation();
    harness.push(heard_frame(generation, vec![2000; 320])).await;
    harness.push(delivery_end(generation, "标记")).await;
    harness
        .until(|frame| frame_of::<DeliveryEnd>(frame).is_some())
        .await;
    let seen = harness.take();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(of::<HeardText>(&seen).is_empty());
    harness.finish().await;
}

/// An admitted no-input 应答 has no 听写 to take, so it goes straight on.
#[tokio::test]
async fn admitted_answer_frames_pass_through_listen_untouched() {
    let dir = TempDir::new("listen-pass-through");
    let gate = Arc::new(TurnGate::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut harness = Harness::start(vec![listen(
        transcribe_ok("不该被调用", Arc::clone(&calls)),
        Arc::clone(&gate),
        memory_at(dir.path()),
        Arc::new(TurnSlot::new()),
        synthesize_pcm(vec![1; 4]),
        downlink_channel().0,
        crate::SessionOptions::default(),
    )]);
    let generation = gate.generation();
    harness.push(heard_text_frame(generation, "直接问")).await;
    harness.push(delivery_end(generation, "标记")).await;
    harness
        .until(|frame| frame_of::<DeliveryEnd>(frame).is_some())
        .await;
    let seen = harness.take();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(seen.len(), 2, "both frames went on unchanged");
    assert_eq!(of::<HeardText>(&seen)[0].text, "直接问");
    assert_eq!(of::<DeliveryEnd>(&seen)[0].reply, "标记");
    harness.finish().await;
}

// ---------------------------------------------------------------------------
// Answer — "answer"
// ---------------------------------------------------------------------------

/// A live `HeardText` streams the model's text and then the end of the 应答.
#[tokio::test]
async fn a_live_heard_text_streams_answer_text_and_the_end_of_the_turn() {
    let dir = TempDir::new("answer-live");
    let gate = Arc::new(TurnGate::new());
    let turns = Arc::new(TurnSlot::new());
    let stores = stores_at(dir.path());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut harness = Harness::start(vec![answer(
        completing(
            vec![Ok(crate::CompletionEvent::Text("你好。".into()))],
            Arc::clone(&calls),
        ),
        &stores,
        Arc::clone(&turns),
        Arc::clone(&gate),
    )]);
    let generation = gate.generation();
    harness.push(heard_text_frame(generation, "在吗")).await;
    harness
        .until(|frame| frame_of::<AnswerEnd>(frame).is_some())
        .await;
    let seen = harness.take();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        of::<HeardText>(&seen).len(),
        1,
        "the input frame travels with the 应答"
    );
    let texts = of::<AnswerText>(&seen);
    assert_eq!(texts.len(), 1);
    assert_eq!(texts[0].generation, generation);
    assert_eq!(texts[0].text, "你好。");
    let ends = of::<AnswerEnd>(&seen);
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].generation, generation);
    assert_eq!(ends[0].heard, "在吗");
    let staged = turns.take(generation).expect("the 应答 is staged");
    assert_eq!(
        staged.turn,
        Some(FinishedTurn {
            heard: "在吗".into(),
            reply: "你好。".into(),
        })
    );
    harness.finish().await;
}

/// Text for a turn that is already gone never reaches the model.
#[tokio::test]
async fn a_stale_heard_text_is_dropped_without_running_the_model() {
    let dir = TempDir::new("answer-stale");
    let gate = Arc::new(TurnGate::new());
    let turns = Arc::new(TurnSlot::new());
    let stores = stores_at(dir.path());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut harness = Harness::start(vec![answer(
        completing(
            vec![Ok(crate::CompletionEvent::Text("不该出现".into()))],
            Arc::clone(&calls),
        ),
        &stores,
        turns,
        Arc::clone(&gate),
    )]);
    let generation = gate.generation();
    harness
        .push(heard_text_frame(generation + 5, "旧问题"))
        .await;
    // A delivery sentence of the live turn is this stage's own barrier: seeing
    // its text and boundary proves the stale frame produced nothing before them.
    harness.push(delivery_text(generation, "标记？")).await;
    harness
        .until(|frame| frame_of::<AnswerBoundary>(frame).is_some())
        .await;
    let seen = harness.take();
    assert_eq!(calls.load(Ordering::SeqCst), 0, "no 应答 was started");
    let texts = of::<AnswerText>(&seen);
    assert_eq!(texts.len(), 1);
    assert_eq!(texts[0].text, "标记？");
    assert!(of::<AnswerEnd>(&seen).is_empty());
    harness.finish().await;
}

/// A provider failure ends the 应答 as failed instead of announcing its end.
#[tokio::test]
async fn a_model_failure_reports_the_response_failed() {
    let dir = TempDir::new("answer-failure");
    let gate = Arc::new(TurnGate::new());
    let stores = stores_at(dir.path());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut harness = Harness::start(vec![answer(
        completing(vec![Err("llm: rejected".into())], Arc::clone(&calls)),
        &stores,
        Arc::new(TurnSlot::new()),
        Arc::clone(&gate),
    )]);
    harness
        .push(heard_text_frame(gate.generation(), "在吗"))
        .await;
    harness
        .until(|frame| frame_of::<ResponseFailed>(frame).is_some())
        .await;
    let seen = harness.take();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let failed = of::<ResponseFailed>(&seen);
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].generation, gate.generation());
    assert!(failed[0].announce);
    assert!(of::<AnswerEnd>(&seen).is_empty());
    assert!(of::<AnswerText>(&seen).is_empty());
    harness.finish().await;
}

// ---------------------------------------------------------------------------
// SpeakSentences — "speak-sentences"
// ---------------------------------------------------------------------------

/// Completed sentences are 合成 one at a time, in the order they arrived.
#[tokio::test]
async fn completed_sentences_are_synthesized_in_order() {
    let gate = Arc::new(TurnGate::new());
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut harness = Harness::start(vec![speak_sentences(
        buffered_as_stream(synthesize_logged(Arc::clone(&log))),
        Arc::clone(&gate),
        2,
    )]);
    let generation = gate.generation();
    harness
        .push(answer_text_frame(generation, "第一句。接"))
        .await;
    harness
        .push(answer_text_frame(generation, "第二句。"))
        .await;
    harness.push(answer_end_frame(generation, "在吗")).await;
    harness
        .until(|frame| frame_of::<AnswerEnd>(frame).is_some())
        .await;
    let seen = harness.take();
    assert_eq!(
        *log.lock().expect("the 合成 log"),
        vec![
            ("第一句。".to_string(), generation),
            ("接第二句。".to_string(), generation),
        ],
        "the tail of the last sentence is spoken at the end of the 应答"
    );
    let chunks = of::<PlaybackChunk>(&seen);
    assert_eq!(chunks.len(), 2);
    assert_eq!(chunks[0].generation, generation);
    assert_eq!(
        chunks[0].pcm,
        vec![7i16; 8],
        "the 合成 audio goes on as it is"
    );
    let ends = of::<PlaybackSentenceEnd>(&seen);
    assert_eq!(ends.len(), 2);
    assert_eq!(ends[0].text, "第一句。");
    assert_eq!(ends[1].text, "接第二句。");
    assert!(ends.iter().all(|end| end.generation == generation));
    assert_eq!(of::<AnswerEnd>(&seen).len(), 1, "the end still goes on");
    harness.finish().await;
}

/// A boundary ends the 应答片段, so the half sentence is spoken now.
#[tokio::test]
async fn a_boundary_flushes_the_pending_sentence() {
    let gate = Arc::new(TurnGate::new());
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut harness = Harness::start(vec![speak_sentences(
        buffered_as_stream(synthesize_logged(Arc::clone(&log))),
        Arc::clone(&gate),
        2,
    )]);
    let generation = gate.generation();
    harness.push(answer_text_frame(generation, "半句话")).await;
    harness.push(custom(AnswerBoundary { generation })).await;
    harness.push(answer_end_frame(generation, "在吗")).await;
    harness
        .until(|frame| frame_of::<AnswerEnd>(frame).is_some())
        .await;
    let seen = harness.take();
    assert_eq!(
        *log.lock().expect("the 合成 log"),
        vec![("半句话".to_string(), generation)],
        "spoken once at the boundary, not again at the end"
    );
    let audio = of::<PlaybackSentenceEnd>(&seen);
    assert_eq!(audio.len(), 1);
    assert_eq!(audio[0].text, "半句话");
    harness.finish().await;
}

/// 打断 leaves no half sentence behind: text of a cancelled 应答 is never spoken.
#[tokio::test]
async fn text_from_a_cancelled_answer_is_not_spoken() {
    let gate = Arc::new(TurnGate::new());
    let log = Arc::new(std::sync::Mutex::new(Vec::new()));
    let mut harness = Harness::start(vec![speak_sentences(
        buffered_as_stream(synthesize_logged(Arc::clone(&log))),
        Arc::clone(&gate),
        2,
    )]);
    let generation = gate.generation();
    harness
        .push(answer_text_frame(generation + 3, "旧句。再"))
        .await;
    harness.push(answer_end_frame(generation, "在吗")).await;
    harness
        .until(|frame| frame_of::<AnswerEnd>(frame).is_some())
        .await;
    let seen = harness.take();
    assert!(
        log.lock().expect("the 合成 log").is_empty(),
        "nothing of the cancelled 应答 was synthesized"
    );
    assert!(of::<PlaybackChunk>(&seen).is_empty());
    assert!(of::<PlaybackSentenceEnd>(&seen).is_empty());
    harness.finish().await;
}

/// A sentence that cannot be spoken leaves the 应答 without its audio.
#[tokio::test]
async fn a_synthesis_failure_marks_the_answer_failed() {
    let gate = Arc::new(TurnGate::new());
    let mut harness = Harness::start(vec![speak_sentences(
        buffered_as_stream(synthesize_err("tts: rejected")),
        Arc::clone(&gate),
        2,
    )]);
    let generation = gate.generation();
    harness
        .push(answer_text_frame(generation, "一句。再"))
        .await;
    harness
        .until(|frame| frame_of::<ResponseFailed>(frame).is_some())
        .await;
    let seen = harness.take();
    let failed = of::<ResponseFailed>(&seen);
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].generation, generation);
    assert!(!failed[0].announce, "the failure notice is the caller's");
    assert!(of::<PlaybackChunk>(&seen).is_empty());
    assert!(of::<PlaybackSentenceEnd>(&seen).is_empty());
    harness.finish().await;
}

/// The first chunk reaches the far end while the provider still holds the
/// rest; the sentence is not marked complete until the stream ends.
#[tokio::test]
async fn streamed_chunks_are_forwarded_before_the_sentence_ends() {
    let gate = Arc::new(TurnGate::new());
    let release = Arc::new(Notify::new());
    let mut harness = Harness::start(vec![speak_sentences(
        synthesize_gated(vec![1i16; 8], vec![2i16; 8], Arc::clone(&release)),
        Arc::clone(&gate),
        2,
    )]);
    let generation = gate.generation();
    harness
        .push(answer_text_frame(generation, "一句。再"))
        .await;

    harness
        .until(|frame| frame_of::<PlaybackChunk>(frame).is_some())
        .await;
    let before = harness.take();
    assert_eq!(of::<PlaybackChunk>(&before).len(), 1);
    assert!(
        of::<PlaybackSentenceEnd>(&before).is_empty(),
        "the sentence is not complete while its audio is still arriving"
    );

    release.notify_one();
    harness
        .until(|frame| frame_of::<PlaybackSentenceEnd>(frame).is_some())
        .await;
    let after = harness.take();
    let chunks = of::<PlaybackChunk>(&after);
    assert_eq!(chunks.len(), 1);
    assert_eq!(chunks[0].pcm, vec![2i16; 8]);
    let ends = of::<PlaybackSentenceEnd>(&after);
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].text, "一句。");
    harness.finish().await;
}

/// Once any audio went out, even a transient failure is final: replaying the
/// sentence would make the client hear it twice.
#[tokio::test]
async fn a_mid_stream_error_does_not_replay_what_already_played() {
    let gate = Arc::new(TurnGate::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut harness = Harness::start(vec![speak_sentences(
        synthesize_chunks_then_err(
            vec![vec![1i16; 8]],
            "transient: tts busy",
            Arc::clone(&calls),
        ),
        Arc::clone(&gate),
        2,
    )]);
    let generation = gate.generation();
    harness
        .push(answer_text_frame(generation, "一句。再"))
        .await;
    harness
        .until(|frame| frame_of::<ResponseFailed>(frame).is_some())
        .await;
    let seen = harness.take();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "a retry after audio was forwarded would replay it"
    );
    assert_eq!(of::<PlaybackChunk>(&seen).len(), 1);
    assert!(of::<PlaybackSentenceEnd>(&seen).is_empty());
    let failed = of::<ResponseFailed>(&seen);
    assert_eq!(failed.len(), 1);
    assert!(!failed[0].announce, "the failure notice is the caller's");
    harness.finish().await;
}

/// A transient failure before any audio is retried; the retry completes the
/// sentence normally.
#[tokio::test]
async fn a_transient_failure_before_audio_is_retried() {
    let gate = Arc::new(TurnGate::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let mut harness = Harness::start(vec![speak_sentences(
        synthesize_transient_once(Arc::clone(&calls)),
        Arc::clone(&gate),
        2,
    )]);
    let generation = gate.generation();
    harness.push(answer_text_frame(generation, "一句。")).await;
    harness.push(answer_end_frame(generation, "在吗")).await;
    harness
        .until(|frame| frame_of::<AnswerEnd>(frame).is_some())
        .await;
    let seen = harness.take();
    assert_eq!(calls.load(Ordering::SeqCst), 2, "the first failure retried");
    assert_eq!(of::<PlaybackChunk>(&seen).len(), 1);
    let ends = of::<PlaybackSentenceEnd>(&seen);
    assert_eq!(ends.len(), 1);
    assert_eq!(ends[0].text, "一句。");
    harness.finish().await;
}

/// A stream with no audio at all is the same failure as an empty result: the
/// 应答 cannot be stored as if it played.
#[tokio::test]
async fn an_empty_stream_fails_like_an_empty_result() {
    let gate = Arc::new(TurnGate::new());
    let mut harness = Harness::start(vec![speak_sentences(
        synthesize_chunks(Vec::new()),
        Arc::clone(&gate),
        2,
    )]);
    let generation = gate.generation();
    harness
        .push(answer_text_frame(generation, "一句。再"))
        .await;
    harness
        .until(|frame| frame_of::<ResponseFailed>(frame).is_some())
        .await;
    let seen = harness.take();
    assert!(of::<PlaybackChunk>(&seen).is_empty());
    assert!(of::<PlaybackSentenceEnd>(&seen).is_empty());
    assert_eq!(of::<ResponseFailed>(&seen).len(), 1);
    harness.finish().await;
}

// ---------------------------------------------------------------------------
// Downlink — "downlink"
// ---------------------------------------------------------------------------

/// A sentence's audio becomes whole 20 ms frames; the last one is zero-padded
/// when its sentence end arrives.
#[tokio::test]
async fn playback_audio_is_framed_in_20ms_chunks_with_a_zero_padded_tail() {
    let dir = TempDir::new("downlink-frames");
    let gate = Arc::new(TurnGate::new());
    let (tx, mut messages) = downlink_channel();
    let harness = Harness::start(vec![downlink(
        tx,
        Arc::clone(&gate),
        Arc::new(TurnSlot::new()),
        memory_at(dir.path()),
        synthesize_pcm(vec![0]),
    )]);
    let generation = gate.generation();
    let mut pcm = vec![9i16; protocol::SAMPLES_PER_FRAME];
    pcm.extend_from_slice(&[4i16; protocol::SAMPLES_PER_FRAME / 2]);
    let mut padded = vec![4i16; protocol::SAMPLES_PER_FRAME / 2];
    padded.resize(protocol::SAMPLES_PER_FRAME, 0);
    harness.push(playback_chunk_frame(generation, pcm)).await;
    harness
        .push(playback_sentence_end_frame(generation, "一句。"))
        .await;
    match next_message(&mut messages).await {
        DownlinkMessage::Pcm {
            generation: at,
            bytes,
        } => {
            assert_eq!(at, generation);
            assert_eq!(bytes, protocol_frame(&[9i16; 320]));
        }
        other => panic!("expected the first frame, got {}", message_name(&other)),
    }
    match next_message(&mut messages).await {
        DownlinkMessage::Pcm {
            generation: at,
            bytes,
        } => {
            assert_eq!(at, generation);
            assert_eq!(
                bytes,
                protocol_frame(&padded),
                "the short tail is padded to a whole frame"
            );
        }
        other => panic!("expected the padded frame, got {}", message_name(&other)),
    }
    match next_message(&mut messages).await {
        DownlinkMessage::SegmentEnded {
            generation: at,
            text,
        } => {
            assert_eq!(at, generation);
            assert_eq!(text, "一句。");
        }
        other => panic!("expected the segment end, got {}", message_name(&other)),
    }
    harness.finish().await;
}

/// Arbitrary chunk lengths are joined as they are: no zeros between chunks, and
/// only the sentence tail is padded to a whole frame.
#[tokio::test]
async fn chunks_are_joined_without_padding_until_the_sentence_ends() {
    let dir = TempDir::new("downlink-join");
    let gate = Arc::new(TurnGate::new());
    let (tx, mut messages) = downlink_channel();
    let harness = Harness::start(vec![downlink(
        tx,
        Arc::clone(&gate),
        Arc::new(TurnSlot::new()),
        memory_at(dir.path()),
        synthesize_pcm(vec![0]),
    )]);
    let generation = gate.generation();
    harness
        .push(playback_chunk_frame(generation, vec![1i16; 100]))
        .await;
    harness
        .push(playback_chunk_frame(generation, vec![2i16; 220]))
        .await;
    let mut joined = vec![1i16; 100];
    joined.extend_from_slice(&[2i16; 220]);
    match next_message(&mut messages).await {
        DownlinkMessage::Pcm { bytes, .. } => assert_eq!(
            bytes,
            protocol_frame(&joined),
            "chunks are joined without inserted zeros"
        ),
        other => panic!("expected one joined frame, got {}", message_name(&other)),
    }

    harness
        .push(playback_chunk_frame(generation, vec![3i16; 100]))
        .await;
    harness
        .push(playback_sentence_end_frame(generation, "一句。"))
        .await;
    let mut padded = vec![3i16; 100];
    padded.resize(320, 0);
    match next_message(&mut messages).await {
        DownlinkMessage::Pcm { bytes, .. } => assert_eq!(
            bytes,
            protocol_frame(&padded),
            "only the sentence tail is padded"
        ),
        other => panic!("expected the padded tail, got {}", message_name(&other)),
    }
    match next_message(&mut messages).await {
        DownlinkMessage::SegmentEnded { text, .. } => assert_eq!(text, "一句。"),
        other => panic!("expected the segment end, got {}", message_name(&other)),
    }
    harness.finish().await;
}

/// Audio of a cancelled 应答 is dropped; the live turn's bytes are untouched.
#[tokio::test]
async fn audio_from_a_cancelled_answer_is_dropped() {
    let dir = TempDir::new("downlink-stale");
    let gate = Arc::new(TurnGate::new());
    let (tx, mut messages) = downlink_channel();
    let harness = Harness::start(vec![downlink(
        tx,
        Arc::clone(&gate),
        Arc::new(TurnSlot::new()),
        memory_at(dir.path()),
        synthesize_pcm(vec![0]),
    )]);
    let generation = gate.generation();
    harness
        .push(playback_chunk_frame(generation + 2, vec![9; 480]))
        .await;
    harness
        .push(playback_sentence_end_frame(generation + 2, "旧句。"))
        .await;
    // An end with nothing staged is the barrier: it still reports Aborted, so
    // seeing it first proves the cancelled audio emitted no frame at all.
    harness.push(answer_end_frame(generation, "")).await;
    match next_message(&mut messages).await {
        DownlinkMessage::Aborted { generation: at } => assert_eq!(at, generation),
        other => panic!("expected Aborted first, got {}", message_name(&other)),
    }
    harness.finish().await;
}

/// The end of the 应答 hands the staged turn to the socket for its `audio_end`.
#[tokio::test]
async fn answer_end_emits_audio_ended_with_the_staged_turn() {
    let dir = TempDir::new("downlink-end");
    let gate = Arc::new(TurnGate::new());
    let turns = Arc::new(TurnSlot::new());
    let (tx, mut messages) = downlink_channel();
    let harness = Harness::start(vec![downlink(
        tx,
        Arc::clone(&gate),
        Arc::clone(&turns),
        memory_at(dir.path()),
        synthesize_pcm(vec![0]),
    )]);
    let generation = gate.generation();
    turns.begin_delivery(generation, 0);
    turns.stage(
        generation,
        FinishedTurn {
            heard: "在吗".into(),
            reply: "你好。".into(),
        },
    );
    harness
        .push(playback_chunk_frame(generation, vec![9i16; 320]))
        .await;
    harness
        .push(playback_sentence_end_frame(generation, "你好。"))
        .await;
    harness.push(answer_end_frame(generation, "在吗")).await;
    match next_message(&mut messages).await {
        DownlinkMessage::Pcm { bytes, .. } => {
            assert_eq!(bytes, protocol_frame(&[9i16; 320]));
        }
        other => panic!("expected audio first, got {}", message_name(&other)),
    }
    match next_message(&mut messages).await {
        DownlinkMessage::SegmentEnded { text, .. } => assert_eq!(text, "你好。"),
        other => panic!("expected the segment end, got {}", message_name(&other)),
    }
    match next_message(&mut messages).await {
        DownlinkMessage::AudioEnded {
            generation: at,
            pending,
        } => {
            assert_eq!(at, generation);
            assert_eq!(
                pending.turn,
                Some(FinishedTurn {
                    heard: "在吗".into(),
                    reply: "你好。".into(),
                })
            );
        }
        other => panic!("expected audio_end, got {}", message_name(&other)),
    }
    harness.finish().await;
}

/// No staged 应答, no `audio_end`: the turn is abandoned instead.
#[tokio::test]
async fn an_answer_end_with_nothing_staged_reports_aborted() {
    let dir = TempDir::new("downlink-nothing");
    let gate = Arc::new(TurnGate::new());
    let (tx, mut messages) = downlink_channel();
    let harness = Harness::start(vec![downlink(
        tx,
        Arc::clone(&gate),
        Arc::new(TurnSlot::new()),
        memory_at(dir.path()),
        synthesize_pcm(vec![0]),
    )]);
    let generation = gate.generation();
    harness.push(answer_end_frame(generation, "在吗")).await;
    match next_message(&mut messages).await {
        DownlinkMessage::Aborted { generation: at } => assert_eq!(at, generation),
        other => panic!("expected Aborted, got {}", message_name(&other)),
    }
    harness.finish().await;
}
