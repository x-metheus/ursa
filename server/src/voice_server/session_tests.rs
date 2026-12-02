use std::{
    fs,
    future::{pending, ready},
    path::Path,
    sync::{Arc, mpsc as blocking_mpsc},
    time::Duration,
};

use futures::{SinkExt, StreamExt, stream};
use protocol::voice::{DeviceEvent, DownlinkAudio, VoiceEvent};
use rig::{
    AgentBuilder,
    completion::Message as RigMessage,
    conversation::{Conversation, EntryRef},
    http_client::{
        self, Bytes, HttpClientExt, LazyBody, MultipartForm, Request, Response, StreamingResponse,
    },
    providers::openai::wire::OpenAIConfig,
};
use rig_memory::{DirStore, Files, Store};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{Notify, mpsc},
    task::spawn_blocking,
    time,
};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

use super::{
    OpenSynthesis, SpeechError, SpeechErrorKind, SynthesisInput, SynthesisSession, Transcribe,
    memory_transport::{MemoryDevice, pair},
    serve, session,
    transport::{DownlinkFrame, UplinkFrame},
};
use crate::agent::{
    Agent, CandidateLatch, ConnectionId, ConversationId, Preheat, Reply, SourceRef,
};

const PREHEAT_TIMEOUT: Duration = Duration::from_secs(10);

#[tokio::test]
async fn pressing_the_button_preheats_without_writing_and_an_empty_recording_discards_it() {
    let directory = tempfile::tempdir().unwrap();
    let data = directory.path();
    write_profile(data);
    let (model, mut requests) = mpsc::unbounded_channel();
    let agent = test_agent(data, model);
    let transcribe: Transcribe = Arc::new(|mut audio| {
        Box::pin(async move {
            assert!(audio.recv().await.is_none());
            Ok("Unexpected transcript from an empty recording.".to_owned())
        })
    });
    let (transport, mut device) = pair(2, 1);
    let conversation = ConversationId::default();
    let synthesis = no_synthesis();
    let mut next_segment = 1;
    let run = session(
        transport,
        &agent,
        &conversation,
        &transcribe,
        &synthesis,
        &mut next_segment,
    );
    tokio::pin!(run);

    control(&device, DeviceEvent::ButtonDown).await;
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(
        device.try_recv(),
        Ok(DownlinkFrame::Control(VoiceEvent::Recording))
    );
    wait_for_prewarm(&agent, 1).await;
    assert_eq!(requests.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    let root = data.join("voice-sessions");
    assert!(!root.join("logs/conversation-default.jsonl").exists());
    assert!(!root.join("files/observations/default.json").exists());
    assert!(!root.join("turn-locks/default.lock").exists());

    control(&device, DeviceEvent::ButtonUp).await;
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    assert_eq!(agent.turn_cache_stats().preheat_reuses, 0);
    assert_eq!(requests.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    drop(device);
    run.await.unwrap();
}

#[tokio::test]
async fn a_submitted_recording_reuses_the_prewarm_instead_of_reading_storage_again() {
    let directory = tempfile::tempdir().unwrap();
    write_profile(directory.path());
    let (model, mut requests) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), model);
    let transcribe: Transcribe = Arc::new(|mut audio| {
        Box::pin(async move {
            assert_eq!(audio.recv().await, Some(vec![1, 0]));
            assert!(audio.recv().await.is_none());
            Ok("What is two plus two?".to_owned())
        })
    });
    let (transport, mut device) = pair(2, 1);
    let conversation = ConversationId::default();
    let synthesis = no_synthesis();
    let mut next_segment = 1;
    let run = session(
        transport,
        &agent,
        &conversation,
        &transcribe,
        &synthesis,
        &mut next_segment,
    );
    tokio::pin!(run);

    control(&device, DeviceEvent::ButtonDown).await;
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(
        device.try_recv(),
        Ok(DownlinkFrame::Control(VoiceEvent::Recording))
    );
    wait_for_prewarm(&agent, 1).await;
    let recorded = agent.turn_cache_stats();
    assert_eq!(requests.try_recv(), Err(mpsc::error::TryRecvError::Empty));

    device.send(UplinkFrame::Audio(vec![1, 0])).await;
    control(&device, DeviceEvent::ButtonUp).await;
    let request = time::timeout(Duration::from_secs(10), async {
        // Stop driving the session as soon as the model receives the request.
        tokio::select! {
            biased;
            request = requests.recv() => request.unwrap(),
            result = &mut run => panic!("session ended before model input: {result:?}"),
        }
    })
    .await
    .unwrap();
    assert!(
        request["messages"]
            .to_string()
            .contains("What is two plus two?")
    );
    let submitted = agent.turn_cache_stats();
    assert_eq!(submitted.preheat_candidates, 1);
    assert_eq!(submitted.preheat_reuses, 1);
    assert_eq!(submitted.history_reads, recorded.history_reads);
    // The first append gives the cold conversation a persisted lineage, so its
    // observations must be reloaded even though the history and profile were reused.
    assert_eq!(submitted.observation_reads, recorded.observation_reads + 1);
    assert_eq!(
        submitted.working_memory_reads,
        recorded.working_memory_reads
    );
    drop(device);
    run.await.unwrap();
}

#[tokio::test]
async fn a_prewarm_on_a_warm_conversation_reads_no_storage() {
    let directory = tempfile::tempdir().unwrap();
    let data = directory.path();
    let id = ConversationId::default();
    let (store, history) = seed_prewarm_history(
        data,
        &id,
        [
            RigMessage::user("The harbor map is by the entrance."),
            RigMessage::assistant("I made a note of the location."),
        ],
    );
    let source = history.entries().next().unwrap();
    let observation = stored_observation(&id, source, "The map is by the entrance.");
    store
        .write_file(
            &format!("observations/{id}.json"),
            &serde_json::to_vec(&[observation]).unwrap(),
        )
        .unwrap();
    write_profile(data);
    let (model, mut requests) = mpsc::unbounded_channel();
    let agent = test_agent(data, model);

    let replies = submit_prewarmed(&agent, &id, agent.preheat(id.clone())).await;
    complete_turn(&mut requests, replies).await;
    time::timeout(PREHEAT_TIMEOUT, agent.wait_for_profile_updates())
        .await
        .unwrap()
        .unwrap();
    let before = agent.turn_cache_stats();
    assert!(before.observation_hashes > 0);

    let preheat = agent.preheat(id);
    wait_for_prewarm(&agent, before.preheat_candidates + 1).await;
    let after = agent.turn_cache_stats();
    assert_eq!(after.history_reads, before.history_reads);
    assert_eq!(after.observation_reads, before.observation_reads);
    assert_eq!(after.observation_hashes, before.observation_hashes);
    assert_eq!(after.working_memory_reads, before.working_memory_reads);
    assert_eq!(after.misses, before.misses);
    assert_eq!(after.evictions, before.evictions);
    assert_eq!(after.hits, before.hits + 3);

    drop(preheat);
    assert_eq!(requests.try_recv(), Err(mpsc::error::TryRecvError::Empty));
}

#[tokio::test]
async fn a_prewarm_released_after_a_concurrent_deletion_never_reaches_the_model() {
    const TARGET: &str = "The violet ledger is under the dock.";
    const TARGET_NOTE: &str = "Remember the ledger under the dock.";
    const SURVIVOR_NOTE: &str = "The harbor map is by the entrance.";

    let directory = tempfile::tempdir().unwrap();
    let data = directory.path();
    let id = ConversationId::default();
    let (store, history) = seed_prewarm_history(
        data,
        &id,
        [
            RigMessage::user(TARGET),
            RigMessage::assistant("I have the first location."),
            RigMessage::user("I left a map by the entrance."),
            RigMessage::assistant("I have the second location."),
        ],
    );
    let target = history.entries().next().unwrap();
    let survivor = history.entries().nth(2).unwrap();
    let observations = format!("observations/{id}.json");
    store
        .write_file(
            &observations,
            &serde_json::to_vec(&[
                stored_observation(&id, target, TARGET_NOTE),
                stored_observation(&id, survivor, SURVIVOR_NOTE),
            ])
            .unwrap(),
        )
        .unwrap();
    write_profile(data);
    let (model, mut requests) = mpsc::unbounded_channel();
    let agent_a = test_agent(data, model.clone());
    let agent_b = test_agent(data, model);

    let (latch, reached, release) = CandidateLatch::pair("capture");
    agent_a.latch_preheats(latch);
    let preheat = agent_a.preheat(id.clone());
    let reached = wait_for_candidate_latch(reached).await;
    assert_eq!(agent_a.turn_cache_stats().preheat_candidates, 0);
    let target = SourceRef {
        conversation: id.clone(),
        message_id: target.id,
    };
    assert!(
        time::timeout(PREHEAT_TIMEOUT, agent_b.delete_message(&target))
            .await
            .unwrap()
            .unwrap()
    );
    release.send(()).unwrap();
    wait_for_capture_completion(reached).await;
    assert_eq!(agent_a.turn_cache_stats().preheat_candidates, 1);
    assert_eq!(requests.try_recv(), Err(mpsc::error::TryRecvError::Empty));

    let replies = submit_prewarmed(&agent_a, &id, preheat).await;
    let request = complete_turn(&mut requests, replies).await;
    assert!(system_prompt(&request).contains(SURVIVOR_NOTE));
    let stats = agent_a.turn_cache_stats();
    assert_eq!(stats.preheat_discards, 1);
    assert_eq!(stats.preheat_reuses, 0);
    let observations = String::from_utf8(store.read_file(&observations).unwrap()).unwrap();
    assert!(observations.contains(SURVIVOR_NOTE));
    let log = String::from_utf8(store.read_log(&format!("conversation-{id}")).unwrap()).unwrap();
    let assert_target_absent = |text: &str| {
        assert!(!text.contains(TARGET));
        assert!(!text.contains(TARGET_NOTE));
    };
    assert_target_absent(&request.to_string());
    assert_target_absent(&log);
    assert_target_absent(&observations);

    let replies = agent_a
        .ask(
            id,
            "Which way should I go next?".into(),
            vec![],
            CancellationToken::new(),
        )
        .await
        .unwrap();
    let follow_up = complete_turn(&mut requests, replies).await;
    assert_target_absent(&follow_up.to_string());
}

#[tokio::test]
async fn a_cancelled_recording_discards_an_in_flight_candidate() {
    let directory = tempfile::tempdir().unwrap();
    let data = directory.path();
    let (model, mut requests) = mpsc::unbounded_channel();
    let agent = test_agent(data, model);
    let (latch, reached, release) = CandidateLatch::pair("capture");
    agent.latch_preheats(latch);
    let transcribe: Transcribe = Arc::new(|mut audio| {
        Box::pin(async move {
            assert!(audio.recv().await.is_none());
            panic!("the cancelled recording must discard its transcript");
        })
    });
    let (transport, mut device) = pair(2, 1);
    let conversation = ConversationId::default();
    let synthesis = no_synthesis();
    let mut next_segment = 1;
    let run = session(
        transport,
        &agent,
        &conversation,
        &transcribe,
        &synthesis,
        &mut next_segment,
    );
    tokio::pin!(run);

    control(&device, DeviceEvent::ButtonDown).await;
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(
        device.try_recv(),
        Ok(DownlinkFrame::Control(VoiceEvent::Recording))
    );
    let reached = wait_for_candidate_latch(reached).await;
    assert_eq!(agent.turn_cache_stats().preheat_candidates, 0);
    control(&device, DeviceEvent::ButtonUp).await;
    // Drive ButtonUp through the session before releasing the in-flight capture.
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    release.send(()).unwrap();
    wait_for_capture_completion(reached).await;

    let after_capture = agent.turn_cache_stats();
    assert_eq!(after_capture.preheat_candidates, 1);
    assert_eq!(after_capture.preheat_reuses, 0);
    assert_eq!(after_capture.preheat_discards, 0);
    assert_eq!(requests.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    let root = data.join("voice-sessions");
    assert!(!root.join("logs/conversation-default.jsonl").exists());
    assert!(!root.join("files/observations/default.json").exists());

    drop(device);
    time::timeout(PREHEAT_TIMEOUT, run).await.unwrap().unwrap();
    assert_eq!(requests.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    assert_eq!(agent.turn_cache_stats(), after_capture);
}

#[tokio::test]
async fn a_profile_replaced_between_the_stamp_checks_is_not_returned() {
    let directory = tempfile::tempdir().unwrap();
    let data = directory.path();
    write_profile(data);
    let id = ConversationId::default();
    let (model, mut requests) = mpsc::unbounded_channel();
    let agent = test_agent(data, model);
    let replies = submit_prewarmed(&agent, &id, agent.preheat(id.clone())).await;
    assert!(system_prompt(&complete_turn(&mut requests, replies).await).contains("Aster"));
    time::timeout(PREHEAT_TIMEOUT, agent.wait_for_profile_updates())
        .await
        .unwrap()
        .unwrap();

    // Invalidate the shared profile cache so the next turn checks its recorded candidate.
    let path = data.join("working-memory.json");
    fs::write(
        &path,
        br#"{"preferred_name":"Aster","explicit_revision":10}"#,
    )
    .unwrap();
    let (latch, reached, release) = CandidateLatch::pair("profile");
    agent.latch_preheats(latch);
    let replies = submit_prewarmed(&agent, &id, agent.preheat(id.clone())).await;
    let _reached = wait_for_candidate_latch(reached).await;
    let before = agent.turn_cache_stats();
    fs::write(
        &path,
        br#"{"preferred_name":"Robin","explicit_revision":100}"#,
    )
    .unwrap();
    release.send(()).unwrap();

    let prompt = system_prompt(&complete_turn(&mut requests, replies).await);
    assert!(prompt.contains("Robin"));
    assert!(!prompt.contains("Aster"));
    let after = agent.turn_cache_stats();
    assert_eq!(after.working_memory_reads, before.working_memory_reads + 1);
    assert_eq!(after.misses, before.misses + 1);
}

#[tokio::test]
async fn observations_replaced_between_the_stamp_checks_are_not_returned() {
    const OLD_NOTE: &str = "The original codename was Chrysalis.";
    const NEW_NOTE: &str = "The corrected codename is Comet.";

    let directory = tempfile::tempdir().unwrap();
    let data = directory.path();
    let id = ConversationId::default();
    let (store, history) = seed_prewarm_history(
        data,
        &id,
        [
            RigMessage::user("We chose a project codename."),
            RigMessage::assistant("I made a note of the choice."),
        ],
    );
    let source = history.entries().next().unwrap();
    let observations = format!("observations/{id}.json");
    let replace = |text| {
        store
            .write_file(
                &observations,
                &serde_json::to_vec(&[stored_observation(&id, source, text)]).unwrap(),
            )
            .unwrap();
    };
    replace(OLD_NOTE);
    write_profile(data);
    let (model, mut requests) = mpsc::unbounded_channel();
    let agent = test_agent(data, model);
    let (latch, reached, release) = CandidateLatch::pair("observations");
    agent.latch_preheats(latch);
    let replies = submit_prewarmed(&agent, &id, agent.preheat(id.clone())).await;
    let _reached = wait_for_candidate_latch(reached).await;
    let before = agent.turn_cache_stats();
    replace(NEW_NOTE);
    release.send(()).unwrap();

    let prompt = system_prompt(&complete_turn(&mut requests, replies).await);
    assert!(prompt.contains(NEW_NOTE));
    assert!(!prompt.contains("Chrysalis"));
    assert_eq!(
        agent.turn_cache_stats().observation_reads,
        before.observation_reads + 1
    );
}

async fn wait_for_candidate_latch(
    reached: blocking_mpsc::Receiver<()>,
) -> blocking_mpsc::Receiver<()> {
    spawn_blocking(move || {
        reached
            .recv_timeout(PREHEAT_TIMEOUT)
            .expect("candidate reached the armed stage");
        reached
    })
    .await
    .unwrap()
}

async fn wait_for_capture_completion(reached: blocking_mpsc::Receiver<()>) {
    // The capture owns the remaining sender through its final read and counter update.
    spawn_blocking(move || {
        assert_eq!(
            reached.recv_timeout(PREHEAT_TIMEOUT),
            Err(blocking_mpsc::RecvTimeoutError::Disconnected)
        );
    })
    .await
    .unwrap();
}

fn seed_prewarm_history(
    data: &Path,
    id: &ConversationId,
    messages: impl IntoIterator<Item = RigMessage>,
) -> (DirStore, Conversation) {
    let store = DirStore::open(data.join("voice-sessions")).unwrap();
    let log = format!("conversation-{id}");
    let mut history = Conversation::from_messages(messages);
    rig_memory::save(&store, &log, &mut history).unwrap();
    let history = rig_memory::load(&store, &log).unwrap();
    (store, history)
}

fn stored_observation(id: &ConversationId, source: EntryRef<'_>, text: &str) -> Value {
    let mut digest = blake3::Hasher::new();
    digest.update(&source.id.get().to_le_bytes());
    digest.update(&source.made.to_le_bytes());
    digest.update(blake3::hash(&serde_json::to_vec(source.message).unwrap()).as_bytes());
    let reference = SourceRef {
        conversation: id.clone(),
        message_id: source.id,
    };
    json!({
        "text": text,
        "sources": [reference],
        "reflection": false,
        "source_digest": digest.finalize().to_hex().as_str(),
    })
}

async fn submit_prewarmed(
    agent: &Agent,
    id: &ConversationId,
    preheat: Preheat,
) -> mpsc::UnboundedReceiver<Reply> {
    let results = agent.result_delivery(id.clone(), ConnectionId(uuid::Uuid::new_v4()));
    results.await_input();
    agent
        .ask_with_result_delivery_preheated(
            &results,
            "What should I remember?".into(),
            vec![],
            CancellationToken::new(),
            preheat,
        )
        .await
        .unwrap()
}

async fn complete_turn(
    requests: &mut mpsc::UnboundedReceiver<Value>,
    mut replies: mpsc::UnboundedReceiver<Reply>,
) -> Value {
    time::timeout(PREHEAT_TIMEOUT, async {
        let request = requests.recv().await.unwrap();
        while let Some(reply) = replies.recv().await {
            assert!(!matches!(reply, Reply::Failed), "foreground turn failed");
        }
        request
    })
    .await
    .expect("foreground turn should finish")
}

fn system_prompt(request: &Value) -> String {
    request["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "system")
        .expect("foreground system message")["content"]
        .to_string()
}

fn write_profile(data: &Path) {
    fs::write(
        data.join("working-memory.json"),
        br#"{"preferred_name":"Aster","explicit_revision":9}"#,
    )
    .unwrap();
}

async fn wait_for_prewarm(agent: &Agent, expected: u64) {
    time::timeout(PREHEAT_TIMEOUT, async {
        while agent.turn_cache_stats().preheat_candidates < expected {
            time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("recording should prewarm the turn context");
    assert_eq!(agent.turn_cache_stats().preheat_candidates, expected);
}

#[tokio::test]
async fn read_silent_websocket_releases_the_listener_for_the_next_device() {
    let directory = tempfile::tempdir().unwrap();
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let transcribe: Transcribe = Arc::new(|_| Box::pin(pending()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(serve(
        listener,
        agent,
        ConversationId::default(),
        transcribe,
        no_synthesis(),
    ));
    let (mut silent, _) = time::timeout(Duration::from_secs(5), connect_async(&address))
        .await
        .unwrap()
        .unwrap();
    silent
        .send(Message::Text(
            DeviceEvent::ButtonDown.encode_text().unwrap().into(),
        ))
        .await
        .unwrap();
    let recording = time::timeout(Duration::from_secs(5), silent.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        VoiceEvent::decode_text(recording.to_text().unwrap().as_bytes()).unwrap(),
        VoiceEvent::Recording
    );

    // Leave the first TCP connection open without reading or replying to Ping.
    time::pause();
    time::advance(Duration::from_secs(31)).await;
    time::resume();
    let next = time::timeout(Duration::from_secs(5), connect_async(&address)).await;
    drop(silent);
    server.abort();
    assert!(
        next.expect("the idle peer must release the listener")
            .is_ok()
    );
}

#[tokio::test]
async fn paused_recording_signal_holds_the_session_until_the_device_accepts_it() {
    let directory = tempfile::tempdir().unwrap();
    let (started, mut recordings) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let transcribe: Transcribe = Arc::new(move |audio| {
        started.send(audio).unwrap();
        Box::pin(pending())
    });
    let synthesis = no_synthesis();
    let (transport, mut device) = pair(2, 1);
    let mut next_segment = 1;
    let conversation = ConversationId::default();
    let session = session(
        transport,
        &agent,
        &conversation,
        &transcribe,
        &synthesis,
        &mut next_segment,
    );
    tokio::pin!(session);

    device.pause_writes();
    device
        .send(UplinkFrame::Control(DeviceEvent::ButtonDown))
        .await;
    device.send(UplinkFrame::Audio(vec![0x34, 0x12])).await;
    assert!(futures::poll!(&mut session).is_pending());
    let mut recording = recordings.try_recv().expect("transcription was opened");
    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    assert_eq!(recording.try_recv(), Err(mpsc::error::TryRecvError::Empty));

    device.resume_writes();
    assert!(futures::poll!(&mut session).is_pending());
    assert_eq!(
        device.try_recv(),
        Ok(DownlinkFrame::Control(VoiceEvent::Recording))
    );
    assert_eq!(recording.try_recv(), Ok(vec![0x34, 0x12]));
    drop(device);
    session.await.unwrap();
}

#[tokio::test]
async fn spoken_segments_stream_in_order_and_only_accept_acknowledgments_after_end() {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), requests);
    let (heard, mut pcm) = mpsc::unbounded_channel();
    let transcribe: Transcribe = Arc::new(move |mut audio| {
        let heard = heard.clone();
        Box::pin(async move {
            while let Some(frame) = audio.recv().await {
                heard.send(frame).unwrap();
            }
            Ok("What is the station reading?".into())
        })
    });
    let finish_first = Arc::new(Notify::new());
    let synthesis: OpenSynthesis = {
        let finish_first = finish_first.clone();
        Arc::new(move |context| {
            let finish_first = finish_first.clone();
            SynthesisSession::spawn(move |mut input, output| async move {
                let text = match input.recv().await.unwrap() {
                    SynthesisInput::Text(text) => text,
                    SynthesisInput::Finish => panic!("synthesis received no text"),
                };
                assert!(matches!(input.recv().await, Some(SynthesisInput::Finish)));
                if context.segment == 1 {
                    assert_eq!(text, "First reading.");
                    let mut samples = vec![-123; protocol::SAMPLES_PER_FRAME];
                    samples.extend([456, -789]);
                    output.send(Ok(samples)).await.unwrap();
                    finish_first.notified().await;
                } else {
                    assert_eq!(text, "Second reading.");
                    output.send(Ok(vec![32, -64])).await.unwrap();
                }
                Ok(())
            })
        })
    };

    with_session(&agent, &transcribe, &synthesis, async |mut device| {
        control(&device, DeviceEvent::ButtonDown).await;
        expect_control(&mut device, VoiceEvent::Recording).await;
        device.send(UplinkFrame::Audio(vec![0x34, 0x12])).await;
        assert_eq!(pcm.recv().await.unwrap(), [0x34, 0x12]);
        assert!(model.try_recv().is_err(), "no model input while recording");
        control(&device, DeviceEvent::ButtonUp).await;
        let request = model.recv().await.unwrap();
        assert!(
            request["messages"]
                .to_string()
                .contains("What is the station reading?")
        );

        expect_audio(&mut device, 1, vec![-123; protocol::SAMPLES_PER_FRAME]).await;
        expect_audio(&mut device, 1, vec![456, -789]).await;
        control(&device, DeviceEvent::PlaybackAck { segment: 1 }).await;
        expect_control(&mut device, VoiceEvent::PlaybackAckIgnored { segment: 1 }).await;
        finish_first.notify_one();
        expect_control(&mut device, VoiceEvent::SegmentEnd { segment: 1 }).await;
        control(&device, DeviceEvent::PlaybackAck { segment: 99 }).await;
        expect_control(&mut device, VoiceEvent::PlaybackAckIgnored { segment: 99 }).await;
        control(&device, DeviceEvent::PlaybackAck { segment: 1 }).await;
        expect_control(&mut device, VoiceEvent::PlaybackConfirmed { segment: 1 }).await;

        expect_audio(&mut device, 2, vec![32, -64]).await;
        expect_control(&mut device, VoiceEvent::SegmentEnd { segment: 2 }).await;
        control(&device, DeviceEvent::PlaybackAck { segment: 1 }).await;
        expect_control(&mut device, VoiceEvent::PlaybackAckIgnored { segment: 1 }).await;
        control(&device, DeviceEvent::ButtonDown).await;
        expect_control(
            &mut device,
            VoiceEvent::Interrupted {
                unconfirmed: vec![2],
            },
        )
        .await;
        expect_control(&mut device, VoiceEvent::Recording).await;
        control(&device, DeviceEvent::PlaybackAck { segment: 2 }).await;
        expect_control(&mut device, VoiceEvent::PlaybackAckIgnored { segment: 2 }).await;
    })
    .await;
}

#[tokio::test]
async fn unusable_transcripts_leave_the_device_ready_for_the_next_recording() {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), requests);
    let conversation = ConversationId::default();
    let synthesis = no_synthesis();
    let mut next_segment = 1;
    for transcript in [
        Ok("  ".into()),
        Err(SpeechError::new(
            SpeechErrorKind::Connect,
            "fixture ASR failure",
        )),
    ] {
        let failed = transcript.is_err();
        let transcribe: Transcribe = Arc::new(move |mut recording| {
            let transcript = transcript.clone();
            Box::pin(async move {
                assert_eq!(recording.recv().await, Some(vec![1, 0]));
                assert_eq!(recording.recv().await, None);
                transcript
            })
        });
        let (transport, mut device) = pair(3, 2);
        let run = session(
            transport,
            &agent,
            &conversation,
            &transcribe,
            &synthesis,
            &mut next_segment,
        );
        tokio::pin!(run);
        control(&device, DeviceEvent::ButtonDown).await;
        device.send(UplinkFrame::Audio(vec![1, 0])).await;
        control(&device, DeviceEvent::ButtonUp).await;
        assert!(futures::poll!(&mut run).is_pending());
        assert_eq!(
            device.try_recv(),
            Ok(DownlinkFrame::Control(VoiceEvent::Recording))
        );
        if failed {
            assert_eq!(
                device.try_recv(),
                Ok(DownlinkFrame::Control(VoiceEvent::TurnFailed))
            );
        }
        assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));

        control(&device, DeviceEvent::ButtonDown).await;
        assert!(futures::poll!(&mut run).is_pending());
        assert_eq!(
            device.try_recv(),
            Ok(DownlinkFrame::Control(VoiceEvent::Recording))
        );
        drop(device);
        run.await.unwrap();
    }
    assert!(
        model.try_recv().is_err(),
        "unusable transcript submitted to the model"
    );
}

#[tokio::test]
async fn recording_beyond_sixty_seconds_sends_turn_failed_and_allows_a_new_press() {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), requests);
    let (heard, mut accepted) = mpsc::channel(1);
    let transcribe: Transcribe = Arc::new(move |mut recording| {
        let heard = heard.clone();
        Box::pin(async move {
            while let Some(frame) = recording.recv().await {
                heard.send(frame.len()).await.unwrap();
            }
            Err(SpeechError::new(
                SpeechErrorKind::Protocol,
                "this recording must never be submitted",
            ))
        })
    });
    with_session(&agent, &transcribe, &no_synthesis(), async |mut device| {
        control(&device, DeviceEvent::ButtonDown).await;
        expect_control(&mut device, VoiceEvent::Recording).await;
        for _ in 0..600 {
            device.send(UplinkFrame::Audio(vec![0; 3_200])).await;
            assert_eq!(accepted.recv().await, Some(3_200));
        }
        device.send(UplinkFrame::Audio(vec![0, 0])).await;
        expect_control(&mut device, VoiceEvent::TurnFailed).await;
        control(&device, DeviceEvent::ButtonUp).await;
        control(&device, DeviceEvent::ButtonDown).await;
        expect_control(&mut device, VoiceEvent::Recording).await;
        assert!(
            model.try_recv().is_err(),
            "failed recording submitted to the model"
        );
    })
    .await;
}

async fn with_session(
    agent: &Agent,
    transcribe: &Transcribe,
    synthesis: &OpenSynthesis,
    exercise: impl AsyncFnOnce(MemoryDevice),
) {
    let (transport, device) = pair(2, 1);
    let conversation = ConversationId::default();
    let mut next_segment = 1;
    let run = session(
        transport,
        agent,
        &conversation,
        transcribe,
        synthesis,
        &mut next_segment,
    );
    let (result, ()) = time::timeout(Duration::from_secs(5), async {
        tokio::join!(run, exercise(device))
    })
    .await
    .expect("the Voice turn should finish within the test timeout");
    result.unwrap();
}

async fn control(device: &MemoryDevice, event: DeviceEvent) {
    device.send(UplinkFrame::Control(event)).await;
}

async fn expect_control(device: &mut MemoryDevice, event: VoiceEvent) {
    assert_eq!(device.recv().await, Some(DownlinkFrame::Control(event)));
}

async fn expect_audio(device: &mut MemoryDevice, segment: u64, samples: Vec<i16>) {
    assert_eq!(
        device.recv().await,
        Some(DownlinkFrame::Audio(DownlinkAudio { segment, samples }))
    );
}

fn no_synthesis() -> OpenSynthesis {
    Arc::new(|_| panic!("no voice turn was submitted"))
}

fn test_agent(directory: &Path, requests: mpsc::UnboundedSender<Value>) -> Agent {
    let client = OpenAIConfig::new("fixture").connect(ModelHttp(requests));
    let model = client.chat("fixture").erase();
    Agent::start(
        AgentBuilder::new(model.clone()).build(),
        model,
        client.embedding("fixture", None).erase(),
        directory,
        None,
    )
    .unwrap()
}

struct ModelHttp(mpsc::UnboundedSender<Value>);

impl HttpClientExt for ModelHttp {
    fn send(
        &self,
        _: Request<Bytes>,
    ) -> impl Future<Output = http_client::Result<Response<LazyBody>>> + Send + 'static {
        ready(Err(http_client::Error::permanent(
            "unexpected unary model request",
        )))
    }

    fn send_multipart(
        &self,
        _: Request<MultipartForm>,
    ) -> impl Future<Output = http_client::Result<Response<LazyBody>>> + Send + 'static {
        ready(Err(http_client::Error::permanent(
            "unexpected multipart model request",
        )))
    }

    async fn send_streaming(
        &self,
        request: Request<Bytes>,
    ) -> http_client::Result<StreamingResponse> {
        self.0
            .send(serde_json::from_slice(request.body()).unwrap())
            .unwrap();
        let body = concat!(
            "data: {\"id\":\"fixture\",\"model\":\"fixture\",\"created\":1,\"object\":\"chat.completion.chunk\",",
            "\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"First reading.\\nSecond reading.\\n\"},\"finish_reason\":null}]}\n\n",
            "data: {\"id\":\"fixture\",\"model\":\"fixture\",\"created\":1,\"object\":\"chat.completion.chunk\",",
            "\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
            "data: [DONE]\n\n",
        );
        let stream: http_client::BoxedStream =
            Box::pin(stream::iter([Ok(Bytes::from_static(body.as_bytes()))]));
        Ok(Response::builder()
            .header("content-type", "text/event-stream")
            .body(stream)?)
    }
}

#[tokio::test]
async fn memory_transport_backpressures_both_directions_and_preserves_a_canceled_send() {
    use futures::FutureExt;

    use super::transport::DeviceTransport;

    let (mut transport, mut device) = pair(1, 1);
    control(&device, DeviceEvent::ButtonDown).await;
    assert!(
        control(&device, DeviceEvent::ButtonUp)
            .now_or_never()
            .is_none()
    );
    assert_eq!(
        transport.recv().await.unwrap(),
        Some(UplinkFrame::Control(DeviceEvent::ButtonDown))
    );
    assert!(transport.recv().now_or_never().is_none());
    control(&device, DeviceEvent::ButtonUp).await;
    assert_eq!(
        transport.recv().await.unwrap(),
        Some(UplinkFrame::Control(DeviceEvent::ButtonUp))
    );

    transport
        .send(&mut Some(DownlinkFrame::Control(VoiceEvent::Recording)))
        .await
        .unwrap();
    let mut next = Some(DownlinkFrame::Control(VoiceEvent::TurnFailed));
    assert!(transport.send(&mut next).now_or_never().is_none());
    assert_eq!(next, Some(DownlinkFrame::Control(VoiceEvent::TurnFailed)));

    device.pause_writes();
    expect_control(&mut device, VoiceEvent::Recording).await;
    assert!(transport.send(&mut next).now_or_never().is_none());
    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    device.resume_writes();
    transport.send(&mut next).await.unwrap();
    assert_eq!(next, None);
    expect_control(&mut device, VoiceEvent::TurnFailed).await;
    transport.close().await.unwrap();
    assert_eq!(device.recv().await, None);
}
