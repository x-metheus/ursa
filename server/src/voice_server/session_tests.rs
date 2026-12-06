use std::{
    fs,
    future::{pending, ready},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
        mpsc as blocking_mpsc,
    },
    time::Duration,
};

use futures::{FutureExt, SinkExt, StreamExt, stream};
use protocol::voice::{
    CONNECTION_ID_HEADER, DeviceEvent, DownlinkAudio, TurnEpoch, TurnOrigin, UplinkAudio,
    VoiceEvent,
};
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
    net::{TcpListener, TcpStream},
    sync::{Notify, mpsc},
    task::spawn_blocking,
    time,
};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};
use tokio_util::sync::CancellationToken;

#[path = "background_settlement_tests.rs"]
mod background_settlement;
#[path = "playout_tests.rs"]
mod playout;

use super::{
    OpenSynthesis, SYNTHESIS_AUDIO_QUEUE_SAMPLES, SpeechError, SpeechErrorKind, SynthesisError,
    SynthesisErrorKind, SynthesisEvent, SynthesisInput, SynthesisSession, Transcribe,
    memory_transport::{MemoryDevice, pair},
    serve, session,
    transport::{
        DeviceTransport, DownlinkFrame, PLAYBACK_HEADROOM, PlaybackWrite, TransportError,
        UplinkEvent, UplinkFrame, WRITE_CONTROL_HEADROOM, WRITE_QUEUE_FRAMES,
    },
};
use crate::agent::{
    Agent, BackgroundResultId, CandidateLatch, ConnectionId, ConversationId, Preheat, Reply,
    ResultDelivery, ResultPlayback, SourceRef, SpokenTurn, SubagentReportId,
};

const USER: TurnEpoch = TurnEpoch::FIRST_USER;
const NEXT_USER: TurnEpoch = TurnEpoch::new(3).unwrap();
const THIRD_USER: TurnEpoch = TurnEpoch::new(5).unwrap();

fn acquire(epoch: TurnEpoch) -> DeviceEvent {
    DeviceEvent::AcquireFloor {
        epoch,
        interrupted: None,
    }
}

fn started(epoch: TurnEpoch) -> VoiceEvent {
    VoiceEvent::TurnStarted {
        epoch,
        origin: TurnOrigin::User,
    }
}

fn uplink(epoch: TurnEpoch, pcm: &[u8]) -> Vec<u8> {
    UplinkAudio { epoch, pcm }.encode().unwrap()
}

fn upgrade_request(address: &str) -> tokio_tungstenite::tungstenite::handshake::client::Request {
    let mut request = address.into_client_request().unwrap();
    request.headers_mut().insert(
        CONNECTION_ID_HEADER,
        uuid::Uuid::new_v4().to_string().parse().unwrap(),
    );
    request
}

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
    let run = session(transport, &agent, &conversation, &transcribe, &synthesis);
    tokio::pin!(run);

    control(&device, acquire(USER)).await;
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(device.try_recv(), Ok(DownlinkFrame::Control(started(USER))));
    wait_for_prewarm(&agent, 1).await;
    assert_eq!(requests.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    let root = data.join("voice-sessions");
    assert!(!root.join("logs/conversation-default.jsonl").exists());
    assert!(!root.join("files/observations/default.json").exists());
    assert!(!root.join("turn-locks/default.lock").exists());

    control(&device, DeviceEvent::CancelFloor { epoch: USER }).await;
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(
        device.try_recv(),
        Ok(DownlinkFrame::Control(VoiceEvent::TurnEnded {
            epoch: USER
        }))
    );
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
    let run = session(transport, &agent, &conversation, &transcribe, &synthesis);
    tokio::pin!(run);

    control(&device, acquire(USER)).await;
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(device.try_recv(), Ok(DownlinkFrame::Control(started(USER))));
    wait_for_prewarm(&agent, 1).await;
    let recorded = agent.turn_cache_stats();
    assert_eq!(requests.try_recv(), Err(mpsc::error::TryRecvError::Empty));

    device.send(UplinkFrame::Audio(uplink(USER, &[1, 0]))).await;
    control(&device, DeviceEvent::CommitFloor { epoch: USER }).await;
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
        .ask(SpokenTurn::new(
            id,
            "Which way should I go next?",
            CancellationToken::new(),
        ))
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
    let run = session(transport, &agent, &conversation, &transcribe, &synthesis);
    tokio::pin!(run);

    control(&device, acquire(USER)).await;
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(device.try_recv(), Ok(DownlinkFrame::Control(started(USER))));
    let reached = wait_for_candidate_latch(reached).await;
    assert_eq!(agent.turn_cache_stats().preheat_candidates, 0);
    control(&device, DeviceEvent::CancelFloor { epoch: USER }).await;
    // Drive cancellation through the session before releasing the in-flight capture.
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(
        device.try_recv(),
        Ok(DownlinkFrame::Control(VoiceEvent::TurnEnded {
            epoch: USER
        }))
    );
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
) -> mpsc::Receiver<Reply> {
    let results = agent.result_delivery(id.clone(), ConnectionId(uuid::Uuid::new_v4()));
    results.await_input();
    agent
        .ask(
            SpokenTurn::delivering(results, "What should I remember?", CancellationToken::new())
                .with_preheat(preheat),
        )
        .await
        .unwrap()
}

async fn complete_turn(
    requests: &mut mpsc::UnboundedReceiver<Value>,
    mut replies: mpsc::Receiver<Reply>,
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
async fn stalled_and_rejected_upgrades_do_not_interrupt_the_active_device() {
    let directory = tempfile::tempdir().unwrap();
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let socket_address = listener.local_addr().unwrap();
    let address = format!("ws://{socket_address}");
    let server = tokio::spawn(serve(
        listener,
        agent,
        ConversationId::default(),
        Arc::new(|_| Box::pin(pending())),
        no_synthesis(),
    ));

    let outcome = time::timeout(Duration::from_secs(4), async {
        let (mut active, _) = connect_async(upgrade_request(&address)).await.unwrap();
        let control = |event: DeviceEvent| Message::Text(event.encode_text().unwrap().into());
        let read_control =
            |frame: Message| VoiceEvent::decode_text(frame.to_text().unwrap().as_bytes()).unwrap();
        active.send(control(acquire(USER))).await.unwrap();
        assert_eq!(
            read_control(active.next().await.unwrap().unwrap()),
            started(USER),
        );

        // This TCP client never starts its Upgrade. No subsequent client should
        // have to wait for the five-second handshake timeout.
        let _stalled = TcpStream::connect(socket_address).await.unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        for values in [
            vec![],
            vec!["invalid-uuid"],
            vec!["00000000-0000-0000-0000-000000000000"],
            vec![id.as_str(), id.as_str()],
        ] {
            let mut request = address.as_str().into_client_request().unwrap();
            for value in values {
                request
                    .headers_mut()
                    .append(CONNECTION_ID_HEADER, value.parse().unwrap());
            }
            let error = connect_async(request).await.unwrap_err();
            let tokio_tungstenite::tungstenite::Error::Http(response) = error else {
                panic!("expected an HTTP upgrade rejection, got {error}");
            };
            assert_eq!(response.status().as_u16(), 400);
        }

        active
            .send(control(DeviceEvent::CancelFloor { epoch: USER }))
            .await
            .unwrap();
        assert_eq!(
            read_control(active.next().await.unwrap().unwrap()),
            VoiceEvent::TurnEnded { epoch: USER },
        );
        active.send(control(acquire(NEXT_USER))).await.unwrap();
        assert_eq!(
            read_control(active.next().await.unwrap().unwrap()),
            started(NEXT_USER),
        );

        let (mut replacement, _) = connect_async(upgrade_request(&address)).await.unwrap();
        replacement.send(control(acquire(USER))).await.unwrap();
        assert_eq!(
            read_control(replacement.next().await.unwrap().unwrap()),
            started(USER),
        );
    })
    .await;
    server.abort();
    outcome.expect("a stalled or rejected upgrade must not block the active or replacement device");
}

#[tokio::test]
async fn read_silent_websocket_closes_after_its_idle_timeout() {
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
    let (mut silent, _) = time::timeout(
        Duration::from_secs(5),
        connect_async(upgrade_request(&address)),
    )
    .await
    .unwrap()
    .unwrap();
    silent
        .send(Message::Text(acquire(USER).encode_text().unwrap().into()))
        .await
        .unwrap();
    let recording = time::timeout(Duration::from_secs(5), silent.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        VoiceEvent::decode_text(recording.to_text().unwrap().as_bytes()).unwrap(),
        started(USER)
    );

    // Leave the first TCP connection open without reading or replying to Ping.
    time::pause();
    time::advance(Duration::from_secs(31)).await;
    time::resume();
    let closed = time::timeout(Duration::from_secs(5), async {
        loop {
            match silent.next().await {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => break,
                Some(Ok(Message::Ping(_))) => {}
                frame => panic!("unexpected frame on the silent connection: {frame:?}"),
            }
        }
    })
    .await;
    server.abort();
    closed.expect("the silent connection must close at the read timeout");
}

#[tokio::test]
async fn websocket_paces_a_provider_burst_and_preserves_a_short_tail() {
    let directory = tempfile::tempdir().unwrap();
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let total = 30 * protocol::SAMPLES_PER_FRAME + 2;
    let (burst_started, mut burst) = mpsc::channel(1);
    let synthesis: OpenSynthesis = Arc::new(move |_| {
        let burst_started = burst_started.clone();
        SynthesisSession::spawn(move |mut input, output| async move {
            while let Some(SynthesisInput::Text(_)) = input.recv().await {}
            burst_started.send(time::Instant::now()).await.unwrap();
            output.send(Ok(vec![42; total])).await.unwrap();
            Ok(())
        })
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(serve(
        listener,
        agent,
        ConversationId::default(),
        reading_transcription(),
        synthesis,
    ));

    let outcome = time::timeout(Duration::from_secs(5), async {
        let (mut device, _) = connect_async(upgrade_request(&address)).await.unwrap();
        let control = |event: DeviceEvent| Message::Text(event.encode_text().unwrap().into());
        device.send(control(acquire(USER))).await.unwrap();
        let read_control = |message: Message| {
            VoiceEvent::decode_text(message.to_text().unwrap().as_bytes()).unwrap()
        };
        assert_eq!(
            read_control(device.next().await.unwrap().unwrap()),
            started(USER)
        );
        device.send(control(acquire(NEXT_USER))).await.unwrap();
        assert_eq!(
            read_control(device.next().await.unwrap().unwrap()),
            VoiceEvent::TurnEnded { epoch: USER }
        );
        assert_eq!(
            read_control(device.next().await.unwrap().unwrap()),
            started(NEXT_USER)
        );
        device
            .send(Message::Binary(uplink(USER, &[0x99, 0]).into()))
            .await
            .unwrap();
        device
            .send(control(DeviceEvent::CommitFloor { epoch: USER }))
            .await
            .unwrap();
        device
            .send(Message::Binary(uplink(NEXT_USER, &[0x34, 0x12]).into()))
            .await
            .unwrap();
        device
            .send(control(DeviceEvent::CommitFloor { epoch: NEXT_USER }))
            .await
            .unwrap();
        let started = burst.recv().await.unwrap();

        let mut remaining = total;
        while remaining != 0 {
            let message = device.next().await.unwrap().unwrap();
            let Message::Binary(pcm) = message else {
                panic!("expected audio, got {message:?}")
            };
            let audio = DownlinkAudio::decode(&pcm).unwrap();
            assert_eq!(audio.epoch, NEXT_USER);
            assert_eq!(audio.segment, 1);
            assert_eq!(
                audio.samples,
                vec![42; remaining.min(protocol::SAMPLES_PER_FRAME)]
            );
            remaining -= audio.samples.len();
        }
        assert!(started.elapsed() >= Duration::from_millis(600) - PLAYBACK_HEADROOM);
        let end = device.next().await.unwrap().unwrap();
        assert_eq!(
            VoiceEvent::decode_text(end.to_text().unwrap().as_bytes()).unwrap(),
            VoiceEvent::SegmentEnd {
                epoch: NEXT_USER,
                segment: 1
            }
        );
        // A matching segment from the old epoch cannot acknowledge this segment.
        device
            .send(control(DeviceEvent::PlaybackAck {
                epoch: USER,
                segment: 1,
            }))
            .await
            .unwrap();
        device
            .send(control(DeviceEvent::PlaybackAck {
                epoch: NEXT_USER,
                segment: 1,
            }))
            .await
            .unwrap();
        assert_eq!(
            read_control(device.next().await.unwrap().unwrap()),
            VoiceEvent::TurnEnded { epoch: NEXT_USER }
        );
    })
    .await;
    server.abort();
    outcome.expect("WebSocket turn completes within the test timeout");
}

#[tokio::test]
async fn a_paused_device_still_consumes_a_press_a_recording_and_a_disconnect() {
    // The recording runs and reads PCM before the device can accept its signal.
    let directory = tempfile::tempdir().unwrap();
    let (recording_started, mut recordings) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let transcribe: Transcribe = Arc::new(move |audio| {
        recording_started.send(audio).unwrap();
        Box::pin(pending())
    });
    let synthesis = no_synthesis();
    let (transport, mut device) = pair(2, 1);
    let conversation = ConversationId::default();
    let session = session(transport, &agent, &conversation, &transcribe, &synthesis);
    tokio::pin!(session);

    device.pause_writes();
    control(&device, acquire(USER)).await;
    assert!(futures::poll!(&mut session).is_pending());
    let mut recording = recordings.try_recv().expect("transcription was opened");
    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));

    device
        .send(UplinkFrame::Audio(uplink(USER, &[0x34, 0x12])))
        .await;
    assert!(futures::poll!(&mut session).is_pending());
    assert_eq!(recording.try_recv(), Ok(vec![0x34, 0x12]));
    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));

    device.resume_writes();
    assert!(futures::poll!(&mut session).is_pending());
    assert_eq!(device.try_recv(), Ok(DownlinkFrame::Control(started(USER))));
    control(&device, DeviceEvent::CommitFloor { epoch: USER }).await;
    assert!(futures::poll!(&mut session).is_pending());
    assert_eq!(
        recording.try_recv(),
        Err(mpsc::error::TryRecvError::Disconnected)
    );
    drop(device);
    session.await.unwrap();
}

/// Signals when dropping the playback stream cancels its running synthesis task.
struct CancelProbe(Arc<AtomicUsize>);

impl Drop for CancelProbe {
    fn drop(&mut self) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

#[tokio::test]
async fn a_stalled_write_queue_cancels_synthesis_and_never_plays_the_abandoned_audio() {
    // A press while the device accepts no writes discards queued PCM and cancels synthesis.
    let directory = tempfile::tempdir().unwrap();
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let emitted = Arc::new(Notify::new());
    let cancelled = Arc::new(AtomicUsize::new(0));
    let synthesis: OpenSynthesis = {
        let emitted = emitted.clone();
        let cancelled = cancelled.clone();
        Arc::new(move |_| {
            let emitted = emitted.clone();
            let cancelled = cancelled.clone();
            SynthesisSession::spawn(move |mut input, output| async move {
                let _probe = CancelProbe(cancelled);
                assert!(matches!(input.recv().await, Some(SynthesisInput::Text(_))));
                output.send(Ok(reading_frame())).await.unwrap();
                emitted.notify_one();
                pending().await
            })
        })
    };
    let (transport, mut device) = pair(2, 1);
    let transcribe = reading_transcription();
    let conversation = ConversationId::default();
    let run = session(transport, &agent, &conversation, &transcribe, &synthesis);
    tokio::pin!(run);

    control(&device, acquire(USER)).await;
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(device.try_recv(), Ok(DownlinkFrame::Control(started(USER))));
    device.pause_writes();
    submit_recording(&device, USER).await;
    time::timeout(Duration::from_secs(5), async {
        tokio::select! {
            biased;
            () = emitted.notified() => {},
            result = &mut run => panic!("session ended before synthesis emitted PCM: {result:?}"),
        }
    })
    .await
    .unwrap();
    // Let the session queue the PCM while the device remains paused.
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    assert_eq!(cancelled.load(Ordering::Relaxed), 0);

    control(&device, acquire(NEXT_USER)).await;
    assert!(futures::poll!(&mut run).is_pending());
    device.resume_writes();
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(
        device.try_recv(),
        Ok(DownlinkFrame::Control(VoiceEvent::TurnEnded {
            epoch: USER
        }))
    );
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(
        device.try_recv(),
        Ok(DownlinkFrame::Control(started(NEXT_USER)))
    );
    assert!(futures::poll!(&mut run).is_pending());
    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    time::timeout(Duration::from_secs(1), async {
        while cancelled.load(Ordering::Relaxed) == 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("dropping the segment should cancel its synthesis");
    assert_eq!(cancelled.load(Ordering::Relaxed), 1);
    drop(device);
    run.await.unwrap();
}

#[tokio::test]
async fn a_synthesis_failure_mid_segment_sends_no_segment_end_and_never_confirms() {
    assert_mid_segment_failure(|| {
        Err(SynthesisError::new(
            SynthesisErrorKind::Stall,
            "fixture stalled after PCM",
        ))
    })
    .await;
}

#[tokio::test]
async fn a_provider_panic_after_audio_fails_the_segment() {
    assert_mid_segment_failure(|| panic!("fixture panicked after PCM")).await;
}

async fn assert_mid_segment_failure(fail_synthesis: fn() -> Result<(), SynthesisError>) {
    let directory = tempfile::tempdir().unwrap();
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let fail = Arc::new(Notify::new());
    let synthesis: OpenSynthesis = {
        let fail = fail.clone();
        Arc::new(move |_| {
            let fail = fail.clone();
            SynthesisSession::spawn(move |mut input, output| async move {
                assert!(matches!(input.recv().await, Some(SynthesisInput::Text(_))));
                assert!(matches!(input.recv().await, Some(SynthesisInput::Finish)));
                output.send(Ok(reading_frame())).await.unwrap();
                fail.notified().await;
                fail_synthesis()
            })
        })
    };

    with_session(
        &agent,
        &reading_transcription(),
        &synthesis,
        async |mut device| {
            control(&device, acquire(USER)).await;
            expect_control(&mut device, started(USER)).await;
            submit_recording(&device, USER).await;
            expect_audio(&mut device, USER, 1, reading_frame()).await;
            fail.notify_one();
            expect_control(&mut device, VoiceEvent::TurnFailed { epoch: USER }).await;
            send_ack(&device, USER, 1).await;
        },
    )
    .await;
}

#[tokio::test]
async fn a_segment_that_never_acks_times_out_and_the_session_stays_usable() {
    // A missing acknowledgment releases the turn and a late one cannot confirm it.
    let directory = tempfile::tempdir().unwrap();
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let synthesis: OpenSynthesis = Arc::new(|_| {
        SynthesisSession::spawn(|mut input, output| async move {
            assert!(matches!(input.recv().await, Some(SynthesisInput::Text(_))));
            loop {
                match input.recv().await {
                    Some(SynthesisInput::Text(_)) => {}
                    Some(SynthesisInput::Finish) => break,
                    None => panic!("synthesis input closed before finish"),
                }
            }
            output.send(Ok(reading_frame())).await.unwrap();
            Ok(())
        })
    });

    with_session(
        &agent,
        &reading_transcription(),
        &synthesis,
        async |mut device| {
            control(&device, acquire(USER)).await;
            expect_control(&mut device, started(USER)).await;
            submit_recording(&device, USER).await;
            expect_audio(&mut device, USER, 1, reading_frame()).await;
            expect_control(
                &mut device,
                VoiceEvent::SegmentEnd {
                    epoch: USER,
                    segment: 1,
                },
            )
            .await;

            time::pause();
            expect_control(&mut device, VoiceEvent::TurnFailed { epoch: USER }).await;
            send_ack(&device, USER, 1).await;
            control(&device, acquire(NEXT_USER)).await;
            expect_control(&mut device, started(NEXT_USER)).await;
            time::resume();
        },
    )
    .await;
}

#[tokio::test]
async fn provider_pcm_reserves_samples_before_queueing_a_large_block() {
    let started = Arc::new(Notify::new());
    let (sent, mut finished) = mpsc::channel(1);
    let samples: Vec<_> = (0..SYNTHESIS_AUDIO_QUEUE_SAMPLES + protocol::SAMPLES_PER_FRAME)
        .map(|sample| sample as i16)
        .collect();
    let session = SynthesisSession::spawn({
        let started = started.clone();
        let samples = samples.clone();
        move |_, output| async move {
            started.notify_one();
            output.send(Ok(samples)).await.unwrap();
            sent.send(()).await.unwrap();
            Ok(())
        }
    });
    let mut audio = session.finish();
    started.notified().await;
    assert_eq!(finished.try_recv(), Err(mpsc::error::TryRecvError::Empty));

    let mut chunks = samples.chunks(protocol::SAMPLES_PER_FRAME);
    let first = chunks.next().unwrap();
    assert_eq!(
        audio.next().await,
        Some(Ok(SynthesisEvent::Pcm(first.to_vec())))
    );
    assert_eq!(finished.recv().await, Some(()));
    for chunk in chunks {
        assert_eq!(
            audio.next().await,
            Some(Ok(SynthesisEvent::Pcm(chunk.to_vec())))
        );
    }
    assert_eq!(audio.next().await, None);
}

#[tokio::test(start_paused = true)]
async fn a_stalled_transport_resumes_with_at_most_two_hundred_ms_of_pcm() {
    let (mut transport, mut device) = pair(1, 1);
    let half_frame = protocol::SAMPLES_PER_FRAME / 2;
    let audio = DownlinkFrame::Audio(DownlinkAudio {
        epoch: USER,
        segment: 1,
        samples: vec![1; half_frame],
    });
    device.pause_writes();
    for _ in 0..21 {
        transport.write(audio.clone()).unwrap();
    }
    assert!(transport.recv().now_or_never().is_none());
    time::advance(Duration::from_secs(1)).await;
    device.resume_writes();
    let resumed = time::Instant::now();
    let written = Some(UplinkEvent::Written(PlaybackWrite::Audio {
        epoch: USER,
        segment: 1,
        samples: half_frame,
    }));
    for _ in 0..20 {
        assert_eq!(transport.recv().now_or_never().unwrap().unwrap(), written);
        assert_eq!(device.try_recv(), Ok(audio.clone()));
    }
    assert_eq!(time::Instant::now(), resumed);
    assert!(transport.recv().now_or_never().is_none());
    time::advance(Duration::from_millis(10)).await;
    assert_eq!(transport.recv().now_or_never().unwrap().unwrap(), written);
    assert_eq!(device.try_recv(), Ok(audio));
}

#[tokio::test]
async fn spoken_segments_stream_in_order_and_only_accept_acknowledgments_after_end() {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let agent = test_agent_with_model(
        directory.path(),
        ModelHttp {
            requests,
            tool: Some("manage_scheduled_tasks"),
            permit_tool_call: None,
        },
    );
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
    let second_ready = Arc::new(Notify::new());
    let synthesis: OpenSynthesis = {
        let finish_first = finish_first.clone();
        let second_ready = second_ready.clone();
        Arc::new(move |context| {
            let finish_first = finish_first.clone();
            let second_ready = second_ready.clone();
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
                    second_ready.notify_one();
                }
                Ok(())
            })
        })
    };

    with_session(&agent, &transcribe, &synthesis, async |mut device| {
        control(&device, acquire(USER)).await;
        expect_control(&mut device, started(USER)).await;
        device
            .send(UplinkFrame::Audio(uplink(USER, &[0x34, 0x12])))
            .await;
        assert_eq!(pcm.recv().await.unwrap(), [0x34, 0x12]);
        assert!(model.try_recv().is_err(), "no model input while recording");
        control(&device, DeviceEvent::CommitFloor { epoch: USER }).await;
        let request = model.recv().await.unwrap();
        assert!(
            request["messages"]
                .to_string()
                .contains("What is the station reading?")
        );

        expect_audio(
            &mut device,
            USER,
            1,
            vec![-123; protocol::SAMPLES_PER_FRAME],
        )
        .await;
        assert_eq!(
            next_playback_frame(&mut device, USER).await,
            Some(DownlinkFrame::Audio(DownlinkAudio {
                epoch: USER,
                segment: 1,
                samples: vec![456, -789]
            })),
        );
        time::timeout(Duration::from_secs(5), second_ready.notified())
            .await
            .expect("lookahead should synthesize before the first segment ends");
        assert_no_playback(&mut device, USER);
        send_ack(&device, USER, 1).await;
        finish_first.notify_one();
        assert_eq!(
            next_playback_frame(&mut device, USER).await,
            Some(DownlinkFrame::Control(VoiceEvent::SegmentEnd {
                epoch: USER,
                segment: 1
            }))
        );
        send_ack(&device, USER, 99).await;
        send_ack(&device, USER, 1).await;

        expect_audio(&mut device, USER, 2, vec![32, -64]).await;
        expect_control(
            &mut device,
            VoiceEvent::SegmentEnd {
                epoch: USER,
                segment: 2,
            },
        )
        .await;
        send_ack(&device, USER, 1).await;
        interrupt_recording(&mut device, USER, NEXT_USER).await;
        send_ack(&device, USER, 2).await;
        control(&device, DeviceEvent::CancelFloor { epoch: NEXT_USER }).await;
        expect_control(&mut device, VoiceEvent::TurnEnded { epoch: NEXT_USER }).await;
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
        let run = session(transport, &agent, &conversation, &transcribe, &synthesis);
        tokio::pin!(run);
        control(&device, acquire(USER)).await;
        device.send(UplinkFrame::Audio(uplink(USER, &[1, 0]))).await;
        control(&device, DeviceEvent::CommitFloor { epoch: USER }).await;
        assert!(futures::poll!(&mut run).is_pending());
        assert_eq!(device.try_recv(), Ok(DownlinkFrame::Control(started(USER))));
        let terminal = if failed {
            VoiceEvent::TurnFailed { epoch: USER }
        } else {
            VoiceEvent::TurnEnded { epoch: USER }
        };
        assert_eq!(device.try_recv(), Ok(DownlinkFrame::Control(terminal)));
        assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));

        control(&device, acquire(NEXT_USER)).await;
        assert!(futures::poll!(&mut run).is_pending());
        assert_eq!(
            device.try_recv(),
            Ok(DownlinkFrame::Control(started(NEXT_USER)))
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
        control(&device, acquire(USER)).await;
        expect_control(&mut device, started(USER)).await;
        for _ in 0..600 {
            device
                .send(UplinkFrame::Audio(uplink(USER, &[0; 3_200])))
                .await;
            assert_eq!(accepted.recv().await, Some(3_200));
        }
        device.send(UplinkFrame::Audio(uplink(USER, &[0, 0]))).await;
        expect_control(&mut device, VoiceEvent::TurnFailed { epoch: USER }).await;
        control(&device, DeviceEvent::CommitFloor { epoch: USER }).await;
        control(&device, acquire(NEXT_USER)).await;
        expect_control(&mut device, started(NEXT_USER)).await;
        assert!(
            model.try_recv().is_err(),
            "failed recording submitted to the model"
        );
    })
    .await;
}

#[tokio::test]
async fn replacement_owns_the_only_lease_for_a_pending_report() {
    let directory = tempfile::tempdir().unwrap();
    let conversation = ConversationId::default();
    let (_, history) = seed_prewarm_history(
        directory.path(),
        &conversation,
        [RigMessage::user("Check the reading.")],
    );
    let origin = SourceRef {
        conversation: conversation.clone(),
        message_id: history.entries().next().unwrap().id,
    };
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let id = BackgroundResultId::SubagentReport(SubagentReportId("subagent-7".into()));
    let speech = "The reading is 12.";
    agent.offer_result_for_test(origin.clone(), id.clone(), speech);
    agent.offer_result_for_test(origin.clone(), id.clone(), speech);

    let other = agent.result_delivery("other".parse().unwrap(), ConnectionId(uuid::Uuid::new_v4()));
    assert!(other.next_idle().is_none());
    let connection = ConnectionId(uuid::Uuid::nil());
    let old = agent.result_delivery(conversation.clone(), connection);
    let first = old.next_idle().expect("pending Report is eligible");
    let mut old_replies = agent
        .announce_background_result(&old, first, CancellationToken::new())
        .await
        .unwrap();
    let Some(Reply::Background(stale)) = old_replies.recv().await else {
        panic!("expected a prepared result");
    };

    // A replacement can even reuse the transport correlation UUID.
    let live = agent.result_delivery(conversation.clone(), connection);
    let next = live.next_idle().expect("the prepared Report has no lease");
    let mut live_replies = agent
        .announce_background_result(&live, next, CancellationToken::new())
        .await
        .unwrap();
    let Some(Reply::Background(prepared)) = live_replies.recv().await else {
        panic!("expected a prepared result on the replacement");
    };
    assert!(old.claim(stale).is_none());
    old.close();
    let (text, lease) = live
        .claim(prepared)
        .expect("the replacement can claim the result");
    assert_eq!(text, speech);
    assert_eq!(lease.id(), &id);
    assert!(live.next_idle().is_none());
    assert_eq!(agent.history(&conversation).await.unwrap().len(), 1);
    assert_eq!(lease.accept(Some(text)), Some(id.clone()));
    agent.offer_result_for_test(origin, id.clone(), speech);
    assert!(live.next_idle().is_none());

    time::timeout(Duration::from_secs(2), async {
        loop {
            let history = agent.history(&conversation).await.unwrap();
            if history.len() > 1 {
                assert_eq!(history.len(), 2);
                assert_eq!(history[1].background_result.as_ref(), Some(&id));
                assert_eq!(history[1].message, RigMessage::assistant(speech));
                break;
            }
            time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test(start_paused = true)]
async fn replacement_retries_a_revoked_lease_and_ignores_its_old_evidence() {
    let directory = tempfile::tempdir().unwrap();
    let conversation = ConversationId::default();
    let (_, history) = seed_prewarm_history(
        directory.path(),
        &conversation,
        [RigMessage::user("Check the reading.")],
    );
    let origin = SourceRef {
        conversation: conversation.clone(),
        message_id: history.entries().next().unwrap().id,
    };
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let id = BackgroundResultId::ScheduledExecution(17);
    let speech = "The reading is 12.";
    agent.offer_result_for_test(origin, id.clone(), speech);

    let connection = ConnectionId(uuid::Uuid::new_v4());
    let old = agent.result_delivery(conversation.clone(), connection);
    let (_, stale) = claim_idle_result(&agent, &old).await;
    let live = agent.result_delivery(conversation.clone(), connection);
    assert!(live.next_idle().is_none(), "a revoked lease backs off");
    time::advance(Duration::from_secs(1)).await;
    let (text, lease) = claim_idle_result(&agent, &live).await;
    old.close();
    assert_eq!(stale.accept(Some("Late old evidence.".into())), None);
    assert!(
        live.next_idle().is_none(),
        "the replacement still holds its lease"
    );
    assert_eq!(agent.history(&conversation).await.unwrap().len(), 1);
    assert_eq!(lease.accept(Some(text)), Some(id));
}

async fn claim_idle_result(agent: &Agent, delivery: &ResultDelivery) -> (String, ResultPlayback) {
    let result = delivery.next_idle().expect("eligible background result");
    let mut replies = agent
        .announce_background_result(delivery, result, CancellationToken::new())
        .await
        .unwrap();
    let Some(Reply::Background(prepared)) = replies.recv().await else {
        panic!("expected a prepared result");
    };
    delivery
        .claim(prepared)
        .expect("the device can claim playback")
}

#[tokio::test]
async fn interrupting_before_the_first_audio_frame_keeps_the_whole_segment_unconfirmed() {
    assert_interrupted_delivery(InterruptAfter::Text).await;
}

#[tokio::test]
async fn interrupting_after_the_first_audio_frame_before_segment_end_keeps_the_whole_segment_unconfirmed()
 {
    assert_interrupted_delivery(InterruptAfter::FirstAudio).await;
}

#[tokio::test]
async fn interrupting_after_segment_end_before_a_valid_acknowledgment_keeps_the_whole_segment_unconfirmed()
 {
    assert_interrupted_delivery(InterruptAfter::SegmentEnd).await;
}

#[derive(Clone, Copy)]
enum InterruptAfter {
    Text,
    FirstAudio,
    SegmentEnd,
}

async fn assert_interrupted_delivery(after: InterruptAfter) {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), requests);
    let text_arrived = Arc::new(Notify::new());
    let synthesis: OpenSynthesis = {
        let text_arrived = text_arrived.clone();
        Arc::new(move |context| {
            let text_arrived = text_arrived.clone();
            SynthesisSession::spawn(move |mut input, output| async move {
                assert!(matches!(input.recv().await, Some(SynthesisInput::Text(_))));
                if context.segment != 1 {
                    // The follow-up segment finishes normally so the test can close the turn.
                    output.send(Ok(reading_frame())).await.unwrap();
                    while let Some(SynthesisInput::Text(_)) = input.recv().await {}
                    return Ok(());
                }
                text_arrived.notify_one();
                match after {
                    InterruptAfter::Text => pending().await,
                    InterruptAfter::FirstAudio => {
                        output.send(Ok(reading_frame())).await.unwrap();
                        pending().await
                    }
                    InterruptAfter::SegmentEnd => {
                        output.send(Ok(reading_frame())).await.unwrap();
                        while let Some(SynthesisInput::Text(_)) = input.recv().await {}
                        Ok(())
                    }
                }
            })
        })
    };

    with_session(
        &agent,
        &reading_transcription(),
        &synthesis,
        async |mut device| {
            control(&device, acquire(USER)).await;
            expect_control(&mut device, started(USER)).await;
            submit_recording(&device, USER).await;
            model.recv().await.expect("initial foreground request");
            match after {
                InterruptAfter::Text => text_arrived.notified().await,
                InterruptAfter::FirstAudio => {
                    expect_audio(&mut device, USER, 1, reading_frame()).await
                }
                InterruptAfter::SegmentEnd => {
                    expect_audio(&mut device, USER, 1, reading_frame()).await;
                    expect_control(
                        &mut device,
                        VoiceEvent::SegmentEnd {
                            epoch: USER,
                            segment: 1,
                        },
                    )
                    .await;
                }
            }

            interrupt_recording(&mut device, USER, NEXT_USER).await;
            submit_recording(&device, NEXT_USER).await;
            let request = model.recv().await.expect("follow-up foreground request");
            let prompt = request["messages"].to_string();
            assert!(
                !prompt.contains("First reading."),
                "unacknowledged speech: {prompt}"
            );

            // Close the follow-up turn so the session ends without an in-flight write.
            expect_audio(&mut device, NEXT_USER, 2, reading_frame()).await;
            expect_control(
                &mut device,
                VoiceEvent::SegmentEnd {
                    epoch: NEXT_USER,
                    segment: 2,
                },
            )
            .await;
            send_ack(&device, NEXT_USER, 2).await;
            expect_control(&mut device, VoiceEvent::TurnEnded { epoch: NEXT_USER }).await;
        },
    )
    .await;
}

#[tokio::test]
async fn a_confirmed_reply_retries_while_the_next_model_waits_for_history() {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), requests);
    let id = ConversationId::default();
    let lock_path = directory.path().join("voice-sessions/.rig-memory.lock");
    with_session(
        &agent,
        &reading_transcription(),
        &reading_synthesis(),
        async |mut device| {
            control(&device, acquire(USER)).await;
            expect_control(&mut device, started(USER)).await;
            submit_recording(&device, USER).await;
            model.recv().await.expect("initial foreground request");
            expect_audio(&mut device, USER, 1, reading_frame()).await;
            expect_control(
                &mut device,
                VoiceEvent::SegmentEnd {
                    epoch: USER,
                    segment: 1,
                },
            )
            .await;

            // Model generation is complete and the segment end reached the device. The
            // simulated device keeps its ACK gated on the speaker drain.
            assert_eq!(agent.history(&id).await.unwrap().len(), 1);
            assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
            fs::remove_file(&lock_path).unwrap();
            fs::create_dir(&lock_path).unwrap();
            send_ack(&device, USER, 1).await;
            send_ack(&device, USER, 1).await;
            expect_control(&mut device, VoiceEvent::TurnEnded { epoch: USER }).await;
            assert_eq!(agent.history(&id).await.unwrap().len(), 1);

            control(&device, acquire(NEXT_USER)).await;
            expect_control(&mut device, started(NEXT_USER)).await;
            submit_recording(&device, NEXT_USER).await;
            expect_control(&mut device, VoiceEvent::TurnFailed { epoch: NEXT_USER }).await;
            assert!(
                model.try_recv().is_err(),
                "a model ran before writeback recovered"
            );
            assert_eq!(agent.history(&id).await.unwrap().len(), 1);
        },
    )
    .await;

    // The failed writeback stays with the Conversation after the original device closes.
    with_session(
        &agent,
        &reading_transcription(),
        &reading_synthesis(),
        async |mut device| {
            control(&device, acquire(USER)).await;
            expect_control(&mut device, started(USER)).await;
            wait_for_prewarm(&agent, 3).await;
            submit_recording(&device, USER).await;
            fs::remove_dir(&lock_path).unwrap();
            let next = model.recv().await.expect("model after writeback recovered");
            assert_eq!(
                next["messages"]
                    .to_string()
                    .matches("First reading.")
                    .count(),
                1
            );
            let history = agent.history(&id).await.unwrap();
            assert_eq!(history.len(), 3);
            assert_eq!(
                history[1].message,
                RigMessage::assistant("First reading.\nSecond reading.")
            );
            // Disconnect with the replacement device's reply still unacknowledged.
        },
    )
    .await;
    assert_eq!(agent.history(&id).await.unwrap().len(), 3);
}

#[tokio::test]
async fn a_pending_confirmed_reply_cannot_restore_a_deleted_input() {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), requests);
    let id = ConversationId::default();
    let lock_path = directory.path().join("voice-sessions/.rig-memory.lock");
    with_session(
        &agent,
        &reading_transcription(),
        &reading_synthesis(),
        async |mut device| {
            control(&device, acquire(USER)).await;
            expect_control(&mut device, started(USER)).await;
            submit_recording(&device, USER).await;
            model.recv().await.expect("initial foreground request");
            expect_audio(&mut device, USER, 1, reading_frame()).await;
            expect_control(
                &mut device,
                VoiceEvent::SegmentEnd {
                    epoch: USER,
                    segment: 1,
                },
            )
            .await;
            fs::remove_file(&lock_path).unwrap();
            fs::create_dir(&lock_path).unwrap();
            send_ack(&device, USER, 1).await;
            expect_control(&mut device, VoiceEvent::TurnEnded { epoch: USER }).await;
        },
    )
    .await;
    let source = agent.history(&id).await.unwrap().remove(0).source;
    // Deletion publishes its fence before the same storage failure prevents replacing the log.
    loop {
        let error = agent
            .delete_message(&source)
            .await
            .expect_err("the store is unavailable");
        if !error
            .downcast_ref::<std::io::Error>()
            .is_some_and(|error| error.kind() == std::io::ErrorKind::WouldBlock)
        {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(agent.history(&id).await.is_err());
    fs::remove_dir(&lock_path).unwrap();
    assert!(agent.delete_message(&source).await.unwrap());

    with_session(
        &agent,
        &reading_transcription(),
        &reading_synthesis(),
        async |mut device| {
            control(&device, acquire(USER)).await;
            expect_control(&mut device, started(USER)).await;
            submit_recording(&device, USER).await;
            let next = model
                .recv()
                .await
                .expect("foreground request after deletion");
            assert!(!next["messages"].to_string().contains("First reading."));
            assert_eq!(agent.history(&id).await.unwrap().len(), 1);
        },
    )
    .await;
}

#[tokio::test]
async fn only_the_current_segment_can_enter_history_and_duplicate_acks_commit_once() {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), requests);
    let finish_first = Arc::new(Notify::new());
    let synthesis: OpenSynthesis = {
        let finish_first = finish_first.clone();
        Arc::new(move |context| {
            let finish_first = finish_first.clone();
            SynthesisSession::spawn(move |mut input, output| async move {
                assert!(matches!(input.recv().await, Some(SynthesisInput::Text(_))));
                output.send(Ok(reading_frame())).await.unwrap();
                if context.segment == 1 {
                    finish_first.notified().await;
                }
                while let Some(SynthesisInput::Text(_)) = input.recv().await {}
                Ok(())
            })
        })
    };

    with_session(
        &agent,
        &reading_transcription(),
        &synthesis,
        async |mut device| {
            control(&device, acquire(USER)).await;
            expect_control(&mut device, started(USER)).await;
            submit_recording(&device, USER).await;
            model.recv().await.expect("initial foreground request");
            expect_audio(&mut device, USER, 1, reading_frame()).await;
            send_ack(&device, USER, 1).await;
            send_ack(&device, USER, 99).await;
            finish_first.notify_one();
            expect_control(
                &mut device,
                VoiceEvent::SegmentEnd {
                    epoch: USER,
                    segment: 1,
                },
            )
            .await;
            send_ack(&device, USER, 1).await;
            send_ack(&device, USER, 1).await;
            expect_control(&mut device, VoiceEvent::TurnEnded { epoch: USER }).await;
            control(&device, acquire(NEXT_USER)).await;
            expect_control(&mut device, started(NEXT_USER)).await;
            submit_recording(&device, NEXT_USER).await;
            let request = model.recv().await.expect("second foreground request");
            let prompt = request["messages"].to_string();
            assert_eq!(prompt.matches("First reading.").count(), 1);

            expect_audio(&mut device, NEXT_USER, 2, reading_frame()).await;
            expect_control(
                &mut device,
                VoiceEvent::SegmentEnd {
                    epoch: NEXT_USER,
                    segment: 2,
                },
            )
            .await;
            send_ack(&device, USER, 2).await;
            interrupt_recording(&mut device, NEXT_USER, THIRD_USER).await;
            submit_recording(&device, THIRD_USER).await;
            let request = model.recv().await.expect("third foreground request");
            let prompt = request["messages"].to_string();
            assert_eq!(prompt.matches("First reading.").count(), 1, "{prompt}");

            // Close the last turn so the session ends without an in-flight write.
            expect_audio(&mut device, THIRD_USER, 3, reading_frame()).await;
            expect_control(
                &mut device,
                VoiceEvent::SegmentEnd {
                    epoch: THIRD_USER,
                    segment: 3,
                },
            )
            .await;
            send_ack(&device, THIRD_USER, 3).await;
            expect_control(&mut device, VoiceEvent::TurnEnded { epoch: THIRD_USER }).await;
        },
    )
    .await;
}

async fn send_ack(device: &MemoryDevice, epoch: TurnEpoch, segment: u64) {
    control(device, DeviceEvent::PlaybackAck { epoch, segment }).await;
}

async fn interrupt_recording(device: &mut MemoryDevice, previous: TurnEpoch, epoch: TurnEpoch) {
    control(device, acquire(epoch)).await;
    expect_control(device, VoiceEvent::TurnEnded { epoch: previous }).await;
    expect_control(device, started(epoch)).await;
}

async fn submit_recording(device: &MemoryDevice, epoch: TurnEpoch) {
    device
        .send(UplinkFrame::Audio(uplink(epoch, &[0x34, 0x12])))
        .await;
    control(device, DeviceEvent::CommitFloor { epoch }).await;
}

fn reading_frame() -> Vec<i16> {
    vec![-123; protocol::SAMPLES_PER_FRAME]
}

fn reading_synthesis() -> OpenSynthesis {
    Arc::new(|_| {
        SynthesisSession::spawn(|mut input, output| async move {
            while let Some(SynthesisInput::Text(_)) = input.recv().await {}
            output.send(Ok(reading_frame())).await.unwrap();
            Ok(())
        })
    })
}

fn reading_transcription() -> Transcribe {
    Arc::new(|mut audio| {
        Box::pin(async move {
            assert_eq!(audio.recv().await, Some(vec![0x34, 0x12]));
            assert_eq!(audio.recv().await, None);
            Ok("What is the station reading?".into())
        })
    })
}

fn stub_open_synthesis() -> OpenSynthesis {
    Arc::new(|_| SynthesisSession::spawn(|_, _| pending()))
}

async fn with_session(
    agent: &Agent,
    transcribe: &Transcribe,
    synthesis: &OpenSynthesis,
    exercise: impl AsyncFnOnce(MemoryDevice),
) {
    let (transport, device) = pair(2, 1);
    let conversation = ConversationId::default();
    let run = session(transport, agent, &conversation, transcribe, synthesis);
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

fn is_working(frame: &DownlinkFrame, epoch: TurnEpoch) -> bool {
    matches!(frame, DownlinkFrame::Control(VoiceEvent::TurnState { epoch: working, phase: super::TurnPhase::Working }) if *working == epoch)
}

async fn next_playback_frame(device: &mut MemoryDevice, epoch: TurnEpoch) -> Option<DownlinkFrame> {
    loop {
        let frame = device.recv().await?;
        if !is_working(&frame, epoch) {
            return Some(frame);
        }
    }
}

fn assert_no_playback(device: &mut MemoryDevice, epoch: TurnEpoch) {
    if let Ok(frame) = device.try_recv() {
        assert!(is_working(&frame, epoch), "unexpected frame {frame:?}");
    }
    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
}

async fn expect_audio(
    device: &mut MemoryDevice,
    epoch: TurnEpoch,
    segment: u64,
    samples: Vec<i16>,
) {
    assert_eq!(
        device.recv().await,
        Some(DownlinkFrame::Audio(DownlinkAudio {
            epoch,
            segment,
            samples
        }))
    );
}

fn no_synthesis() -> OpenSynthesis {
    Arc::new(|_| panic!("no voice turn was submitted"))
}

fn test_agent(directory: &Path, requests: mpsc::UnboundedSender<Value>) -> Agent {
    test_agent_with_model(
        directory,
        ModelHttp {
            requests,
            tool: None,
            permit_tool_call: None,
        },
    )
}

fn test_agent_with_model(directory: &Path, model: ModelHttp) -> Agent {
    let client = OpenAIConfig::new("fixture").connect(model);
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

struct ModelHttp {
    requests: mpsc::UnboundedSender<Value>,
    tool: Option<&'static str>,
    permit_tool_call: Option<Arc<Notify>>,
}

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
        let request: Value = serde_json::from_slice(request.body()).unwrap();
        let after_tool = request["messages"]
            .as_array()
            .and_then(|messages| messages.last())
            .is_some_and(|message| message["role"] == "tool");
        let _ = self.requests.send(request);
        // A tool call, which ends the model completion, gives the ordering test
        // two Spoken segments in one turn. Newlines stay within a segment.
        let (delta, finish) = match (self.tool, after_tool) {
            (Some(_), false) => (
                json!({"role":"assistant","content":"First reading."}),
                "tool_calls",
            ),
            (Some(_), true) => (
                json!({"role":"assistant","content":"Second reading."}),
                "stop",
            ),
            (None, _) => (
                json!({"role":"assistant","content":"First reading.\nSecond reading.\n"}),
                "stop",
            ),
        };
        let chunk = |delta: Value, finish: Option<&str>| {
            format!(
                "data: {}\n\n",
                json!({
                    "id":"fixture","model":"fixture","created":1,"object":"chat.completion.chunk",
                    "choices":[{"index":0,"delta":delta,"finish_reason":finish}]
                })
            )
        };
        let head = chunk(delta, None);
        let permit_tool_call = self.permit_tool_call.clone();
        let tool = self.tool.filter(|_| !after_tool);
        let tail = async move {
            let call = if let Some(name) = tool {
                if let Some(permit) = permit_tool_call {
                    permit.notified().await;
                }
                chunk(
                    json!({"tool_calls":[{
                        "index":0,"id":"fixture-list","type":"function",
                        "function":{"name":name,"arguments":"{\"action\":\"list\"}"}
                    }]}),
                    None,
                )
            } else {
                String::new()
            };
            Ok(Bytes::from(format!(
                "{call}{}data: [DONE]\n\n",
                chunk(json!({}), Some(finish))
            )))
        };
        let stream: http_client::BoxedStream =
            Box::pin(stream::once(ready(Ok(Bytes::from(head)))).chain(stream::once(tail)));
        Ok(Response::builder()
            .header("content-type", "text/event-stream")
            .body(stream)?)
    }
}

#[tokio::test]
async fn memory_transport_bounds_the_write_queue_and_keeps_control_frames_when_audio_is_dropped() {
    // A stalled device stops audio at the queue limit, and discarding it preserves controls.
    let (mut transport, mut device) = pair(1, 1);
    device.pause_writes();
    let audio = DownlinkFrame::Audio(DownlinkAudio {
        epoch: USER,
        segment: 1,
        samples: reading_frame(),
    });
    for _ in 0..WRITE_QUEUE_FRAMES - WRITE_CONTROL_HEADROOM {
        transport.write(audio.clone()).unwrap();
    }
    assert!(!transport.playback_room());
    assert!(matches!(
        transport.write(audio.clone()),
        Err(TransportError::Overflow)
    ));
    assert!(transport.recv().now_or_never().is_none());
    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    let previous_terminal = DownlinkFrame::Control(VoiceEvent::TurnEnded {
        epoch: TurnEpoch::FIRST_PROACTIVE,
    });
    transport
        .write(previous_terminal.clone())
        .expect("reserved terminal capacity");
    transport.discard_queued_playback(USER);
    assert!(transport.playback_room());

    let controls = [
        DownlinkFrame::Control(started(USER)),
        DownlinkFrame::Control(VoiceEvent::TurnFailed { epoch: USER }),
    ];
    transport.write(controls[0].clone()).unwrap();
    transport.write(audio).unwrap();
    transport
        .write(DownlinkFrame::Control(VoiceEvent::SegmentEnd {
            epoch: USER,
            segment: 1,
        }))
        .unwrap();
    transport.write(controls[1].clone()).unwrap();
    transport.discard_queued_playback(USER);
    control(&device, DeviceEvent::CommitFloor { epoch: USER }).await;
    device.resume_writes();

    let mut received = Vec::new();
    loop {
        match transport.recv().await.unwrap() {
            Some(UplinkEvent::Writable) => {
                while let Ok(frame) = device.try_recv() {
                    received.push(frame);
                }
            }
            Some(UplinkEvent::Frame(UplinkFrame::Control(DeviceEvent::CommitFloor {
                epoch: USER,
            }))) => break,
            event => panic!("unexpected uplink event: {event:?}"),
        }
    }
    let [started, failed] = controls;
    assert_eq!(received, [previous_terminal, started, failed]);
    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    transport.close().await.unwrap();
    assert_eq!(device.recv().await, None);
}
