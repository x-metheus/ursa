//! WebSocket 会话 seam for ticket 02. The test is the client.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use server::{
    CompletionStream, ONSET_SPEECH, STOP_SILENCE, SessionDoubles, Summarize, sync1, sync3, sync4,
};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

mod support;

const FIRST_TRANSCRIPT: &str = "gate seven";
const FIRST_REPLY: &str = "Walk south.";
const SECOND_TRANSCRIPT: &str = "which bus";
const MEMORY_REPLY: &str = "The south bus.";
const NO_MEMORY_REPLY: &str = "No earlier turn.";

const FIRST_SAMPLE: i16 = 8_000;
const SECOND_SAMPLE: i16 = 12_000;

/// The 观察 cadence this file's short samples need: one completed turn reaches
/// the 观察 interval and activation budget, so a test checks when maintenance
/// runs instead of the production 6k interval.
fn observing_options() -> server::SessionOptions {
    server::SessionOptions {
        memory_budget: Some(server::MemoryBudget {
            observation_interval_tokens: 1,
            raw_activation_tokens: 1,
            ..server::MemoryBudget::default()
        }),
        ..Default::default()
    }
}

fn remembering() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok(if pcm.contains(&FIRST_SAMPLE) {
                FIRST_TRANSCRIPT.to_string()
            } else if pcm.contains(&SECOND_SAMPLE) {
                SECOND_TRANSCRIPT.to_string()
            } else {
                String::new()
            })
        }),
        complete: Arc::new(|transcript, view| {
            let reply = if view
                .recent
                .iter()
                .any(|turn| turn.heard == FIRST_TRANSCRIPT && turn.reply == FIRST_REPLY)
                && transcript == SECOND_TRANSCRIPT
            {
                MEMORY_REPLY
            } else if transcript == FIRST_TRANSCRIPT {
                FIRST_REPLY
            } else {
                NO_MEMORY_REPLY
            };
            Box::pin(futures::stream::iter(std::iter::once(Ok(reply
                .to_string()
                .into())))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok(match text.as_str() {
                MEMORY_REPLY => vec![0x5A5A; 320],
                NO_MEMORY_REPLY => vec![0x1111; 320],
                _ => vec![0x2222; 320],
            })
        }),
        summarize: Summarize::unmeasured(sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    }
}

fn pcm_frame(sample: i16) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(640);
    for _ in 0..320 {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

/// Little-endian bytes of 320 samples of one i16. Independent of the server's framer.
fn repeated_pcm(lo: u8, hi: u8) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(640);
    for _ in 0..320 {
        bytes.push(lo);
        bytes.push(hi);
    }
    bytes
}

fn memory_pcm() -> Vec<u8> {
    repeated_pcm(0x5A, 0x5A)
}

fn stop_frames() -> usize {
    (STOP_SILENCE.as_millis() as usize) / 20
}

fn onset_frames() -> usize {
    (ONSET_SPEECH.as_millis() as usize) / 20
}

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

async fn open(addr: SocketAddr) -> Socket {
    let url = format!("ws://{addr}");
    let (socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    socket
}

async fn say(socket: &mut Socket, sample: i16) {
    for _ in 0..onset_frames() {
        socket
            .send(Message::Binary(pcm_frame(sample).into()))
            .await
            .unwrap();
    }
    for _ in 0..stop_frames() {
        socket
            .send(Message::Binary(pcm_frame(0).into()))
            .await
            .unwrap();
    }
}

async fn next_binary(socket: &mut Socket) -> Option<Vec<u8>> {
    while let Some(message) = socket.next().await {
        match message.unwrap() {
            Message::Binary(payload) => return Some(payload.to_vec()),
            Message::Close(_) => return None,
            _ => {}
        }
    }
    None
}

/// Tell the server this client played everything up to the next `audio_end`.
///
/// 记忆 is written only after this, so a test that expects a stored turn sends it.
async fn ack_playback(socket: &mut Socket) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message = timeout(left, socket.next())
            .await
            .expect("timed out waiting for audio_end")
            .expect("session closed before audio_end")
            .unwrap();
        if let Message::Text(text) = message
            && let Some(id) = protocol::parse_audio_end(&text)
        {
            socket
                .send(Message::Text(protocol::played_text(id).into()))
                .await
                .unwrap();
            return;
        }
    }
}

/// The reply played out: tell the server so 记忆 commits, as the client does.
async fn playback(socket: &mut Socket) -> Vec<u8> {
    let pcm = timeout(Duration::from_secs(3), next_binary(socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback");
    ack_playback(socket).await;
    pcm
}

#[tokio::test]
async fn same_session_second_utterance_uses_the_prior_turn() {
    let bound = server::bind(remembering(), memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket, FIRST_SAMPLE).await;
    let _first = playback(&mut socket).await;

    say(&mut socket, SECOND_SAMPLE).await;
    let second = playback(&mut socket).await;
    assert_eq!(second, memory_pcm());

    bound.shutdown().await;
}

#[tokio::test]
async fn new_connection_still_remembers_the_previous_session() {
    let bound = server::bind(remembering(), memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut first = open(bound.local_addr).await;

    say(&mut first, FIRST_SAMPLE).await;
    let _opened = playback(&mut first).await;
    say(&mut first, SECOND_SAMPLE).await;
    let remembered = playback(&mut first).await;
    assert_eq!(remembered, memory_pcm());
    first.close(None).await.unwrap();

    let mut second = open(bound.local_addr).await;
    say(&mut second, SECOND_SAMPLE).await;
    let fresh = playback(&mut second).await;
    assert_eq!(fresh, memory_pcm());

    bound.shutdown().await;
}

#[tokio::test]
async fn restarted_server_still_remembers_the_previous_session() {
    let dir = memory_dir();
    let bound = server::bind(remembering(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut first = open(bound.local_addr).await;

    say(&mut first, FIRST_SAMPLE).await;
    let _opened = playback(&mut first).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    bound.shutdown().await;

    let bound = server::bind(remembering(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut second = open(bound.local_addr).await;
    say(&mut second, SECOND_SAMPLE).await;
    let fresh = playback(&mut second).await;
    assert_eq!(fresh, memory_pcm());

    bound.shutdown().await;
}

/// A new data directory gets the SQLite store, and a restart reads the same
/// acknowledged turn back before an explicit 遗忘 removes every row.
#[tokio::test]
async fn a_new_session_store_is_sqlite_and_a_restart_keeps_the_confirmed_turn() {
    let dir = memory_dir();
    let bound = server::bind(remembering(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut first = open(bound.local_addr).await;
    say(&mut first, FIRST_SAMPLE).await;
    let _ = playback(&mut first).await;
    // The ACK commit is asynchronous; give it the same bound other tests use.
    tokio::time::sleep(Duration::from_millis(300)).await;
    bound.shutdown().await;

    assert!(
        dir.join("memory.sqlite3").is_file(),
        "a fresh directory stores memory as SQLite"
    );
    assert!(
        !dir.join("memory.json").exists(),
        "no JSON document shadows the SQLite store"
    );
    let stored = support::turns(&dir);
    assert_eq!(stored.len(), 1, "the acknowledged turn is stored once");
    assert_eq!(stored[0].heard, FIRST_TRANSCRIPT);
    assert_eq!(stored[0].reply, FIRST_REPLY);

    // The restarted server answers from the stored source; then an explicit
    // 遗忘 removes it from the same store.
    let mut forgetting = remembering();
    forgetting.complete = Arc::new(|transcript, view| {
        let memory = view.memory();
        Box::pin(futures::stream::once(async move {
            if transcript == SECOND_TRANSCRIPT
                && view
                    .recent
                    .iter()
                    .any(|turn| turn.heard == FIRST_TRANSCRIPT && turn.reply == FIRST_REPLY)
            {
                memory
                    .call(serde_json::json!({"action":"forget","source_ids":["source-1"]}))
                    .await?;
            }
            Ok(MEMORY_REPLY.to_owned().into())
        })) as CompletionStream
    });
    let bound = server::bind(forgetting, &dir, "127.0.0.1:0").await.unwrap();
    let mut second = open(bound.local_addr).await;
    say(&mut second, SECOND_SAMPLE).await;
    assert_eq!(playback(&mut second).await, memory_pcm());
    bound.shutdown().await;
    let remaining = support::turns(&dir);
    assert!(
        remaining.iter().all(|turn| turn.heard != FIRST_TRANSCRIPT),
        "the forgotten source and its segments are gone: {remaining:?}"
    );
    assert!(
        !remaining
            .iter()
            .any(|turn| turn.reply.contains(FIRST_REPLY)),
        "no reply from the forgotten source survives: {remaining:?}"
    );
    assert!(
        support::observed_source_ids(&dir).is_empty(),
        "nothing still claims the forgotten source"
    );
    std::fs::remove_dir_all(dir).unwrap();
}

fn memory_dir() -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ursa-memory-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[tokio::test]
async fn interrupted_final_transcript_is_recalled_once_before_any_answer() {
    let entered = Arc::new(tokio::sync::Notify::new());
    let called = entered.clone();
    let mut doubles = remembering();
    doubles.complete = Arc::new(move |transcript, view| {
        if transcript == FIRST_TRANSCRIPT {
            called.notify_one();
            return Box::pin(futures::stream::pending()) as CompletionStream;
        }
        Box::pin(futures::stream::once(async move {
            assert_eq!(transcript, SECOND_TRANSCRIPT);
            assert_eq!(
                view.recent
                    .iter()
                    .filter(|turn| turn.heard == FIRST_TRANSCRIPT)
                    .count(),
                1
            );
            assert!(
                view.recent
                    .iter()
                    .all(|turn| turn.heard != SECOND_TRANSCRIPT)
            );
            let source = view
                .recent_sources
                .iter()
                .find(|source| source.heard == FIRST_TRANSCRIPT)
                .unwrap();
            assert!(source.reply.is_empty());
            let recalled = view
                .memory()
                .call(serde_json::json!({"action":"recall","source_ids":[source.id]}))
                .await
                .unwrap();
            assert_eq!(recalled["sources"][0]["heard"], FIRST_TRANSCRIPT);
            assert_eq!(recalled["sources"][0]["state"], "interrupted");
            Ok(MEMORY_REPLY.to_string().into())
        })) as CompletionStream
    });
    let bound = server::bind(doubles, memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket, FIRST_SAMPLE).await;
    timeout(Duration::from_secs(3), entered.notified())
        .await
        .unwrap();
    socket
        .send(Message::Text(protocol::INTERRUPT_TEXT.into()))
        .await
        .unwrap();
    say(&mut socket, SECOND_SAMPLE).await;
    socket
        .send(Message::Text(protocol::FINISH_TEXT.into()))
        .await
        .unwrap();
    assert_eq!(playback(&mut socket).await, memory_pcm());
    bound.shutdown().await;
}

#[tokio::test]
async fn final_input_survives_failure_disconnect_and_process_restart() {
    for scenario in ["failed", "disconnected", "restarted"] {
        let dir = memory_dir();
        let (sent, mut received) = tokio::sync::mpsc::unbounded_channel();
        let mut doubles = remembering();
        doubles.complete = Arc::new(move |_, view| {
            sent.send(view).unwrap();
            if scenario == "failed" {
                Box::pin(futures::stream::once(async {
                    Err("model unavailable".to_string())
                })) as CompletionStream
            } else {
                Box::pin(futures::stream::pending()) as CompletionStream
            }
        });
        let bound = server::bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
        let mut socket = open(bound.local_addr).await;
        say(&mut socket, FIRST_SAMPLE).await;
        let initial = timeout(Duration::from_secs(3), received.recv())
            .await
            .unwrap()
            .unwrap();
        let ids = initial.memory().call(serde_json::json!({"action":"recall","query":FIRST_TRANSCRIPT,"include_all_ids":true})).await.unwrap();
        let source_id = ids["matching_source_ids"][0].as_str().unwrap().to_owned();
        if scenario == "failed" {
            timeout(Duration::from_secs(3), async {
                loop {
                    let message = socket.next().await.unwrap().unwrap();
                    if matches!(message, Message::Text(text) if text == protocol::clear_text()) {
                        break;
                    }
                }
            })
            .await
            .unwrap();
            bound.shutdown().await;
        } else if scenario == "disconnected" {
            socket.close(None).await.unwrap();
            timeout(Duration::from_secs(3), async {
                while socket.next().await.is_some() {}
            })
            .await
            .unwrap();
            bound.shutdown().await;
        } else {
            drop(bound);
            timeout(Duration::from_secs(3), async {
                while let Some(Ok(_)) = socket.next().await {}
            })
            .await
            .unwrap();
        }
        let mut doubles = remembering();
        doubles.complete = Arc::new(move |transcript, view| {
            let source_id = source_id.clone();
            Box::pin(futures::stream::once(async move {
                assert_eq!(transcript, SECOND_TRANSCRIPT);
                assert_eq!(
                    view.recent
                        .iter()
                        .filter(|turn| turn.heard == FIRST_TRANSCRIPT)
                        .count(),
                    1
                );
                assert!(
                    view.recent
                        .iter()
                        .all(|turn| turn.heard != SECOND_TRANSCRIPT)
                );
                let recalled = view
                    .memory()
                    .call(serde_json::json!({"action":"recall","source_ids":[source_id]}))
                    .await
                    .unwrap();
                assert_eq!(recalled["sources"][0]["heard"], FIRST_TRANSCRIPT);
                assert_eq!(recalled["sources"][0]["reply"], "");
                let state = recalled["sources"][0]["state"].as_str().unwrap();
                if scenario == "restarted" {
                    assert!(["restarted", "disconnected"].contains(&state));
                } else {
                    assert_eq!(state, scenario);
                }
                Ok(MEMORY_REPLY.to_owned().into())
            })) as CompletionStream
        });
        let bound = server::bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
        let mut socket = open(bound.local_addr).await;
        say(&mut socket, SECOND_SAMPLE).await;
        assert_eq!(playback(&mut socket).await, memory_pcm());
        bound.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn schema_two_source_identity_and_observation_associations_survive_upgrade() {
    let dir = memory_dir();
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("memory.json"), serde_json::json!({
        "schema_version":2,"next_id":19,"generation":4,
        "sources":[{"id":"source-7","at_ms":1234,"heard":FIRST_TRANSCRIPT,"reply":FIRST_REPLY}],
        "observed":["source-7"],
        "observations":[{"id":"observation-18","text":"The user asked about gate seven.","kind":"question","source_ids":["source-7"],"at_ms":1234}],
        "reflection":"Gate seven was discussed.","profile_sources":["source-7"],"profile_commit":null
    }).to_string()).unwrap();
    let mut doubles = remembering();
    doubles.complete = Arc::new(|_, view| {
        Box::pin(futures::stream::once(async move {
            let recalled = view
                .memory()
                .call(serde_json::json!({"action":"recall","source_ids":["source-7"]}))
                .await
                .unwrap();
            assert_eq!(recalled["sources"][0]["heard"], FIRST_TRANSCRIPT);
            assert_eq!(recalled["sources"][0]["reply"], FIRST_REPLY);
            assert_eq!(recalled["sources"][0]["at_ms"], 1234);
            assert_eq!(recalled["sources"][0]["state"], "completed");
            assert_eq!(recalled["observations"][0]["id"], "observation-18");
            assert_eq!(recalled["observations"][0]["source_ids"][0], "source-7");
            Ok(MEMORY_REPLY.to_owned().into())
        })) as CompletionStream
    });
    let bound = server::bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket, SECOND_SAMPLE).await;
    assert_eq!(playback(&mut socket).await, memory_pcm());
    bound.shutdown().await;
    let bound = server::bind(remembering(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket, SECOND_SAMPLE).await;
    assert_eq!(playback(&mut socket).await, memory_pcm());
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn incompatible_or_damaged_memory_is_reported_without_replacing_data() {
    for original in [
        "{broken memory",
        r#"{"schema_version":1,"sources":[{"id":"original"}]}"#,
        r#"{"schema_version":2,"next_id":2,"generation":0,"sources":[{"id":"source-1","at_ms":1,"heard":"keep me","reply":"yes"}],"observed":["missing"],"observations":[],"reflection":"","profile_sources":[],"profile_commit":null}"#,
    ] {
        let dir = memory_dir();
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("memory.json"), original).unwrap();
        let result = server::bind(remembering(), &dir, "127.0.0.1:0").await;
        assert!(result.is_err(), "invalid memory must fail startup");
        assert_eq!(
            std::fs::read_to_string(dir.join("memory.json")).unwrap(),
            original
        );
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn first_confirmed_segment_survives_interrupt_with_later_audio_queued() {
    let mut doubles = remembering();
    doubles.complete = Arc::new(|transcript, view| {
        if transcript == FIRST_TRANSCRIPT {
            assert_eq!(
                view.write(server::TextTarget::Persona, "premature persona"),
                server::WriteOutcome::Staged
            );
            return Box::pin(futures::stream::iter([Ok(
                "First sentence. Second sentence.".into(),
            )])) as CompletionStream;
        }
        Box::pin(futures::stream::once(async move {
            let original = view
                .recent_sources
                .iter()
                .find(|source| source.heard == FIRST_TRANSCRIPT)
                .unwrap();
            assert_eq!(original.reply, "First sentence.Second sentence.");
            let recalled = view
                .memory()
                .call(serde_json::json!({"action":"recall","source_ids":[original.id]}))
                .await
                .unwrap();
            // Spec story 14: the second announced fragment's ordered late
            // ACK records heard text in the interrupted original source.
            assert_eq!(
                recalled["sources"][0]["reply"],
                "First sentence.Second sentence."
            );
            assert_eq!(
                recalled["sources"][0]["segments"].as_array().unwrap().len(),
                2
            );
            assert_eq!(recalled["sources"][0]["state"], "interrupted");
            assert!(
                view.persona.is_empty(),
                "segment confirmation committed a staged persona"
            );
            Ok(MEMORY_REPLY.into())
        })) as CompletionStream
    });
    let bound = server::bind(doubles, memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket, FIRST_SAMPLE).await;
    let mut segments = Vec::new();
    let mut frames = 0;
    timeout(Duration::from_secs(3), async {
        while frames < 2 || segments.len() < 2 {
            match socket.next().await.unwrap().unwrap() {
                Message::Binary(_) => frames += 1,
                Message::Text(text) => {
                    if let Some(id) = protocol::parse_segment_end(&text) {
                        segments.push(id);
                    }
                }
                _ => {}
            }
        }
    })
    .await
    .unwrap();
    let first_id = segments[0];
    socket
        .send(Message::Text(protocol::played_text(first_id).into()))
        .await
        .unwrap();
    socket
        .send(Message::Text(protocol::played_text(first_id).into()))
        .await
        .unwrap();
    // Both ordered events are readable together: the ACK can win select
    // before the cancellation wake has moved the already-announced segment.
    socket
        .feed(Message::Text(protocol::INTERRUPT_TEXT.into()))
        .await
        .unwrap();
    socket
        .feed(Message::Text(protocol::played_text(segments[1]).into()))
        .await
        .unwrap();
    socket.flush().await.unwrap();
    say(&mut socket, SECOND_SAMPLE).await;
    socket
        .send(Message::Text(protocol::FINISH_TEXT.into()))
        .await
        .unwrap();
    assert_eq!(playback(&mut socket).await, memory_pcm());
    bound.shutdown().await;
}

#[tokio::test]
async fn voice_interruption_preserves_the_new_answer_and_whole_confirmation() {
    for trial in 0..16 {
        let mut doubles = remembering();
        let replies = Arc::new(AtomicU64::new(0));
        doubles.complete = Arc::new(move |transcript, view| {
            let text = if transcript == FIRST_TRANSCRIPT {
                assert_eq!(
                    view.write(server::TextTarget::Persona, "old unconfirmed persona"),
                    server::WriteOutcome::Staged
                );
                "Old sentence."
            } else if replies.fetch_add(1, Ordering::SeqCst) == 0 {
                assert_eq!(
                    view.write(server::TextTarget::Persona, "new confirmed persona"),
                    server::WriteOutcome::Staged
                );
                "New sentence."
            } else {
                assert_eq!(
                    view.persona, "new confirmed persona",
                    "trial {trial}: a stale wake discarded new completion authority"
                );
                MEMORY_REPLY
            };
            Box::pin(futures::stream::iter([Ok(text.to_owned().into())])) as CompletionStream
        });
        let dir = memory_dir();
        let bound = server::bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
        let mut socket = open(bound.local_addr).await;
        say(&mut socket, FIRST_SAMPLE).await;
        // The old answer is delivered but not confirmed. New voice, not a
        // button handshake waiting for clear, cancels it in the pipeline.
        timeout(Duration::from_secs(3), async {
            loop {
                if let Message::Text(text) = socket.next().await.unwrap().unwrap()
                    && protocol::parse_audio_end(&text).is_some()
                {
                    break;
                }
            }
        })
        .await
        .unwrap();
        say(&mut socket, SECOND_SAMPLE).await;
        let mut new_audio = false;
        let id = timeout(Duration::from_secs(3), async {
            loop {
                match socket.next().await.unwrap().unwrap() {
                    Message::Binary(_) => new_audio = true,
                    Message::Text(text) => {
                        assert!(
                            !(new_audio && text.trim() == protocol::clear_text()),
                            "trial {trial}: cancellation wake cleared new audio"
                        );
                        if let Some(id) = protocol::parse_audio_end(&text) {
                            break id;
                        }
                    }
                    _ => {}
                }
            }
        })
        .await
        .unwrap();
        assert!(new_audio);
        socket
            .send(Message::Text(protocol::played_text(id).into()))
            .await
            .unwrap();
        // Allow any already-ready cancellation wake to be consumed while there
        // is no new input that could authorize a further clear.
        while let Ok(Some(message)) = timeout(Duration::from_millis(30), socket.next()).await {
            if let Message::Text(text) = message.unwrap() {
                assert_ne!(
                    text.trim(),
                    protocol::clear_text(),
                    "trial {trial}: delayed wake after new audio_end"
                );
            }
        }
        say(&mut socket, SECOND_SAMPLE).await;
        assert_eq!(playback(&mut socket).await, memory_pcm());
        bound.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn ordinary_maintenance_observes_one_completed_snapshot_after_all_segments() {
    let (observed, mut snapshots) = tokio::sync::mpsc::unbounded_channel();
    let (sent, mut views) = tokio::sync::mpsc::unbounded_channel();
    let mut doubles = remembering();
    doubles.complete = Arc::new(move |_, view| {
        sent.send(view).unwrap();
        Box::pin(futures::stream::iter([
            Ok(server::CompletionEvent::Text("First sentence.".into())),
            Ok(server::CompletionEvent::Boundary),
            Ok(server::CompletionEvent::Text("Second sentence.".into())),
            Ok(server::CompletionEvent::Boundary),
        ])) as CompletionStream
    });
    doubles.summarize = Summarize::unmeasured(sync4(
        move |previous: Option<String>, turns: Vec<server::FinishedTurn>, _, _| {
            let snapshot = serde_json::from_str::<serde_json::Value>(&previous.unwrap()).unwrap();
            assert_eq!(turns.len(), 1);
            assert_eq!(turns[0].heard, FIRST_TRANSCRIPT);
            observed.send(snapshot).unwrap();
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        },
    ));
    let bound =
        server::bind_with_options(doubles, memory_dir(), "127.0.0.1:0", observing_options())
            .await
            .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket, FIRST_SAMPLE).await;
    let view = timeout(Duration::from_secs(3), views.recv())
        .await
        .unwrap()
        .unwrap();
    let (segments, final_id) = timeout(Duration::from_secs(3), async {
        let mut segments = Vec::new();
        loop {
            if let Message::Text(text) = socket.next().await.unwrap().unwrap() {
                if let Some(id) = protocol::parse_segment_end(&text) {
                    segments.push(id);
                }
                if let Some(id) = protocol::parse_audio_end(&text) {
                    break (segments, id);
                }
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(segments.len(), 2);
    for id in segments {
        socket
            .send(Message::Text(protocol::played_text(id).into()))
            .await
            .unwrap();
        socket.send(Message::Ping(vec![7].into())).await.unwrap();
        timeout(Duration::from_secs(3), async {
            while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
        })
        .await
        .unwrap();
        assert!(
            timeout(Duration::from_millis(80), snapshots.recv())
                .await
                .is_err(),
            "ordinary maintenance started before the final playback confirmation"
        );
    }
    socket
        .send(Message::Text(protocol::played_text(final_id).into()))
        .await
        .unwrap();
    let snapshot = timeout(Duration::from_secs(3), snapshots.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(snapshot["sources"].as_array().unwrap().len(), 1);
    assert_eq!(snapshot["sources"][0]["heard"], FIRST_TRANSCRIPT);
    assert_eq!(
        snapshot["sources"][0]["reply"],
        "First sentence.Second sentence."
    );
    assert_eq!(
        snapshot["sources"][0]["segments"].as_array().unwrap().len(),
        2
    );
    assert_eq!(snapshot["sources"][0]["state"], "completed");
    view.memory()
        .call(serde_json::json!({"action":"compact","budget":0}))
        .await
        .unwrap();
    assert!(
        timeout(Duration::from_millis(80), snapshots.recv())
            .await
            .is_err(),
        "a short completed source was summarized more than once"
    );
    bound.shutdown().await;
}

#[tokio::test]
async fn forced_observation_of_a_played_segment_cannot_cover_later_completion_state() {
    let (observed, mut snapshots) = tokio::sync::mpsc::unbounded_channel();
    let release = Arc::new(tokio::sync::Notify::new());
    let released = release.clone();
    let calls = Arc::new(AtomicU64::new(0));
    let mut doubles = remembering();
    let (sent, mut views) = tokio::sync::mpsc::unbounded_channel();
    doubles.complete = Arc::new(move |_, view| {
        sent.send(view).unwrap();
        Box::pin(futures::stream::iter([Ok(FIRST_REPLY.into())])) as CompletionStream
    });
    doubles.summarize = Summarize::unmeasured(Arc::new(move |previous, _, _, _| {
        let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
        let released = released.clone();
        let observed = observed.clone();
        Box::pin(async move {
            let snapshot = serde_json::from_str::<serde_json::Value>(&previous.unwrap()).unwrap();
            observed.send(snapshot.clone()).unwrap();
            if first {
                released.notified().await;
            }
            Ok(serde_json::json!({"observations":[{"text":snapshot["sources"][0]["state"],"kind":"fact","source_ids":[snapshot["sources"][0]["id"]]}],"profile":null,"reflection":""}).to_string())
        })
    }));
    let bound = server::bind(doubles, memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket, FIRST_SAMPLE).await;
    let view = timeout(Duration::from_secs(3), views.recv())
        .await
        .unwrap()
        .unwrap();
    let (segment, final_id) = timeout(Duration::from_secs(3), async {
        let mut segment = None;
        loop {
            if let Message::Text(text) = socket.next().await.unwrap().unwrap() {
                if let Some(id) = protocol::parse_segment_end(&text) {
                    segment = Some(id);
                }
                if let Some(id) = protocol::parse_audio_end(&text) {
                    break (segment.unwrap(), id);
                }
            }
        }
    })
    .await
    .unwrap();
    socket
        .send(Message::Text(protocol::played_text(segment).into()))
        .await
        .unwrap();
    socket.send(Message::Ping(vec![6].into())).await.unwrap();
    timeout(Duration::from_secs(3), async {
        while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
    })
    .await
    .unwrap();
    let tools = view.memory().clone();
    let compact = tokio::spawn(async move {
        tools
            .call(serde_json::json!({"action":"compact","budget":0}))
            .await
    });
    let old = timeout(Duration::from_secs(3), snapshots.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(old["sources"][0]["state"], "in_progress");
    socket
        .send(Message::Text(protocol::played_text(final_id).into()))
        .await
        .unwrap();
    // A ping response orders the final confirmation before releasing maintenance.
    socket.send(Message::Ping(vec![7].into())).await.unwrap();
    timeout(Duration::from_secs(3), async {
        while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
    })
    .await
    .unwrap();
    release.notify_one();
    let new = timeout(Duration::from_secs(3), snapshots.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(new["sources"][0]["id"], old["sources"][0]["id"]);
    assert_eq!(new["sources"][0]["reply"], FIRST_REPLY);
    assert_eq!(new["sources"][0]["state"], "completed");
    timeout(Duration::from_secs(3), compact)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let recalled = view
        .memory()
        .call(serde_json::json!({"action":"recall","source_ids":[old["sources"][0]["id"]]}))
        .await
        .unwrap();
    let observations = recalled["observations"].as_array().unwrap();
    assert_eq!(observations.len(), 1);
    assert_eq!(observations[0]["text"], "completed");
    bound.shutdown().await;
}

#[tokio::test]
async fn forgetting_input_before_delayed_segment_confirmation_cannot_restore_it() {
    let (sent, mut views) = tokio::sync::mpsc::unbounded_channel();
    let mut doubles = remembering();
    doubles.complete = Arc::new(move |transcript, view| {
        if transcript == FIRST_TRANSCRIPT {
            sent.send(view).unwrap();
            return Box::pin(
                futures::stream::iter([
                    Ok(server::CompletionEvent::Text(
                        "Unconfirmed sentence.".into(),
                    )),
                    Ok(server::CompletionEvent::Boundary),
                ])
                .chain(futures::stream::pending()),
            ) as CompletionStream;
        }
        Box::pin(futures::stream::once(async move {
            assert!(
                view.recent
                    .iter()
                    .all(|turn| turn.heard != FIRST_TRANSCRIPT)
            );
            let recalled = view
                .memory()
                .call(serde_json::json!({"action":"recall","query":FIRST_TRANSCRIPT}))
                .await
                .unwrap();
            assert_eq!(recalled["total_matches"], 0);
            Ok(MEMORY_REPLY.into())
        })) as CompletionStream
    });
    let bound = server::bind(doubles, memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket, FIRST_SAMPLE).await;
    let view = timeout(Duration::from_secs(3), views.recv())
        .await
        .unwrap()
        .unwrap();
    let segment_id = timeout(Duration::from_secs(3), async {
        loop {
            if let Message::Text(text) = socket.next().await.unwrap().unwrap()
                && let Some(id) = protocol::parse_segment_end(&text)
            {
                break id;
            }
        }
    })
    .await
    .unwrap();
    let ids = view
        .memory()
        .call(
            serde_json::json!({"action":"recall","query":FIRST_TRANSCRIPT,"include_all_ids":true}),
        )
        .await
        .unwrap();
    view.memory()
        .call(serde_json::json!({"action":"forget","source_ids":ids["matching_source_ids"]}))
        .await
        .unwrap();
    socket
        .send(Message::Text(protocol::played_text(segment_id).into()))
        .await
        .unwrap();
    socket
        .send(Message::Text(protocol::INTERRUPT_TEXT.into()))
        .await
        .unwrap();
    say(&mut socket, SECOND_SAMPLE).await;
    socket
        .send(Message::Text(protocol::FINISH_TEXT.into()))
        .await
        .unwrap();
    assert_eq!(playback(&mut socket).await, memory_pcm());
    bound.shutdown().await;
}
