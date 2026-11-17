//! Acknowledged memory behavior through the real WebSocket playback boundary.
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::json;
use server::{ONSET_SPEECH, STOP_SILENCE, SessionDoubles, Summarize, sync1, sync3, sync4};
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

mod support;

const FACT: &str = "My cat is Miso.";
const ASK: &str = "What is my cat's name?";
const FORGET: &str = "Forget my cat's name.";
const ANSWER: &str = "Your cat is Miso.";

/// The 观察 cadence these samples need. Every turn here is one or two short
/// sentences, so the thresholds are scaled down to what one turn reaches: each
/// test checks 记忆 behavior instead of the 6k 观察 interval.
fn observing_budget() -> server::MemoryBudget {
    server::MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 1,
        ..server::MemoryBudget::default()
    }
}

fn observing_options() -> server::SessionOptions {
    server::SessionOptions {
        memory_budget: Some(observing_budget()),
        ..server::SessionOptions::default()
    }
}

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// Bind the current text combination with the fixture's 记忆 budget.
async fn legacy_bind(
    doubles: SessionDoubles,
    dir: impl AsRef<std::path::Path>,
    addr: &str,
) -> std::io::Result<server::BoundSession> {
    server::bind_with_options(doubles, dir, addr, server::SessionOptions::default()).await
}

fn doubles(script: Vec<String>, hold: Option<(Arc<Notify>, Arc<Notify>)>) -> SessionDoubles {
    let step = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |_| {
            Ok(script
                .get(step.fetch_add(1, Ordering::SeqCst))
                .cloned()
                .unwrap_or_else(|| ASK.into()))
        }),
        complete: Arc::new(|heard, view| {
            Box::pin(futures::stream::once(async move {
                if heard.starts_with("filler") {
                    // Exercise token pressure without thousands of separately paced audio segments.
                    return Ok("Unrelated scenery ".repeat(2_000).into());
                }
                if heard == FACT {
                    return Ok("I will remember.".into());
                }
                let result = view
                    .memory()
                    .call(json!({"action":"recall","query":"Miso"}))
                    .await?;
                let sources = result["sources"].as_array().ok_or("missing sources")?;
                if heard == FORGET {
                    let matching = view
                        .memory()
                        .call(json!({"action":"recall","query":"Miso","include_all_ids":true}))
                        .await?;
                    let ids = matching["matching_source_ids"].clone();
                    view.write(server::TextTarget::Profile, "My cat is Miso.");
                    view.memory().call(json!({"action":"forget","source_ids":ids,"expected_profile":view.profile,"profile":""})).await?;
                    if view.write(server::TextTarget::Profile, "My cat is Miso.")
                        != server::WriteOutcome::Stale
                    {
                        return Err("a stale writer was accepted after deletion".into());
                    }
                    return Ok("Forgot.".into());
                }
                let remembered = sources.iter().any(|source| {
                    source["heard"]
                        .as_str()
                        .is_some_and(|text| text.contains("Miso"))
                        || source["reply"]
                            .as_str()
                            .is_some_and(|text| text.contains("Miso"))
                }) || view.profile.contains("Miso")
                    || view
                        .summary
                        .as_deref()
                        .is_some_and(|text| text.contains("Miso"));
                Ok(if remembered {
                    ANSWER.into()
                } else {
                    "I do not remember.".into()
                })
            }))
        }),
        synthesize: sync3(|text: String, _, _| {
            Ok(vec![
                match text.as_str() {
                    ANSWER => 0x3333,
                    "I do not remember." => 0x4444,
                    "Forgot." => 0x5555,
                    _ => 0x2222,
                };
                320
            ])
        }),
        summarize: if let Some((started, release)) = hold {
            Summarize::unmeasured(Arc::new(move |previous, _, _, _| {
                let started = started.clone();
                let release = release.clone();
                Box::pin(async move {
                    started.notify_one();
                    release.notified().await;
                    let envelope: serde_json::Value =
                        serde_json::from_str(previous.as_deref().unwrap()).unwrap();
                    Ok(json!({"reflection":"The user's cat is Miso.","observations":[{"text":"The user's cat is Miso.","kind":"fact","source_ids":[envelope["sources"][0]["id"].clone()],"at_ms":0,"supersedes":[]}],"profile":"My cat is Miso."}).to_string())
                })
            }))
        } else {
            Summarize::unmeasured(sync4(|_, _, _, _| {
                Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
            }))
        },
    }
}

fn memory_dir() -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "ursa-archive-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ))
}
async fn open(addr: SocketAddr) -> Socket {
    tokio_tungstenite::connect_async(format!("ws://{addr}"))
        .await
        .unwrap()
        .0
}
async fn say(socket: &mut Socket) {
    for (sample, frames) in [
        (9000i16, ONSET_SPEECH.as_millis() / 20),
        (0, STOP_SILENCE.as_millis() / 20),
    ] {
        let bytes: Vec<u8> = std::iter::repeat_n(sample.to_le_bytes(), 320)
            .flatten()
            .collect();
        for _ in 0..frames {
            socket
                .send(Message::Binary(bytes.clone().into()))
                .await
                .unwrap();
        }
    }
}
async fn playback(socket: &mut Socket) -> Vec<u8> {
    timeout(Duration::from_secs(4), async {
        let mut pcm = Vec::new();
        while let Some(message) = socket.next().await {
            match message.unwrap() {
                Message::Binary(bytes) => pcm.extend_from_slice(&bytes),
                Message::Text(text) => {
                    if let Some(id) = protocol::parse_audio_end(&text) {
                        socket
                            .send(Message::Text(protocol::played_text(id).into()))
                            .await
                            .unwrap();
                        return pcm;
                    }
                }
                _ => {}
            }
        }
        panic!("socket closed before playback");
    })
    .await
    .expect("playback stalled")
}
fn pcm(sample: i16) -> Vec<u8> {
    std::iter::repeat_n(sample.to_le_bytes(), 320)
        .flatten()
        .collect()
}

#[tokio::test]
async fn source_recall_answers_from_heard_after_recent_eviction_and_restart() {
    let dir = memory_dir();
    let bound = legacy_bind(
        doubles(
            vec![
                FACT.into(),
                "filler one".into(),
                "filler two".into(),
                "filler three".into(),
            ],
            None,
        ),
        &dir,
        "127.0.0.1:0",
    )
    .await
    .unwrap();
    let mut socket = open(bound.local_addr).await;
    for _ in 0..4 {
        say(&mut socket).await;
        playback(&mut socket).await;
    }
    socket.close(None).await.unwrap();
    bound.shutdown().await;
    let bound = legacy_bind(doubles(vec![ASK.into()], None), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;
    assert_eq!(playback(&mut socket).await, pcm(0x3333));
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

/// T6: two acknowledged short turns stay below the production 6k 观察 interval.
/// They must cost no maintenance call and still answer from the stored 原话.
#[tokio::test]
async fn short_turns_wait_for_the_observation_interval_instead_of_calling_per_turn() {
    let calls = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&calls);
    let mut adapter = doubles(vec![FACT.into(), ASK.into()], None);
    adapter.summarize = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })
    }));
    let dir = memory_dir();
    let bound = legacy_bind(adapter, &dir, "127.0.0.1:0").await.unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;
    playback(&mut socket).await;
    say(&mut socket).await;
    assert_eq!(
        playback(&mut socket).await,
        pcm(0x3333),
        "the stored 原话 answers before its 观察 is activated"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "short acknowledged turns spend no 观察 call"
    );
    assert!(
        support::observed_source_ids(&dir).is_empty(),
        "both short turns still wait for 观察"
    );
    assert_eq!(
        support::source_count(&dir),
        2,
        "both turns stay stored exactly once"
    );
    socket.close(None).await.unwrap();
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn forget_during_observation_call_cannot_return_from_background_or_playback_writes() {
    let dir = memory_dir();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let bound = server::bind_with_options(
        doubles(
            vec![FACT.into(), ASK.into(), FORGET.into(), ASK.into()],
            Some((started.clone(), release.clone())),
        ),
        &dir,
        "127.0.0.1:0",
        observing_options(),
    )
    .await
    .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;
    playback(&mut socket).await;
    timeout(Duration::from_secs(2), started.notified())
        .await
        .unwrap();
    say(&mut socket).await;
    assert_eq!(playback(&mut socket).await, pcm(0x3333));
    say(&mut socket).await;
    assert_eq!(playback(&mut socket).await, pcm(0x5555));
    release.notify_waiters();
    say(&mut socket).await;
    assert_eq!(playback(&mut socket).await, pcm(0x4444));
    socket.close(None).await.unwrap();
    bound.shutdown().await;
    let bound = legacy_bind(doubles(vec![ASK.into()], None), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;
    assert_eq!(playback(&mut socket).await, pcm(0x4444));
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}
