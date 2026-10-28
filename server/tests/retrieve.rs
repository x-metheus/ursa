//! Acknowledged memory behavior through the real WebSocket playback boundary.
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::json;
use server::{ONSET_SPEECH, STOP_SILENCE, SessionDoubles, sync1, sync3, sync4};
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const FACT: &str = "My cat is Miso.";
const ASK: &str = "What is my cat's name?";
const FORGET: &str = "Forget my cat's name.";
const ANSWER: &str = "Your cat is Miso.";
type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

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
                    return Ok("Unrelated scenery. ".repeat(400).into());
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
            Arc::new(move |previous, _, _, _| {
                let started = started.clone();
                let release = release.clone();
                Box::pin(async move {
                    started.notify_one();
                    release.notified().await;
                    let envelope: serde_json::Value =
                        serde_json::from_str(previous.as_deref().unwrap()).unwrap();
                    Ok(json!({"reflection":"The user's cat is Miso.","observations":[{"text":"The user's cat is Miso.","kind":"fact","source_ids":[envelope["sources"][0]["id"].clone()],"at_ms":0,"supersedes":[]}],"profile":"My cat is Miso."}).to_string())
                })
            })
        } else {
            sync4(|_, _, _, _| {
                Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
            })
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
    let bound = server::bind(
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
    let bound = server::bind(doubles(vec![ASK.into()], None), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;
    assert_eq!(playback(&mut socket).await, pcm(0x3333));
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn forget_during_observation_call_cannot_return_from_background_or_playback_writes() {
    let dir = memory_dir();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let bound = server::bind(
        doubles(
            vec![FACT.into(), ASK.into(), FORGET.into(), ASK.into()],
            Some((started.clone(), release.clone())),
        ),
        &dir,
        "127.0.0.1:0",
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
    let bound = server::bind(doubles(vec![ASK.into()], None), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;
    assert_eq!(playback(&mut socket).await, pcm(0x4444));
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn corrected_observation_replaces_prior_claim_by_observation_id_after_restart() {
    const CORRECTION: &str = "Correction: my cat is Nori.";
    let dir = memory_dir();
    for (step, heard) in [FACT, CORRECTION, ASK, ASK].into_iter().enumerate() {
        let mut adapter = doubles(vec![heard.to_owned()], None);
        let extraction_started = Arc::new(Notify::new());
        let extraction_signal = extraction_started.clone();
        adapter.complete = Arc::new(move |heard, view| {
            Box::pin(futures::stream::once(async move {
                if heard != ASK {
                    return Ok("Understood.".to_owned().into());
                }
                let recalled = view
                    .memory()
                    .call(json!({"action":"recall","query":"cat"}))
                    .await?;
                let observations = recalled["observations"]
                    .as_array()
                    .ok_or("missing observations")?;
                let current_count = observations
                    .iter()
                    .filter(|observation| observation["kind"] == "correction")
                    .count();
                let has_old_claim = observations.iter().any(|observation| {
                    observation["text"]
                        .as_str()
                        .is_some_and(|text| text.contains("Miso"))
                });
                let replay_saved = step < 3 || view.profile.contains("Likes tea.");
                Ok(
                    if current_count == 1
                        && !has_old_claim
                        && replay_saved
                        && view.profile.contains("Nori")
                    {
                        "Your cat is Nori.".into()
                    } else {
                        "The correction was not retained.".into()
                    },
                )
            }))
        });
        adapter.synthesize = sync3(|text: String, _, _| {
            Ok(vec![
                if text == "Your cat is Nori." {
                    0x6666
                } else {
                    0x2222
                };
                320
            ])
        });
        adapter.summarize = sync4(
            move |previous: Option<String>,
                  _: Vec<server::FinishedTurn>,
                  _: String,
                  profile: String| {
                extraction_signal.notify_one();
                let envelope: serde_json::Value =
                    serde_json::from_str(previous.as_deref().unwrap()).unwrap();
                let mut observations = Vec::new();
                let mut updated_profile = profile;
                for source in envelope["sources"].as_array().unwrap() {
                    let heard = source["heard"].as_str().unwrap();
                    if heard == ASK {
                        observations
                            .extend(envelope["observations"].as_array().unwrap().iter().cloned());
                        updated_profile = "The cat is Nori. Likes tea.".to_owned();
                        continue;
                    }
                    if heard != FACT && heard != CORRECTION {
                        continue;
                    }
                    let correction = heard == CORRECTION;
                    let supersedes: Vec<_> = if correction {
                        envelope["observations"]
                            .as_array()
                            .unwrap()
                            .iter()
                            .map(|old| old["id"].clone())
                            .collect()
                    } else {
                        Vec::new()
                    };
                    let text = if correction {
                        "The cat is Nori."
                    } else {
                        "The cat is Miso."
                    };
                    updated_profile = text.to_owned();
                    observations.push(json!({"text":text,"kind":if correction {"correction"} else {"fact"},"source_ids":[source["id"].clone()],"at_ms":source["at_ms"],"supersedes":supersedes}));
                }
                Ok(
                    json!({"observations":observations,"profile":updated_profile,"reflection":""})
                        .to_string(),
                )
            },
        );
        let bound = server::bind(adapter, &dir, "127.0.0.1:0").await.unwrap();
        let mut socket = open(bound.local_addr).await;
        say(&mut socket).await;
        let reply = playback(&mut socket).await;
        if heard == ASK {
            assert_eq!(reply, pcm(0x6666));
        }
        timeout(Duration::from_secs(2), extraction_started.notified())
            .await
            .expect("server did not accept playback before restart");
        socket.close(None).await.unwrap();
        bound.shutdown().await;
    }
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn profile_write_after_foreground_compaction_commits_against_refreshed_snapshot() {
    let dir = memory_dir();
    let extracted = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let step = Arc::new(AtomicUsize::new(0));
    let mut adapter = doubles(Vec::new(), None);
    adapter.transcribe = sync1(move |_| {
        Ok(match step.fetch_add(1, Ordering::SeqCst) {
            0 => "seed",
            1 => "edit",
            _ => "probe",
        }
        .to_owned())
    });
    adapter.summarize = {
        let extracted = extracted.clone();
        let release = release.clone();
        Arc::new(
            move |_: Option<String>, _: Vec<server::FinishedTurn>, _: String, profile: String| {
                let extracted = extracted.clone();
                let release = release.clone();
                Box::pin(async move {
                    if profile.is_empty() {
                        extracted.notify_one();
                        release.notified().await;
                    }
                    Ok(json!({"observations":[],"reflection":"","profile":if profile.is_empty() {"Likes tea."} else {&profile}}).to_string())
                })
            },
        )
    };
    adapter.complete = {
        let release = release.clone();
        Arc::new(move |heard, view| {
            let release = release.clone();
            Box::pin(futures::stream::once(async move {
                if heard == "seed" {
                    return Ok("Understood.".to_owned().into());
                }
                if heard == "edit" {
                    release.notify_one();
                    let compacted = view
                        .memory()
                        .call(json!({"action":"compact","budget":1000}))
                        .await?;
                    let current = compacted["profile"]
                        .as_str()
                        .ok_or("missing compacted profile")?;
                    view.writer().refresh_profile(&view.profile, current)?;
                    if view.write(server::TextTarget::Profile, "Likes tea. Prefers mornings.")
                        != server::WriteOutcome::Staged
                    {
                        return Err("profile edit was not staged".to_owned());
                    }
                    return Ok("Changed.".to_owned().into());
                }
                Ok(if view.profile == "Likes tea. Prefers mornings." {
                    "Profile retained."
                } else {
                    "Profile missing."
                }
                .into())
            }))
        })
    };
    adapter.synthesize = sync3(|text: String, _, _| {
        Ok(vec![
            if text == "Profile retained." {
                0x7777
            } else {
                0x2222
            };
            320
        ])
    });
    let bound = server::bind(adapter, &dir, "127.0.0.1:0").await.unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;
    playback(&mut socket).await;
    timeout(Duration::from_secs(2), extracted.notified())
        .await
        .unwrap();
    say(&mut socket).await;
    playback(&mut socket).await;
    say(&mut socket).await;
    assert_eq!(playback(&mut socket).await, pcm(0x7777));
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn pending_raw_above_recent_allocation_does_not_block_an_ordinary_next_turn() {
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let step = Arc::new(AtomicUsize::new(0));
    let mut adapter = doubles(Vec::new(), None);
    adapter.transcribe = sync1(move |_| {
        Ok(if step.fetch_add(1, Ordering::SeqCst) == 0 {
            "seed"
        } else {
            "probe"
        }
        .to_owned())
    });
    adapter.complete = Arc::new(|heard, view| {
        Box::pin(futures::stream::once(async move {
            if heard == "seed" {
                return Ok("Recorded context. ".repeat(720).into());
            }
            Ok(if view.recent.iter().any(|turn| turn.heard == "seed") {
                "Raw context available."
            } else {
                "Raw context missing."
            }
            .into())
        }))
    });
    adapter.synthesize = sync3(|text: String, _, _| {
        Ok(vec![
            if text == "Raw context available." {
                0x7878
            } else {
                0x2222
            };
            320
        ])
    });
    adapter.summarize = {
        let started = started.clone();
        let release = release.clone();
        Arc::new(
            move |_: Option<String>, _: Vec<server::FinishedTurn>, _: String, _: String| {
                let started = started.clone();
                let release = release.clone();
                Box::pin(async move {
                    started.notify_one();
                    release.notified().await;
                    Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
                })
            },
        )
    };
    let dir = memory_dir();
    let bound = server::bind(adapter, &dir, "127.0.0.1:0").await.unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;
    playback(&mut socket).await;
    timeout(Duration::from_secs(2), started.notified())
        .await
        .unwrap();
    say(&mut socket).await;
    assert_eq!(playback(&mut socket).await, pcm(0x7878));
    release.notify_waiters();
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}
