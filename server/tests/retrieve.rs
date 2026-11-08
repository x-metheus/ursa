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

const FACT: &str = "My cat is Miso.";
const ASK: &str = "What is my cat's name?";
const FORGET: &str = "Forget my cat's name.";
const ANSWER: &str = "Your cat is Miso.";

/// Small 反思 activation budget for these tests: the same short log they always
/// build crosses the token threshold instead of an observation count.
const REFLECTION_ACTIVATION: usize = 2_980;

fn reflection_options() -> server::SessionOptions {
    server::SessionOptions {
        memory_budget: Some(server::MemoryBudget {
            reflection_activation_tokens: REFLECTION_ACTIVATION,
            reflection_target_tokens: REFLECTION_ACTIVATION / 2,
            reflection_precompute_tokens: REFLECTION_ACTIVATION / 4,
            ..observing_budget()
        }),
        ..Default::default()
    }
}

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
        ..Default::default()
    }
}

/// The 观察 of one ordinary 听写, padded so the next turn's 观察 crosses the
/// activation budget while staying inside the 4000-byte observation bound.
fn padded_observation(text: &str, source: &serde_json::Value) -> serde_json::Value {
    json!({"text": format!("{text} {}", "细节".repeat(300)), "kind": "preference", "source_ids": [source["id"]]})
}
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
    let bound = server::bind(adapter, &dir, "127.0.0.1:0").await.unwrap();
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
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
    assert_eq!(saved["observed"], json!([]), "{saved}");
    assert_eq!(
        saved["sources"].as_array().unwrap().len(),
        2,
        "both turns stay stored exactly once: {saved}"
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
        adapter.summarize = Summarize::unmeasured(sync4(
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
        ));
        let bound = server::bind_with_options(adapter, &dir, "127.0.0.1:0", observing_options())
            .await
            .unwrap();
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
        Summarize::unmeasured(Arc::new(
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
        ))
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
    let bound = server::bind_with_options(adapter, &dir, "127.0.0.1:0", observing_options())
        .await
        .unwrap();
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
                // 12,001 tokenizer tokens exceed the recent allocation in one audio segment.
                return Ok("Recorded context ".repeat(4_000).into());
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
        Summarize::unmeasured(Arc::new(
            move |_: Option<String>, _: Vec<server::FinishedTurn>, _: String, _: String| {
                let started = started.clone();
                let release = release.clone();
                Box::pin(async move {
                    started.notify_one();
                    release.notified().await;
                    Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
                })
            },
        ))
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

#[tokio::test]
async fn reflection_runs_only_at_log_threshold_and_replaces_without_losing_named_facts() {
    const CORRECTION: &str = "Correction: my cat is Nori.";
    let (sent, mut views) = tokio::sync::mpsc::unbounded_channel();
    let phases = Arc::new(std::sync::Mutex::new(Vec::new()));
    let recorded = phases.clone();
    let mut adapter = doubles(
        vec![FACT.into(), "I prefer tea.".into(), CORRECTION.into()],
        None,
    );
    adapter.complete = Arc::new(move |_, view| {
        sent.send(view).unwrap();
        Box::pin(futures::stream::iter([Ok("Understood.".into())]))
    });
    adapter.summarize = Summarize::unmeasured(sync4(
        move |previous: Option<String>, turns: Vec<server::FinishedTurn>, _, _| {
            let envelope: serde_json::Value =
                serde_json::from_str(previous.as_deref().unwrap()).unwrap();
            let phase = envelope["phase"].as_str().unwrap();
            recorded.lock().unwrap().push(phase.to_owned());
            if phase == "reflection" {
                assert!(turns.is_empty(), "reflection re-observed raw turns");
                assert!(envelope["sources"].as_array().unwrap().is_empty());
                let old = envelope["observations"].as_array().unwrap();
                assert_eq!(
                    old.len(),
                    80,
                    "the candidate covers the log the precompute budget found"
                );
                let text = old
                    .iter()
                    .map(|entry| entry["text"].as_str().unwrap())
                    .collect::<Vec<_>>()
                    .join(" ");
                return Ok(json!({"observations":[
                {"text":text,"kind":"fact","source_ids":old[0]["source_ids"]},
            ],"profile":null,"reflection":"My cat is Miso. I prefer tea."})
                .to_string());
            }
            assert_eq!(turns.len(), 1);
            let source = &envelope["sources"][0];
            let observations: Vec<_> = if source["heard"] == FACT {
                (0..80).map(|index| json!({
                "text":if index == 0 { FACT.to_owned() } else { format!("Marker {index}.") },
                "kind":"fact","source_ids":[source["id"]]
            })).collect()
            } else if source["heard"] == CORRECTION {
                let old = envelope["observations"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|entry| entry["text"].as_str().unwrap().contains("Miso"))
                    .unwrap();
                vec![
                    json!({"text":"My cat is Nori.","kind":"correction","source_ids":[source["id"]],"supersedes":[old["id"]]}),
                ]
            } else {
                vec![padded_observation("I prefer tea.", source)]
            };
            Ok(json!({"observations":observations,"profile":null,"reflection":"Observer must not rewrite reflection."}).to_string())
        },
    ));
    let dir = memory_dir();
    let bound = server::bind_with_options(adapter, &dir, "127.0.0.1:0", reflection_options())
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;
    let first = timeout(Duration::from_secs(3), views.recv())
        .await
        .unwrap()
        .unwrap();
    playback(&mut socket).await;
    socket.send(Message::Ping(vec![1].into())).await.unwrap();
    timeout(Duration::from_secs(3), async {
        while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
    })
    .await
    .unwrap();
    let compacted = first
        .memory()
        .call(json!({"action":"compact","budget":0}))
        .await
        .unwrap();
    let first_log_tokens = server::context::estimate_tokens(compacted["summary"].as_str().unwrap());
    assert!(
        first_log_tokens < REFLECTION_ACTIVATION,
        "only the next turn's 观察 crosses the activation budget: {first_log_tokens}"
    );
    let summary: serde_json::Value =
        serde_json::from_str(compacted["summary"].as_str().unwrap()).unwrap();
    assert_eq!(summary["observations"].as_array().unwrap().len(), 80);
    assert_eq!(summary["reflection"], "");
    let saved: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
    assert!(
        saved["prepared_reflection"].is_object(),
        "the 反思 candidate is prepared before the activation budget: {saved}"
    );
    assert_eq!(
        *phases.lock().unwrap(),
        ["observation", "reflection"],
        "precomputing a candidate starts no activation and keeps the log visible"
    );

    say(&mut socket).await;
    let second = timeout(Duration::from_secs(3), views.recv())
        .await
        .unwrap()
        .unwrap();
    playback(&mut socket).await;
    socket.send(Message::Ping(vec![2].into())).await.unwrap();
    timeout(Duration::from_secs(3), async {
        while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
    })
    .await
    .unwrap();
    let compacted = second
        .memory()
        .call(json!({"action":"compact","budget":0}))
        .await
        .unwrap();
    let summary: serde_json::Value =
        serde_json::from_str(compacted["summary"].as_str().unwrap()).unwrap();
    let log = summary["observations"].as_array().unwrap();
    assert_eq!(log.len(), 2);
    assert!(log[0]["text"].as_str().unwrap().contains("Miso"));
    assert!(log[0]["text"].as_str().unwrap().contains("Marker 79."));
    assert!(
        log[1]["text"]
            .as_str()
            .unwrap()
            .starts_with("I prefer tea."),
        "{}",
        log[1]
    );
    assert!(
        log[1]["id"].as_str().unwrap().starts_with("observation-"),
        "the appended 观察 keeps its own identity: {}",
        log[1]
    );
    assert_ne!(log[0]["id"], log[1]["id"]);
    assert_eq!(summary["reflection"], "My cat is Miso. I prefer tea.");
    assert!(
        server::context::estimate_tokens(&json!(log).to_string()) < REFLECTION_ACTIVATION,
        "the merged log stays below the activation budget"
    );
    {
        let phases = phases.lock().unwrap();
        assert_eq!(
            phases
                .iter()
                .filter(|phase| **phase == "reflection")
                .count(),
            1,
            "one snapshot spends one 反思: {phases:?}"
        );
        assert_eq!(phases.first().map(String::as_str), Some("observation"));
        assert_eq!(phases.last().map(String::as_str), Some("observation"));
    }
    let recalled = second
        .memory()
        .call(json!({"action":"recall","query":"Miso"}))
        .await
        .unwrap();
    assert_eq!(recalled["sources"][0]["heard"], FACT);
    assert!(
        recalled["observations"][0]["text"]
            .as_str()
            .unwrap()
            .contains("Marker 79.")
    );

    say(&mut socket).await;
    let third = timeout(Duration::from_secs(3), views.recv())
        .await
        .unwrap()
        .unwrap();
    playback(&mut socket).await;
    socket.send(Message::Ping(vec![3].into())).await.unwrap();
    timeout(Duration::from_secs(3), async {
        while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
    })
    .await
    .unwrap();
    let compacted = third
        .memory()
        .call(json!({"action":"compact","budget":0}))
        .await
        .unwrap();
    let summary: serde_json::Value =
        serde_json::from_str(compacted["summary"].as_str().unwrap()).unwrap();
    let log = summary["observations"].as_array().unwrap();
    assert_eq!(
        summary["reflection"], "",
        "correction left the outdated Miso reflection visible"
    );
    assert_eq!(log.len(), 2);
    assert!(
        log.iter()
            .any(|entry| entry["text"].as_str().unwrap().starts_with("I prefer tea."))
    );
    assert!(log.iter().any(|entry| entry["text"] == "My cat is Nori."));
    assert!(!summary.to_string().contains("Miso"));
    {
        let phases = phases.lock().unwrap();
        assert_eq!(
            phases
                .iter()
                .filter(|phase| **phase == "reflection")
                .count(),
            1,
            "the correction is not another 反思 snapshot: {phases:?}"
        );
        assert_eq!(phases.last().map(String::as_str), Some("observation"));
    }
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn reflection_failure_keeps_the_old_log_and_all_raw_sources() {
    for failure in ["provider", "unchanged", "drops_all"] {
        let (sent, mut views) = tokio::sync::mpsc::unbounded_channel();
        let mut adapter = doubles(vec![FACT.into(), "I prefer tea.".into(), ASK.into()], None);
        adapter.complete = Arc::new(move |_, view| {
            sent.send(view).unwrap();
            Box::pin(futures::stream::iter([Ok("Understood.".into())]))
        });
        adapter.summarize = Summarize::unmeasured(sync4(
            move |previous: Option<String>, _, _, _| {
                let envelope: serde_json::Value =
                    serde_json::from_str(previous.as_deref().unwrap()).unwrap();
                if envelope["phase"] == "reflection" {
                    return match failure {
                    "provider" => Err("reflection provider unavailable".to_owned()),
                    "unchanged" => Ok(json!({"observations":envelope["observations"],"profile":null,"reflection":"Unchanged log."}).to_string()),
                    _ => Ok(json!({"observations":[],"profile":null,"reflection":"Every fact is gone."}).to_string()),
                };
                }
                let source = &envelope["sources"][0];
                let observations: Vec<_> = if source["heard"] == FACT {
                    (0..80).map(|index| json!({
                    "text":if index == 0 { FACT.to_owned() } else { format!("Marker {index}.") },
                    "kind":"fact","source_ids":[source["id"]]
                })).collect()
                } else {
                    vec![padded_observation("I prefer tea.", source)]
                };
                Ok(json!({"observations":observations,"profile":null,"reflection":""}).to_string())
            },
        ));
        let dir = memory_dir();
        let bound = server::bind_with_options(adapter, &dir, "127.0.0.1:0", reflection_options())
            .await
            .unwrap();
        let mut socket = open(bound.local_addr).await;
        say(&mut socket).await;
        let first = timeout(Duration::from_secs(3), views.recv())
            .await
            .unwrap()
            .unwrap();
        playback(&mut socket).await;
        socket.send(Message::Ping(vec![1].into())).await.unwrap();
        timeout(Duration::from_secs(3), async {
            while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
        })
        .await
        .unwrap();
        first
            .memory()
            .call(json!({"action":"compact","budget":0}))
            .await
            .unwrap();
        say(&mut socket).await;
        let second = timeout(Duration::from_secs(3), views.recv())
            .await
            .unwrap()
            .unwrap();
        playback(&mut socket).await;
        socket.send(Message::Ping(vec![2].into())).await.unwrap();
        timeout(Duration::from_secs(3), async {
            while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
        })
        .await
        .unwrap();
        assert!(
            second
                .memory()
                .call(json!({"action":"compact","budget":0}))
                .await
                .is_err()
        );
        say(&mut socket).await;
        let third = timeout(Duration::from_secs(3), views.recv())
            .await
            .unwrap()
            .unwrap();
        let summary: serde_json::Value =
            serde_json::from_str(third.summary.as_deref().unwrap()).unwrap();
        let log = summary["observations"].as_array().unwrap();
        assert_eq!(log.len(), 81, "{failure} discarded existing observations");
        assert_eq!(log[0]["text"], FACT);
        assert_eq!(log[79]["text"], "Marker 79.");
        assert!(
            log[80]["text"]
                .as_str()
                .unwrap()
                .starts_with("I prefer tea.")
        );
        let recalled = third
            .memory()
            .call(json!({"action":"recall","query":"Miso"}))
            .await
            .unwrap();
        assert_eq!(recalled["sources"][0]["heard"], FACT);
        assert_eq!(recalled["observations"][0]["text"], FACT);
        assert_eq!(summary["reflection"], "");
        bound.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn forgetting_during_forced_reflection_cannot_restore_deleted_facts() {
    let (sent, mut views) = tokio::sync::mpsc::unbounded_channel();
    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let mut adapter = doubles(vec![FACT.into(), "I prefer tea.".into()], None);
    adapter.complete = Arc::new(move |_, view| {
        sent.send(view).unwrap();
        Box::pin(futures::stream::iter([Ok("Understood.".into())]))
    });
    adapter.summarize = {
        let started = started.clone();
        let release = release.clone();
        Summarize::unmeasured(Arc::new(move |previous: Option<String>, _, _, _| {
            let started = started.clone();
            let release = release.clone();
            Box::pin(async move {
                let envelope: serde_json::Value =
                    serde_json::from_str(previous.as_deref().unwrap()).unwrap();
                if envelope["phase"] == "reflection" {
                    let old = envelope["observations"].as_array().unwrap();
                    // The precompute after the first turn only has the 80 short
                    // 观察 and is answered without pausing; the test's race is
                    // the activation-threshold candidate after the second turn.
                    if old.len() < 81 {
                        return Ok(
                            json!({"observations":old,"profile":null,"reflection":""}).to_string()
                        );
                    }
                    started.notify_one();
                    release.notified().await;
                    return Ok(json!({"observations":[
                        {"text":FACT,"kind":"fact","source_ids":old[0]["source_ids"]},
                        old[80]
                    ],"profile":null,"reflection":"Miso likes tea."})
                    .to_string());
                }
                let source = &envelope["sources"][0];
                let observations: Vec<_> = if source["heard"] == FACT {
                    (0..80).map(|index| json!({
                        "text":if index == 0 { FACT.to_owned() } else { format!("Marker {index}.") },
                        "kind":"fact","source_ids":[source["id"]]
                    })).collect()
                } else {
                    vec![padded_observation("I prefer tea.", source)]
                };
                Ok(json!({"observations":observations,"profile":null,"reflection":""}).to_string())
            })
        }))
    };
    let dir = memory_dir();
    let bound = server::bind_with_options(adapter, &dir, "127.0.0.1:0", reflection_options())
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;
    let first = timeout(Duration::from_secs(3), views.recv())
        .await
        .unwrap()
        .unwrap();
    playback(&mut socket).await;
    socket.send(Message::Ping(vec![1].into())).await.unwrap();
    timeout(Duration::from_secs(3), async {
        while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
    })
    .await
    .unwrap();
    first
        .memory()
        .call(json!({"action":"compact","budget":0}))
        .await
        .unwrap();
    say(&mut socket).await;
    let second = timeout(Duration::from_secs(3), views.recv())
        .await
        .unwrap()
        .unwrap();
    let tools = second.memory().clone();
    let compact =
        tokio::spawn(async move { tools.call(json!({"action":"compact","budget":0})).await });
    timeout(Duration::from_secs(3), started.notified())
        .await
        .unwrap();
    let matched = second
        .memory()
        .call(json!({"action":"recall","query":"Miso","include_all_ids":true}))
        .await
        .unwrap();
    second
        .memory()
        .call(json!({"action":"forget","source_ids":matched["matching_source_ids"]}))
        .await
        .unwrap();
    release.notify_one();
    let compacted = timeout(Duration::from_secs(3), compact)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let summary: serde_json::Value =
        serde_json::from_str(compacted["summary"].as_str().unwrap()).unwrap();
    assert_eq!(summary["reflection"], "");
    let log = summary["observations"].as_array().unwrap();
    assert_eq!(log.len(), 1);
    assert!(
        log[0]["text"]
            .as_str()
            .unwrap()
            .starts_with("I prefer tea.")
    );
    let recalled = second
        .memory()
        .call(json!({"action":"recall","query":"Miso"}))
        .await
        .unwrap();
    assert_eq!(recalled["total_matches"], 0);
    assert!(!compacted.to_string().contains("Miso"));
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn forgetting_one_reflected_source_keeps_other_sources_available_for_observation() {
    let dir = memory_dir();
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("memory.json"), json!({
        "schema_version":3,"next_id":4,"generation":0,
        "sources":[
            {"id":"source-1","at_ms":1,"heard":FACT,"reply":"","revision":1,"state":"completed","segments":[]},
            {"id":"source-2","at_ms":2,"heard":"I prefer tea.","reply":"","revision":1,"state":"completed","segments":[]}
        ],
        "observed":["source-1","source-2"],
        "observations":[{"id":"observation-3","text":"My cat is Miso. I prefer tea.","kind":"fact","source_ids":["source-1","source-2"],"at_ms":2}],
        "reflection":"My cat is Miso. I prefer tea.","profile_sources":[],"profile_commit":null
    }).to_string()).unwrap();
    let (sent, mut views) = tokio::sync::mpsc::unbounded_channel();
    let mut adapter = doubles(vec![ASK.into()], None);
    adapter.complete = Arc::new(move |_, view| {
        sent.send(view).unwrap();
        Box::pin(futures::stream::iter([Ok("Understood.".into())]))
    });
    adapter.summarize = Summarize::unmeasured(sync4(|previous: Option<String>, _, _, _| {
        let envelope: serde_json::Value =
            serde_json::from_str(previous.as_deref().unwrap()).unwrap();
        let observations: Vec<_> = envelope["sources"].as_array().unwrap().iter()
            .filter(|source| source["id"] == "source-2")
            .map(|source| json!({"text":"I prefer tea.","kind":"preference","source_ids":[source["id"]]})).collect();
        Ok(json!({"observations":observations,"profile":null,"reflection":""}).to_string())
    }));
    let bound = server::bind(adapter, &dir, "127.0.0.1:0").await.unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;
    let view = timeout(Duration::from_secs(3), views.recv())
        .await
        .unwrap()
        .unwrap();
    view.memory()
        .call(json!({"action":"forget","source_ids":["source-1"]}))
        .await
        .unwrap();
    let compacted = view
        .memory()
        .call(json!({"action":"compact","budget":0}))
        .await
        .unwrap();
    let summary: serde_json::Value =
        serde_json::from_str(compacted["summary"].as_str().unwrap()).unwrap();
    assert_eq!(summary["observations"][0]["text"], "I prefer tea.");
    assert_eq!(summary["reflection"], "");
    assert!(!compacted.to_string().contains("Miso"));
    let recalled = view
        .memory()
        .call(json!({"action":"recall","source_ids":["source-2"]}))
        .await
        .unwrap();
    assert_eq!(recalled["sources"][0]["heard"], "I prefer tea.");
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}
