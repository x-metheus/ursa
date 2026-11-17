//! Recovery observed through the real session connection and spoken output.
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use server::{CompletionEvent, CompletionStream, SessionDoubles, Summarize, sync1, sync3, sync4};
use tokio_tungstenite::tungstenite::Message;

/// These fixtures assert the legacy document view's recent turns; the public
/// default bind is the current text combination.
async fn legacy_bind(
    doubles: SessionDoubles,
    dir: impl AsRef<std::path::Path>,
    addr: &str,
) -> std::io::Result<server::BoundSession> {
    server::bind_with_options(doubles, dir, addr, server::SessionOptions::default()).await
}

#[tokio::test]
async fn a_transient_transcription_recovers_without_repeating_the_user_input() {
    let attempts = Arc::new(AtomicUsize::new(0));
    let tries = attempts.clone();
    let doubles = SessionDoubles {
        transcribe: sync1(move |_| {
            if tries.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(server::retry::transient("temporary provider overload"))
            } else {
                Ok("compare the battery life".to_string())
            }
        }),
        complete: Arc::new(|heard, view| {
            assert_eq!(heard, "compare the battery life");
            assert!(view.recent.iter().all(|turn| turn.heard != heard));
            Box::pin(futures::stream::iter([Ok(CompletionEvent::Text(
                "Eight hours.".into(),
            ))])) as CompletionStream
        }),
        synthesize: sync3(|_, _, _| Ok(vec![4000; protocol::SAMPLES_PER_FRAME])),
        summarize: Summarize::unmeasured(sync4(|_, _, _, _| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    };
    let dir = memory_dir();
    std::fs::create_dir_all(&dir).unwrap();
    let bound = legacy_bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
    let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
        .await
        .unwrap();
    socket
        .send(Message::Text(protocol::interrupt_text().into()))
        .await
        .unwrap();
    for _ in 0..15 {
        socket
            .send(Message::Binary(
                protocol::encode_pcm(&[8000; protocol::SAMPLES_PER_FRAME]).into(),
            ))
            .await
            .unwrap();
    }
    socket
        .send(Message::Text(protocol::finish_text().into()))
        .await
        .unwrap();
    let pcm = tokio::time::timeout(Duration::from_secs(5), async {
        while let Some(Ok(message)) = socket.next().await {
            if let Message::Binary(pcm) = message {
                return pcm;
            }
        }
        panic!("session ended without recovery");
    })
    .await
    .expect("transient failure must recover");
    assert_eq!(
        protocol::decode_pcm(&pcm).unwrap(),
        vec![4000; protocol::SAMPLES_PER_FRAME]
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

type Socket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

fn memory_dir() -> std::path::PathBuf {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    std::env::temp_dir().join(format!(
        "ursa-recovery-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
}

fn answering() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok(if pcm.contains(&12000) {
                "new request"
            } else {
                "original request"
            }
            .into())
        }),
        complete: Arc::new(|heard, _| {
            let text = if heard == "new request" {
                "Ready."
            } else {
                "Original answer."
            };
            Box::pin(futures::stream::iter([Ok(CompletionEvent::Text(
                text.into(),
            ))])) as CompletionStream
        }),
        synthesize: sync3(|_, _, _| Ok(vec![6000; protocol::SAMPLES_PER_FRAME])),
        summarize: Summarize::unmeasured(sync4(|_, _, _, _| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    }
}

async fn say(socket: &mut Socket, sample: i16) {
    socket
        .send(Message::Text(protocol::interrupt_text().into()))
        .await
        .unwrap();
    for _ in 0..15 {
        socket
            .send(Message::Binary(
                protocol::encode_pcm(&[sample; protocol::SAMPLES_PER_FRAME]).into(),
            ))
            .await
            .unwrap();
    }
    socket
        .send(Message::Text(protocol::finish_text().into()))
        .await
        .unwrap();
}

async fn message(socket: &mut Socket) -> Message {
    tokio::time::timeout(Duration::from_secs(5), socket.next())
        .await
        .expect("recovery response timed out")
        .expect("connection closed")
        .unwrap()
}

async fn segment(socket: &mut Socket, sample: i16) -> u64 {
    let mut frames = 0;
    loop {
        match message(socket).await {
            Message::Binary(bytes) => {
                assert_eq!(
                    protocol::decode_pcm(&bytes).unwrap(),
                    vec![sample; protocol::SAMPLES_PER_FRAME],
                    "old or repeated audio reached the client"
                );
                frames += 1;
            }
            Message::Text(text) => {
                assert!(
                    protocol::parse_audio_end(&text).is_none(),
                    "turn finished before its segment"
                );
                if let Some(id) = protocol::parse_segment_end(&text) {
                    assert_eq!(frames, 1, "a segment must be spoken exactly once");
                    return id;
                }
            }
            _ => {}
        }
    }
}

async fn finish_playback(socket: &mut Socket) {
    loop {
        match message(socket).await {
            Message::Text(text) => {
                assert!(
                    protocol::parse_segment_end(&text).is_none(),
                    "unexpected extra spoken segment"
                );
                if let Some(id) = protocol::parse_audio_end(&text) {
                    socket
                        .send(Message::Text(protocol::played_text(id).into()))
                        .await
                        .unwrap();
                    return;
                }
            }
            Message::Binary(_) => panic!("unexpected replay after the segment"),
            _ => {}
        }
    }
}

async fn state(socket: &mut Socket, wanted: protocol::BusinessState) -> u64 {
    loop {
        match message(socket).await {
            Message::Text(text) => {
                assert!(
                    protocol::parse_audio_end(&text).is_none()
                        && protocol::parse_segment_end(&text).is_none(),
                    "unexpected delivery during retry: {text}"
                );
                if let Some((generation, current, active)) = protocol::parse_state(&text) {
                    assert!(active, "retry must keep the conversation active");
                    assert_eq!(current, wanted, "unexpected retry stage");
                    return generation;
                }
            }
            Message::Binary(_) => panic!("audio arrived before retry recovery"),
            _ => {}
        }
    }
}

#[tokio::test]
async fn a_later_segment_retries_without_replaying_the_confirmed_segment() {
    let second = Arc::new(tokio::sync::Notify::new());
    let release_second = second.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let tries = attempts.clone();
    let permits = Arc::new(tokio::sync::Semaphore::new(0));
    let releases = permits.clone();
    let doubles = SessionDoubles {
        complete: Arc::new(move |heard, view| {
            if heard == "new request" {
                let messages = view
                    .memory()
                    .history()
                    .selected_snapshot()
                    .map(|window| window.messages.clone())
                    .unwrap_or_default();
                let heard = messages.iter().any(|message| {
                    message["role"] == "user" && message["parts"][0]["text"] == "original request"
                });
                let replies: Vec<String> = messages
                    .iter()
                    .filter(|message| message["role"] == "assistant")
                    .flat_map(|message| message["parts"].as_array().cloned().unwrap_or_default())
                    .filter_map(|part| part["text"].as_str().map(str::to_owned))
                    .collect();
                let remembered = heard
                    && replies.iter().any(|text| text == "First sentence.")
                    && replies.iter().any(|text| text == "Second sentence.");
                let text = if remembered {
                    "Remembered."
                } else {
                    "Forgotten."
                };
                return Box::pin(futures::stream::iter([Ok(CompletionEvent::Text(
                    text.into(),
                ))])) as CompletionStream;
            }
            let second = second.clone();
            Box::pin(
                futures::stream::iter([
                    Ok(CompletionEvent::Text("First sentence.".into())),
                    Ok(CompletionEvent::Boundary),
                ])
                .chain(futures::stream::once(async move {
                    second.notified().await;
                    Ok(CompletionEvent::Text("Second sentence.".into()))
                })),
            ) as CompletionStream
        }),
        synthesize: Arc::new(move |text, _, _| {
            let attempts = tries.clone();
            let permits = releases.clone();
            Box::pin(async move {
                let sample = match text.as_str() {
                    "First sentence." => 4000,
                    "Second sentence." => {
                        let attempt = attempts.fetch_add(1, Ordering::SeqCst);
                        permits.acquire().await.unwrap().forget();
                        if attempt < 2 {
                            return Err(server::retry::transient("temporary synthesis overload"));
                        }
                        5000
                    }
                    "Remembered." => 7000,
                    _ => 1000,
                };
                Ok(vec![sample; protocol::SAMPLES_PER_FRAME])
            })
        }),
        ..answering()
    };
    let dir = memory_dir();
    let bound = legacy_bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
    let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
        .await
        .unwrap();
    say(&mut socket, 8000).await;
    let first = segment(&mut socket, 4000).await;
    socket
        .send(Message::Text(protocol::played_text(first).into()))
        .await
        .unwrap();
    socket.send(Message::Ping(vec![1].into())).await.unwrap();
    while !matches!(message(&mut socket).await, Message::Pong(_)) {}
    release_second.notify_one();
    permits.add_permits(1);
    let generation = state(&mut socket, protocol::BusinessState::Error).await;
    for retry in 0..2 {
        assert_eq!(
            state(&mut socket, protocol::BusinessState::Thinking).await,
            generation
        );
        permits.add_permits(1);
        if retry == 0 {
            assert_eq!(
                state(&mut socket, protocol::BusinessState::Error).await,
                generation
            );
        }
    }
    segment(&mut socket, 5000).await;
    finish_playback(&mut socket).await;
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    say(&mut socket, 12000).await;
    segment(&mut socket, 7000).await;
    finish_playback(&mut socket).await;
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn exhausted_transcription_and_synthesis_leave_the_next_request_usable() {
    for transcription in [true, false] {
        let attempts = Arc::new(AtomicUsize::new(0));
        let stt_attempts = attempts.clone();
        let tts_attempts = attempts.clone();
        let doubles = SessionDoubles {
            transcribe: sync1(move |pcm: Arc<[i16]>| {
                if pcm.contains(&12000) {
                    return Ok("new request".into());
                }
                if transcription {
                    stt_attempts.fetch_add(1, Ordering::SeqCst);
                    Err(server::retry::transient("temporary transcription overload"))
                } else {
                    Ok("original request".into())
                }
            }),
            synthesize: sync3(move |text: String, _, _| {
                if !transcription && text == "Original answer." {
                    tts_attempts.fetch_add(1, Ordering::SeqCst);
                    return Err(server::retry::transient("temporary synthesis overload"));
                }
                Ok(vec![
                    if text == "Ready." { 7000 } else { 6000 };
                    protocol::SAMPLES_PER_FRAME
                ])
            }),
            ..answering()
        };
        let dir = memory_dir();
        let bound = legacy_bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
        let (mut socket, _) =
            tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
                .await
                .unwrap();
        say(&mut socket, 8000).await;
        if transcription {
            let notice = segment(&mut socket, 6000).await;
            socket
                .send(Message::Text(protocol::played_text(notice).into()))
                .await
                .unwrap();
        } else {
            loop {
                match message(&mut socket).await {
                    Message::Text(text) => {
                        assert!(
                            protocol::parse_audio_end(&text).is_none()
                                && protocol::parse_segment_end(&text).is_none(),
                            "failed synthesis must not be delivered as success"
                        );
                        if protocol::parse_state(&text).is_some_and(|(_, state, active)| {
                            state == protocol::BusinessState::Error && !active
                        }) {
                            break;
                        }
                    }
                    Message::Binary(_) => panic!(
                        "unavailable synthesis must not invent audio or retry a failure announcement"
                    ),
                    _ => {}
                }
            }
        }
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            3,
            "only two additional attempts are allowed"
        );
        say(&mut socket, 12000).await;
        segment(&mut socket, 7000).await;
        finish_playback(&mut socket).await;
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            3,
            "the failed turn must stay stopped"
        );
        bound.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn interrupting_a_retry_delay_discards_old_audio_and_accepts_the_new_input() {
    for transcription in [true, false] {
        let old_attempts = Arc::new(AtomicUsize::new(0));
        let stt_attempts = old_attempts.clone();
        let tts_attempts = old_attempts.clone();
        let new_attempts = Arc::new(AtomicUsize::new(0));
        let next_tries = new_attempts.clone();
        let doubles = SessionDoubles {
            transcribe: sync1(move |pcm: Arc<[i16]>| {
                if pcm.contains(&12000) {
                    return Ok("new request".into());
                }
                if transcription && stt_attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(server::retry::transient("temporary transcription overload"));
                }
                Ok("original request".into())
            }),
            synthesize: sync3(move |text: String, _, _| {
                if text == "Ready." {
                    if next_tries.fetch_add(1, Ordering::SeqCst) == 0 {
                        return Err(server::retry::transient("temporary new synthesis overload"));
                    }
                    return Ok(vec![7000; protocol::SAMPLES_PER_FRAME]);
                }
                if !transcription && tts_attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(server::retry::transient("temporary old synthesis overload"));
                }
                Ok(vec![4000; protocol::SAMPLES_PER_FRAME])
            }),
            ..answering()
        };
        let dir = memory_dir();
        let bound = legacy_bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
        let (mut socket, _) =
            tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
                .await
                .unwrap();
        say(&mut socket, 8000).await;
        let old_generation = loop {
            match message(&mut socket).await {
                Message::Text(text) => {
                    if let Some((generation, protocol::BusinessState::Error, active)) =
                        protocol::parse_state(&text)
                    {
                        assert!(
                            active,
                            "the interrupted turn must still be waiting to retry"
                        );
                        break generation;
                    }
                }
                Message::Binary(_) => panic!("old audio arrived before the failed attempt"),
                _ => {}
            }
        };
        say(&mut socket, 12000).await;
        // The new request also recovers, keeping observation open through a retry deadline.
        let new_generation = loop {
            match message(&mut socket).await {
                Message::Text(text) => {
                    assert!(
                        protocol::parse_audio_end(&text).is_none()
                            && protocol::parse_segment_end(&text).is_none(),
                        "cancelled output crossed into the new request"
                    );
                    if let Some((generation, current, active)) = protocol::parse_state(&text) {
                        assert!(
                            generation > old_generation,
                            "late state from the cancelled retry"
                        );
                        if current == protocol::BusinessState::Error {
                            assert!(active);
                            break generation;
                        }
                    }
                }
                Message::Binary(_) => panic!("cancelled audio crossed into the new request"),
                _ => {}
            }
        };
        assert_eq!(
            state(&mut socket, protocol::BusinessState::Thinking).await,
            new_generation
        );
        segment(&mut socket, 7000).await;
        finish_playback(&mut socket).await;
        assert_eq!(
            old_attempts.load(Ordering::SeqCst),
            1,
            "interrupt must cancel the scheduled retry"
        );
        assert_eq!(new_attempts.load(Ordering::SeqCst), 2);
        bound.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }
}

#[tokio::test]
async fn synthesis_recovery_restores_the_still_running_tool_state() {
    let tool_done = Arc::new(tokio::sync::Notify::new());
    let release_tool = tool_done.clone();
    let attempts = Arc::new(AtomicUsize::new(0));
    let tries = attempts.clone();
    let doubles = SessionDoubles {
        complete: Arc::new(move |_, _| {
            let tool_done = tool_done.clone();
            Box::pin(
                futures::stream::iter([
                    Ok(CompletionEvent::ToolStarted {
                        id: "lookup".into(),
                    }),
                    Ok(CompletionEvent::Text("Checking battery life.".into())),
                    Ok(CompletionEvent::Boundary),
                ])
                .chain(futures::stream::once(async move {
                    tool_done.notified().await;
                    Ok(CompletionEvent::ToolFinished {
                        id: "lookup".into(),
                    })
                })),
            ) as CompletionStream
        }),
        synthesize: sync3(move |_, _, _| {
            if tries.fetch_add(1, Ordering::SeqCst) == 0 {
                Err(server::retry::transient("temporary synthesis overload"))
            } else {
                Ok(vec![6000; protocol::SAMPLES_PER_FRAME])
            }
        }),
        ..answering()
    };
    let dir = memory_dir();
    let bound = legacy_bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
    let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
        .await
        .unwrap();
    say(&mut socket, 8000).await;
    let mut last_state = None;
    let marker = loop {
        if let Message::Text(text) = message(&mut socket).await {
            if let Some((_, state, active)) = protocol::parse_state(&text) {
                assert!(active);
                last_state = Some(state);
            }
            if let Some(id) = protocol::parse_segment_end(&text) {
                break id;
            }
        }
    };
    assert_eq!(last_state, Some(protocol::BusinessState::Working));
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    socket
        .send(Message::Text(protocol::played_text(marker).into()))
        .await
        .unwrap();
    release_tool.notify_one();
    finish_playback(&mut socket).await;
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}
