//! Terminal failure speech observed through the real connection and the next model request.
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use server::{
    CompletionEvent, CompletionStream, SessionDoubles, Summarize, TextTarget, WriteOutcome, sync1,
    sync3, sync4,
};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

/// The selected formal-history snapshot. The current combination reads turns
/// from history; the document `recent_sources` preview is retired.
fn history_messages(view: &server::PromptView) -> Vec<serde_json::Value> {
    view.memory()
        .history()
        .selected_snapshot()
        .expect("selected history snapshot")
        .messages
        .clone()
}

fn history_texts(view: &server::PromptView, role: &str) -> Vec<String> {
    history_messages(view)
        .iter()
        .filter(|message| message["role"] == role)
        .flat_map(|message| message["parts"].as_array().cloned().unwrap_or_default())
        .filter_map(|part| part["text"].as_str().map(str::to_owned))
        .collect()
}

/// These fixtures assert the legacy document view's recent sources; the public
/// default bind is the current text combination.
async fn legacy_bind(
    doubles: SessionDoubles,
    dir: impl AsRef<std::path::Path>,
    addr: &str,
) -> std::io::Result<server::BoundSession> {
    server::bind_with_options(doubles, dir, addr, server::SessionOptions::default()).await
}
const ORIGINAL: &str = "compare battery life";
const PROBE: &str = "what happened";
const PRIVATE_ERROR: &str = "provider rejected secret-token-123";
const NOTICE_PCM: i16 = 4321;
const PROBE_PCM: i16 = 5432;

fn memory_dir() -> PathBuf {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    std::env::temp_dir().join(format!(
        "ursa-failure-announcement-{}-{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    ))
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
    timeout(Duration::from_secs(3), socket.next())
        .await
        .expect("session response timed out")
        .expect("session closed")
        .unwrap()
}

async fn notice(socket: &mut Socket) -> u64 {
    let mut cleared = false;
    let mut heard = false;
    loop {
        match message(socket).await {
            Message::Text(text) => {
                assert!(
                    protocol::parse_audio_end(&text).is_none(),
                    "failure must not produce a success marker"
                );
                if text == protocol::clear_text() {
                    cleared = true;
                }
                if let Some(id) = protocol::parse_segment_end(&text) {
                    assert!(heard, "failure marker must follow audible PCM");
                    return id;
                }
            }
            Message::Binary(bytes) => {
                assert!(cleared, "old audio must clear before failure speech");
                assert_eq!(
                    protocol::decode_pcm(&bytes).unwrap(),
                    vec![NOTICE_PCM; protocol::SAMPLES_PER_FRAME]
                );
                heard = true;
            }
            _ => {}
        }
    }
}

fn summarize() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok(if pcm.contains(&9000) { PROBE } else { ORIGINAL }.to_string())
        }),
        complete: Arc::new(|_, _| Box::pin(futures::stream::empty()) as CompletionStream),
        synthesize: sync3(|_, _, _| Ok(vec![NOTICE_PCM; protocol::SAMPLES_PER_FRAME])),
        summarize: Summarize::unmeasured(sync4(|_, _, _, _| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    }
}

#[tokio::test]
async fn confirmed_failure_notice_stays_failed_and_discards_staged_persona() {
    let (spoken_tx, mut spoken_rx) = mpsc::unbounded_channel();
    let (view_tx, mut view_rx) = mpsc::unbounded_channel();
    let doubles = SessionDoubles {
        complete: Arc::new(move |heard, view| {
            if heard == ORIGINAL {
                assert_eq!(
                    view.write(TextTarget::Persona, "uncommitted persona"),
                    WriteOutcome::Staged
                );
                Box::pin(futures::stream::iter([Err(PRIVATE_ERROR.to_string())]))
                    as CompletionStream
            } else {
                view_tx.send(view).unwrap();
                Box::pin(futures::stream::iter([Ok(CompletionEvent::Text(
                    "Ready.".into(),
                ))])) as CompletionStream
            }
        }),
        synthesize: sync3(move |text: String, _: String, _: u64| {
            let sample = if text == "Ready." {
                PROBE_PCM
            } else {
                spoken_tx.send(text).unwrap();
                NOTICE_PCM
            };
            Ok(vec![sample; protocol::SAMPLES_PER_FRAME])
        }),
        ..summarize()
    };
    let dir = memory_dir();
    let bound = legacy_bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
    let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
        .await
        .unwrap();
    say(&mut socket, 8000).await;
    let id = notice(&mut socket).await;
    let explanation = spoken_rx
        .try_recv()
        .expect("failure explanation synthesized");
    assert!(!explanation.is_empty() && explanation.chars().count() <= 100);
    assert!(!explanation.contains("secret-token") && !explanation.contains(PRIVATE_ERROR));
    socket
        .send(Message::Text(protocol::played_text(id).into()))
        .await
        .unwrap();
    socket
        .send(Message::Text(protocol::played_text(id).into()))
        .await
        .unwrap();
    say(&mut socket, 9000).await;
    let view = timeout(Duration::from_secs(3), view_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        view.persona.is_empty(),
        "failure acknowledgment must not submit staged persona"
    );
    let messages = history_messages(&view);
    let failed = messages
        .iter()
        .find(|message| message["role"] == "user" && message["parts"][0]["text"] == ORIGINAL)
        .expect("the failed source is in the selected history");
    assert_eq!(failed["source_state"], "failed");
    let replies = history_texts(&view, "assistant");
    assert_eq!(
        replies.iter().filter(|text| *text == &explanation).count(),
        1,
        "duplicate acknowledgment must not repeat the notice"
    );
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn interrupt_drops_pending_failure_speech_without_saving_unheard_text() {
    let (started_tx, mut started_rx) = mpsc::unbounded_channel();
    let (dropped_tx, mut dropped_rx) = mpsc::unbounded_channel();
    let (view_tx, mut view_rx) = mpsc::unbounded_channel();
    struct Dropped(mpsc::UnboundedSender<()>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            let _ = self.0.send(());
        }
    }
    let doubles = SessionDoubles {
        complete: Arc::new(move |heard, view| {
            if heard == ORIGINAL {
                Box::pin(futures::stream::iter([Err(PRIVATE_ERROR.to_string())]))
                    as CompletionStream
            } else {
                view_tx.send(view).unwrap();
                Box::pin(futures::stream::iter([Ok(CompletionEvent::Text(
                    "Ready.".into(),
                ))])) as CompletionStream
            }
        }),
        synthesize: Arc::new(move |text: String, _: String, _: u64| {
            let started = started_tx.clone();
            let dropped = dropped_tx.clone();
            Box::pin(async move {
                if text == "Ready." {
                    return Ok(vec![PROBE_PCM; protocol::SAMPLES_PER_FRAME]);
                }
                let _guard = Dropped(dropped);
                started.send(()).unwrap();
                std::future::pending::<Result<Vec<i16>, String>>().await
            })
        }),
        ..summarize()
    };
    let dir = memory_dir();
    let bound = legacy_bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
    let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
        .await
        .unwrap();
    say(&mut socket, 8000).await;
    timeout(Duration::from_secs(3), started_rx.recv())
        .await
        .expect("failure synthesis must start")
        .unwrap();
    say(&mut socket, 9000).await;
    timeout(Duration::from_secs(3), dropped_rx.recv())
        .await
        .expect("interrupt must drop failure synthesis")
        .unwrap();
    let view = timeout(Duration::from_secs(3), view_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let messages = history_messages(&view);
    assert_eq!(
        messages
            .iter()
            .filter(|message| message["role"] == "user")
            .count(),
        1
    );
    assert_eq!(messages[0]["source_state"], "failed");
    assert!(history_texts(&view, "assistant").is_empty());
    loop {
        match message(&mut socket).await {
            Message::Binary(bytes) => assert_eq!(
                protocol::decode_pcm(&bytes).unwrap(),
                vec![PROBE_PCM; protocol::SAMPLES_PER_FRAME]
            ),
            Message::Text(text) if protocol::parse_audio_end(&text).is_some() => break,
            _ => {}
        }
    }
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn transcription_failure_speaks_without_inventing_a_user_source() {
    let (view_tx, mut view_rx) = mpsc::unbounded_channel();
    let doubles = SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            if pcm.contains(&9000) {
                Ok(PROBE.to_string())
            } else {
                Err(PRIVATE_ERROR.to_string())
            }
        }),
        complete: Arc::new(move |heard, view| {
            assert_eq!(
                heard, PROBE,
                "failed transcription must never reach the model"
            );
            view_tx.send(view).unwrap();
            Box::pin(futures::stream::iter([Ok(CompletionEvent::Text(
                "Ready.".into(),
            ))])) as CompletionStream
        }),
        ..summarize()
    };
    let dir = memory_dir();
    let bound = legacy_bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
    let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
        .await
        .unwrap();
    say(&mut socket, 8000).await;
    let id = notice(&mut socket).await;
    socket
        .send(Message::Text(protocol::played_text(id).into()))
        .await
        .unwrap();
    say(&mut socket, 9000).await;
    let view = timeout(Duration::from_secs(3), view_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(
        !history_texts(&view, "user")
            .iter()
            .any(|text| text == ORIGINAL),
        "failed transcription and its notice must not invent a source"
    );
    bound.shutdown().await;
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn late_failure_notice_ack_cannot_restore_interrupted_or_forgotten_speech() {
    for forget in [false, true] {
        let (view_tx, mut view_rx) = mpsc::unbounded_channel();
        let doubles = SessionDoubles {
            complete: Arc::new(move |heard, view| {
                view_tx.send(view).unwrap();
                if heard == ORIGINAL {
                    Box::pin(futures::stream::iter([Err(PRIVATE_ERROR.to_string())]))
                        as CompletionStream
                } else {
                    Box::pin(futures::stream::iter([Ok(CompletionEvent::Text(
                        "Ready.".into(),
                    ))])) as CompletionStream
                }
            }),
            ..summarize()
        };
        let dir = memory_dir();
        let bound = legacy_bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
        let (mut socket, _) =
            tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
                .await
                .unwrap();
        say(&mut socket, 8000).await;
        let id = notice(&mut socket).await;
        let original_view = timeout(Duration::from_secs(3), view_rx.recv())
            .await
            .unwrap()
            .unwrap();
        if forget {
            let source = original_view.current_source_id.as_ref().unwrap();
            assert!(
                original_view
                    .memory()
                    .call(serde_json::json!({"action":"forget","source_ids":[source], "expected_profile":"", "profile":""}))
                    .await
                    .is_err(),
                "a failed model's old capability cannot control memory"
            );
            // Forget through the current dialogue, not a retained tool handle
            // belonging to the failed generation.
            say(&mut socket, 9000).await;
            let current_view = timeout(Duration::from_secs(3), view_rx.recv())
                .await
                .unwrap()
                .unwrap();
            current_view
                .memory()
                .call(serde_json::json!({"action":"forget","source_ids":[source], "expected_profile":"", "profile":""}))
                .await
                .unwrap();
        } else {
            socket
                .send(Message::Text(protocol::interrupt_text().into()))
                .await
                .unwrap();
        }
        socket
            .send(Message::Text(protocol::played_text(id).into()))
            .await
            .unwrap();
        say(&mut socket, 9000).await;
        let view = timeout(Duration::from_secs(3), view_rx.recv())
            .await
            .unwrap()
            .unwrap();
        if forget {
            assert!(
                !history_texts(&view, "user")
                    .iter()
                    .any(|text| text == ORIGINAL),
                "notice acknowledgment must not resurrect forgotten input"
            );
        } else {
            let messages = history_messages(&view);
            assert_eq!(
                messages
                    .iter()
                    .filter(|message| message["role"] == "user")
                    .count(),
                1
            );
            assert_eq!(messages[0]["source_state"], "failed");
            assert!(
                history_texts(&view, "assistant").is_empty(),
                "interrupted notice must remain unheard"
            );
        }
        bound.shutdown().await;
        std::fs::remove_dir_all(dir).unwrap();
    }
}
