//! WebSocket seam for ticket 02: 按键对讲即时打断 (interrupt 链路).
//!
//! An uplink `{"type":"interrupt"}` text frame from the client must:
//! 1. Immediately drop in-flight playback, cancel completion, and send `clear` downlink.
//! 2. Drop the cancelled 应答 from 记忆.
//! 3. Allow a fresh speech + finish to be answered and remembered.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use protocol::{FRAME_BYTES, SAMPLES_PER_FRAME};
use server::{CompletionStream, SessionDoubles, sync1, sync3, sync4};
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const FIRST_TRANSCRIPT: &str = "first question";
const NEXT_TRANSCRIPT: &str = "second question";
const PLAYING_REPLY: &str = "Alpha.";
const FRESH_REPLY: &str = "Beta.";
const REMEMBERED_REPLY: &str = "Kept.";
const SPEECH_SAMPLE: i16 = 8_000;

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

fn pcm_frame(sample: i16) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(FRAME_BYTES);
    for _ in 0..SAMPLES_PER_FRAME {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

fn memory_dir() -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ursa-test-button-interrupt-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

async fn open(addr: SocketAddr) -> Socket {
    let url = format!("ws://{addr}");
    let (socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    socket
}

async fn send_frames(socket: &mut Socket, sample: i16, count: usize) {
    let frame = pcm_frame(sample);
    for _ in 0..count {
        socket
            .send(Message::Binary(frame.clone().into()))
            .await
            .unwrap();
    }
}

async fn send_text(socket: &mut Socket, text: &'static str) {
    socket.send(Message::Text(text.into())).await.unwrap();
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

fn turns_on_disk(dir: &Path) -> Vec<(String, String)> {
    let path = dir.join("memory.json");
    let Ok(bytes) = std::fs::read(&path) else {
        return Vec::new();
    };
    let value: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let Some(turns) = value.get("sources").and_then(|t| t.as_array()) else {
        return Vec::new();
    };
    turns
        .iter()
        .map(|t| {
            (
                t.get("heard")
                    .and_then(|h| h.as_str())
                    .unwrap_or("")
                    .to_string(),
                t.get("reply")
                    .and_then(|r| r.as_str())
                    .unwrap_or("")
                    .to_string(),
            )
        })
        .collect()
}

fn interruptible(release: Arc<Notify>) -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            if pcm.iter().all(|sample| *sample == 0) {
                return Ok(String::new());
            }
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                Ok(FIRST_TRANSCRIPT.to_string())
            } else {
                Ok(NEXT_TRANSCRIPT.to_string())
            }
        }),
        complete: Arc::new(move |transcript, view| {
            let kept_cancelled = view
                .recent
                .iter()
                .any(|turn| turn.reply.contains(PLAYING_REPLY));
            if kept_cancelled || transcript.contains(NEXT_TRANSCRIPT) {
                let reply = if kept_cancelled {
                    REMEMBERED_REPLY
                } else {
                    FRESH_REPLY
                };
                return Box::pin(futures::stream::iter(std::iter::once(
                    Ok(reply.to_string()),
                ))) as CompletionStream;
            }
            let wait = Arc::clone(&release);
            let stream = futures::stream::unfold(0u8, move |step| {
                let wait = Arc::clone(&wait);
                async move {
                    match step {
                        0 => Some((Ok(PLAYING_REPLY.to_string()), 1u8)),
                        1 => Some((Ok("B".to_string()), 2u8)),
                        2 => {
                            wait.notified().await;
                            Some((Ok("eta.".to_string()), 3u8))
                        }
                        _ => None,
                    }
                }
            });
            Box::pin(stream) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok(match text.as_str() {
                PLAYING_REPLY => vec![0x1E61; 320],
                FRESH_REPLY => vec![0x3C3C; 320],
                REMEMBERED_REPLY => vec![0x4D4D; 320],
                _ => Vec::new(),
            })
        }),
        summarize: sync4(|_, _, _, _| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        }),
    }
}

#[tokio::test]
async fn interrupt_during_playback_sends_clear_and_keeps_cancelled_turn_out_of_memory() {
    let dir = memory_dir();
    let release = Arc::new(Notify::new());
    let doubles = interruptible(Arc::clone(&release));
    let bound = server::bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
    let mut socket = open(bound.local_addr).await;

    // Send first question + finish (20 frames = 400ms speech)
    send_frames(&mut socket, SPEECH_SAMPLE, 20).await;
    send_text(&mut socket, protocol::finish_text()).await;

    // Wait for the first binary playback frame
    let first_msg = timeout(Duration::from_secs(3), socket.next())
        .await
        .expect("timed out waiting for first audio frame")
        .unwrap()
        .unwrap();
    assert!(
        matches!(first_msg, Message::Binary(_)),
        "expected binary audio frame, got {first_msg:?}"
    );

    // Immediately send interrupt
    send_text(&mut socket, protocol::interrupt_text()).await;

    // Must receive a `clear` message
    let mut received_clear = false;
    while let Ok(Some(Ok(msg))) = timeout(Duration::from_secs(1), socket.next()).await {
        if let Message::Text(text) = msg {
            if text.contains("clear") {
                received_clear = true;
                break;
            }
        }
    }
    assert!(received_clear, "expected clear text frame on interrupt");

    // Release the blocked completion stream so it can exit cleanly
    release.notify_one();
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Send second question + finish
    send_frames(&mut socket, SPEECH_SAMPLE, 20).await;
    send_text(&mut socket, protocol::finish_text()).await;

    // Second reply should arrive
    let mut got_second_audio = false;
    while let Ok(msg) = timeout(Duration::from_secs(3), socket.next()).await {
        match msg {
            Some(Ok(Message::Binary(pcm))) if pcm.len() == FRAME_BYTES => {
                got_second_audio = true;
                break;
            }
            Some(Ok(_)) => continue,
            _ => break,
        }
    }
    assert!(
        got_second_audio,
        "second reply should arrive after interrupt"
    );
    // Report the second reply played, so 记忆 has a chance to store it.
    ack_playback(&mut socket).await;

    let turns = turns_on_disk(&dir);
    // The first turn MUST NOT be in memory
    assert!(
        turns.iter().all(|(h, _)| h != FIRST_TRANSCRIPT),
        "interrupted turn must not be stored in memory: {turns:?}"
    );

    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn interrupt_while_thinking_cancels_completion_and_sends_clear() {
    let dir = memory_dir();
    let release = Arc::new(Notify::new());
    let wait = Arc::clone(&release);

    let doubles = SessionDoubles {
        transcribe: sync1(|_: Arc<[i16]>| Ok("slow question".to_string())),
        complete: Arc::new(move |_transcript: String, _view| {
            let wait = Arc::clone(&wait);
            let stream = futures::stream::unfold(0u8, move |step| {
                let wait = Arc::clone(&wait);
                async move {
                    match step {
                        0 => {
                            wait.notified().await;
                            Some((Ok("Slow reply.".to_string()), 1u8))
                        }
                        _ => None,
                    }
                }
            });
            Box::pin(stream) as CompletionStream
        }),
        synthesize: sync3(|_: String, _: String, _: u64| Ok(vec![3000; SAMPLES_PER_FRAME])),
        summarize: sync4(|_, _, _, _| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        }),
    };

    let bound = server::bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
    let mut socket = open(bound.local_addr).await;

    send_frames(&mut socket, SPEECH_SAMPLE, 20).await;
    send_text(&mut socket, protocol::finish_text()).await;

    // Give server a moment to enter thinking
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Send interrupt while it is still waiting in completion
    send_text(&mut socket, protocol::interrupt_text()).await;

    // Allow the server task to receive and process the interrupt frame from the socket
    tokio::time::sleep(Duration::from_millis(30)).await;

    // Should get `clear` and NO audio frames
    let mut received_clear = false;
    let mut received_audio = false;

    // Release completion stream so it doesn't hang forever
    release.notify_waiters();

    // Drain messages for 200ms
    let drain_timeout = tokio::time::sleep(Duration::from_millis(200));
    tokio::pin!(drain_timeout);

    loop {
        tokio::select! {
            _ = &mut drain_timeout => break,
            msg = socket.next() => {
                eprintln!("RECEIVED MSG IN DRAIN: {:?}", msg);
                match msg {
                    Some(Ok(Message::Text(t))) if t.contains("clear") => {
                        received_clear = true;
                    }
                    Some(Ok(Message::Binary(_))) => {
                        received_audio = true;
                    }
                    _ => {}
                }
            }
        }
    }

    assert!(
        received_clear,
        "expected clear message on interrupt while thinking"
    );
    assert!(
        !received_audio,
        "no audio should arrive when interrupted while thinking"
    );

    let turns = turns_on_disk(&dir);
    assert!(
        turns.is_empty(),
        "interrupted turn must not be committed to memory"
    );

    let _ = std::fs::remove_dir_all(&dir);
}
