//! WebSocket 会话 seam for ticket 03. The test is the client.
//!
//! Speech during playback must deliver `{"type":"clear"}` before 停说, drop the
//! rest of that 应答, and answer the new utterance only after the next 停说.

use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use server::{CompletionStream, STOP_SILENCE, SessionDoubles};
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const FIRST_TRANSCRIPT: &str = "where";
const NEXT_TRANSCRIPT: &str = "east";
const PLAYING_REPLY: &str = "Alpha.";
const CANCELLED_REPLY: &str = "Beta.";
const FRESH_REPLY: &str = "Gamma.";
const REMEMBERED_REPLY: &str = "Kept.";

fn interruptible(release: Arc<Notify>) -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: Arc::new(move |pcm| {
            if pcm.iter().all(|sample| *sample == 0) {
                return String::new();
            }
            if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                FIRST_TRANSCRIPT.to_string()
            } else {
                NEXT_TRANSCRIPT.to_string()
            }
        }),
        complete: Arc::new(move |dialogue| {
            let wait = Arc::clone(&release);
            if dialogue.contains(PLAYING_REPLY) || dialogue.contains(CANCELLED_REPLY) {
                let reply = REMEMBERED_REPLY.to_string();
                return Box::pin(futures::stream::iter(std::iter::once(reply))) as CompletionStream;
            }
            if dialogue.contains(NEXT_TRANSCRIPT) {
                let reply = FRESH_REPLY.to_string();
                return Box::pin(futures::stream::iter(std::iter::once(reply))) as CompletionStream;
            }
            let stream = futures::stream::unfold(0u8, move |step| {
                let wait = Arc::clone(&wait);
                async move {
                    match step {
                        0 => Some((PLAYING_REPLY.to_string(), 1u8)),
                        1 => Some(("B".to_string(), 2u8)),
                        2 => {
                            wait.notified().await;
                            Some(("eta.".to_string(), 3u8))
                        }
                        _ => None,
                    }
                }
            });
            Box::pin(stream) as CompletionStream
        }),
        synthesize: Arc::new(|text| match text {
            PLAYING_REPLY => vec![0x1E61; 320],
            CANCELLED_REPLY => vec![0x2B2B; 320],
            FRESH_REPLY => vec![0x3C3C; 320],
            REMEMBERED_REPLY => vec![0x4D4D; 320],
            _ => Vec::new(),
        }),
    }
}

fn pcm_frame(sample: i16) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(640);
    for _ in 0..320 {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

/// Little-endian bytes of 320 samples. Written out so the expected frame is not
/// the server's framer run in reverse.
fn repeated_pcm(lo: u8, hi: u8) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(640);
    for _ in 0..320 {
        bytes.push(lo);
        bytes.push(hi);
    }
    bytes
}

fn playing_pcm() -> Vec<u8> {
    repeated_pcm(0x61, 0x1E)
}

fn cancelled_pcm() -> Vec<u8> {
    repeated_pcm(0x2B, 0x2B)
}

fn fresh_pcm() -> Vec<u8> {
    repeated_pcm(0x3C, 0x3C)
}

fn remembered_pcm() -> Vec<u8> {
    repeated_pcm(0x4D, 0x4D)
}

fn stop_frames() -> usize {
    (STOP_SILENCE.as_millis() as usize) / 20
}

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(doubles: SessionDoubles) -> (server::BoundSession, Socket) {
    let bound = server::bind(doubles).await.unwrap();
    assert_eq!(bound.local_addr.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    let url = format!("ws://{}", bound.local_addr);
    let (socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    (bound, socket)
}

async fn send_frames(socket: &mut Socket, sample: i16, count: usize) {
    for _ in 0..count {
        socket
            .send(Message::Binary(pcm_frame(sample).into()))
            .await
            .unwrap();
    }
}

async fn next_message(socket: &mut Socket) -> Option<Message> {
    socket.next().await.transpose().unwrap()
}

#[tokio::test]
async fn speech_during_playback_clears_before_stop_and_answers_after_the_next_stop() {
    let release = Arc::new(Notify::new());
    let (bound, mut socket) = connect(interruptible(Arc::clone(&release))).await;

    send_frames(&mut socket, 8_000, 3).await;
    send_frames(&mut socket, 0, stop_frames()).await;

    let playing = timeout(Duration::from_secs(3), next_message(&mut socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback");
    assert_eq!(
        playing,
        Message::Binary(playing_pcm().into()),
        "playback PCM did not match the first sentence"
    );

    // Onset only. 停说 is 300 ms of zeros, and those frames are not sent yet.
    send_frames(&mut socket, 8_000, 1).await;

    let clear = timeout(Duration::from_secs(3), next_message(&mut socket))
        .await
        .expect("timed out waiting for clear before 停说")
        .expect("session closed before clear");
    assert_eq!(
        clear,
        Message::Text(r#"{"type":"clear"}"#.into()),
        "speech during playback did not clear"
    );

    release.notify_one();
    let leaked = timeout(Duration::from_millis(400), next_message(&mut socket)).await;
    assert!(
        leaked.is_err(),
        "cancelled 应答 continued after clear: {leaked:?}"
    );

    send_frames(&mut socket, 0, stop_frames()).await;

    let fresh = timeout(Duration::from_secs(3), next_message(&mut socket))
        .await
        .expect("timed out waiting for the reply after the next 停说")
        .expect("session closed before the next reply");
    assert_eq!(
        fresh,
        Message::Binary(fresh_pcm().into()),
        "next playback was not the new utterance"
    );
    assert_ne!(fresh, Message::Binary(cancelled_pcm().into()));
    assert_ne!(fresh, Message::Binary(remembered_pcm().into()));

    bound.shutdown().await;
}
