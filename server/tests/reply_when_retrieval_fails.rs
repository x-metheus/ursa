//! WebSocket 会话 seam for ticket 05. The test is the client.
//!
//! Embedding and the index are setup. The assertion is the playback that
//! arrives after 停说.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use server::{CompletionStream, ONSET_SPEECH, STOP_SILENCE, SessionDoubles, sync1, sync3, sync4};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const REPLY: &str = "Yes.";

fn embedding_refuses() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.iter().any(|sample| *sample != 0) {
                    "hello".to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(|_transcript, _view| {
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(REPLY.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                if text == REPLY {
                    vec![0x5A5A; 320]
                } else {
                    vec![1; 320]
                }
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| String::new())())),
        embed: sync1(|_text| Err("embedding refused".to_string())),
    }
}

fn embedding_works() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.iter().any(|sample| *sample != 0) {
                    "hello".to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(|_transcript, _view| {
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(REPLY.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                if text == REPLY {
                    vec![0x5A5A; 320]
                } else {
                    vec![1; 320]
                }
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| String::new())())),
        embed: sync1(|_text| Ok(vec![1.0, 0.0])),
    }
}

fn pcm_frame(sample: i16) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(640);
    for _ in 0..320 {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

/// Little-endian bytes of 320 samples of i16 0x5A5A. Independent of the server's framer.
fn reply_pcm() -> Vec<u8> {
    let mut bytes = Vec::with_capacity(640);
    for _ in 0..320 {
        bytes.push(0x5A);
        bytes.push(0x5A);
    }
    bytes
}

fn stop_frames() -> usize {
    (STOP_SILENCE.as_millis() as usize) / 20
}

fn onset_frames() -> usize {
    (ONSET_SPEECH.as_millis() as usize) / 20
}

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

fn memory_dir() -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ursa-retrieval-fail-{}-{}",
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

async fn say(socket: &mut Socket) {
    for _ in 0..onset_frames() {
        socket
            .send(Message::Binary(pcm_frame(8_000).into()))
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
async fn embedding_failure_still_plays_after_stop() {
    let dir = memory_dir();
    let bound = server::bind(embedding_refuses(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    // The index is present so this 听写 is embedded. The double refuses.
    std::fs::write(dir.join("index.sqlite"), b"").unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket).await;
    let heard = playback(&mut socket).await;
    assert_eq!(heard, reply_pcm());

    bound.shutdown().await;
}

#[tokio::test]
async fn index_that_will_not_open_still_plays_after_stop() {
    let dir = memory_dir();
    let bound = server::bind(embedding_works(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    // Not a database, so this turn cannot open the index.
    std::fs::write(dir.join("index.sqlite"), b"not an index").unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket).await;
    let heard = playback(&mut socket).await;
    assert_eq!(heard, reply_pcm());

    bound.shutdown().await;
}
