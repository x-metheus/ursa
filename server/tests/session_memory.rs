//! WebSocket 会话 seam for ticket 02. The test is the client.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use server::{CompletionStream, STOP_SILENCE, SessionDoubles};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const FIRST_TRANSCRIPT: &str = "gate seven";
const FIRST_REPLY: &str = "Walk south.";
const SECOND_TRANSCRIPT: &str = "which bus";
const MEMORY_REPLY: &str = "The south bus.";
const NO_MEMORY_REPLY: &str = "No earlier turn.";

const FIRST_SAMPLE: i16 = 8_000;
const SECOND_SAMPLE: i16 = 12_000;

fn remembering() -> SessionDoubles {
    SessionDoubles {
        transcribe: Arc::new(|pcm| {
            if pcm.contains(&FIRST_SAMPLE) {
                FIRST_TRANSCRIPT.to_string()
            } else if pcm.contains(&SECOND_SAMPLE) {
                SECOND_TRANSCRIPT.to_string()
            } else {
                String::new()
            }
        }),
        complete: Arc::new(|dialogue| {
            let reply = if dialogue.contains(FIRST_TRANSCRIPT) && dialogue.contains(FIRST_REPLY) {
                MEMORY_REPLY
            } else if dialogue.contains(FIRST_TRANSCRIPT) {
                FIRST_REPLY
            } else {
                NO_MEMORY_REPLY
            };
            Box::pin(futures::stream::iter(std::iter::once(reply.to_string()))) as CompletionStream
        }),
        synthesize: Arc::new(|text| match text {
            MEMORY_REPLY => vec![0x5A5A; 320],
            NO_MEMORY_REPLY => vec![0x1111; 320],
            _ => vec![0x2222; 320],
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

fn no_memory_pcm() -> Vec<u8> {
    repeated_pcm(0x11, 0x11)
}

fn stop_frames() -> usize {
    (STOP_SILENCE.as_millis() as usize) / 20
}

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

async fn open(addr: SocketAddr) -> Socket {
    let url = format!("ws://{addr}");
    let (socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    socket
}

async fn say(socket: &mut Socket, sample: i16) {
    for _ in 0..3 {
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

async fn playback(socket: &mut Socket) -> Vec<u8> {
    timeout(Duration::from_secs(3), next_binary(socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback")
}

#[tokio::test]
async fn same_session_second_utterance_uses_the_prior_turn() {
    let bound = server::bind(remembering()).await.unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket, FIRST_SAMPLE).await;
    let _first = playback(&mut socket).await;

    say(&mut socket, SECOND_SAMPLE).await;
    let second = playback(&mut socket).await;
    assert_eq!(second, memory_pcm());

    bound.shutdown().await;
}

#[tokio::test]
async fn new_connection_does_not_remember_the_previous_session() {
    let bound = server::bind(remembering()).await.unwrap();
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
    assert_eq!(fresh, no_memory_pcm());

    bound.shutdown().await;
}
