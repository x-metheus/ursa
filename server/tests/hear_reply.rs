//! WebSocket 会话 seam for ticket 01. The test is the client.

use std::net::IpAddr;
use std::net::Ipv4Addr;
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use server::{CompletionStream, ONSET_SPEECH, STOP_SILENCE, SessionDoubles, sync1, sync3, sync4};
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_tungstenite::{WebSocketStream, connect_async, tungstenite::Message};

fn answering() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|_: Arc<[i16]>| Ok((|| "hello".to_string())())),
        complete: Arc::new(|_: String, _| {
            Box::pin(futures::stream::iter(std::iter::once(Ok("Yes."
                .to_string()
                .into())))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                if text == "Yes." {
                    vec![0x1E61; 320]
                } else {
                    vec![1; 320]
                }
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        }),
    }
}

/// `SimpleTextAggregator` keeps a sentence until the next non-space character,
/// so the double yields the first glyph of the second sentence and then waits.
/// "Next." is not available until `release` is notified.
fn withheld_second_sentence(release: Arc<Notify>) -> SessionDoubles {
    let wait = Arc::clone(&release);
    SessionDoubles {
        transcribe: sync1(|_: Arc<[i16]>| Ok((|| "hello".to_string())())),
        complete: Arc::new(move |_: String, _| {
            let wait = Arc::clone(&wait);
            let stream = futures::stream::unfold(0u8, move |step| {
                let wait = Arc::clone(&wait);
                async move {
                    match step {
                        0 => Some((Ok("Yes.".to_string().into()), 1u8)),
                        1 => Some((Ok("N".to_string().into()), 2u8)),
                        2 => {
                            wait.notified().await;
                            Some((Ok("ext.".to_string().into()), 3u8))
                        }
                        _ => None,
                    }
                }
            });
            Box::pin(stream) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                if text == "Yes." {
                    vec![0x1E61; 320]
                } else {
                    vec![1; 320]
                }
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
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

/// Little-endian bytes of 320 samples of i16 0x1E61. Independent of the server's framer.
fn first_sentence_pcm() -> Vec<u8> {
    let mut bytes = Vec::with_capacity(640);
    for _ in 0..320 {
        bytes.push(0x61);
        bytes.push(0x1E);
    }
    bytes
}

fn second_sentence_pcm() -> Vec<u8> {
    let mut bytes = Vec::with_capacity(640);
    for _ in 0..320 {
        bytes.push(0x01);
        bytes.push(0x00);
    }
    bytes
}

fn stop_frames() -> usize {
    (STOP_SILENCE.as_millis() as usize) / 20
}

fn onset_frames() -> usize {
    (ONSET_SPEECH.as_millis() as usize) / 20
}

async fn connect(
    doubles: SessionDoubles,
) -> (
    server::BoundSession,
    WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
) {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ursa-hear-{}-{}",
        std::process::id(),
        N.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    ));
    let bound = server::bind(doubles, dir, "127.0.0.1:0").await.unwrap();
    assert_eq!(bound.local_addr.ip(), IpAddr::V4(Ipv4Addr::LOCALHOST));
    let url = format!("ws://{}", bound.local_addr);
    let (socket, _) = connect_async(&url).await.unwrap();
    (bound, socket)
}

async fn send_frames(
    socket: &mut WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
    sample: i16,
    count: usize,
) {
    for _ in 0..count {
        socket
            .send(Message::Binary(pcm_frame(sample).into()))
            .await
            .unwrap();
    }
}

async fn next_binary(
    socket: &mut WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
) -> Option<Vec<u8>> {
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
async fn ack_playback(
    socket: &mut WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>,
) {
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

#[tokio::test]
async fn session_stays_open_while_frames_are_sent() {
    let (bound, mut socket) = connect(answering()).await;
    send_frames(&mut socket, 8_000, 5).await;
    socket
        .send(Message::Binary(pcm_frame(0).into()))
        .await
        .expect("session closed while frames were still being sent");
    if let Ok(None) = timeout(Duration::from_millis(200), next_binary(&mut socket)).await {
        panic!("session closed after uplink frames");
    }
    bound.shutdown().await;
}

#[tokio::test]
async fn silence_produces_no_playback() {
    let (bound, mut socket) = connect(answering()).await;
    send_frames(&mut socket, 0, stop_frames() + 5).await;
    let heard = timeout(
        STOP_SILENCE + Duration::from_millis(200),
        next_binary(&mut socket),
    )
    .await;
    assert!(heard.is_err(), "silence produced playback: {heard:?}");
    bound.shutdown().await;
}

#[tokio::test]
async fn speech_then_stop_produces_playback() {
    let (bound, mut socket) = connect(answering()).await;
    send_frames(&mut socket, 8_000, onset_frames()).await;
    send_frames(&mut socket, 0, stop_frames()).await;
    let frame = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback");
    assert_eq!(frame, first_sentence_pcm());
    socket
        .send(Message::Binary(pcm_frame(0).into()))
        .await
        .expect("session closed after playback");
    bound.shutdown().await;
}

#[tokio::test]
async fn downlink_frames_are_20ms_pcm() {
    let (bound, mut socket) = connect(answering()).await;
    send_frames(&mut socket, 8_000, onset_frames()).await;
    send_frames(&mut socket, 0, stop_frames()).await;
    let mut frames = Vec::new();
    frames.push(
        timeout(Duration::from_secs(3), next_binary(&mut socket))
            .await
            .expect("timed out waiting for a downlink frame")
            .expect("session closed"),
    );
    while let Ok(Some(frame)) = timeout(Duration::from_millis(200), next_binary(&mut socket)).await
    {
        frames.push(frame);
    }
    assert!(!frames.is_empty());
    for frame in &frames {
        assert_eq!(
            frame.len(),
            640,
            "downlink frame was not 20 ms of 16 kHz PCM"
        );
    }
    bound.shutdown().await;
}

#[tokio::test]
async fn playback_starts_at_the_first_sentence() {
    let release = Arc::new(Notify::new());
    let (bound, mut socket) = connect(withheld_second_sentence(Arc::clone(&release))).await;
    send_frames(&mut socket, 8_000, onset_frames()).await;
    send_frames(&mut socket, 0, stop_frames()).await;

    let first = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the first sentence")
        .expect("session closed before the first sentence");
    assert_eq!(first, first_sentence_pcm());

    let early = timeout(Duration::from_millis(200), next_binary(&mut socket)).await;
    assert!(
        early.is_err(),
        "second sentence played before it was released: {early:?}"
    );

    release.notify_one();
    let second = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the rest of the reply")
        .expect("session closed before the second sentence");
    assert_eq!(second, second_sentence_pcm());
    ack_playback(&mut socket).await;
    bound.shutdown().await;
}
