//! WebSocket seam for 对讲 button uplink (ticket 01).
//!
//! A 按键 press streams 20 ms PCM frames and ends with `{"type":"finish"}`.
//! The 服务端 must 听写 and answer at once, without the 300 ms 静音门限, and
//! silently drop a tap that carried no speech. A press that starts with
//! `{"type":"interrupt"}` collects audio even before the VAD would.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use server::{CompletionStream, SessionDoubles, Summarize, sync1, sync3, sync4};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const HEARD: &str = "hello";
const REPLY: &str = "Yes.";
const SPEECH: i16 = 7_000;
/// The 合成 double returns 320 samples of 0x1E61 for `REPLY`.
const REPLY_LO: u8 = 0x61;
const REPLY_HI: u8 = 0x1E;

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

fn answering(transcribe: Arc<AtomicUsize>, complete: Arc<AtomicUsize>) -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            if !pcm.contains(&SPEECH) {
                return Ok(String::new());
            }
            transcribe.fetch_add(1, Ordering::SeqCst);
            Ok(HEARD.to_string())
        }),
        complete: Arc::new(move |transcript, _view| {
            if transcript == HEARD {
                complete.fetch_add(1, Ordering::SeqCst);
            }
            Box::pin(futures::stream::iter(std::iter::once(Ok(REPLY
                .to_string()
                .into())))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            if text == REPLY {
                Ok(vec![i16::from_le_bytes([REPLY_LO, REPLY_HI]); 320])
            } else {
                Ok(vec![1; 320])
            }
        }),
        summarize: Summarize::unmeasured(sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    }
}

fn pcm_frame(sample: i16) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(640);
    for _ in 0..320 {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

/// Little-endian bytes of 320 samples of the 合成 reply. Independent of the
/// server's framer.
fn reply_pcm() -> Vec<u8> {
    let mut bytes = Vec::with_capacity(640);
    for _ in 0..320 {
        bytes.push(REPLY_LO);
        bytes.push(REPLY_HI);
    }
    bytes
}

fn memory_dir() -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ursa-button-finish-{}-{}",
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
    for _ in 0..count {
        socket
            .send(Message::Binary(pcm_frame(sample).into()))
            .await
            .unwrap();
    }
}

async fn send_text(socket: &mut Socket, text: &'static str) {
    socket.send(Message::Text(text.into())).await.unwrap();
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
/// Confirmed assistant speech waits for playback acknowledgment.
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

/// Confirmed assistant replies already written to 记忆, as `(听写, 应答)`.
fn turns_on_disk(dir: &Path) -> Vec<(String, String)> {
    let Ok(bytes) = std::fs::read(dir.join("memory.json")) else {
        return Vec::new();
    };
    let Ok(document) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return Vec::new();
    };
    document["sources"]
        .as_array()
        .map(|turns| {
            turns
                .iter()
                .filter(|source| {
                    source["reply"]
                        .as_str()
                        .is_some_and(|reply| !reply.is_empty())
                })
                .map(|turn| {
                    (
                        turn["heard"].as_str().unwrap_or_default().to_string(),
                        turn["reply"].as_str().unwrap_or_default().to_string(),
                    )
                })
                .collect()
        })
        .unwrap_or_default()
}

#[tokio::test]
async fn finish_after_speech_answers_at_once_and_commits_to_memory() {
    let dir = memory_dir();
    let transcribe = Arc::new(AtomicUsize::new(0));
    let complete = Arc::new(AtomicUsize::new(0));
    let bound = server::bind(
        answering(Arc::clone(&transcribe), Arc::clone(&complete)),
        &dir,
        "127.0.0.1:0",
    )
    .await
    .unwrap();
    let mut socket = open(bound.local_addr).await;

    // 400 ms of speech and then `finish`, with no silence padding: without the
    // text frame the VAD would never reach 停说 and nothing would be heard.
    send_frames(&mut socket, SPEECH, 20).await;
    send_text(&mut socket, protocol::finish_text()).await;

    let heard = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for playback after finish")
        .expect("session closed before playback");
    assert_eq!(heard, reply_pcm());
    assert_eq!(transcribe.load(Ordering::SeqCst), 1);
    assert_eq!(complete.load(Ordering::SeqCst), 1);
    ack_playback(&mut socket).await;

    // Assistant speech is written when the client reports playback ended.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let turns = loop {
        let turns = turns_on_disk(&dir);
        if !turns.is_empty() {
            break turns;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "finished turn was not committed to memory"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert_eq!(turns, vec![(HEARD.to_string(), REPLY.to_string())]);

    bound.shutdown().await;
}

#[tokio::test]
async fn finish_on_a_short_silent_tap_is_dropped() {
    let dir = memory_dir();
    let transcribe = Arc::new(AtomicUsize::new(0));
    let complete = Arc::new(AtomicUsize::new(0));
    let bound = server::bind(
        answering(Arc::clone(&transcribe), Arc::clone(&complete)),
        &dir,
        "127.0.0.1:0",
    )
    .await
    .unwrap();
    let mut socket = open(bound.local_addr).await;

    // Button down (`interrupt` starts collection), 100 ms of silence, button
    // up. Well under the 200 ms floor, so the gate drops it.
    send_text(&mut socket, protocol::interrupt_text()).await;
    send_frames(&mut socket, 0, 5).await;
    send_text(&mut socket, protocol::finish_text()).await;

    let heard = timeout(Duration::from_millis(500), next_binary(&mut socket)).await;
    assert!(heard.is_err(), "a silent tap produced playback: {heard:?}");
    assert_eq!(transcribe.load(Ordering::SeqCst), 0, "听写 ran for a tap");
    assert_eq!(complete.load(Ordering::SeqCst), 0, "应答 ran for a tap");
    assert!(
        turns_on_disk(&dir).is_empty(),
        "a silent tap was committed to memory"
    );

    // The dropped tap left no PCM behind: the next hold is answered on its own.
    send_frames(&mut socket, SPEECH, 20).await;
    send_text(&mut socket, protocol::finish_text()).await;
    let heard = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for playback after the dropped tap")
        .expect("session closed before playback");
    assert_eq!(heard, reply_pcm());
    assert_eq!(transcribe.load(Ordering::SeqCst), 1);
    bound.shutdown().await;
}

#[tokio::test]
async fn discarded_short_hold_closes_capture_and_allows_the_next_press() {
    let dir = memory_dir();
    let transcribe = Arc::new(AtomicUsize::new(0));
    let complete = Arc::new(AtomicUsize::new(0));
    let bound = server::bind(answering(transcribe.clone(), complete), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    send_text(&mut socket, protocol::interrupt_text()).await;
    send_frames(&mut socket, SPEECH, 5).await;
    send_text(&mut socket, protocol::interrupt_text()).await;
    send_text(&mut socket, protocol::finish_text()).await;
    timeout(Duration::from_secs(3), async {
        loop {
            match socket.next().await.unwrap().unwrap() {
                Message::Binary(_) => panic!("discarded hold produced audio"),
                Message::Text(text) => {
                    if let Some((_, protocol::BusinessState::Listening, false)) =
                        protocol::parse_state(&text)
                    {
                        break;
                    }
                }
                _ => {}
            }
        }
    })
    .await
    .expect("short release left capture active");
    assert_eq!(transcribe.load(Ordering::SeqCst), 0);
    send_text(&mut socket, protocol::interrupt_text()).await;
    send_frames(&mut socket, SPEECH, 20).await;
    send_text(&mut socket, protocol::finish_text()).await;
    assert_eq!(
        timeout(Duration::from_secs(3), next_binary(&mut socket))
            .await
            .unwrap()
            .unwrap(),
        reply_pcm()
    );
    assert_eq!(transcribe.load(Ordering::SeqCst), 1);
    bound.shutdown().await;
}

/// 按键: `interrupt` on the press starts collection at once, so a hold shorter
/// than the VAD onset still reaches 听写 when `finish` arrives.
#[tokio::test]
async fn interrupt_then_a_short_hold_still_answers() {
    let dir = memory_dir();
    let transcribe = Arc::new(AtomicUsize::new(0));
    let complete = Arc::new(AtomicUsize::new(0));
    let bound = server::bind(
        answering(Arc::clone(&transcribe), Arc::clone(&complete)),
        &dir,
        "127.0.0.1:0",
    )
    .await
    .unwrap();
    let mut socket = open(bound.local_addr).await;

    send_text(&mut socket, protocol::interrupt_text()).await;
    // 200 ms is below `ONSET_SPEECH`, so the VAD alone would collect nothing.
    send_frames(&mut socket, SPEECH, 10).await;
    send_text(&mut socket, protocol::finish_text()).await;

    let heard = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for playback after a short hold")
        .expect("session closed before playback");
    assert_eq!(heard, reply_pcm());
    assert_eq!(transcribe.load(Ordering::SeqCst), 1);

    bound.shutdown().await;
}
