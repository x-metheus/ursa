//! WebSocket 会话 seam for ticket 02. The test is the client.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use server::{CompletionStream, ONSET_SPEECH, STOP_SILENCE, SessionDoubles, sync1, sync3, sync4};
use tokio::sync::Notify;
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
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&FIRST_SAMPLE) {
                    FIRST_TRANSCRIPT.to_string()
                } else if pcm.contains(&SECOND_SAMPLE) {
                    SECOND_TRANSCRIPT.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(|transcript, view| {
            let reply = if view
                .recent
                .iter()
                .any(|turn| turn.heard == FIRST_TRANSCRIPT && turn.reply == FIRST_REPLY)
                && transcript == SECOND_TRANSCRIPT
            {
                MEMORY_REPLY
            } else if transcript == FIRST_TRANSCRIPT {
                FIRST_REPLY
            } else {
                NO_MEMORY_REPLY
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| match text.as_str() {
                MEMORY_REPLY => vec![0x5A5A; 320],
                NO_MEMORY_REPLY => vec![0x1111; 320],
                _ => vec![0x2222; 320],
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| String::new())())),
        embed: sync1(|_| Ok(vec![1.0, 0.0])),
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

fn stop_frames() -> usize {
    (STOP_SILENCE.as_millis() as usize) / 20
}

fn onset_frames() -> usize {
    (ONSET_SPEECH.as_millis() as usize) / 20
}

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

async fn open(addr: SocketAddr) -> Socket {
    let url = format!("ws://{addr}");
    let (socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    socket
}

async fn say(socket: &mut Socket, sample: i16) {
    for _ in 0..onset_frames() {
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

/// Read one reply frame without reporting it played. Used where the 应答 is
/// deliberately left open, so nothing may be committed.
async fn reply_only(socket: &mut Socket) -> Vec<u8> {
    timeout(Duration::from_secs(3), next_binary(socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback")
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
async fn same_session_second_utterance_uses_the_prior_turn() {
    let bound = server::bind(remembering(), memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket, FIRST_SAMPLE).await;
    let _first = playback(&mut socket).await;

    say(&mut socket, SECOND_SAMPLE).await;
    let second = playback(&mut socket).await;
    assert_eq!(second, memory_pcm());

    bound.shutdown().await;
}

#[tokio::test]
async fn new_connection_still_remembers_the_previous_session() {
    let bound = server::bind(remembering(), memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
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
    assert_eq!(fresh, memory_pcm());

    bound.shutdown().await;
}

#[tokio::test]
async fn restarted_server_still_remembers_the_previous_session() {
    let dir = memory_dir();
    let bound = server::bind(remembering(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut first = open(bound.local_addr).await;

    say(&mut first, FIRST_SAMPLE).await;
    let _opened = playback(&mut first).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    bound.shutdown().await;

    let bound = server::bind(remembering(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut second = open(bound.local_addr).await;
    say(&mut second, SECOND_SAMPLE).await;
    let fresh = playback(&mut second).await;
    assert_eq!(fresh, memory_pcm());

    bound.shutdown().await;
}

const EVICTED_TRANSCRIPT: &str = "gate zero";
const PROBE_TRANSCRIPT: &str = "what remains";
const NEXT_PROBE_TRANSCRIPT: &str = "what remains next";
const SUMMARY_ONCE: &str = "folded gate";
const SUMMARY_AGAIN: &str = "rewritten gate";
const FOLLOWS_SUMMARY: &str = "Follows the summary.";
const MISSED_SUMMARY: &str = "Missed the summary.";
const FILL_SAMPLE: i16 = 9_000;

/// Eleven finished turns are 22 messages: two past the window of 20.
const TURNS_THAT_OVERFLOW: usize = 11;

fn follows_summary(transcript: &str, view: &server::PromptView) -> bool {
    (transcript == PROBE_TRANSCRIPT || transcript == NEXT_PROBE_TRANSCRIPT)
        && view.summary.as_deref() == Some(SUMMARY_ONCE)
        && view
            .recent
            .iter()
            .all(|turn| turn.heard != EVICTED_TRANSCRIPT)
}

fn windowed(hold_probe: Option<Arc<Notify>>) -> SessionDoubles {
    let heard = Arc::new(AtomicUsize::new(0));
    let summaries = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            Ok((|| {
                if !pcm.contains(&FILL_SAMPLE) {
                    return String::new();
                }
                match heard.fetch_add(1, Ordering::SeqCst) {
                    0 => EVICTED_TRANSCRIPT.to_string(),
                    11 => PROBE_TRANSCRIPT.to_string(),
                    12 => NEXT_PROBE_TRANSCRIPT.to_string(),
                    n => format!("turn {n}"),
                }
            })())
        }),
        complete: Arc::new(move |transcript, view| {
            let reply = if follows_summary(&transcript, &view) {
                FOLLOWS_SUMMARY
            } else if transcript == PROBE_TRANSCRIPT || transcript == NEXT_PROBE_TRANSCRIPT {
                MISSED_SUMMARY
            } else {
                "Noted."
            };
            if transcript == PROBE_TRANSCRIPT {
                if let Some(release) = hold_probe.clone() {
                    let reply = reply.to_string();
                    let stream = futures::stream::unfold(0u8, move |step| {
                        let release = Arc::clone(&release);
                        let reply = reply.clone();
                        async move {
                            match step {
                                0 => Some((Ok(reply), 1u8)),
                                1 => Some((Ok("N".to_string()), 2u8)),
                                _ => {
                                    release.notified().await;
                                    None
                                }
                            }
                        }
                    });
                    return Box::pin(stream) as CompletionStream;
                }
            }
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| match text.as_str() {
                FOLLOWS_SUMMARY => vec![0x6B6B; 320],
                MISSED_SUMMARY => vec![0x1111; 320],
                _ => vec![0x2222; 320],
            })())
        }),
        summarize: sync4(move |_previous, _fallen, _persona, _profile| {
            Ok((|| {
                if summaries.fetch_add(1, Ordering::SeqCst) == 0 {
                    SUMMARY_ONCE.to_string()
                } else {
                    SUMMARY_AGAIN.to_string()
                }
            })())
        }),
        embed: sync1(|_| Ok(vec![1.0, 0.0])),
    }
}

fn follows_summary_pcm() -> Vec<u8> {
    repeated_pcm(0x6B, 0x6B)
}

#[tokio::test]
async fn reply_after_twenty_messages_follows_the_summary_not_the_evicted_transcript() {
    let bound = server::bind(windowed(None), memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    for _ in 0..TURNS_THAT_OVERFLOW {
        say(&mut socket, FILL_SAMPLE).await;
        let _filled = playback(&mut socket).await;
    }

    say(&mut socket, FILL_SAMPLE).await;
    let followed = playback(&mut socket).await;
    assert_eq!(followed, follows_summary_pcm());

    bound.shutdown().await;
}

/// The first probe's 应答 stays open, so that turn is not stored and the next
/// reply still sees the summary written for the same messages.
#[tokio::test]
async fn next_reply_still_follows_the_same_summary() {
    let release = Arc::new(Notify::new());
    let bound = server::bind(
        windowed(Some(Arc::clone(&release))),
        memory_dir(),
        "127.0.0.1:0",
    )
    .await
    .unwrap();
    let mut first = open(bound.local_addr).await;

    for _ in 0..TURNS_THAT_OVERFLOW {
        say(&mut first, FILL_SAMPLE).await;
        let _filled = playback(&mut first).await;
    }

    say(&mut first, FILL_SAMPLE).await;
    // Not acked: this 应答 is still open, so it is not stored.
    let followed = reply_only(&mut first).await;
    assert_eq!(followed, follows_summary_pcm());

    let mut second = open(bound.local_addr).await;
    say(&mut second, FILL_SAMPLE).await;
    let again = playback(&mut second).await;
    assert_eq!(again, follows_summary_pcm());

    release.notify_waiters();
    bound.shutdown().await;
}

/// Summarize always returns a different literal, so playback follows the stored
/// summary only when the server does not ask for another one.
fn rewriting() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&FILL_SAMPLE) {
                    PROBE_TRANSCRIPT.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(|transcript, view| {
            let reply = if follows_summary(&transcript, &view) {
                FOLLOWS_SUMMARY
            } else {
                MISSED_SUMMARY
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| match text.as_str() {
                FOLLOWS_SUMMARY => vec![0x6B6B; 320],
                _ => vec![0x1111; 320],
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| {
            Ok((|| SUMMARY_AGAIN.to_string())())
        }),
        embed: sync1(|_| Ok(vec![1.0, 0.0])),
    }
}

#[tokio::test]
async fn restarted_server_still_follows_the_written_summary() {
    let dir = memory_dir();
    let bound = server::bind(windowed(None), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    for _ in 0..TURNS_THAT_OVERFLOW {
        say(&mut socket, FILL_SAMPLE).await;
        let _filled = playback(&mut socket).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;
    bound.shutdown().await;

    let bound = server::bind(rewriting(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket, FILL_SAMPLE).await;
    let followed = playback(&mut socket).await;
    assert_eq!(followed, follows_summary_pcm());

    bound.shutdown().await;
}

fn memory_dir() -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ursa-memory-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}
