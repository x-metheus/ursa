//! WebSocket 会话 seam for ticket 03. The test is the client.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use server::{CompletionStream, ONSET_SPEECH, STOP_SILENCE, SessionDoubles, sync1, sync3, sync4};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const EVICTED_REPLY: &str = "The fountain is south of the gate.";
const RELATED_HEARD: &str = "where is the fountain";
const FETCHED: &str = "Fetched the fountain.";
const FETCHED_TWICE: &str = "Fetched the fountain twice.";
const MISSED: &str = "Missed the fountain.";

const FILL_SAMPLE: i16 = 9_000;

/// Eleven finished turns are 22 messages: the oldest 应答 falls out of the latest 20.
const TURNS_THAT_OVERFLOW: usize = 11;

/// Same vector for the evicted 应答 and the 听写 about it. Anything else is orthogonal.
fn embed(text: &str) -> Result<Vec<f32>, String> {
    if text == EVICTED_REPLY || text == RELATED_HEARD {
        Ok(vec![1.0, 0.0])
    } else {
        Ok(vec![0.0, 1.0])
    }
}

fn fetching() -> SessionDoubles {
    fetching_at(0)
}

fn fetching_at(next_heard: usize) -> SessionDoubles {
    let heard = Arc::new(AtomicUsize::new(next_heard));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            Ok((|| {
                if !pcm.contains(&FILL_SAMPLE) {
                    return String::new();
                }
                match heard.fetch_add(1, Ordering::SeqCst) {
                    0 => "gate zero".to_string(),
                    11 => RELATED_HEARD.to_string(),
                    n => format!("turn {n}"),
                }
            })())
        }),
        complete: Arc::new(|transcript, view| {
            let copies = view
                .retrieved
                .iter()
                .filter(|reply| reply.as_str() == EVICTED_REPLY)
                .count();
            let reply = if transcript == RELATED_HEARD && copies > 1 {
                FETCHED_TWICE
            } else if transcript == RELATED_HEARD
                && view.retrieved == vec![EVICTED_REPLY.to_string()]
            {
                FETCHED
            } else if transcript == RELATED_HEARD {
                MISSED
            } else if transcript == "gate zero" {
                EVICTED_REPLY
            } else {
                "Noted."
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| match text.as_str() {
                FETCHED => vec![0x7C7C; 320],
                FETCHED_TWICE => vec![0x5A5A; 320],
                MISSED => vec![0x1111; 320],
                _ => vec![0x2222; 320],
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| "folded".to_string())())),
        embed: sync1(|text: String| embed(&text)),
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

fn fetched_pcm() -> Vec<u8> {
    repeated_pcm(0x7C, 0x7C)
}

const MATCHES: [&str; 6] = [
    "Match zero.",
    "Match one.",
    "Match two.",
    "Match three.",
    "Match four.",
    "Match five.",
];
const CAPPED: &str = "Fetched five.";

/// Six matching 应答 fall out, so a cap of five is visible in the playback.
const TURNS_BEFORE_CAP: usize = 16;

fn capped(retrieved: &[String]) -> bool {
    retrieved.len() == 5
        && retrieved
            .iter()
            .all(|reply| MATCHES.contains(&reply.as_str()))
}

fn capping() -> SessionDoubles {
    let heard = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            Ok((|| {
                if !pcm.contains(&FILL_SAMPLE) {
                    return String::new();
                }
                let n = heard.fetch_add(1, Ordering::SeqCst);
                if n == TURNS_BEFORE_CAP {
                    RELATED_HEARD.to_string()
                } else {
                    format!("turn {n}")
                }
            })())
        }),
        complete: Arc::new(|transcript, view| {
            let reply = if transcript == RELATED_HEARD && capped(&view.retrieved) {
                CAPPED.to_string()
            } else if transcript == RELATED_HEARD {
                MISSED.to_string()
            } else if let Some(index) = transcript
                .strip_prefix("turn ")
                .and_then(|n| n.parse::<usize>().ok())
            {
                if index < MATCHES.len() {
                    MATCHES[index].to_string()
                } else {
                    "Noted.".to_string()
                }
            } else {
                "Noted.".to_string()
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| match text.as_str() {
                CAPPED => vec![0x4E4E; 320],
                MISSED => vec![0x1111; 320],
                _ => vec![0x2222; 320],
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| "folded".to_string())())),
        embed: sync1(|text: String| {
            if text == RELATED_HEARD || MATCHES.contains(&text.as_str()) {
                Ok(vec![1.0, 0.0])
            } else {
                Ok(vec![0.0, 1.0])
            }
        }),
    }
}

fn capped_pcm() -> Vec<u8> {
    repeated_pcm(0x4E, 0x4E)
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
async fn dictation_about_an_evicted_reply_hears_that_it_was_fetched() {
    let bound = server::bind(fetching(), memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    for _ in 0..TURNS_THAT_OVERFLOW {
        say(&mut socket, FILL_SAMPLE).await;
        let _filled = playback(&mut socket).await;
    }

    say(&mut socket, FILL_SAMPLE).await;
    let fetched = playback(&mut socket).await;
    assert_eq!(fetched, fetched_pcm());

    bound.shutdown().await;
}

#[tokio::test]
async fn restarted_server_still_fetches_the_evicted_reply() {
    let dir = memory_dir();
    let bound = server::bind(fetching(), &dir, "127.0.0.1:0").await.unwrap();
    let mut socket = open(bound.local_addr).await;

    for _ in 0..TURNS_THAT_OVERFLOW {
        say(&mut socket, FILL_SAMPLE).await;
        let _filled = playback(&mut socket).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    bound.shutdown().await;

    let bound = server::bind(fetching_at(TURNS_THAT_OVERFLOW), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket, FILL_SAMPLE).await;
    let fetched = playback(&mut socket).await;
    assert_eq!(fetched, fetched_pcm());

    bound.shutdown().await;
}

#[tokio::test]
async fn lost_index_still_fetches_the_evicted_reply_once() {
    let dir = memory_dir();
    let bound = server::bind(fetching(), &dir, "127.0.0.1:0").await.unwrap();
    let mut socket = open(bound.local_addr).await;

    for _ in 0..TURNS_THAT_OVERFLOW {
        say(&mut socket, FILL_SAMPLE).await;
        let _filled = playback(&mut socket).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    bound.shutdown().await;

    std::fs::remove_file(dir.join("index.sqlite")).unwrap();

    let bound = server::bind(fetching_at(TURNS_THAT_OVERFLOW), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket, FILL_SAMPLE).await;
    let fetched = playback(&mut socket).await;
    assert_eq!(fetched, fetched_pcm());

    bound.shutdown().await;
}

/// The embedding call refused the evicted 应答, so its row never reached the
/// index. The next start retries that write; otherwise the 应答 that left the
/// window could never be fetched again.
#[tokio::test]
async fn an_embedding_failure_is_retried_by_the_next_start() {
    let dir = memory_dir();
    let fail = Arc::new(AtomicBool::new(true));
    let mut doubles = fetching();
    let flag = Arc::clone(&fail);
    doubles.embed = sync1(move |text: String| {
        if flag.load(Ordering::SeqCst) && text == EVICTED_REPLY {
            Err("embed refused (503)".to_string())
        } else {
            embed(&text)
        }
    });

    let bound = server::bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
    let mut socket = open(bound.local_addr).await;
    for _ in 0..TURNS_THAT_OVERFLOW {
        say(&mut socket, FILL_SAMPLE).await;
        let _filled = playback(&mut socket).await;
    }
    tokio::time::sleep(Duration::from_millis(300)).await;
    bound.shutdown().await;

    fail.store(false, Ordering::SeqCst);
    let bound = server::bind(fetching_at(TURNS_THAT_OVERFLOW), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket, FILL_SAMPLE).await;
    let fetched = playback(&mut socket).await;
    assert_eq!(
        fetched,
        fetched_pcm(),
        "the unindexed 应答 was never retried"
    );

    bound.shutdown().await;
}

#[tokio::test]
async fn one_fetch_returns_at_most_five_earlier_replies() {
    let bound = server::bind(capping(), memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    for _ in 0..TURNS_BEFORE_CAP {
        say(&mut socket, FILL_SAMPLE).await;
        let _filled = playback(&mut socket).await;
        // The next 听写 must start after playback has finished, or it is 打断.
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    say(&mut socket, FILL_SAMPLE).await;
    let fetched = playback(&mut socket).await;
    assert_eq!(fetched, capped_pcm());

    bound.shutdown().await;
}

const STILL_HERE: &str = "Still here.";
const OLD_FOUNTAIN: &str = "Old fountain.";
const ASK_FOUNTAIN: &str = "where was the fountain";
const LEFT_RECENT: &str = "Left the recent one.";

/// Twelve finished turns: two 应答 fall out, and the first of those is said again inside the latest 20.
const TURNS_BEFORE_RECENT: usize = 12;

fn leaving_recent() -> SessionDoubles {
    let heard = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            Ok((|| {
                if !pcm.contains(&FILL_SAMPLE) {
                    return String::new();
                }
                let n = heard.fetch_add(1, Ordering::SeqCst);
                if n == TURNS_BEFORE_RECENT {
                    ASK_FOUNTAIN.to_string()
                } else {
                    format!("turn {n}")
                }
            })())
        }),
        complete: Arc::new(|transcript, view| {
            let reply = if transcript == ASK_FOUNTAIN
                && view.retrieved == vec![OLD_FOUNTAIN.to_string()]
                && view.recent.iter().any(|turn| turn.reply == STILL_HERE)
            {
                LEFT_RECENT.to_string()
            } else if transcript == ASK_FOUNTAIN {
                MISSED.to_string()
            } else if transcript == "turn 0" || transcript == "turn 11" {
                STILL_HERE.to_string()
            } else if transcript == "turn 1" {
                OLD_FOUNTAIN.to_string()
            } else {
                "Noted.".to_string()
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| match text.as_str() {
                LEFT_RECENT => vec![0x3D3D; 320],
                MISSED => vec![0x1111; 320],
                _ => vec![0x2222; 320],
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| "folded".to_string())())),
        embed: sync1(|text: String| {
            if text == STILL_HERE || text == OLD_FOUNTAIN || text == ASK_FOUNTAIN {
                Ok(vec![1.0, 0.0])
            } else {
                Ok(vec![0.0, 1.0])
            }
        }),
    }
}

fn left_recent_pcm() -> Vec<u8> {
    repeated_pcm(0x3D, 0x3D)
}

#[tokio::test]
async fn a_reply_still_in_the_latest_twenty_is_not_fetched_again() {
    let bound = server::bind(leaving_recent(), memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    for _ in 0..TURNS_BEFORE_RECENT {
        say(&mut socket, FILL_SAMPLE).await;
        let _filled = playback(&mut socket).await;
        tokio::time::sleep(Duration::from_millis(300)).await;
    }

    say(&mut socket, FILL_SAMPLE).await;
    let fetched = playback(&mut socket).await;
    assert_eq!(fetched, left_recent_pcm());

    bound.shutdown().await;
}

fn memory_dir() -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ursa-retrieve-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}
