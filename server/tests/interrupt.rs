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
use server::{CompletionStream, ONSET_SPEECH, STOP_SILENCE, SessionDoubles, sync1, sync3, sync4};
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const FIRST_TRANSCRIPT: &str = "where";
const NEXT_TRANSCRIPT: &str = "east";
const LATER_TRANSCRIPT: &str = "north";
const PLAYING_REPLY: &str = "Alpha.";
const CANCELLED_REPLY: &str = "Beta.";
const FRESH_REPLY: &str = "Gamma.";
const REMEMBERED_REPLY: &str = "Kept.";
const LATER_REPLY: &str = "Onward.";

const FIRST_SAMPLE: i16 = 8_000;
const NEXT_SAMPLE: i16 = 9_000;
const LATER_SAMPLE: i16 = 12_000;

fn interruptible(release: Arc<Notify>) -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.iter().all(|sample| *sample == 0) {
                    return String::new();
                }
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    FIRST_TRANSCRIPT.to_string()
                } else {
                    NEXT_TRANSCRIPT.to_string()
                }
            })())
        }),
        complete: Arc::new(move |transcript, view| {
            let kept_cancelled = view.recent.iter().any(|turn| {
                turn.reply.contains(PLAYING_REPLY) || turn.reply.contains(CANCELLED_REPLY)
            });
            if kept_cancelled || transcript.contains(NEXT_TRANSCRIPT) {
                let reply = if kept_cancelled {
                    REMEMBERED_REPLY
                } else {
                    FRESH_REPLY
                };
                return Box::pin(futures::stream::iter(std::iter::once(Ok(reply
                    .to_string()
                    .into())))) as CompletionStream;
            }
            let wait = Arc::clone(&release);
            let stream = futures::stream::unfold(0u8, move |step| {
                let wait = Arc::clone(&wait);
                async move {
                    match step {
                        0 => Some((Ok(PLAYING_REPLY.to_string().into()), 1u8)),
                        1 => Some((Ok("B".to_string().into()), 2u8)),
                        2 => {
                            wait.notified().await;
                            Some((Ok("eta.".to_string().into()), 3u8))
                        }
                        _ => None,
                    }
                }
            });
            Box::pin(stream) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| match text.as_str() {
                PLAYING_REPLY => vec![0x1E61; 320],
                CANCELLED_REPLY => vec![0x2B2B; 320],
                FRESH_REPLY => vec![0x3C3C; 320],
                REMEMBERED_REPLY => vec![0x4D4D; 320],
                _ => Vec::new(),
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

fn later_pcm() -> Vec<u8> {
    repeated_pcm(0x5E, 0x5E)
}

fn stop_frames() -> usize {
    (STOP_SILENCE.as_millis() as usize) / 20
}

/// 人开口要持续这么多帧才算 打断。一个孤立的响帧是回声残余，不算。
fn onset_frames() -> usize {
    (ONSET_SPEECH.as_millis() as usize) / 20
}

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(doubles: SessionDoubles) -> (server::BoundSession, Socket) {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ursa-interrupt-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let bound = server::bind(doubles, dir, "127.0.0.1:0").await.unwrap();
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
    while let Some(message) = socket.next().await {
        let message = message.unwrap();
        if let Message::Text(text) = &message
            && (protocol::parse_segment_end(text).is_some()
                || protocol::parse_state(text)
                    .is_some_and(|(_, state, _)| state != protocol::BusinessState::Error))
        {
            continue;
        }
        return Some(message);
    }
    None
}

#[tokio::test]
async fn speech_during_playback_clears_before_stop_and_answers_after_the_next_stop() {
    let release = Arc::new(Notify::new());
    let (bound, mut socket) = connect(interruptible(Arc::clone(&release))).await;

    send_frames(&mut socket, 8_000, onset_frames()).await;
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
    send_frames(&mut socket, 8_000, onset_frames()).await;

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

/// The 应答 text has already ended, and the first sentence is playing, when the
/// user speaks. 合成 of the tail holds the rest of the reply so playback is still
/// open. That 应答 must not stay in 记忆.
#[tokio::test(flavor = "multi_thread")]
async fn finished_text_interrupted_during_playback_is_not_remembered() {
    let release = Arc::new(Notify::new());
    let (bound, mut socket) = connect(finished_text(Arc::clone(&release))).await;

    send_frames(&mut socket, 8_000, onset_frames()).await;
    send_frames(&mut socket, 0, stop_frames()).await;

    let playing = timeout(Duration::from_secs(3), next_message(&mut socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback");
    assert_eq!(playing, Message::Binary(playing_pcm().into()));

    send_frames(&mut socket, 8_000, onset_frames()).await;

    let clear = timeout(Duration::from_secs(3), next_message(&mut socket))
        .await
        .expect("timed out waiting for clear")
        .expect("session closed before clear");
    assert_eq!(clear, Message::Text(r#"{"type":"clear"}"#.into()));

    release.notify_one();

    send_frames(&mut socket, 0, stop_frames()).await;

    let fresh = timeout(Duration::from_secs(3), next_message(&mut socket))
        .await
        .expect("timed out waiting for the reply after the next 停说")
        .expect("session closed before the next reply");
    assert_eq!(fresh, Message::Binary(fresh_pcm().into()));

    bound.shutdown().await;
}

fn finished_text(release: Arc<Notify>) -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.iter().all(|sample| *sample == 0) {
                    return String::new();
                }
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    FIRST_TRANSCRIPT.to_string()
                } else {
                    NEXT_TRANSCRIPT.to_string()
                }
            })())
        }),
        complete: Arc::new(move |transcript, view| {
            let kept_cancelled = view
                .recent
                .iter()
                .any(|turn| turn.reply.contains(PLAYING_REPLY));
            let reply = if kept_cancelled {
                REMEMBERED_REPLY.to_string()
            } else if transcript.contains(NEXT_TRANSCRIPT) {
                FRESH_REPLY.to_string()
            } else {
                format!("{PLAYING_REPLY} More")
            };
            Box::pin(futures::stream::iter(std::iter::once(Ok(reply.into())))) as CompletionStream
        }),
        // 合成 of "More" waits on a real async future, so a 打断 drops the wait.
        synthesize: Arc::new(move |text: String, _: String, _: u64| {
            let release = Arc::clone(&release);
            Box::pin(async move {
                let pcm = match text.as_str() {
                    PLAYING_REPLY => vec![0x1E61; 320],
                    "More" => {
                        release.notified().await;
                        vec![0x2B2B; 320]
                    }
                    FRESH_REPLY => vec![0x3C3C; 320],
                    REMEMBERED_REPLY => vec![0x4D4D; 320],
                    _ => Vec::new(),
                };
                Ok(pcm)
            })
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        }),
    }
}

/// The 应答 text has already ended, and playback is still open, when the user
/// speaks. After that 服务端 process exits, the next 会话 must not treat the
/// interrupted 应答 as something that finished playing.
#[tokio::test(flavor = "multi_thread")]
async fn interrupted_reply_stays_absent_after_the_server_restarts() {
    let dir = restart_dir();
    let release = Arc::new(Notify::new());
    let doubles = absent_after_restart(Arc::clone(&release));
    let bound = server::bind(doubles.clone(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open_session(&bound).await;

    send_frames(&mut socket, FIRST_SAMPLE, onset_frames()).await;
    send_frames(&mut socket, 0, stop_frames()).await;

    let playing = timeout(Duration::from_secs(3), next_message(&mut socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback");
    assert_eq!(playing, Message::Binary(playing_pcm().into()));

    // Onset only. 停说 is 300 ms of zeros, and those frames are not sent yet.
    send_frames(&mut socket, NEXT_SAMPLE, onset_frames()).await;

    let clear = timeout(Duration::from_secs(3), next_message(&mut socket))
        .await
        .expect("timed out waiting for clear before 停说")
        .expect("session closed before clear");
    assert_eq!(clear, Message::Text(r#"{"type":"clear"}"#.into()));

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
    assert_eq!(fresh, Message::Binary(fresh_pcm().into()));
    assert_ne!(fresh, Message::Binary(cancelled_pcm().into()));
    assert_ne!(fresh, Message::Binary(remembered_pcm().into()));

    tokio::time::sleep(Duration::from_millis(200)).await;
    bound.shutdown().await;

    let bound = server::bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
    let mut later = open_session(&bound).await;
    send_frames(&mut later, LATER_SAMPLE, onset_frames()).await;
    send_frames(&mut later, 0, stop_frames()).await;

    let onward = timeout(Duration::from_secs(3), next_message(&mut later))
        .await
        .expect("timed out waiting for the reply after restart")
        .expect("session closed before the reply after restart");
    assert_eq!(
        onward,
        Message::Binary(later_pcm().into()),
        "reply after restart reflected the interrupted 应答"
    );
    assert_ne!(onward, Message::Binary(remembered_pcm().into()));
    assert_ne!(onward, Message::Binary(playing_pcm().into()));
    assert_ne!(onward, Message::Binary(cancelled_pcm().into()));

    bound.shutdown().await;
}

fn absent_after_restart(release: Arc<Notify>) -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&FIRST_SAMPLE) {
                    FIRST_TRANSCRIPT.to_string()
                } else if pcm.contains(&NEXT_SAMPLE) {
                    NEXT_TRANSCRIPT.to_string()
                } else if pcm.contains(&LATER_SAMPLE) {
                    LATER_TRANSCRIPT.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(|transcript, view| {
            let kept_interrupted = view
                .recent
                .iter()
                .any(|turn| turn.reply.contains(PLAYING_REPLY));
            let reply = if kept_interrupted {
                REMEMBERED_REPLY.to_string()
            } else if transcript == LATER_TRANSCRIPT {
                LATER_REPLY.to_string()
            } else if transcript == NEXT_TRANSCRIPT {
                FRESH_REPLY.to_string()
            } else {
                format!("{PLAYING_REPLY} More")
            };
            Box::pin(futures::stream::iter(std::iter::once(Ok(reply.into())))) as CompletionStream
        }),
        // 合成 of "More" waits on a real async future, so a 打断 drops the wait.
        synthesize: Arc::new(move |text: String, _: String, _: u64| {
            let release = Arc::clone(&release);
            Box::pin(async move {
                let pcm = match text.as_str() {
                    PLAYING_REPLY => vec![0x1E61; 320],
                    "More" => {
                        release.notified().await;
                        vec![0x2B2B; 320]
                    }
                    FRESH_REPLY => vec![0x3C3C; 320],
                    REMEMBERED_REPLY => vec![0x4D4D; 320],
                    LATER_REPLY => vec![0x5E5E; 320],
                    _ => Vec::new(),
                };
                Ok(pcm)
            })
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        }),
    }
}

/// One second of the same 应答. The bytes are already on the socket while that
/// second of playback is still open, so speech then is still 打断.
const PLAYBACK_FRAMES: usize = 50;

fn already_sent() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&FIRST_SAMPLE) {
                    FIRST_TRANSCRIPT.to_string()
                } else if pcm.contains(&NEXT_SAMPLE) {
                    NEXT_TRANSCRIPT.to_string()
                } else if pcm.contains(&LATER_SAMPLE) {
                    LATER_TRANSCRIPT.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(|transcript, view| {
            let kept_interrupted = view
                .recent
                .iter()
                .any(|turn| turn.reply.contains(PLAYING_REPLY));
            let reply = if kept_interrupted {
                REMEMBERED_REPLY.to_string()
            } else if transcript == LATER_TRANSCRIPT {
                LATER_REPLY.to_string()
            } else if transcript == NEXT_TRANSCRIPT {
                FRESH_REPLY.to_string()
            } else {
                PLAYING_REPLY.to_string()
            };
            Box::pin(futures::stream::iter(std::iter::once(Ok(reply.into())))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| match text.as_str() {
                PLAYING_REPLY => vec![0x1E61; 320 * PLAYBACK_FRAMES],
                FRESH_REPLY => vec![0x3C3C; 320],
                REMEMBERED_REPLY => vec![0x4D4D; 320],
                LATER_REPLY => vec![0x5E5E; 320],
                _ => Vec::new(),
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        }),
    }
}

/// The whole 应答 has already been sent when the user speaks. Playback of those
/// bytes is still open, so the 应答 is 打断 and stays absent after a restart.
#[tokio::test]
async fn audio_already_sent_is_still_interruptible_and_absent_after_restart() {
    let dir = restart_dir();
    let doubles = already_sent();
    let bound = server::bind(doubles.clone(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open_session(&bound).await;

    send_frames(&mut socket, FIRST_SAMPLE, onset_frames()).await;
    send_frames(&mut socket, 0, stop_frames()).await;

    let playing = timeout(Duration::from_secs(3), next_message(&mut socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback");
    assert_eq!(playing, Message::Binary(playing_pcm().into()));

    send_frames(&mut socket, NEXT_SAMPLE, onset_frames()).await;

    let mut saw_clear = false;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    while tokio::time::Instant::now() < deadline {
        let message = match timeout(Duration::from_millis(200), next_message(&mut socket)).await {
            Ok(Some(message)) => message,
            Ok(None) => panic!("session closed before clear"),
            Err(_) => continue,
        };
        if message == Message::Text(r#"{"type":"clear"}"#.into()) {
            saw_clear = true;
            break;
        }
        if message == Message::Binary(fresh_pcm().into())
            || message == Message::Binary(remembered_pcm().into())
        {
            break;
        }
        assert!(
            message == Message::Binary(playing_pcm().into())
                || matches!(&message, Message::Text(text) if protocol::parse_audio_end(text).is_some()),
            "unexpected message before clear: {message:?}"
        );
    }
    assert!(
        saw_clear,
        "speech while the sent audio is still playing did not clear"
    );

    send_frames(&mut socket, 0, stop_frames()).await;

    let fresh = next_reply(&mut socket).await;
    assert_eq!(
        fresh,
        Message::Binary(fresh_pcm().into()),
        "next playback treated the interrupted 应答 as finished"
    );

    tokio::time::sleep(Duration::from_millis(200)).await;
    bound.shutdown().await;

    let bound = server::bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
    let mut later = open_session(&bound).await;
    send_frames(&mut later, LATER_SAMPLE, onset_frames()).await;
    send_frames(&mut later, 0, stop_frames()).await;

    let onward = timeout(Duration::from_secs(3), next_message(&mut later))
        .await
        .expect("timed out waiting for the reply after restart")
        .expect("session closed before the reply after restart");
    assert_eq!(
        onward,
        Message::Binary(later_pcm().into()),
        "reply after restart reflected the interrupted 应答"
    );

    bound.shutdown().await;
}

fn restart_dir() -> std::path::PathBuf {
    static N: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ursa-interrupt-restart-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

async fn next_reply(socket: &mut Socket) -> Message {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message = timeout(left, next_message(socket))
            .await
            .expect("timed out waiting for the reply after 停说")
            .expect("session closed before the next reply");
        if let Message::Text(text) = &message {
            // Neither a clear nor the previous 应答's end marker is a reply.
            if text.as_str() == r#"{"type":"clear"}"# || protocol::parse_audio_end(text).is_some() {
                continue;
            }
        }
        if let Message::Binary(payload) = &message {
            if payload.as_ref() == playing_pcm().as_slice() {
                continue;
            }
        }
        return message;
    }
}

/// Tell the server this client played everything up to the next `audio_end`.
///
/// Confirmed assistant speech and staged changes wait for playback acknowledgment.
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

async fn open_session(bound: &server::BoundSession) -> Socket {
    let url = format!("ws://{}", bound.local_addr);
    let (socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    socket
}

/// 播放期间一声短促的响动(单帧尖峰)不该算「人开口」。
///
/// 回声消不干净时，残余会在个别帧上越过音量门限。VAD 若只认一帧，
/// 这种残余就会把应答打断。人开口是持续的，所以 onset 要有确认时间。
#[tokio::test]
async fn a_single_loud_frame_during_playback_is_not_speech() {
    let release = Arc::new(Notify::new());
    let (bound, mut socket) = connect(interruptible(Arc::clone(&release))).await;

    send_frames(&mut socket, 8_000, onset_frames()).await;
    send_frames(&mut socket, 0, stop_frames()).await;

    let playing = timeout(Duration::from_secs(3), next_message(&mut socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback");
    assert_eq!(playing, Message::Binary(playing_pcm().into()));

    // 一个孤立的响帧，随后立刻回到静音：这是回声残余，不是人开口。
    send_frames(&mut socket, 8_000, 1).await;
    send_frames(&mut socket, 0, 2).await;

    let leaked = timeout(Duration::from_millis(400), next_message(&mut socket)).await;
    assert!(
        leaked.is_err(),
        "a single loud frame interrupted playback: {leaked:?}"
    );

    release.notify_one();
    ack_playback(&mut socket).await;
    bound.shutdown().await;
}

/// 真机实测：烧录后的上行里，播放期间过门限的最长连续段是 2 个 AFE 帧
/// （64 ms，见 ADR-0015）。按服务端 20 ms 的帧算，这最多是 4 帧。
/// 这一段不能清空播放。
#[tokio::test]
async fn the_measured_residual_run_during_playback_is_not_speech() {
    let release = Arc::new(Notify::new());
    let (bound, mut socket) = connect(interruptible(Arc::clone(&release))).await;

    send_frames(&mut socket, 8_000, onset_frames()).await;
    send_frames(&mut socket, 0, stop_frames()).await;

    let playing = timeout(Duration::from_secs(3), next_message(&mut socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback");
    assert_eq!(playing, Message::Binary(playing_pcm().into()));

    // 64 ms 的残余：4 个 20 ms 帧，然后回到静音。
    send_frames(&mut socket, 8_000, 4).await;
    send_frames(&mut socket, 0, 2).await;

    let leaked = timeout(Duration::from_millis(600), next_message(&mut socket)).await;
    assert!(
        leaked.is_err(),
        "the measured 64 ms residual interrupted playback: {leaked:?}"
    );

    release.notify_one();
    bound.shutdown().await;
}
