//! WebSocket seam for 人格 and 档案. The test is the client and hears playback.
//! The text-model double sees those texts and picks the PCM. The test does not
//! read the files back.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use server::{
    CompletionStream, ONSET_SPEECH, STOP_SILENCE, SessionDoubles, TextTarget, WriteOutcome, sync1,
    sync3, sync4,
};
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

const HEARD: &str = "hello";
const WITH_PERSONA: &str = "short";
const WITH_PROFILE: &str = "known";
const WITHOUT_PERSONA: &str = "plain";

const SPEECH: i16 = 7_000;

fn doubles() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&SPEECH) {
                    HEARD.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(|_transcript, view| {
            let reply = if view.profile == "喜欢短句" {
                WITH_PROFILE
            } else if view.persona == "说话很短" {
                WITH_PERSONA
            } else {
                WITHOUT_PERSONA
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                let sample = match text.as_str() {
                    WITH_PERSONA => 0x5A5A,
                    WITH_PROFILE => 0x3C3C,
                    _ => 0x1111,
                };
                vec![sample; 320]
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

fn stop_frames() -> usize {
    (STOP_SILENCE.as_millis() as usize) / 20
}

/// 人开口要持续这么多帧才算 打断。一个孤立的响帧是回声残余，不算。
fn onset_frames() -> usize {
    (ONSET_SPEECH.as_millis() as usize) / 20
}

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

async fn open(addr: SocketAddr) -> Socket {
    let url = format!("ws://{addr}");
    let (socket, _) = tokio_tungstenite::connect_async(&url).await.unwrap();
    socket
}

async fn say(socket: &mut Socket) {
    for _ in 0..onset_frames() {
        socket
            .send(Message::Binary(pcm_frame(SPEECH).into()))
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

/// The reply played out: tell the server so 记忆 commits, as the client does.
async fn playback(socket: &mut Socket) -> Vec<u8> {
    let pcm = timeout(Duration::from_secs(3), next_binary(socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback");
    ack_playback(socket).await;
    pcm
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

fn memory_dir() -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ursa-companion-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[tokio::test]
async fn planted_persona_changes_playback() {
    let dir = memory_dir();
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("人格"), "说话很短").unwrap();

    let bound = server::bind(doubles(), &dir, "127.0.0.1:0").await.unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;
    let played = playback(&mut socket).await;
    assert_eq!(played, pcm_frame(0x5A5A));
    bound.shutdown().await;
}

#[tokio::test]
async fn planted_profile_changes_playback() {
    let dir = memory_dir();
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("档案"), "喜欢短句").unwrap();

    let bound = server::bind(doubles(), &dir, "127.0.0.1:0").await.unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;
    let played = playback(&mut socket).await;
    assert_eq!(played, pcm_frame(0x3C3C));
    bound.shutdown().await;
}

fn writing() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&SPEECH) {
                    HEARD.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(|_transcript, view| {
            let reply = if view.persona == "新的人格" {
                "kept"
            } else {
                let _ = view.write(TextTarget::Persona, "新的人格");
                "first"
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                let sample = if text == "kept" { 0x7777 } else { 0x2222 };
                vec![sample; 320]
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| String::new())())),
        embed: sync1(|_| Ok(vec![1.0, 0.0])),
    }
}

#[tokio::test]
async fn persona_write_is_heard_on_the_next_connection() {
    let dir = memory_dir();
    let bound = server::bind(writing(), &dir, "127.0.0.1:0").await.unwrap();
    let mut first = open(bound.local_addr).await;
    say(&mut first).await;
    let _played = playback(&mut first).await;
    first.close(None).await.unwrap();

    let mut second = open(bound.local_addr).await;
    say(&mut second).await;
    let played = playback(&mut second).await;
    assert_eq!(played, pcm_frame(0x7777));
    bound.shutdown().await;
}

fn interrupted_write(release: Arc<Notify>) -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&SPEECH) {
                    HEARD.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(move |_transcript, view| {
            if view.persona == "新的人格" {
                return Box::pin(futures::stream::iter(std::iter::once(Ok(
                    "kept".to_string()
                )))) as CompletionStream;
            }
            if calls.fetch_add(1, Ordering::SeqCst) > 0 {
                return Box::pin(futures::stream::iter(std::iter::once(Ok(
                    "dropped".to_string()
                )))) as CompletionStream;
            }
            let _ = view.write(TextTarget::Persona, "新的人格");
            let wait = Arc::clone(&release);
            let stream = futures::stream::unfold(0u8, move |step| {
                let wait = Arc::clone(&wait);
                async move {
                    match step {
                        0 => Some((Ok("Hold.".to_string()), 1u8)),
                        1 => Some((Ok("T".to_string()), 2u8)),
                        2 => {
                            wait.notified().await;
                            Some((Ok("ail.".to_string()), 3u8))
                        }
                        _ => None,
                    }
                }
            });
            Box::pin(stream) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                let sample = match text.as_str() {
                    "kept" => 0x7777,
                    "Hold." => 0x1E61,
                    "dropped" => 0x2222,
                    _ => 0x3333,
                };
                vec![sample; 320]
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| String::new())())),
        embed: sync1(|_| Ok(vec![1.0, 0.0])),
    }
}

#[tokio::test]
async fn interrupt_drops_the_persona_write() {
    let release = Arc::new(Notify::new());
    let bound = server::bind(
        interrupted_write(Arc::clone(&release)),
        memory_dir(),
        "127.0.0.1:0",
    )
    .await
    .unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;

    let playing = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback");
    assert_eq!(playing, pcm_frame(0x1E61));

    for _ in 0..onset_frames() {
        socket
            .send(Message::Binary(pcm_frame(SPEECH).into()))
            .await
            .unwrap();
    }

    let clear = timeout(Duration::from_secs(3), next_text(&mut socket))
        .await
        .expect("timed out waiting for clear")
        .expect("session closed before clear");
    assert_eq!(clear, r#"{"type":"clear"}"#);

    release.notify_one();
    let leaked = timeout(Duration::from_millis(400), next_binary(&mut socket)).await;
    assert!(leaked.is_err(), "cancelled 应答 continued after clear");

    for _ in 0..stop_frames() {
        socket
            .send(Message::Binary(pcm_frame(0).into()))
            .await
            .unwrap();
    }

    let played = playback(&mut socket).await;
    assert_eq!(played, pcm_frame(0x2222));
    bound.shutdown().await;
}

fn over_limit() -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&SPEECH) {
                    HEARD.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(move |_transcript, view| {
            let reply = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                match view.write(TextTarget::Persona, &"长".repeat(1001)) {
                    WriteOutcome::OverLimit { current } if current == "原有" => "returned",
                    _ => "wrong",
                }
            } else if view.persona == "原有" {
                "kept"
            } else {
                "changed"
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                let sample = match text.as_str() {
                    "returned" => 0x5A5A,
                    "kept" => 0x3C3C,
                    _ => 0x1111,
                };
                vec![sample; 320]
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| String::new())())),
        embed: sync1(|_| Ok(vec![1.0, 0.0])),
    }
}

#[tokio::test]
async fn over_limit_write_leaves_the_next_playback_unchanged() {
    let dir = memory_dir();
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("人格"), "原有").unwrap();

    let bound = server::bind(over_limit(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut first = open(bound.local_addr).await;
    say(&mut first).await;
    let returned = playback(&mut first).await;
    assert_eq!(returned, pcm_frame(0x5A5A));
    first.close(None).await.unwrap();

    let mut second = open(bound.local_addr).await;
    say(&mut second).await;
    let played = playback(&mut second).await;
    assert_eq!(played, pcm_frame(0x3C3C));
    bound.shutdown().await;
}

fn clearing() -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&SPEECH) {
                    HEARD.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(move |_transcript, view| {
            let reply = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                let _ = view.write(TextTarget::Persona, "");
                "cleared"
            } else if view.persona.is_empty() {
                "empty"
            } else {
                "still"
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                let sample = if text == "empty" { 0x5A5A } else { 0x1111 };
                vec![sample; 320]
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| String::new())())),
        embed: sync1(|_| Ok(vec![1.0, 0.0])),
    }
}

#[tokio::test]
async fn empty_write_clears_persona_for_the_next_playback() {
    let dir = memory_dir();
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("人格"), "说话很短").unwrap();

    let bound = server::bind(clearing(), &dir, "127.0.0.1:0").await.unwrap();
    let mut first = open(bound.local_addr).await;
    say(&mut first).await;
    let _played = playback(&mut first).await;
    first.close(None).await.unwrap();

    let mut second = open(bound.local_addr).await;
    say(&mut second).await;
    let played = playback(&mut second).await;
    assert_eq!(played, pcm_frame(0x5A5A));
    bound.shutdown().await;
}

fn profile_write() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&SPEECH) {
                    HEARD.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(|_transcript, view| {
            let reply = if view.profile == "新的档案" {
                "kept"
            } else {
                let _ = view.write(TextTarget::Profile, "新的档案");
                "first"
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                let sample = if text == "kept" { 0x7777 } else { 0x2222 };
                vec![sample; 320]
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| String::new())())),
        embed: sync1(|_| Ok(vec![1.0, 0.0])),
    }
}

#[tokio::test]
async fn profile_write_is_heard_on_the_next_connection() {
    let bound = server::bind(profile_write(), memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut first = open(bound.local_addr).await;
    say(&mut first).await;
    let _played = playback(&mut first).await;
    first.close(None).await.unwrap();

    let mut second = open(bound.local_addr).await;
    say(&mut second).await;
    let played = playback(&mut second).await;
    assert_eq!(played, pcm_frame(0x7777));
    bound.shutdown().await;
}

fn last_write() -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&SPEECH) {
                    HEARD.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(move |_transcript, view| {
            let reply = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                let _ = view.write(TextTarget::Persona, "第一次");
                let _ = view.write(TextTarget::Persona, "第二次");
                "spoke"
            } else if view.persona == "第二次" {
                "last"
            } else {
                "other"
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                let sample = if text == "last" { 0x5A5A } else { 0x1111 };
                vec![sample; 320]
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| String::new())())),
        embed: sync1(|_| Ok(vec![1.0, 0.0])),
    }
}

#[tokio::test]
async fn last_write_in_the_turn_is_what_the_next_playback_hears() {
    let bound = server::bind(last_write(), memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut first = open(bound.local_addr).await;
    say(&mut first).await;
    let _played = playback(&mut first).await;
    first.close(None).await.unwrap();

    let mut second = open(bound.local_addr).await;
    say(&mut second).await;
    let played = playback(&mut second).await;
    assert_eq!(played, pcm_frame(0x5A5A));
    bound.shutdown().await;
}

fn user_edit(dir: PathBuf) -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&SPEECH) {
                    HEARD.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(move |_transcript, view| {
            let reply = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                let _ = view.write(TextTarget::Persona, "模型写的");
                "speaking"
            } else if view.persona == "人改的" {
                "user"
            } else {
                "model"
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(move |text: String, _: String, _: u64| {
            Ok((|| {
                if text == "speaking" {
                    std::fs::write(dir.join("人格"), "人改的").unwrap();
                    return vec![0x1E61; 16_000];
                }
                let sample = if text == "user" { 0x5A5A } else { 0x1111 };
                vec![sample; 320]
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| String::new())())),
        embed: sync1(|_| Ok(vec![1.0, 0.0])),
    }
}

#[tokio::test]
async fn user_edit_during_playback_is_what_the_next_playback_hears() {
    let dir = memory_dir();
    let bound = server::bind(user_edit(dir.clone()), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut first = open(bound.local_addr).await;
    say(&mut first).await;
    for _ in 0..50 {
        let frame = timeout(Duration::from_secs(3), next_binary(&mut first))
            .await
            .expect("timed out waiting for playback")
            .expect("session closed before playback");
        assert_eq!(frame, pcm_frame(0x1E61));
    }
    ack_playback(&mut first).await;
    tokio::time::sleep(Duration::from_millis(1_200)).await;
    first.close(None).await.unwrap();

    let mut second = open(bound.local_addr).await;
    say(&mut second).await;
    let played = playback(&mut second).await;
    assert_eq!(played, pcm_frame(0x5A5A));
    bound.shutdown().await;
}

fn write_without_speech() -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&SPEECH) {
                    HEARD.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(move |_transcript, view| {
            let reply = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                let _ = view.write(TextTarget::Persona, "新的人格");
                String::new()
            } else if view.persona == "新的人格" {
                "kept".to_string()
            } else {
                "dropped".to_string()
            };
            Box::pin(futures::stream::iter(std::iter::once(Ok(reply)))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                let sample = if text == "kept" { 0x5A5A } else { 0x1111 };
                vec![sample; 320]
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| String::new())())),
        embed: sync1(|_| Ok(vec![1.0, 0.0])),
    }
}

#[tokio::test]
async fn write_commits_when_the_reply_says_nothing() {
    let bound = server::bind(write_without_speech(), memory_dir(), "127.0.0.1:0")
        .await
        .unwrap();
    let mut first = open(bound.local_addr).await;
    say(&mut first).await;
    // Zero audio still carries `audio_end`; seeing any binary here is a failure.
    let message = timeout(Duration::from_secs(3), first.next())
        .await
        .expect("timed out waiting for silent response end")
        .expect("connection closed before silent response end")
        .unwrap();
    let Message::Text(text) = message else {
        panic!("empty 应答 still played: {message:?}");
    };
    let id = protocol::parse_audio_end(&text).expect("silent response audio_end");
    first
        .send(Message::Text(protocol::played_text(id).into()))
        .await
        .unwrap();
    first.close(None).await.unwrap();

    let mut second = open(bound.local_addr).await;
    say(&mut second).await;
    let played = playback(&mut second).await;
    assert_eq!(played, pcm_frame(0x5A5A));
    bound.shutdown().await;
}

fn edit_before_write(dir: PathBuf) -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&SPEECH) {
                    HEARD.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(move |_transcript, view| {
            let reply = if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                std::fs::write(dir.join("人格"), "人改的").unwrap();
                let _ = view.write(TextTarget::Persona, "模型写的");
                "speaking"
            } else if view.persona == "人改的" {
                "user"
            } else {
                "model"
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                let sample = if text == "user" { 0x5A5A } else { 0x1111 };
                vec![sample; 320]
            })())
        }),
        summarize: sync4(|_previous, _fallen, _persona, _profile| Ok((|| String::new())())),
        embed: sync1(|_| Ok(vec![1.0, 0.0])),
    }
}

#[tokio::test]
async fn user_edit_before_the_tool_call_is_what_the_next_playback_hears() {
    let dir = memory_dir();
    let bound = server::bind(edit_before_write(dir.clone()), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut first = open(bound.local_addr).await;
    say(&mut first).await;
    let _played = playback(&mut first).await;
    first.close(None).await.unwrap();

    let mut second = open(bound.local_addr).await;
    say(&mut second).await;
    let played = playback(&mut second).await;
    assert_eq!(played, pcm_frame(0x5A5A));
    bound.shutdown().await;
}

fn summary_sees_persona() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok((|| {
                if pcm.contains(&SPEECH) {
                    HEARD.to_string()
                } else {
                    String::new()
                }
            })())
        }),
        complete: Arc::new(|_transcript, view| {
            let reply = if view.summary.as_deref() == Some("saw-persona") {
                "followed"
            } else {
                "plain"
            };
            Box::pin(futures::stream::iter(std::iter::once(
                Ok(reply.to_string()),
            ))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok((|| {
                let sample = if text == "followed" { 0x6B6B } else { 0x2222 };
                vec![sample; 320]
            })())
        }),
        summarize: sync4(|_previous, _fallen, persona, _profile| {
            Ok((|| {
                if persona == "说话很短" {
                    "saw-persona".to_string()
                } else {
                    "missed".to_string()
                }
            })())
        }),
        embed: sync1(|_| Ok(vec![1.0, 0.0])),
    }
}

#[tokio::test]
async fn summary_sees_the_planted_persona() {
    let dir = memory_dir();
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(dir.join("人格"), "说话很短").unwrap();

    let bound = server::bind(summary_sees_persona(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;
    for _ in 0..11 {
        say(&mut socket).await;
        let _filled = playback(&mut socket).await;
    }
    say(&mut socket).await;
    let played = playback(&mut socket).await;
    assert_eq!(played, pcm_frame(0x6B6B));
    bound.shutdown().await;
}

async fn next_text(socket: &mut Socket) -> Option<String> {
    while let Some(message) = socket.next().await {
        match message.unwrap() {
            Message::Text(payload) => return Some(payload.to_string()),
            Message::Binary(_) => {}
            Message::Close(_) => return None,
            _ => {}
        }
    }
    None
}
