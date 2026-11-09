//! WebSocket 会话 seam for the async turn lifecycle.
//!
//! A provider that never answers must not hold the next turn. Final 听写 is
//! durable immediately; only confirmed playback is saved as assistant speech.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use futures::future::BoxFuture;
use futures::{SinkExt, StreamExt};
use server::{
    CompletionStream, ONSET_SPEECH, STOP_SILENCE, SessionDoubles, StreamingSynthesize, Summarize,
    SynthesisStream, sync1, sync3, sync4,
};
use tokio::sync::Notify;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

mod support;

const FIRST_TRANSCRIPT: &str = "first";
const SECOND_TRANSCRIPT: &str = "second";
const FIRST_REPLY: &str = "Alpha.";
const SECOND_REPLY: &str = "Beta.";
const FAILING_REPLY: &str = "Boom.";

const SPEECH: i16 = 8_000;
const NEXT_SPEECH: i16 = 9_000;

type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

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

fn first_pcm() -> Vec<u8> {
    // Little-endian bytes of the i16 `0x1E61` the fixtures synthesize.
    repeated_pcm(0x61, 0x1E)
}

fn second_pcm() -> Vec<u8> {
    repeated_pcm(0x3C, 0x3C)
}

fn stop_frames() -> usize {
    (STOP_SILENCE.as_millis() as usize) / 20
}

fn onset_frames() -> usize {
    (ONSET_SPEECH.as_millis() as usize) / 20
}

fn memory_dir() -> PathBuf {
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ursa-lifecycle-{}-{}",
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

/// One whole utterance: 停说 arrives 300 ms of silence later.
async fn say(socket: &mut Socket, sample: i16) {
    send_frames(socket, sample, onset_frames()).await;
    send_frames(socket, 0, stop_frames()).await;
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

/// Wait for the `audio_end` marker of the current 应答 and return its id.
async fn audio_end(socket: &mut Socket) -> u64 {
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
            return id;
        }
    }
}

async fn ack(socket: &mut Socket, id: u64) {
    socket
        .send(Message::Text(protocol::played_text(id).into()))
        .await
        .unwrap();
}

/// Wait for a `segment_end` marker and return its id.
async fn segment_end(socket: &mut Socket) -> u64 {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let left = deadline.saturating_duration_since(tokio::time::Instant::now());
        let message = timeout(left, socket.next())
            .await
            .expect("timed out waiting for segment_end")
            .expect("session closed before segment_end")
            .unwrap();
        if let Message::Text(text) = message
            && let Some(id) = protocol::parse_segment_end(&text)
        {
            return id;
        }
    }
}

fn turns_on_disk(dir: &Path) -> Vec<(String, String)> {
    support::replied_turns(dir)
}

/// A 听写 that never answers until released. Dropping the future is the only
/// way out, so a 打断 that works must let the next turn through.
fn hung_transcription(release: Arc<Notify>) -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: Arc::new(move |pcm: Arc<[i16]>| {
            let calls = Arc::clone(&calls);
            let release = Arc::clone(&release);
            Box::pin(async move {
                if pcm.iter().all(|sample| *sample == 0) {
                    return Ok(String::new());
                }
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    release.notified().await;
                    return Ok(FIRST_TRANSCRIPT.to_string());
                }
                Ok(SECOND_TRANSCRIPT.to_string())
            })
        }),
        complete: Arc::new(|transcript, _view| {
            let reply = if transcript == SECOND_TRANSCRIPT {
                SECOND_REPLY
            } else {
                FIRST_REPLY
            };
            Box::pin(futures::stream::iter(std::iter::once(Ok(reply
                .to_string()
                .into())))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok(if text == SECOND_REPLY {
                vec![0x3C3C; 320]
            } else {
                vec![0x1E61; 320]
            })
        }),
        summarize: Summarize::unmeasured(sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    }
}

/// A 应答 whose first chunk never arrives until released.
fn hung_first_chunk(release: Arc<Notify>) -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            Ok(if pcm.iter().all(|sample| *sample == 0) {
                String::new()
            } else if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                FIRST_TRANSCRIPT.to_string()
            } else {
                SECOND_TRANSCRIPT.to_string()
            })
        }),
        complete: Arc::new(move |transcript, _view| {
            if transcript == SECOND_TRANSCRIPT {
                return Box::pin(futures::stream::iter(std::iter::once(Ok(SECOND_REPLY
                    .to_string()
                    .into())))) as CompletionStream;
            }
            let release = Arc::clone(&release);
            let stream = futures::stream::unfold(0u8, move |step| {
                let release = Arc::clone(&release);
                async move {
                    match step {
                        0 => {
                            release.notified().await;
                            Some((Ok(FIRST_REPLY.to_string().into()), 1u8))
                        }
                        _ => None,
                    }
                }
            });
            Box::pin(stream) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok(if text == SECOND_REPLY {
                vec![0x3C3C; 320]
            } else {
                vec![0x1E61; 320]
            })
        }),
        summarize: Summarize::unmeasured(sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    }
}

/// A 应答 whose second sentence never arrives: the first plays, then the rest
/// of the text is held forever.
fn hung_later_chunk(release: Arc<Notify>) -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            Ok(if pcm.iter().all(|sample| *sample == 0) {
                String::new()
            } else if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                FIRST_TRANSCRIPT.to_string()
            } else {
                SECOND_TRANSCRIPT.to_string()
            })
        }),
        complete: Arc::new(move |transcript, _view| {
            if transcript == SECOND_TRANSCRIPT {
                return Box::pin(futures::stream::iter(std::iter::once(Ok(SECOND_REPLY
                    .to_string()
                    .into())))) as CompletionStream;
            }
            let release = Arc::clone(&release);
            let stream = futures::stream::unfold(0u8, move |step| {
                let release = Arc::clone(&release);
                async move {
                    match step {
                        // The aggregator needs a following word to confirm the
                        // sentence boundary, so "Alpha." alone would stay buffered.
                        0 => Some((Ok("Alpha. Beta".to_string().into()), 1u8)),
                        1 => {
                            release.notified().await;
                            Some((Ok("Gamma.".to_string().into()), 2u8))
                        }
                        _ => None,
                    }
                }
            });
            Box::pin(stream) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok(match text.as_str() {
                SECOND_REPLY => vec![0x3C3C; 320],
                "Gamma." => vec![0x4D4D; 320],
                _ => vec![0x1E61; 320],
            })
        }),
        summarize: Summarize::unmeasured(sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    }
}

/// 合成 of the first sentence never answers.
fn hung_synthesis(release: Arc<Notify>) -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            Ok(if pcm.iter().all(|sample| *sample == 0) {
                String::new()
            } else if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                FIRST_TRANSCRIPT.to_string()
            } else {
                SECOND_TRANSCRIPT.to_string()
            })
        }),
        complete: Arc::new(move |transcript, _view| {
            let reply = if transcript == SECOND_TRANSCRIPT {
                SECOND_REPLY
            } else {
                FIRST_REPLY
            };
            Box::pin(futures::stream::iter(std::iter::once(Ok(reply
                .to_string()
                .into())))) as CompletionStream
        }),
        synthesize: Arc::new(move |text: String, _: String, _: u64| {
            let release = Arc::clone(&release);
            Box::pin(async move {
                if text == FIRST_REPLY {
                    release.notified().await;
                    return Ok(vec![0x1E61; 320]);
                }
                Ok(vec![0x3C3C; 320])
            })
        }),
        summarize: Summarize::unmeasured(sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    }
}

/// 合成 refuses for the first 应答 and works for the next one.
fn failing_synthesis() -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            Ok(if pcm.iter().all(|sample| *sample == 0) {
                String::new()
            } else if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                FIRST_TRANSCRIPT.to_string()
            } else {
                SECOND_TRANSCRIPT.to_string()
            })
        }),
        complete: Arc::new(|transcript, _view| {
            let reply = if transcript == SECOND_TRANSCRIPT {
                SECOND_REPLY
            } else {
                FAILING_REPLY
            };
            Box::pin(futures::stream::iter(std::iter::once(Ok(reply
                .to_string()
                .into())))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            if text == FAILING_REPLY {
                Err("合成 refused (503)".to_string())
            } else {
                Ok(vec![0x3C3C; 320])
            }
        }),
        summarize: Summarize::unmeasured(sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    }
}

/// The 应答 text refuses after its first chunk, so the turn is incomplete.
fn failing_midway() -> SessionDoubles {
    SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok(if pcm.iter().all(|sample| *sample == 0) {
                String::new()
            } else {
                FIRST_TRANSCRIPT.to_string()
            })
        }),
        complete: Arc::new(|_transcript, _view| {
            let stream = futures::stream::iter(vec![
                Ok(FIRST_REPLY.to_string().into()),
                Err("text model refused the completion: 500".to_string()),
            ]);
            Box::pin(stream) as CompletionStream
        }),
        synthesize: sync3(|_text: String, _: String, _: u64| Ok(vec![0x1E61; 320])),
        summarize: Summarize::unmeasured(sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    }
}

#[tokio::test]
async fn hung_transcription_is_dropped_by_onset_and_the_next_turn_answers() {
    let release = Arc::new(Notify::new());
    let dir = memory_dir();
    let bound = server::bind(
        hung_transcription(Arc::clone(&release)),
        &dir,
        "127.0.0.1:0",
    )
    .await
    .unwrap();
    let mut socket = open(bound.local_addr).await;

    // 停说 hands the utterance to a 听写 that never returns.
    say(&mut socket, SPEECH).await;
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Speaking again is 打断: `clear` must arrive without the provider resolving.
    send_frames(&mut socket, NEXT_SPEECH, onset_frames()).await;
    let clear = timeout(Duration::from_secs(2), next_text(&mut socket))
        .await
        .expect("timed out waiting for clear while 听写 was hung")
        .expect("session closed before clear");
    assert_eq!(clear, r#"{"type":"clear"}"#);

    // The old provider is still unanswered; the next turn answers anyway.
    say(&mut socket, NEXT_SPEECH).await;
    let played = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the next reply while 听写 was hung")
        .expect("session closed before the next reply");
    assert_eq!(played, second_pcm(), "the hung 听写 held the next turn");

    bound.shutdown().await;
    release.notify_waiters();
}

#[tokio::test]
async fn hung_first_chunk_is_dropped_and_the_next_turn_answers() {
    let release = Arc::new(Notify::new());
    let dir = memory_dir();
    let bound = server::bind(hung_first_chunk(Arc::clone(&release)), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket, SPEECH).await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    send_frames(&mut socket, NEXT_SPEECH, onset_frames()).await;
    let clear = timeout(Duration::from_secs(2), next_text(&mut socket))
        .await
        .expect("timed out waiting for clear while the first chunk was hung")
        .expect("session closed before clear");
    assert_eq!(clear, r#"{"type":"clear"}"#);

    send_frames(&mut socket, 0, stop_frames()).await;
    let played = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the next reply while the first chunk was hung")
        .expect("session closed before the next reply");
    assert_eq!(
        played,
        second_pcm(),
        "the hung first chunk held the next turn"
    );

    bound.shutdown().await;
    release.notify_waiters();
}

/// 合成 whose audio only exists after `release`. The buffered seam waits for the
/// whole sentence; the chunked seam yields its first frame immediately, so a
/// client can start playing before the provider tail arrives.
fn first_chunk_then_blocked_tail(release: Arc<Notify>) -> (SessionDoubles, StreamingSynthesize) {
    let doubles = SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok(if pcm.iter().all(|sample| *sample == 0) {
                String::new()
            } else {
                FIRST_TRANSCRIPT.to_string()
            })
        }),
        complete: Arc::new(|_transcript, _view| {
            Box::pin(futures::stream::iter(std::iter::once(Ok(FIRST_REPLY
                .to_string()
                .into())))) as CompletionStream
        }),
        synthesize: {
            let release = Arc::clone(&release);
            Arc::new(move |_text: String, _heard: String, _generation: u64| {
                let release = Arc::clone(&release);
                Box::pin(async move {
                    release.notified().await;
                    Ok(vec![0x1E61i16; 640])
                }) as BoxFuture<Result<Vec<i16>, String>>
            })
        },
        summarize: Summarize::unmeasured(sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    };
    let streaming: StreamingSynthesize = Arc::new(move |_text, _heard, _generation| {
        let release = Arc::clone(&release);
        let head = futures::stream::once(async { Ok(vec![0x1E61i16; 320]) });
        let tail = futures::stream::once(async move {
            release.notified().await;
            Ok(vec![0x2E62i16; 320])
        });
        Box::pin(head.chain(tail)) as SynthesisStream
    });
    (doubles, streaming)
}

/// The first chunk is playable while the provider still holds the rest of the
/// sentence; the sentence ends only after the tail arrives and is confirmed.
#[tokio::test]
async fn first_chunk_reaches_the_client_while_the_provider_tail_is_still_blocked() {
    let release = Arc::new(Notify::new());
    let (doubles, streaming) = first_chunk_then_blocked_tail(Arc::clone(&release));
    let dir = memory_dir();
    let bound = server::bind_with_options(
        doubles,
        &dir,
        "127.0.0.1:0",
        server::SessionOptions {
            synthesize_streaming: Some(streaming),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket, SPEECH).await;
    let first = timeout(Duration::from_secs(2), next_binary(&mut socket))
        .await
        .expect("the first chunk must reach the client while the provider tail is blocked")
        .expect("session closed before the first chunk");
    assert_eq!(first, first_pcm(), "the first chunk is playable on its own");

    // Releasing the tail finishes the sentence; nothing already sent repeats.
    release.notify_one();
    let second = timeout(Duration::from_secs(2), next_binary(&mut socket))
        .await
        .expect("the rest of the sentence follows the released tail")
        .expect("session closed before the rest of the sentence");
    assert_eq!(
        second,
        repeated_pcm(0x62, 0x2E),
        "the tail is new audio, not a replay"
    );

    let id = audio_end(&mut socket).await;
    ack(&mut socket, id).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let turns = turns_on_disk(&dir);
        if !turns.is_empty() {
            assert_eq!(
                turns,
                vec![(FIRST_TRANSCRIPT.to_string(), FIRST_REPLY.to_string())],
                "a streamed sentence is committed only after playback is confirmed"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "an acked streamed turn was not committed to memory"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    bound.shutdown().await;
}

/// A sentence confirmed before a later sentence's stream fails stays committed;
/// the failed turn never becomes a complete reply.
#[tokio::test]
async fn a_failed_later_sentence_keeps_the_acknowledged_one() {
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let dir = memory_dir();
    let doubles = SessionDoubles {
        transcribe: sync1(|pcm: Arc<[i16]>| {
            Ok(if pcm.iter().all(|sample| *sample == 0) {
                String::new()
            } else {
                FIRST_TRANSCRIPT.to_string()
            })
        }),
        complete: Arc::new(|_transcript, _view| {
            Box::pin(futures::stream::iter(std::iter::once(Ok(format!(
                "{FIRST_REPLY} Beta."
            )
            .into())))) as CompletionStream
        }),
        synthesize: sync3(|_text: String, _: String, _: u64| Ok(vec![0x1E61i16; 320])),
        summarize: Summarize::unmeasured(sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    };
    let stream_release = Arc::clone(&release);
    let streaming: StreamingSynthesize = Arc::new(move |_text, _heard, _generation| {
        if calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return Box::pin(futures::stream::once(async { Ok(vec![0x1E61i16; 320]) }))
                as SynthesisStream;
        }
        let release = Arc::clone(&stream_release);
        let head = futures::stream::once(async { Ok(vec![0x3C3Ci16; 320]) });
        let tail = futures::stream::once(async move {
            release.notified().await;
            Err("tts: refused".to_string())
        });
        Box::pin(head.chain(tail)) as SynthesisStream
    });
    let bound = server::bind_with_options(
        doubles,
        &dir,
        "127.0.0.1:0",
        server::SessionOptions {
            synthesize_streaming: Some(streaming),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket, SPEECH).await;
    let first = timeout(Duration::from_secs(2), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the first sentence")
        .expect("session closed before the first sentence");
    assert_eq!(first, first_pcm());
    let segment = segment_end(&mut socket).await;
    // The second sentence is still synthesizing, so this confirmation lands
    // while the turn is live.
    ack(&mut socket, segment).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let turns = support::turns(&dir);
        if turns.first().is_some_and(|turn| !turn.reply.is_empty()) {
            assert_eq!(turns[0].reply, FIRST_REPLY);
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the acknowledged sentence was not recorded"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    release.notify_one();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let turns = support::turns(&dir);
        if turns.first().is_some_and(|turn| turn.state == "failed") {
            assert_eq!(turns[0].heard, FIRST_TRANSCRIPT);
            assert_eq!(
                turns[0].reply, FIRST_REPLY,
                "the failed second sentence must not be stored"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the failed stream did not mark its source failed"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    bound.shutdown().await;
}

#[tokio::test]
async fn hung_later_chunk_is_dropped_after_its_first_sentence_played() {
    let release = Arc::new(Notify::new());
    let dir = memory_dir();
    let bound = server::bind(hung_later_chunk(Arc::clone(&release)), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket, SPEECH).await;
    let first = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the first sentence")
        .expect("session closed before the first sentence");
    assert_eq!(first, first_pcm());

    // The rest of the text is still held. Speaking now is 打断.
    send_frames(&mut socket, NEXT_SPEECH, onset_frames()).await;
    let clear = timeout(Duration::from_secs(2), next_text(&mut socket))
        .await
        .expect("timed out waiting for clear while the later chunk was hung")
        .expect("session closed before clear");
    assert_eq!(clear, r#"{"type":"clear"}"#);

    // The provider is still held; the next turn must answer regardless.
    send_frames(&mut socket, 0, stop_frames()).await;
    let played = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the next reply while the later chunk was hung")
        .expect("session closed before the next reply");
    assert_eq!(
        played,
        second_pcm(),
        "the hung later chunk held the next turn"
    );

    bound.shutdown().await;
    release.notify_waiters();
}

#[tokio::test]
async fn hung_synthesis_is_dropped_and_the_next_turn_answers() {
    let release = Arc::new(Notify::new());
    let dir = memory_dir();
    let bound = server::bind(hung_synthesis(Arc::clone(&release)), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    // The 应答 text is complete and 合成 never returns, so no audio exists yet.
    say(&mut socket, SPEECH).await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    send_frames(&mut socket, NEXT_SPEECH, onset_frames()).await;
    let clear = timeout(Duration::from_secs(2), next_text(&mut socket))
        .await
        .expect("timed out waiting for clear while 合成 was hung")
        .expect("session closed before clear");
    assert_eq!(clear, r#"{"type":"clear"}"#);

    send_frames(&mut socket, 0, stop_frames()).await;
    let played = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the next reply while 合成 was hung")
        .expect("session closed before the next reply");
    assert_eq!(played, second_pcm(), "the hung 合成 held the next turn");

    bound.shutdown().await;
    release.notify_waiters();
}

#[tokio::test]
async fn a_reply_is_not_stored_before_the_client_reports_it_played() {
    let release = Arc::new(Notify::new());
    let dir = memory_dir();
    let bound = server::bind(hung_synthesis(Arc::clone(&release)), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket, SPEECH).await;
    release.notify_one();
    let played = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback");
    assert_eq!(played, first_pcm());

    // The marker is out, but this client has not said it played anything.
    let id = audio_end(&mut socket).await;
    assert!(id > 0, "playback marker ids are positive");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        turns_on_disk(&dir).is_empty(),
        "assistant speech was written before the client reported playback"
    );

    ack(&mut socket, id).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let turns = turns_on_disk(&dir);
        if !turns.is_empty() {
            assert_eq!(
                turns,
                vec![(FIRST_TRANSCRIPT.to_string(), FIRST_REPLY.to_string())]
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "an acked turn was not committed to memory"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    bound.shutdown().await;
}

#[tokio::test]
async fn an_ordered_late_ack_records_the_interrupted_source_without_completing_it() {
    let release = Arc::new(Notify::new());
    let dir = memory_dir();
    let bound = server::bind(hung_synthesis(Arc::clone(&release)), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket, SPEECH).await;
    release.notify_one();
    let played = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for playback")
        .expect("session closed before playback");
    assert_eq!(played, first_pcm());
    let id = audio_end(&mut socket).await;

    // 打断 after the audio went out but before the client acked it.
    send_frames(&mut socket, NEXT_SPEECH, onset_frames()).await;
    let clear = timeout(Duration::from_secs(2), next_text(&mut socket))
        .await
        .expect("timed out waiting for clear")
        .expect("session closed before clear");
    assert_eq!(clear, r#"{"type":"clear"}"#);

    // Spec story 14: a valid ordered late ACK records heard facts in the
    // original source. It cannot turn interrupted playback into completion.
    ack(&mut socket, id).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        turns_on_disk(&dir),
        vec![(FIRST_TRANSCRIPT.to_string(), FIRST_REPLY.to_string())]
    );
    assert_eq!(support::turns(&dir)[0].state, "interrupted");

    // The next turn still works and commits on its own ack.
    send_frames(&mut socket, 0, stop_frames()).await;
    let next = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the next reply")
        .expect("session closed before the next reply");
    assert_eq!(next, second_pcm());
    let next_id = audio_end(&mut socket).await;
    assert!(next_id > id, "ids increase per connection");
    ack(&mut socket, next_id).await;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    loop {
        let turns = turns_on_disk(&dir);
        if turns.len() == 2 {
            assert_eq!(
                turns,
                vec![
                    (FIRST_TRANSCRIPT.to_string(), FIRST_REPLY.to_string()),
                    (SECOND_TRANSCRIPT.to_string(), SECOND_REPLY.to_string())
                ],
                "each acknowledged reply stays in its own source"
            );
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the acked 应答 was not committed"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    bound.shutdown().await;
}

#[tokio::test]
async fn a_failed_synthesis_is_never_acknowledged_or_stored() {
    let dir = memory_dir();
    let bound = server::bind(failing_synthesis(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket, SPEECH).await;
    // No `audio_end` for a 应答 whose 合成 refused, and no PCM either.
    while let Ok(Some(Ok(message))) = timeout(Duration::from_millis(600), socket.next()).await {
        assert!(
            !matches!(&message, Message::Text(text) if protocol::parse_audio_end(text).is_some()),
            "a failed 应答 was announced as complete: {message:?}"
        );
    }
    assert!(
        turns_on_disk(&dir).is_empty(),
        "a failed 合成 was stored as a finished 应答"
    );

    // The session survives and the next turn answers.
    say(&mut socket, NEXT_SPEECH).await;
    let played = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the reply after a failed 合成")
        .expect("session closed before the reply after a failed 合成");
    assert_eq!(played, second_pcm());

    bound.shutdown().await;
}

#[tokio::test]
async fn a_failure_midway_through_the_reply_is_never_stored() {
    let dir = memory_dir();
    let bound = server::bind(failing_midway(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket, SPEECH).await;
    while let Ok(Some(Ok(message))) = timeout(Duration::from_millis(600), socket.next()).await {
        assert!(
            !matches!(&message, Message::Text(text) if protocol::parse_audio_end(text).is_some()),
            "a half-refused 应答 was announced as complete: {message:?}"
        );
    }
    assert!(
        turns_on_disk(&dir).is_empty(),
        "a half-refused 应答 was stored"
    );

    bound.shutdown().await;
}

async fn next_text(socket: &mut Socket) -> Option<String> {
    while let Some(message) = socket.next().await {
        match message.unwrap() {
            Message::Text(payload)
                if protocol::parse_segment_end(&payload).is_some()
                    || protocol::parse_state(&payload)
                        .is_some_and(|(_, state, _)| state != protocol::BusinessState::Error) => {}
            Message::Text(payload) => return Some(payload.to_string()),
            Message::Binary(payload) => {
                panic!("unexpected audio while waiting for clear: {payload:?}")
            }
            Message::Close(_) => return None,
            _ => {}
        }
    }
    None
}

/// The first 应答 never punctuates, so 合成 never runs for it, and its provider
/// stays open. What the next 应答 speaks must be its own words only.
fn trailing_fragment(heard: Arc<std::sync::Mutex<Vec<String>>>) -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            Ok(if pcm.iter().all(|sample| *sample == 0) {
                String::new()
            } else if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                FIRST_TRANSCRIPT.to_string()
            } else {
                SECOND_TRANSCRIPT.to_string()
            })
        }),
        complete: Arc::new(|transcript, _view| {
            if transcript == SECOND_TRANSCRIPT {
                Box::pin(futures::stream::iter(std::iter::once(Ok(SECOND_REPLY
                    .to_string()
                    .into())))) as CompletionStream
            } else {
                Box::pin(
                    futures::stream::iter(std::iter::once(Ok("old words".to_string().into())))
                        .chain(futures::stream::pending()),
                ) as CompletionStream
            }
        }),
        synthesize: Arc::new(move |text: String, _: String, _: u64| {
            heard.lock().unwrap().push(text.clone());
            Box::pin(std::future::ready(Ok(vec![0x3C3Ci16; 320]))) as BoxFuture<_>
        }),
        summarize: Summarize::unmeasured(sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    }
}

/// The first 应答 speaks a 100-sample sentence and then never finishes.
/// Its padded segment must not be joined to the next 应答's audio.
fn partial_tail() -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            Ok(if pcm.iter().all(|sample| *sample == 0) {
                String::new()
            } else if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                FIRST_TRANSCRIPT.to_string()
            } else {
                SECOND_TRANSCRIPT.to_string()
            })
        }),
        complete: Arc::new(|transcript, _view| {
            if transcript == SECOND_TRANSCRIPT {
                Box::pin(futures::stream::iter(std::iter::once(Ok(SECOND_REPLY
                    .to_string()
                    .into())))) as CompletionStream
            } else {
                Box::pin(
                    futures::stream::iter(std::iter::once(Ok("Old. More".to_string().into())))
                        .chain(futures::stream::pending()),
                ) as CompletionStream
            }
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok(if text == "Old." {
                vec![0x0111; 100]
            } else {
                vec![0x0222; 320]
            })
        }),
        summarize: Summarize::unmeasured(sync4(|_previous, _fallen, _persona, _profile| {
            Ok(serde_json::json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })),
    }
}

#[tokio::test]
async fn a_cancelled_unfinished_sentence_is_not_spoken_with_the_next_reply() {
    let heard = Arc::new(std::sync::Mutex::new(Vec::new()));
    let dir = memory_dir();
    let bound = server::bind(trailing_fragment(Arc::clone(&heard)), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    say(&mut socket, SPEECH).await;
    tokio::time::sleep(Duration::from_millis(150)).await;

    socket
        .send(Message::Text(protocol::interrupt_text().into()))
        .await
        .unwrap();
    // A button press owns capture until `finish`.
    send_frames(&mut socket, NEXT_SPEECH, onset_frames()).await;
    socket
        .send(Message::Text(protocol::finish_text().into()))
        .await
        .unwrap();

    let played = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the next reply")
        .expect("session closed before the next reply");
    assert_eq!(played, second_pcm());

    let spoken = heard.lock().unwrap().clone();
    assert_eq!(
        spoken,
        vec![SECOND_REPLY.to_string()],
        "old words were spoken"
    );

    bound.shutdown().await;
}

#[tokio::test]
async fn a_cancelled_partial_frame_is_not_joined_to_the_next_reply() {
    let dir = memory_dir();
    let bound = server::bind(partial_tail(), &dir, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = open(bound.local_addr).await;

    // Each complete sentence is independently framed, including its short tail.
    say(&mut socket, SPEECH).await;
    let first = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the short first sentence")
        .expect("session closed before the short first sentence");
    let mut expected = vec![0; 640];
    expected[..200].copy_from_slice(&[0x11, 0x01].repeat(100));
    assert_eq!(first, expected);

    socket
        .send(Message::Text(protocol::interrupt_text().into()))
        .await
        .unwrap();
    send_frames(&mut socket, NEXT_SPEECH, onset_frames()).await;
    socket
        .send(Message::Text(protocol::finish_text().into()))
        .await
        .unwrap();

    let played = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the next reply")
        .expect("session closed before the next reply");
    assert_eq!(
        played,
        repeated_pcm(0x22, 0x02),
        "the cancelled 应答's tail was joined to the next one"
    );

    bound.shutdown().await;
}

/// The first 摘要 call fails. The turns it was to fold must stay pending, so the
/// next turn retries them instead of losing the history behind a failed provider.
fn failing_summary_once() -> SessionDoubles {
    let calls = Arc::new(AtomicUsize::new(0));
    let heard = Arc::new(AtomicUsize::new(0));
    SessionDoubles {
        transcribe: sync1(move |pcm: Arc<[i16]>| {
            Ok(if pcm.iter().all(|sample| *sample == 0) {
                String::new()
            } else {
                let n = heard.fetch_add(1, Ordering::SeqCst);
                format!("question {n}")
            })
        }),
        complete: Arc::new(|_transcript, view| {
            // A failed extraction keeps raw history available until retry succeeds.
            let reply = if view.summary.is_some() {
                "Folded."
            } else {
                "Not folded."
            };
            Box::pin(futures::stream::iter(std::iter::once(Ok(reply
                .to_string()
                .into())))) as CompletionStream
        }),
        synthesize: sync3(|text: String, _: String, _: u64| {
            Ok(if text == "Folded." {
                vec![0x3C3C; 320]
            } else {
                vec![0x1E61; 320]
            })
        }),
        summarize: Summarize::unmeasured(Arc::new(move |previous, _fallen, _persona, _profile| {
            let calls = Arc::clone(&calls);
            Box::pin(async move {
                if calls.fetch_add(1, Ordering::SeqCst) == 0 {
                    Err("summary refused (503)".to_string())
                } else {
                    let envelope: serde_json::Value =
                        serde_json::from_str(previous.as_deref().unwrap()).unwrap();
                    let observations: Vec<_> = envelope["sources"].as_array().unwrap().iter().map(|source| {
                        serde_json::json!({"text":source["heard"],"kind":"question","source_ids":[source["id"]]})
                    }).collect();
                    Ok(serde_json::json!({"observations":observations,"profile":null,"reflection":""}).to_string())
                }
            }) as BoxFuture<Result<String, String>>
        })),
    }
}

#[tokio::test]
async fn a_failed_summary_keeps_its_turns_for_the_next_turn() {
    let dir = memory_dir();
    // The sample turns are short; the 观察 interval and activation budget are
    // scaled down so a few acknowledged turns reach a real extraction.
    let bound = server::bind_with_options(
        failing_summary_once(),
        &dir,
        "127.0.0.1:0",
        server::SessionOptions {
            memory_budget: Some(server::MemoryBudget {
                observation_interval_tokens: 1,
                raw_activation_tokens: 1,
                ..server::MemoryBudget::default()
            }),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut socket = open(bound.local_addr).await;

    // A failed first extraction must not prevent later acknowledged turns retrying.
    for _ in 0..11 {
        say(&mut socket, SPEECH).await;
        let _pcm = next_binary(&mut socket).await;
        let id = audio_end(&mut socket).await;
        ack(&mut socket, id).await;
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    // Successful later extraction is visible to the next voice completion.
    say(&mut socket, NEXT_SPEECH).await;
    let played = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("timed out waiting for the retried fold")
        .expect("session closed before the next reply");
    assert_eq!(
        played,
        repeated_pcm(0x3C, 0x3C),
        "the turns of a failed 摘要 were dropped instead of retried"
    );

    bound.shutdown().await;
}

#[tokio::test]
async fn dropping_server_cancels_a_blocked_provider_wait() {
    struct Dropped(Arc<Notify>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.notify_one();
        }
    }
    let started = Arc::new(Notify::new());
    let dropped = Arc::new(Notify::new());
    let mut doubles = hung_transcription(Arc::new(Notify::new()));
    let entered = started.clone();
    let finished = dropped.clone();
    doubles.transcribe = Arc::new(move |_| {
        let entered = entered.clone();
        let finished = finished.clone();
        Box::pin(async move {
            let _guard = Dropped(finished);
            entered.notify_one();
            std::future::pending().await
        })
    });
    let dir = memory_dir();
    let bound = server::bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
    let mut socket = open(bound.local_addr).await;
    say(&mut socket, SPEECH).await;
    timeout(Duration::from_secs(2), started.notified())
        .await
        .unwrap();
    drop(bound);
    timeout(Duration::from_secs(2), dropped.notified())
        .await
        .expect("dropping the server left its provider future alive");
    let _ = std::fs::remove_dir_all(dir);
}
