//! The text model sees the default identity, the spoken-channel constraint,
//! and a summary that keeps only unfinished topics.
//!
//! A local OpenAI-compatible double records `/chat/completions`. The server
//! binary points `URSA_TEXT_BASE_URL` at it. Eleven finished turns overflow
//! the latest 20 messages, so the next turn asks for a summary.

use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

const DEFAULT_IDENTITY: &str = "You are the companion on this device. A one-line question gets a one-line answer. Go longer only when they ask you to, or when the matter actually needs it. No filler (\"Great question\", \"Of course\", \"I'd be happy to\"), no restating what they just said, no re-summarizing what you already said. When unsure, say so plainly. Agree because it's right, not because they said it.";

const CHANNEL: &str = "What you write is synthesized and read aloud. Speak it. No Markdown, lists, headings, or stage directions in parentheses. Say numbers and dates the way they are spoken. Then stop. This overrides a longer way of speaking written in the identity.\n\n\u{6863}\u{6848} is what you know about this person: who they are, what they prefer, who matters to them, and how they tend to feel. When a stable fact is new, call write_text with the whole \u{6863}\u{6848}. Do not turn it into a log, and do not announce that you wrote it down. Call write_text for \u{4eba}\u{683c} only when they explicitly ask you to become someone else. Both texts have a length limit; a call past it writes nothing. Text written this turn is read on the next turn. If playback is interrupted, that write is dropped.";

const SUMMARY_LEAD: &str = "这不是说给对方听的，长短不受限制。";

const SPEECH: i16 = 7_000;

struct Server {
    child: Child,
    addr: SocketAddr,
    dir: PathBuf,
}

impl Drop for Server {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn chunk(text: &str) -> String {
    let body = serde_json::json!({
        "id": "chatcmpl-test",
        "object": "chat.completion.chunk",
        "model": "test-model",
        "choices": [{
            "index": 0,
            "delta": {"role": "assistant", "content": text},
            "finish_reason": "stop"
        }]
    });
    format!("data: {body}\n\ndata: [DONE]\n\n")
}

async fn text_model(seen: std::sync::Arc<Mutex<Vec<serde_json::Value>>>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                break;
            };
            let seen = std::sync::Arc::clone(&seen);
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 4096];
                let header_end = loop {
                    let n = socket.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(at) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                        break at + 4;
                    }
                };
                let header = String::from_utf8_lossy(&buf[..header_end]).to_string();
                let length = header
                    .lines()
                    .find_map(|line| {
                        let rest = line
                            .strip_prefix("Content-Length:")
                            .or_else(|| line.strip_prefix("content-length:"))?;
                        rest.trim().parse::<usize>().ok()
                    })
                    .unwrap_or(0);
                while buf.len() < header_end + length {
                    let n = socket.read(&mut tmp).await.unwrap();
                    if n == 0 {
                        return;
                    }
                    buf.extend_from_slice(&tmp[..n]);
                }
                let body = &buf[header_end..header_end + length];
                let path = header.lines().next().unwrap_or("");
                let (content_type, bytes) = if path.contains("/chat/completions") {
                    let json: serde_json::Value = serde_json::from_slice(body).unwrap();
                    seen.lock().await.push(json);
                    ("text/event-stream", chunk("ok").into_bytes())
                } else if path.contains("/embeddings") {
                    (
                        "application/json",
                        br#"{"data":[{"embedding":[1.0,0.0]}],"model":"test","object":"list"}"#
                            .to_vec(),
                    )
                } else if path.contains("/audio/transcriptions") {
                    ("application/json", br#"{"text":"hello"}"#.to_vec())
                } else if path.contains("/audio/speech") {
                    ("audio/wav", wav_of_silence())
                } else {
                    ("application/json", Vec::new())
                };
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    bytes.len()
                );
                let _ = socket.write_all(head.as_bytes()).await;
                let _ = socket.write_all(&bytes).await;
            });
        }
    });
    addr
}

fn start(text: SocketAddr) -> Server {
    static N: AtomicU64 = AtomicU64::new(0);
    let dir = std::env::temp_dir().join(format!(
        "ursa-prompt-{}-{}",
        std::process::id(),
        N.fetch_add(1, Ordering::Relaxed)
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let bin = env!("CARGO_BIN_EXE_server");
    let mut child = Command::new(bin)
        .current_dir(&dir)
        .env("URSA_TRANSCRIBE_BASE_URL", format!("http://{text}"))
        .env("URSA_TRANSCRIBE_API_KEY", "test")
        .env("URSA_TRANSCRIBE_MODEL", "test")
        .env("URSA_TEXT_BASE_URL", format!("http://{text}/v1"))
        .env("URSA_TEXT_API_KEY", "test")
        .env("URSA_TEXT_MODEL", "test-model")
        .env("URSA_SYNTHESIZE_BASE_URL", format!("http://{text}"))
        .env("URSA_SYNTHESIZE_API_KEY", "test")
        .env("URSA_SYNTHESIZE_MODEL", "test")
        .env("URSA_EMBED_BASE_URL", format!("http://{text}"))
        .env("URSA_EMBED_API_KEY", "test")
        .env("URSA_EMBED_MODEL", "test")
        .env("URSA_BIND_ADDR", "127.0.0.1:0")
        .stdout(Stdio::null())
        .stderr(Stdio::from(std::fs::File::create(dir.join("server.log")).unwrap()))
        .spawn()
        .unwrap();
    let log = dir.join("server.log");
    let addr = loop {
        let text = std::fs::read_to_string(&log).unwrap_or_default();
        if let Some(line) = text.lines().find(|line| line.contains("listening"))
            && let Some(at) = line.rfind("127.0.0.1:")
        {
            break line[at..].split_whitespace().next().unwrap().parse().unwrap();
        }
        if let Some(status) = child.try_wait().unwrap() {
            panic!("server exited {status}:\n{text}");
        }
        std::thread::sleep(Duration::from_millis(50));
    };
    Server { child, addr, dir }
}

fn pcm(sample: i16) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(640);
    for _ in 0..320 {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

fn wav_of_silence() -> Vec<u8> {
    let samples = 320u32;
    let rate = 16_000u32;
    let data_bytes = samples * 2;
    let mut wav = Vec::new();
    wav.extend_from_slice(b"RIFF");
    wav.extend_from_slice(&(36 + data_bytes).to_le_bytes());
    wav.extend_from_slice(b"WAVEfmt ");
    wav.extend_from_slice(&16u32.to_le_bytes());
    wav.extend_from_slice(&1u16.to_le_bytes());
    wav.extend_from_slice(&1u16.to_le_bytes());
    wav.extend_from_slice(&rate.to_le_bytes());
    wav.extend_from_slice(&(rate * 2).to_le_bytes());
    wav.extend_from_slice(&2u16.to_le_bytes());
    wav.extend_from_slice(&16u16.to_le_bytes());
    wav.extend_from_slice(b"data");
    wav.extend_from_slice(&data_bytes.to_le_bytes());
    wav.extend(std::iter::repeat_n(0u8, data_bytes as usize));
    wav
}

async fn say(socket: &mut tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>) {
    for _ in 0..14 {
        socket.send(Message::Binary(pcm(SPEECH).into())).await.unwrap();
    }
    for _ in 0..15 {
        socket.send(Message::Binary(pcm(0).into())).await.unwrap();
    }
}

fn text_of(message: &serde_json::Value) -> String {
    match &message["content"] {
        serde_json::Value::String(text) => text.clone(),
        serde_json::Value::Array(parts) => parts
            .iter()
            .filter_map(|part| part["text"].as_str())
            .collect::<Vec<_>>()
            .join(""),
        other => other.to_string(),
    }
}

fn system_of(body: &serde_json::Value) -> String {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|message| message["role"] == "system")
        .map(text_of)
        .unwrap_or_default()
}

fn user_of(body: &serde_json::Value) -> String {
    body["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|message| message["role"] == "user")
        .map(text_of)
        .unwrap_or_default()
}

#[tokio::test]
async fn empty_persona_sends_the_default_identity_and_the_spoken_constraint() {
    let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
    let text = text_model(std::sync::Arc::clone(&seen)).await;
    let server = start(text);
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{}", server.addr))
            .await
            .unwrap();
    say(&mut socket).await;
    let played = timeout(Duration::from_secs(5), async {
        while let Some(message) = socket.next().await {
            if let Message::Binary(payload) = message.unwrap() {
                return payload.to_vec();
            }
        }
        Vec::new()
    })
    .await
    .expect("no playback");
    assert!(!played.is_empty(), "playback never arrived");

    let bodies = seen.lock().await.clone();
    let system = system_of(bodies.first().expect("no chat request"));
    assert!(
        system.starts_with(DEFAULT_IDENTITY),
        "system did not open with the default identity:\n{system}"
    );
    assert!(
        system.contains(CHANNEL),
        "system omitted the spoken-channel constraint:\n{system}"
    );
    let identity_at = system.find(DEFAULT_IDENTITY).unwrap();
    let channel_at = system.find(CHANNEL).unwrap();
    assert!(identity_at < channel_at, "channel constraint preceded identity");
}

#[tokio::test]
async fn summary_drops_stable_facts_and_is_not_spoken() {
    let seen = std::sync::Arc::new(Mutex::new(Vec::new()));
    let text = text_model(std::sync::Arc::clone(&seen)).await;
    let server = start(text);
    let (mut socket, _) =
        tokio_tungstenite::connect_async(format!("ws://{}", server.addr))
            .await
            .unwrap();
    for _ in 0..11 {
        say(&mut socket).await;
        timeout(Duration::from_secs(5), async {
            while let Some(message) = socket.next().await {
                if let Message::Binary(_) = message.unwrap() {
                    return;
                }
            }
        })
        .await
        .expect("no playback");
        tokio::time::sleep(Duration::from_millis(400)).await;
    }
    say(&mut socket).await;
    timeout(Duration::from_secs(5), async {
        while let Some(message) = socket.next().await {
            if let Message::Binary(_) = message.unwrap() {
                return;
            }
        }
    })
    .await
    .expect("no playback after the window");

    let bodies = seen.lock().await.clone();
    let summary = bodies.iter().find(|body| user_of(body).contains(SUMMARY_LEAD));
    let user = user_of(summary.expect("no summary request carried the spoken exemption"));
    assert!(
        user.starts_with(SUMMARY_LEAD),
        "summary user message did not open with the exemption:\n{user}"
    );
    assert!(
        !user.contains("稳定事实"),
        "summary still keeps stable facts:\n{user}"
    );
    assert!(user.contains("还没说完的话题"), "summary dropped unfinished topics:\n{user}");
}
