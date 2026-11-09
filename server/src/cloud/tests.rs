use std::sync::Arc;
use std::time::Duration;

use rig::agent::AgentBuilder;
use rig::providers::openai::wire::OpenAIConfig;
use server::{JobTools, TaskTools, TextWriter};

use super::speech::{synthesize, synthesize_http, transcribe, transcribe_http};
use crate::config::Endpoint;

fn endpoint(addr: std::net::SocketAddr) -> Endpoint {
    Endpoint {
        provider: "test".into(),
        kind: crate::config::ProviderKind::OpenAi,
        base_url: format!("http://{addr}"),
        api_key: "test-key".into(),
        model: "test-model".into(),
    }
}

fn http(timeout: Duration) -> reqwest::Client {
    reqwest::Client::builder()
        .timeout(timeout)
        .build()
        .expect("http client")
}

/// Accept one request and answer with a fixed status. Any path is fine:
/// 听写, 合成, and the text model all land here.
async fn answer(status: &str, body: &str) -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let raw = format!(
        "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    tokio::spawn(async move {
        loop {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            let raw = raw.clone();
            tokio::spawn(async move {
                let _ = read_http(&socket).await;
                let bytes = raw.into_bytes();
                let mut sent = 0;
                while sent < bytes.len() {
                    if socket.writable().await.is_err() {
                        return;
                    }
                    match socket.try_write(&bytes[sent..]) {
                        Ok(0) => return,
                        Ok(n) => sent += n,
                        Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => continue,
                        Err(_) => return,
                    }
                }
            });
        }
    });
    addr
}

/// Accept the connection and never answer, so the client hits its timeout.
async fn hold_open() -> std::net::SocketAddr {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let Ok((socket, _)) = listener.accept().await else {
            return;
        };
        let _ = read_http(&socket).await;
        std::future::pending::<()>().await;
    });
    addr
}

async fn read_http(socket: &tokio::net::TcpStream) -> std::io::Result<()> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        socket.readable().await?;
        match socket.try_read(&mut tmp) {
            Ok(0) => return Ok(()),
            Ok(n) => {
                buf.extend_from_slice(&tmp[..n]);
                if let Some(end) = buf.windows(4).position(|mark| mark == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&buf[..end]);
                    let length = headers.lines().find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        if name.eq_ignore_ascii_case("content-length") {
                            value.trim().parse::<usize>().ok()
                        } else {
                            None
                        }
                    });
                    if buf.len() >= end + 4 + length.unwrap_or(0) {
                        return Ok(());
                    }
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(err) => return Err(err),
        }
    }
}

fn text_agent(base_url: String) -> rig::agent::Agent {
    let chat = OpenAIConfig::new("test-key")
        .with_base_url(base_url)
        .client()
        .chat("test-model");
    AgentBuilder::new(chat).default_max_turns(1).build()
}

#[tokio::test(flavor = "multi_thread")]
async fn transcribe_http_error_returns_and_stays_alive() {
    let addr = answer("500 Internal Server Error", r#"{"error":"down"}"#).await;
    let client = http(Duration::from_secs(2));
    let endpoint = endpoint(addr);
    let err = transcribe_http(&client, &endpoint, &[1, -1, 2])
        .await
        .expect_err("http error");
    assert!(err.contains("听写 refused") && err.contains("500"), "{err}");
    // A second failure still returns. The process did not exit on the first one.
    let again = transcribe(client.clone(), endpoint)(Arc::from([1i16, -1, 2]))
        .await
        .expect_err("still alive");
    assert!(again.contains("500"), "{again}");
}

#[tokio::test(flavor = "multi_thread")]
async fn transcribe_timeout_returns_and_stays_alive() {
    let addr = hold_open().await;
    let client = http(Duration::from_millis(200));
    let err = transcribe(client, endpoint(addr))(Arc::from([1i16, -1, 2]))
        .await
        .expect_err("timeout");
    assert!(err.contains("听写 request failed"), "{err}");
}

#[tokio::test(flavor = "multi_thread")]
async fn synthesize_http_error_returns_and_stays_alive() {
    let addr = answer("429 Too Many Requests", r#"{"error":"slow down"}"#).await;
    let client = http(Duration::from_secs(2));
    let endpoint = endpoint(addr);
    let err = synthesize_http(&client, &endpoint, Some("verse"), "hello")
        .await
        .expect_err("http error");
    assert!(err.contains("合成 refused") && err.contains("429"), "{err}");
    let again = synthesize(client.clone(), endpoint, Some("verse".into()))(
        "hello".into(),
        String::new(),
        0,
    )
    .await
    .expect_err("still alive");
    assert!(again.contains("429"), "{again}");
}

#[tokio::test(flavor = "multi_thread")]
async fn synthesize_timeout_returns_and_stays_alive() {
    let addr = hold_open().await;
    let client = http(Duration::from_millis(200));
    let err = synthesize(client, endpoint(addr), None)("hello".into(), String::new(), 0)
        .await
        .expect_err("timeout");
    assert!(err.contains("合成 request failed"), "{err}");
}

#[tokio::test]
async fn completion_http_error_is_a_stream_item() {
    let addr = answer("500 Internal Server Error", r#"{"error":"down"}"#).await;
    let agent = text_agent(format!("http://{addr}/v1"));
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    super::text::push_completion(
        &agent,
        None,
        super::text::CompletionRun {
            prompt: "hello".into(),
            history: Vec::new(),
            preamble: "Developer rules".into(),
            writer: TextWriter::default(),
            tasks: TaskTools::default(),
            jobs: JobTools::default(),
            ask: server::AskUserTools::default(),
            memory: server::MemoryTools::default(),
            background: None,
            direct: None,
            budget: Default::default(),
            retries: None,
            max_retries: server::retry::MAX_RETRIES,
            reasoning_params: None,
            tx,
        },
    )
    .await;
    let err = rx.recv().await.expect("a chunk").expect_err("cloud error");
    assert!(err.contains("text model refused the completion"), "{err}");
    assert!(rx.recv().await.is_none());
}

#[tokio::test]
async fn summary_http_error_is_a_result() {
    let addr = answer("503 Service Unavailable", r#"{"error":"down"}"#).await;
    let agent = text_agent(format!("http://{addr}/v1"));
    let err = super::text::collect_summary(
        &agent,
        "fold this".into(),
        "Extract observations".into(),
        Default::default(),
    )
    .await
    .expect_err("cloud error");
    assert!(err.contains("text model refused the summary"), "{err}");
    // The same agent can fail again. Nothing called process::exit.
    let again = super::text::collect_summary(
        &agent,
        "fold again".into(),
        "Extract observations".into(),
        Default::default(),
    )
    .await
    .expect_err("still alive");
    assert!(again.contains("text model refused the summary"), "{again}");
}

#[test]
fn the_reflection_prompt_limits_its_body_in_tokens() {
    let defaults = super::prompts::Defaults::load(&super::prompts::default_path()).unwrap();
    let reflection = defaults.maintenance(true);
    assert!(
        reflection.contains("reflection_token_budget"),
        "the reflection body limit names the request's token budget"
    );
    assert!(
        !reflection.contains("UTF-8 字节"),
        "the reflection body no longer has a second, byte-based limit"
    );
}

mod real_rig;
mod streaming;
mod tts_stream_live;
mod voice_response_live;

mod background;

mod selective;
