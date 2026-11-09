//! The production Volcengine HTTP streaming 合成 seam, exercised against a
//! local chunked HTTP fixture and then through a real session pipeline.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Notify, mpsc};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

use super::real_rig::{DataDir, Socket, audio_end, open, played, say, segment_end};
use crate::config::{Endpoint, ProviderKind};
use server::{CompletionStream, SessionDoubles, SessionOptions, Summarize};

#[derive(Clone)]
struct Attempt {
    status: u16,
    chunks: Vec<Vec<u8>>,
    /// Wait for the gate after writing `chunks[index]`.
    waits: Vec<(usize, Arc<Notify>)>,
    finish_chunked: bool,
    /// Signalled when the client closes its side while a gate is held.
    closed: Option<Arc<Notify>>,
}

impl Attempt {
    fn ok(chunks: Vec<Vec<u8>>) -> Self {
        Self {
            status: 200,
            chunks,
            waits: Vec::new(),
            finish_chunked: true,
            closed: None,
        }
    }

    fn status(status: u16) -> Self {
        Self {
            status,
            chunks: Vec::new(),
            waits: Vec::new(),
            finish_chunked: true,
            closed: None,
        }
    }
}

/// Serve `attempts` in connection order, answering with chunked JSON lines.
async fn serve(attempts: Vec<Attempt>) -> (SocketAddr, mpsc::UnboundedReceiver<Vec<u8>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("fixture listener");
    let addr = listener.local_addr().expect("fixture address");
    let (requests, received) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        let mut index = 0;
        loop {
            let Ok((mut socket, _)) = listener.accept().await else {
                return;
            };
            let attempt = attempts.get(index).cloned();
            index += 1;
            let requests = requests.clone();
            tokio::spawn(async move {
                let Some(attempt) = attempt else {
                    return;
                };
                let body = read_request(&mut socket).await;
                let _ = requests.send(body);
                if attempt.status != 200 {
                    let response = format!(
                        "HTTP/1.1 {} Provider Error\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}",
                        attempt.status
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                    return;
                }
                let head = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n";
                if socket.write_all(head.as_bytes()).await.is_err() {
                    return;
                }
                for (position, chunk) in attempt.chunks.iter().enumerate() {
                    let frame = format!("{:x}\r\n", chunk.len()).into_bytes();
                    if socket.write_all(&frame).await.is_err()
                        || socket.write_all(chunk).await.is_err()
                        || socket.write_all(b"\r\n").await.is_err()
                    {
                        return;
                    }
                    let Some((_, gate)) = attempt.waits.iter().find(|(at, _)| *at == position)
                    else {
                        continue;
                    };
                    if let Some(closed) = &attempt.closed {
                        let mut buffer = [0u8; 64];
                        tokio::select! {
                            _ = gate.notified() => {}
                            result = socket.read(&mut buffer) => {
                                if matches!(result, Ok(0)) {
                                    closed.notify_one();
                                    return;
                                }
                            }
                        }
                    } else {
                        gate.notified().await;
                    }
                }
                if attempt.finish_chunked {
                    let _ = socket.write_all(b"0\r\n\r\n").await;
                }
                let _ = socket.shutdown().await;
            });
        }
    });
    (addr, received)
}

async fn read_request(socket: &mut tokio::net::TcpStream) -> Vec<u8> {
    let mut buffer = Vec::new();
    let mut temp = [0u8; 4096];
    let header_end = loop {
        let read = socket.read(&mut temp).await.unwrap_or(0);
        if read == 0 {
            return Vec::new();
        }
        buffer.extend_from_slice(&temp[..read]);
        if let Some(position) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
            break position + 4;
        }
    };
    let headers = String::from_utf8_lossy(&buffer[..header_end]).to_string();
    let length = headers
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(':')?;
            if name.eq_ignore_ascii_case("content-length") {
                value.trim().parse::<usize>().ok()
            } else {
                None
            }
        })
        .unwrap_or(0);
    while buffer.len() < header_end + length {
        let read = socket.read(&mut temp).await.unwrap_or(0);
        if read == 0 {
            break;
        }
        buffer.extend_from_slice(&temp[..read]);
    }
    buffer[header_end..].to_vec()
}

fn endpoint_at(addr: SocketAddr) -> Endpoint {
    Endpoint {
        provider: "test".into(),
        kind: ProviderKind::VolcAgentPlan,
        base_url: format!("http://{addr}/unidirectional"),
        api_key: "test-key".into(),
        model: "seed-tts-2.0".into(),
    }
}

fn seam_at(addr: SocketAddr) -> server::StreamingSynthesize {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .build()
        .expect("http client");
    super::super::speech::synthesize_streaming(http, endpoint_at(addr), None)
}

fn line(value: &Value) -> Vec<u8> {
    let mut bytes = serde_json::to_vec(value).expect("json line");
    bytes.push(b'\n');
    bytes
}

fn pcm_bytes(samples: &[i16]) -> Vec<u8> {
    samples
        .iter()
        .flat_map(|sample| sample.to_le_bytes())
        .collect()
}

fn base64(bytes: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    for chunk in bytes.chunks(3) {
        let first = chunk[0] as u32;
        let second = *chunk.get(1).unwrap_or(&0) as u32;
        let third = *chunk.get(2).unwrap_or(&0) as u32;
        let value = (first << 16) | (second << 8) | third;
        out.push(TABLE[((value >> 18) & 63) as usize] as char);
        out.push(TABLE[((value >> 12) & 63) as usize] as char);
        if chunk.len() > 1 {
            out.push(TABLE[((value >> 6) & 63) as usize] as char);
        } else {
            out.push('=');
        }
        if chunk.len() > 2 {
            out.push(TABLE[(value & 63) as usize] as char);
        } else {
            out.push('=');
        }
    }
    out
}

fn audio_line(samples: &[i16]) -> Vec<u8> {
    line(&json!({"code": 0, "data": base64(&pcm_bytes(samples)), "message": ""}))
}

fn terminal_line() -> Vec<u8> {
    line(&json!({"code": 20_000_000, "data": null, "message": ""}))
}

fn terminal_with_audio(samples: &[i16]) -> Vec<u8> {
    line(&json!({"code": 20_000_000, "data": base64(&pcm_bytes(samples)), "message": ""}))
}

fn metadata_line() -> Vec<u8> {
    line(&json!({
        "code": 0,
        "data": null,
        "message": "metadata",
        "sentence": {"text": "你好", "index": 0}
    }))
}

/// The same once-per-sentence 20 ms fade the adapter applies.
fn with_fade(samples: &[i16]) -> Vec<i16> {
    samples
        .iter()
        .enumerate()
        .map(|(index, sample)| {
            if index < 320 {
                ((*sample as f32) * (index as f32 / 320.0)) as i16
            } else {
                *sample
            }
        })
        .collect()
}

fn flatten(items: &[Result<Vec<i16>, String>]) -> Vec<i16> {
    items
        .iter()
        .filter_map(|item| item.as_ref().ok())
        .flat_map(|chunk| chunk.iter().copied())
        .collect()
}

async fn collect(addr: SocketAddr) -> Vec<Result<Vec<i16>, String>> {
    let stream = (seam_at(addr))("你好".into(), "讲过了".into(), 0);
    stream.collect().await
}

#[tokio::test]
async fn streams_first_chunk_before_the_terminal_line() {
    let gate = Arc::new(Notify::new());
    let first = vec![0x1000i16; 320];
    let second = vec![0x2000i16; 320];
    let mut attempt = Attempt::ok(vec![
        audio_line(&first),
        audio_line(&second),
        terminal_line(),
    ]);
    attempt.waits = vec![(0, Arc::clone(&gate))];
    let (addr, _requests) = serve(vec![attempt]).await;

    let mut stream = (seam_at(addr))("你好".into(), String::new(), 0);
    let chunk = timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("first chunk before the terminal line")
        .expect("stream still open")
        .expect("first audio");
    assert_eq!(chunk, with_fade(&first));
    assert!(
        timeout(Duration::from_millis(200), stream.next())
            .await
            .is_err(),
        "the terminal line is still held"
    );

    gate.notify_one();
    let rest: Vec<_> = stream.collect().await;
    assert_eq!(rest.len(), 1, "one more audio chunk, then normal EOF");
    assert_eq!(rest[0].as_ref().expect("tail audio"), &second);
}

#[tokio::test]
async fn network_chunks_may_split_lines_and_utf8() {
    let audio = vec![0x1000i16, -2, 3, 4];
    let mut body = audio_line(&audio);
    body.extend_from_slice(&metadata_line());
    body.extend_from_slice(&terminal_line());
    let chunks = body.into_iter().map(|byte| vec![byte]).collect();
    let (addr, _requests) = serve(vec![Attempt::ok(chunks)]).await;

    let items = collect(addr).await;
    assert_eq!(items.len(), 1);
    assert_eq!(
        items[0].as_ref().expect("audio"),
        &with_fade(&audio),
        "line splitting and the metadata line do not change the audio"
    );
}

#[tokio::test]
async fn metadata_line_is_not_audio_and_null_terminal_ends_normally() {
    let audio = vec![0x1000i16; 8];
    let (addr, _requests) = serve(vec![Attempt::ok(vec![
        audio_line(&audio),
        metadata_line(),
        terminal_line(),
    ])])
    .await;

    let items = collect(addr).await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].as_ref().expect("audio"), &with_fade(&audio));
}

#[tokio::test]
async fn terminal_with_data_yields_its_audio_before_eof() {
    let first = vec![0x1000i16; 200];
    let rest = vec![0x2000i16; 200];
    let (addr, _requests) = serve(vec![Attempt::ok(vec![
        audio_line(&first),
        terminal_with_audio(&rest),
    ])])
    .await;

    let items = collect(addr).await;
    assert_eq!(items.len(), 2);
    let mut expected = first;
    expected.extend_from_slice(&rest);
    assert_eq!(flatten(&items), with_fade(&expected));
}

#[tokio::test]
async fn malformed_json_is_an_error() {
    let (addr, _requests) = serve(vec![Attempt::ok(vec![
        b"not json\n".to_vec(),
        terminal_line(),
    ])])
    .await;
    let items = collect(addr).await;
    assert_eq!(items.len(), 1);
    assert!(items[0].is_err());
}

#[tokio::test]
async fn invalid_data_type_is_an_error() {
    let (addr, _requests) = serve(vec![Attempt::ok(vec![
        line(&json!({"code": 0, "data": 42})),
        terminal_line(),
    ])])
    .await;
    let items = collect(addr).await;
    assert_eq!(items.len(), 1);
    assert!(items[0].is_err());
}

#[tokio::test]
async fn invalid_base64_is_an_error() {
    let (addr, _requests) = serve(vec![Attempt::ok(vec![
        line(&json!({"code": 0, "data": "@@@@"})),
        terminal_line(),
    ])])
    .await;
    let items = collect(addr).await;
    assert_eq!(items.len(), 1);
    assert!(items[0].is_err());
}

#[tokio::test]
async fn a_nonzero_code_is_an_error() {
    let (addr, _requests) = serve(vec![Attempt::ok(vec![line(
        &json!({"code": 45_000_000, "data": null, "message": "no"}),
    )])])
    .await;
    let items = collect(addr).await;
    assert_eq!(items.len(), 1);
    assert!(
        items[0]
            .as_ref()
            .is_err_and(|error| error.contains("45000000"))
    );
}

#[tokio::test]
async fn odd_pcm_byte_is_an_error_not_a_short_success() {
    let (addr, _requests) = serve(vec![Attempt::ok(vec![
        line(&json!({"code": 0, "data": base64(&[1u8, 0, 2u8])})),
        terminal_line(),
    ])])
    .await;
    let items = collect(addr).await;
    assert!(items.last().expect("an item").is_err());
    assert!(
        items
            .last()
            .and_then(|item| item.as_ref().err())
            .is_some_and(|error| error.contains("奇数")),
        "the odd trailing byte must fail the sentence"
    );
}

#[tokio::test]
async fn eof_before_the_terminal_line_is_an_error() {
    let audio = vec![0x1000i16; 8];
    let (addr, _requests) = serve(vec![Attempt::ok(vec![audio_line(&audio)])]).await;
    let items = collect(addr).await;
    assert!(items.last().expect("an item").is_err());
    assert!(
        items
            .last()
            .and_then(|item| item.as_ref().err())
            .is_some_and(|error| error.contains("终止标记"))
    );
}

#[tokio::test]
async fn a_truncated_transport_is_a_transient_error() {
    let audio = vec![0x1000i16; 8];
    let mut attempt = Attempt::ok(vec![audio_line(&audio)]);
    attempt.finish_chunked = false;
    let (addr, _requests) = serve(vec![attempt]).await;
    let items = collect(addr).await;
    let error = items
        .last()
        .and_then(|item| item.as_ref().err())
        .expect("the truncated body is an error");
    assert!(server::retry::is_transient(error));
}

#[tokio::test]
async fn a_line_over_the_limit_is_an_error() {
    let (addr, _requests) = serve(vec![Attempt::ok(vec![vec![b'a'; 300_000]])]).await;
    let items = collect(addr).await;
    assert_eq!(items.len(), 1);
    assert!(
        items[0]
            .as_ref()
            .is_err_and(|error| error.contains("长度上限"))
    );
}

#[tokio::test]
async fn eof_with_a_terminal_line_without_a_newline_is_accepted() {
    let audio = vec![0x1000i16; 8];
    let mut terminal = terminal_line();
    terminal.pop();
    let (addr, _requests) = serve(vec![Attempt::ok(vec![audio_line(&audio), terminal])]).await;
    let items = collect(addr).await;
    assert_eq!(items.len(), 1);
    assert_eq!(items[0].as_ref().expect("audio"), &with_fade(&audio));
}

#[tokio::test]
async fn eof_with_a_partial_nonterminal_record_is_an_error() {
    let audio = vec![0x1000i16; 8];
    let mut line = audio_line(&audio);
    line.pop();
    let (addr, _requests) = serve(vec![Attempt::ok(vec![line])]).await;
    let items = collect(addr).await;
    assert!(items.last().expect("an item").is_err());
    assert!(
        items
            .last()
            .and_then(|item| item.as_ref().err())
            .is_some_and(|error| error.contains("终止标记"))
    );
}

#[tokio::test]
async fn records_after_the_terminal_line_are_ignored() {
    let audio = vec![0x1000i16; 8];
    let trailing = audio_line(&[0x2000i16; 8]);
    let (addr, _requests) = serve(vec![Attempt::ok(vec![
        audio_line(&audio),
        terminal_line(),
        trailing,
    ])])
    .await;
    let items = collect(addr).await;
    assert_eq!(items.len(), 1, "the terminal line stops parsing");
    assert_eq!(items[0].as_ref().expect("audio"), &with_fade(&audio));
}

#[tokio::test]
async fn a_network_read_cannot_queue_unbounded_audio() {
    let mut body = Vec::new();
    for _ in 0..65 {
        body.extend_from_slice(&audio_line(&[0x1000i16, 0x1000i16]));
    }
    let (addr, _requests) = serve(vec![Attempt::ok(vec![body])]).await;
    let items = collect(addr).await;
    assert!(
        items
            .last()
            .and_then(|item| item.as_ref().err())
            .is_some_and(|error| error.contains("排队")),
        "one network read may not queue unlimited chunks"
    );
}

#[tokio::test]
async fn the_body_limit_is_checked_before_growing() {
    let big = "a".repeat(250_000);
    let metadata = line(&json!({"code": 0, "data": null, "message": big}));
    let chunks = std::iter::repeat_n(metadata, 40).collect();
    let (addr, _requests) = serve(vec![Attempt::ok(chunks)]).await;
    let items = collect(addr).await;
    assert_eq!(items.len(), 1);
    assert!(
        items[0]
            .as_ref()
            .is_err_and(|error| error.contains("长度上限"))
    );
}

#[tokio::test]
async fn dropping_the_stream_closes_the_provider_response() {
    let gate = Arc::new(Notify::new());
    let closed = Arc::new(Notify::new());
    let audio = vec![0x1000i16; 8];
    let mut attempt = Attempt::ok(vec![audio_line(&audio), terminal_line()]);
    attempt.waits = vec![(0, Arc::clone(&gate))];
    attempt.closed = Some(Arc::clone(&closed));
    let (addr, _requests) = serve(vec![attempt]).await;

    let mut stream = (seam_at(addr))("你好".into(), String::new(), 0);
    let _ = timeout(Duration::from_secs(2), stream.next())
        .await
        .expect("first chunk")
        .expect("stream open")
        .expect("audio");
    drop(stream);
    timeout(Duration::from_secs(3), closed.notified())
        .await
        .expect("dropping the stream closes the provider response");
}

fn doubles() -> SessionDoubles {
    SessionDoubles {
        transcribe: server::sync1(|pcm: Arc<[i16]>| {
            Ok(if pcm.iter().all(|sample| *sample == 0) {
                String::new()
            } else {
                "hello".to_string()
            })
        }),
        complete: Arc::new(|_heard, _view| {
            Box::pin(futures::stream::iter(vec![Ok("Hi there."
                .to_string()
                .into())])) as CompletionStream
        }),
        synthesize: server::sync3(|_text: String, _heard: String, _generation: u64| Ok(Vec::new())),
        summarize: Summarize::unmeasured(server::sync4(
            |_previous, _fallen, _persona, _profile| {
                Ok(
                    serde_json::json!({"observations":[],"profile":null,"reflection":""})
                        .to_string(),
                )
            },
        )),
    }
}

async fn next_binary(socket: &mut Socket) -> Option<Vec<u8>> {
    while let Some(message) = socket.next().await {
        match message.expect("socket message") {
            Message::Binary(bytes) => return Some(bytes.to_vec()),
            Message::Close(_) => return None,
            _ => {}
        }
    }
    None
}

async fn no_completion_marker(socket: &mut Socket, wait: Duration) {
    let early = timeout(wait, async {
        loop {
            match socket.next().await {
                Some(Ok(Message::Text(text))) => {
                    if protocol::parse_segment_end(&text).is_some()
                        || protocol::parse_audio_end(&text).is_some()
                    {
                        return;
                    }
                }
                Some(Ok(_)) => {}
                _ => return,
            }
        }
    })
    .await;
    assert!(
        early.is_err(),
        "a completion marker arrived before the provider's terminal line"
    );
}

#[tokio::test]
async fn production_http_stream_reaches_the_client_before_the_terminal_line() {
    let gate = Arc::new(Notify::new());
    let first = vec![0x1000i16; 320];
    let second = vec![0x2000i16; 320];
    let mut attempt = Attempt::ok(vec![
        audio_line(&first),
        audio_line(&second),
        terminal_line(),
    ]);
    attempt.waits = vec![(0, Arc::clone(&gate))];
    let (addr, mut requests) = serve(vec![attempt]).await;

    let dir = DataDir::new();
    let bound = server::bind_with_options(
        doubles(),
        &dir.0,
        "127.0.0.1:0",
        SessionOptions {
            synthesize_streaming: Some(seam_at(addr)),
            ..Default::default()
        },
    )
    .await
    .expect("session binds");
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;

    let first_audio = timeout(Duration::from_secs(2), next_binary(&mut socket))
        .await
        .expect("the first chunk reaches the client while the terminal line is held")
        .expect("session stays open");
    assert_eq!(first_audio, pcm_bytes(&with_fade(&first)));
    no_completion_marker(&mut socket, Duration::from_millis(200)).await;

    let body: Value =
        serde_json::from_slice(&requests.try_recv().expect("the provider request")).unwrap();
    assert_eq!(body["req_params"]["audio_params"]["format"], "pcm");
    assert_eq!(body["req_params"]["audio_params"]["sample_rate"], 16_000);

    gate.notify_one();
    let tail = timeout(Duration::from_secs(2), next_binary(&mut socket))
        .await
        .expect("the tail chunk follows the terminal line")
        .expect("session stays open");
    assert_eq!(tail, pcm_bytes(&second));
    let segment = segment_end(&mut socket).await;
    let end = audio_end(&mut socket).await;
    played(&mut socket, end).await;
    assert!(segment > 0);
    assert!(end > segment);
    bound.shutdown().await;
}

#[tokio::test]
async fn production_http_stream_retries_before_the_first_audio() {
    let audio = vec![0x1000i16; 320];
    let (addr, mut requests) = serve(vec![
        Attempt::status(503),
        Attempt::ok(vec![audio_line(&audio), terminal_line()]),
    ])
    .await;

    let dir = DataDir::new();
    let bound = server::bind_with_options(
        doubles(),
        &dir.0,
        "127.0.0.1:0",
        SessionOptions {
            synthesize_streaming: Some(seam_at(addr)),
            ..Default::default()
        },
    )
    .await
    .expect("session binds");
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;

    let first = timeout(Duration::from_secs(3), next_binary(&mut socket))
        .await
        .expect("the retried attempt speaks")
        .expect("session stays open");
    assert_eq!(first, pcm_bytes(&with_fade(&audio)));
    let _ = audio_end(&mut socket).await;
    assert!(requests.try_recv().is_ok(), "the first attempt was refused");
    assert!(
        requests.try_recv().is_ok(),
        "the transient failure was retried before any audio"
    );
    bound.shutdown().await;
}

#[tokio::test]
async fn production_http_stream_does_not_retry_after_audio() {
    let audio = vec![0x1000i16; 320];
    let mut truncated = Attempt::ok(vec![audio_line(&audio)]);
    truncated.finish_chunked = true; // normal body EOF, but no terminal line
    let retry = Attempt::ok(vec![audio_line(&[0x2000i16; 320]), terminal_line()]);
    let (addr, mut requests) = serve(vec![truncated, retry]).await;

    let dir = DataDir::new();
    let bound = server::bind_with_options(
        doubles(),
        &dir.0,
        "127.0.0.1:0",
        SessionOptions {
            synthesize_streaming: Some(seam_at(addr)),
            ..Default::default()
        },
    )
    .await
    .expect("session binds");
    let mut socket = open(bound.local_addr).await;
    say(&mut socket).await;

    let first = timeout(Duration::from_secs(2), next_binary(&mut socket))
        .await
        .expect("the first chunk is forwarded")
        .expect("session stays open");
    assert_eq!(first, pcm_bytes(&with_fade(&audio)));

    tokio::time::sleep(Duration::from_millis(700)).await;
    assert!(requests.try_recv().is_ok(), "the first attempt ran");
    assert!(
        requests.try_recv().is_err(),
        "a failure after audio was forwarded must not be retried"
    );
    no_completion_marker(&mut socket, Duration::from_millis(200)).await;
    bound.shutdown().await;
}
