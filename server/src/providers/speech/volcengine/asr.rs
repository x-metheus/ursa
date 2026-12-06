//! Volcengine Seed-ASR 2.0 streaming transcription over `/bigmodel_async`.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use futures::{Sink, Stream, StreamExt};
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::{Error, Message};

use crate::voice_server::{RecordingAudio, SpeechError, SpeechErrorKind};

use super::protocol::{
    VolcInboundFrame, build_client_audio_request, build_client_full_request, parse_asr_server_frame,
};
use super::transport::{self, Connection, Deadline};

#[derive(Clone, Copy)]
struct AsrTimeouts {
    connect: Duration,
    first_result: Duration,
    stall: Duration,
    finish: Duration,
}

impl Default for AsrTimeouts {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(5),
            first_result: Duration::from_secs(10),
            stall: Duration::from_secs(10),
            finish: Duration::from_secs(10),
        }
    }
}

pub(in crate::providers::speech) async fn transcribe(
    connection: &Connection,
    recording: RecordingAudio,
) -> Result<String, SpeechError> {
    transcribe_with_timeouts(connection, recording, AsrTimeouts::default()).await
}

#[derive(Default)]
struct AsrPhases {
    connect: AtomicU64,
    first_packet: AtomicU64,
    terminal: AtomicU64,
    first_text: AtomicU64,
}

fn record_phase(started: Instant, phase: &AtomicU64) -> u64 {
    let elapsed_us = started.elapsed().as_micros() as u64;
    phase.store(elapsed_us, Ordering::Relaxed);
    elapsed_us / 1000
}

async fn transcribe_with_timeouts(
    connection: &Connection,
    recording: RecordingAudio,
    timeouts: AsrTimeouts,
) -> Result<String, SpeechError> {
    let started = Instant::now();
    let phases = Arc::new(AsrPhases::default());
    let socket = Deadline::new(timeouts.connect, "the ASR WebSocket handshake")
        .run(connection.connect())
        .await??;
    let connect_ms = record_phase(started, &phases.connect);
    tracing::debug!(target: "ursa::voice", connect_ms, "ASR websocket connected");
    let (mut write, read) = socket.split();

    // Preserve the vendor's corpus envelope without supplying a hotword table.
    let config = json!({
        "user": { "uid": "ursa_device" },
        "audio": { "format": "pcm", "rate": protocol::SAMPLE_RATE_HZ, "bits": 16, "channel": 1 },
        "request": {
            "model_name": "bigmodel",
            "enable_itn": true,
            "enable_punc": true,
            "enable_ddc": true,
            "show_utterances": true,
            "enable_nonstream": false,
            "corpus": {},
        }
    });
    let first_packet = build_client_full_request(config.to_string().as_bytes());
    Deadline::new(timeouts.first_result, "the initial ASR request to send")
        .run(transport::send(
            &mut write,
            first_packet,
            "发送火山 ASR 起始帧失败",
        ))
        .await??;

    let (progress, updates) = watch::channel(UploadProgress::WaitingForAudio);
    let ((), text) = tokio::try_join!(
        upload_audio(
            write,
            recording,
            &progress,
            timeouts,
            started,
            Arc::clone(&phases)
        ),
        read_transcript(read, updates, timeouts.stall, started, Arc::clone(&phases)),
    )?;
    tracing::debug!(target: "ursa::voice", total_ms = started.elapsed().as_millis(), connect_ms = phases.connect.load(Ordering::Relaxed) / 1000,
        first_packet_ms = phases.first_packet.load(Ordering::Relaxed) / 1000,
        terminal_ms = phases.terminal.load(Ordering::Relaxed) / 1000,
        first_text_ms = phases.first_text.load(Ordering::Relaxed) / 1000,
        "ASR transcription complete");
    Ok(text)
}

#[derive(Clone, Copy)]
enum UploadProgress {
    WaitingForAudio,
    Streaming(Deadline),
    Finishing(Deadline),
}

// Volcengine receives 100 ms packets of raw PCM, independent of device framing.
const ASR_CHUNK_BYTES: usize = (protocol::SAMPLE_RATE_HZ as usize / 10) * size_of::<i16>();

async fn upload_audio(
    mut write: impl Sink<Message, Error = Error> + Unpin,
    mut recording: RecordingAudio,
    progress: &watch::Sender<UploadProgress>,
    timeouts: AsrTimeouts,
    started: Instant,
    phases: Arc<AsrPhases>,
) -> Result<(), SpeechError> {
    let mut chunk = Vec::with_capacity(ASR_CHUNK_BYTES);
    let mut bytes = 0;
    let mut first = true;
    while let Some(frame) = recording.recv().await {
        let mut remaining = frame.as_slice();
        while !remaining.is_empty() {
            // Hold the last chunk so the terminal packet carries audio on exact boundaries.
            if chunk.len() == ASR_CHUNK_BYTES {
                let deadline = if first {
                    let deadline = Deadline::new(timeouts.first_result, "the first ASR result");
                    progress.send_replace(UploadProgress::Streaming(deadline));
                    deadline
                } else {
                    Deadline::new(timeouts.stall, "the next ASR audio packet to send")
                };
                send_audio(&mut write, &chunk, false, deadline).await?;
                bytes += chunk.len();
                chunk.clear();
                if std::mem::take(&mut first) {
                    let elapsed_ms = record_phase(started, &phases.first_packet);
                    tracing::debug!(target: "ursa::voice", elapsed_ms, bytes, "first ASR audio packet sent");
                }
            }
            let available = ASR_CHUNK_BYTES - chunk.len();
            let (prefix, rest) = remaining.split_at(remaining.len().min(available));
            chunk.extend_from_slice(prefix);
            remaining = rest;
        }
    }
    let finish = Deadline::new(timeouts.finish, "the final ASR result");
    progress.send_replace(UploadProgress::Finishing(finish));
    if !chunk.is_empty() {
        send_audio(&mut write, &chunk, true, finish).await?;
        let terminal_ms = record_phase(started, &phases.terminal);
        bytes += chunk.len();
        if first {
            let elapsed_ms = record_phase(started, &phases.first_packet);
            tracing::debug!(target: "ursa::voice", elapsed_ms, bytes, "first ASR audio packet sent");
        }
        tracing::debug!(target: "ursa::voice", elapsed_ms = terminal_ms, bytes, "terminal ASR audio packet sent");
    }
    Ok(())
}

async fn send_audio(
    write: &mut (impl Sink<Message, Error = Error> + Unpin),
    chunk: &[u8],
    last: bool,
    deadline: Deadline,
) -> Result<(), SpeechError> {
    deadline
        .run(transport::send(
            write,
            build_client_audio_request(chunk, last),
            "发送火山 ASR 音频帧失败",
        ))
        .await?
}

async fn read_transcript(
    mut read: impl Stream<Item = Result<Message, Error>> + Unpin,
    mut progress: watch::Receiver<UploadProgress>,
    stall: Duration,
    started: Instant,
    phases: Arc<AsrPhases>,
) -> Result<String, SpeechError> {
    let mut final_text = String::new();
    let mut deadline = None;
    let mut finishing = false;
    loop {
        let message = tokio::select! {
            biased;
            changed = progress.changed() => {
                changed.expect("the upload progress sender lives for the session");
                match *progress.borrow_and_update() {
                    UploadProgress::WaitingForAudio => {},
                    UploadProgress::Streaming(first_result) => deadline = Some(first_result),
                    UploadProgress::Finishing(finish) => {
                        deadline = Some(finish);
                        finishing = true;
                    }
                }
                continue;
            }
            error = Deadline::wait(deadline) => return Err(error),
            message = transport::read(&mut read, "读取火山 ASR 响应失败", "火山 ASR 在完整结果前关闭连接") => message?,
        };
        let Message::Binary(bytes) = message else {
            continue;
        };
        let frame = parse_asr_server_frame(&bytes)
            .map_err(|error| SpeechError::new(SpeechErrorKind::Protocol, error))?;
        match frame {
            VolcInboundFrame::Json { flags, payload, .. } => {
                let result: Value = serde_json::from_slice(&payload).map_err(|error| {
                    SpeechError::new(
                        SpeechErrorKind::Protocol,
                        format!("火山 ASR 响应非 JSON: {error}"),
                    )
                })?;
                if deadline.is_some()
                    && !finishing
                    && (result.get("result").is_some() || result.get("text").is_some())
                {
                    deadline = Some(Deadline::new(stall, "the next ASR result"));
                }
                if let Some(text) = transcript_text(&result)
                    .map(str::trim)
                    .filter(|text| !text.is_empty())
                {
                    if final_text.is_empty() {
                        let elapsed_ms = record_phase(started, &phases.first_text);
                        tracing::debug!(target: "ursa::voice", elapsed_ms, "first ASR text received");
                    }
                    final_text = text.to_owned();
                }

                // The terminal bit is independent of the optional sequence bit.
                let terminal_packet = flags & 0x02 != 0;
                if terminal_packet && !finishing {
                    return Err(SpeechError::new(
                        SpeechErrorKind::Truncated,
                        "火山 ASR 在录音结束前关闭识别",
                    ));
                }
                if finishing
                    && (terminal_packet
                        || ["/result/is_final", "/result/end", "/result/0/is_final"]
                            .iter()
                            .any(|path| {
                                result.pointer(path).and_then(Value::as_bool) == Some(true)
                            }))
                {
                    return Ok(final_text);
                }
            }
            VolcInboundFrame::Error { message, code } => {
                return Err(SpeechError::new(
                    SpeechErrorKind::Permanent,
                    format!("火山 ASR 报错: code={code:?}, message={message}"),
                ));
            }
            _ => {}
        }
    }
}

fn transcript_text(result: &Value) -> Option<&str> {
    if let Some(text) = result.pointer("/result/text").and_then(Value::as_str) {
        Some(text)
    } else if let Some(utterances) = result.get("result").and_then(Value::as_array) {
        utterances.first()?.get("text")?.as_str()
    } else {
        result
            .pointer("/result/utterances/0/text")
            .and_then(Value::as_str)
            .or_else(|| result.get("text").and_then(Value::as_str))
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;

    use futures::SinkExt;
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
        net::{TcpListener, TcpStream},
        sync::mpsc,
        time::timeout,
    };
    use tokio_tungstenite::{WebSocketStream, accept_async};

    use super::*;

    fn endpoint(url: String) -> Connection {
        Connection {
            url,
            api_key: "test-key".into(),
            resource_id: "volc.seedasr.sauc.duration".into(),
        }
    }

    async fn transcribe_pcm(endpoint: &Connection, pcm: &[i16]) -> Result<String, SpeechError> {
        let (send, recording) = mpsc::channel(1);
        if !pcm.is_empty() {
            send.try_send(protocol::encode_pcm(pcm)).unwrap();
        }
        drop(send);
        transcribe(endpoint, recording).await
    }

    #[tokio::test]
    async fn transcription_preserves_supplier_text_and_raw_pcm() {
        let text = "一抹微笑，一模一样，一木、依墨、一墨；emo EMO Emo 伊莫。";
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
            // Initial config frame, then one audio frame.
            websocket.next().await.unwrap().unwrap();
            let audio = websocket.next().await.unwrap().unwrap().into_data();
            assert_eq!(audio[1], 0x22);
            assert_eq!(&audio[8..], &[1, 0, 254, 255]);
            let payload = serde_json::json!({"result": {"text": text}}).to_string();
            let mut frame = vec![0x11, 0x92, 0x10, 0];
            frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            frame.extend_from_slice(payload.as_bytes());
            websocket.send(Message::Binary(frame.into())).await.unwrap();
        });
        assert_eq!(
            transcribe_pcm(&endpoint(url), &[1, -2]).await.unwrap(),
            text
        );
        server.await.unwrap();
    }

    async fn websocket_reply(frame: Vec<u8>, close: bool) -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
            websocket.next().await.unwrap().unwrap();
            websocket.send(Message::Binary(frame.into())).await.unwrap();
            if close {
                websocket.send(Message::Close(None)).await.unwrap();
            }
        });
        format!("ws://{address}")
    }

    #[tokio::test]
    async fn transcription_uses_payload_length_even_when_it_contains_an_open_brace() {
        for (flags, header_size, payload_len) in [(3, 1, 123), (2, 1, 379), (3, 2, 31_490)] {
            let mut payload = br#"{"result":{"text":"hello"},"padding":""#.to_vec();
            payload.resize(payload_len - 2, b'x');
            payload.extend_from_slice(b"\"}");
            let mut frame = vec![0x10 | header_size, 0x90 | flags, 0x10, 0];
            frame.resize(usize::from(header_size) * 4, 0);
            if flags & 1 != 0 {
                frame.extend_from_slice(&(-1_i32).to_be_bytes());
            }
            frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            frame.extend_from_slice(&payload);
            let url = websocket_reply(frame, false).await;
            assert_eq!(transcribe_pcm(&endpoint(url), &[]).await.unwrap(), "hello");
        }
        let mut frame = vec![0x11, 0x92, 0x10, 0, 0, 0, 0, 20];
        frame.extend_from_slice(br#"{"text":"hello"}"#);
        let url = websocket_reply(frame, false).await;
        assert!(
            transcribe_pcm(&endpoint(url), &[])
                .await
                .unwrap_err()
                .message
                .contains("响应长度不符")
        );
        let mut frame = vec![0x11, 0xf0, 0x10, 0];
        frame.extend_from_slice(&45000001_i32.to_be_bytes());
        frame.extend_from_slice(&4_u32.to_be_bytes());
        frame.extend_from_slice(b"busy");
        let url = websocket_reply(frame, false).await;
        assert_eq!(
            transcribe_pcm(&endpoint(url), &[])
                .await
                .unwrap_err()
                .message,
            "火山 ASR 报错: code=Some(45000001), message=busy"
        );
    }

    #[tokio::test]
    async fn transcription_marks_incomplete_websocket_results_retryable() {
        for close in [false, true] {
            let payload = br#"{"result":{"text":"partial"}}"#;
            let mut frame = vec![0x11, 0x91, 0x10, 0, 0, 0, 0, 1];
            frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            frame.extend_from_slice(payload);
            let url = websocket_reply(frame, close).await;
            let error = transcribe_pcm(&endpoint(url), &[]).await.unwrap_err();
            assert_eq!(
                error.kind,
                SpeechErrorKind::Truncated,
                "ASR close={close}: {error}"
            );
            assert!(error.is_retryable(), "ASR close={close}: {error}");
        }
    }

    #[tokio::test]
    async fn transcription_preserves_complete_results_and_permanent_payload_errors() {
        let mut frame = vec![0x11, 0x93, 0x10, 0, 0xff, 0xff, 0xff, 0xff];
        let payload = br#"{"result":{"text":"EMO"}}"#;
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(payload);
        let url = websocket_reply(frame, false).await;
        assert_eq!(transcribe_pcm(&endpoint(url), &[]).await.unwrap(), "EMO");

        let frame = vec![0x11, 0x90, 0x10, 0, 0, 0, 0, 1, b'{'];
        let url = websocket_reply(frame, false).await;
        let error = transcribe_pcm(&endpoint(url), &[]).await.unwrap_err();
        assert_eq!(
            error.kind,
            SpeechErrorKind::Protocol,
            "ASR invalid JSON: {error}"
        );
        assert!(!error.is_retryable(), "ASR invalid JSON: {error}");
    }

    #[tokio::test]
    async fn transcription_preserves_permanent_websocket_close_codes() {
        use tokio_tungstenite::tungstenite::protocol::CloseFrame;

        for (code, retryable) in [(1002u16, false), (1008, false), (1012, true), (1013, true)] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
                websocket.next().await.unwrap().unwrap();
                websocket
                    .send(Message::Close(Some(CloseFrame {
                        code: code.into(),
                        reason: "test closure".into(),
                    })))
                    .await
                    .unwrap();
            });
            let error = transcribe_pcm(&endpoint(url), &[]).await.unwrap_err();
            assert_eq!(error.is_retryable(), retryable, "ASR close {code}: {error}");
        }
    }

    #[tokio::test]
    async fn transcription_classifies_websocket_handshake_statuses() {
        for (status, retryable) in [
            (408, true),
            (429, true),
            (500, true),
            (503, true),
            (599, true),
            (400, false),
            (401, false),
            (403, false),
            (404, false),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let peer = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                let mut stream = BufReader::new(stream);
                let mut line = String::new();
                loop {
                    assert_ne!(stream.read_line(&mut line).await.unwrap(), 0);
                    if line == "\r\n" {
                        break;
                    }
                    line.clear();
                }
                stream
                    .write_all(
                        format!("HTTP/1.1 {status} Test\r\nContent-Length: 0\r\n\r\n").as_bytes(),
                    )
                    .await
                    .unwrap();
            });
            let error = transcribe_pcm(&endpoint(url), &[]).await.unwrap_err();
            assert_eq!(error.is_retryable(), retryable, "ASR {status}: {error}");
            peer.await.unwrap();
        }
    }

    #[tokio::test]
    async fn transcription_classifies_connection_refusal_and_invalid_urls() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        for (url, kind) in [
            (format!("ws://{address}"), SpeechErrorKind::Connect),
            ("ws://[invalid".into(), SpeechErrorKind::Permanent),
        ] {
            let error = transcribe_pcm(&endpoint(url), &[]).await.unwrap_err();
            assert_eq!(error.kind, kind, "{error}");
            assert_eq!(
                error.is_retryable(),
                kind == SpeechErrorKind::Connect,
                "{error}"
            );
        }
    }

    fn short_timeouts() -> AsrTimeouts {
        let short = Duration::from_millis(100);
        AsrTimeouts {
            connect: short,
            first_result: short,
            stall: short,
            finish: short,
        }
    }

    #[tokio::test]
    async fn transcription_times_out_when_the_server_never_upgrades() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connection = endpoint(format!("ws://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move {
            let _tcp = listener.accept().await.unwrap();
            pending::<()>().await;
        });
        let (_, recording) = mpsc::channel(1);
        let error = timeout(
            Duration::from_secs(2),
            transcribe_with_timeouts(&connection, recording, short_timeouts()),
        )
        .await
        .unwrap()
        .unwrap_err();
        server.abort();
        assert_eq!(error.kind, SpeechErrorKind::Timeout, "{error}");
        assert!(error.message.contains("ASR WebSocket handshake"), "{error}");
    }

    async fn audio_packet(socket: &mut WebSocketStream<TcpStream>, flags: u8) {
        let audio = socket.next().await.unwrap().unwrap().into_data();
        assert_eq!(audio[1], flags);
    }

    #[tokio::test]
    async fn transcription_times_out_when_a_result_is_missing_or_stalls() {
        for (partial, expected) in [(false, "first ASR result"), (true, "next ASR result")] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let connection = endpoint(format!("ws://{}", listener.local_addr().unwrap()));
            let server = tokio::spawn(async move {
                let mut socket = accept_async(listener.accept().await.unwrap().0)
                    .await
                    .unwrap();
                audio_packet(&mut socket, 0x10).await;
                audio_packet(&mut socket, 0x20).await;
                if partial {
                    let payload = br#"{"result":{"text":"partial"}}"#;
                    let mut frame = vec![0x11, 0x90, 0x10, 0];
                    frame.extend((payload.len() as u32).to_be_bytes());
                    frame.extend(payload);
                    socket.send(Message::Binary(frame.into())).await.unwrap();
                }
                pending::<()>().await;
            });
            let (send, recording) = mpsc::channel(1);
            send.try_send(vec![0; ASR_CHUNK_BYTES + 2]).unwrap();
            let error = timeout(
                Duration::from_secs(2),
                transcribe_with_timeouts(&connection, recording, short_timeouts()),
            )
            .await
            .unwrap()
            .unwrap_err();
            server.abort();
            assert_eq!(error.kind, SpeechErrorKind::Timeout, "{error}");
            assert!(error.is_retryable(), "{error}");
            assert!(error.message.contains(expected), "{error}");
        }
    }

    #[tokio::test]
    async fn transcription_times_out_when_the_server_never_finishes() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let connection = endpoint(format!("ws://{}", listener.local_addr().unwrap()));
        let server = tokio::spawn(async move {
            let mut socket = accept_async(listener.accept().await.unwrap().0)
                .await
                .unwrap();
            audio_packet(&mut socket, 0x10).await;
            audio_packet(&mut socket, 0x22).await;
            pending::<()>().await;
        });
        let (send, recording) = mpsc::channel(1);
        send.try_send(protocol::encode_pcm(&[1, -2])).unwrap();
        drop(send);
        let error = timeout(
            Duration::from_secs(2),
            transcribe_with_timeouts(&connection, recording, short_timeouts()),
        )
        .await
        .unwrap()
        .unwrap_err();
        server.abort();
        assert_eq!(error.kind, SpeechErrorKind::Timeout, "{error}");
        assert!(error.is_retryable(), "{error}");
        assert!(error.message.contains("final ASR result"), "{error}");
    }
}
