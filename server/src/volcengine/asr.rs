//! Volcengine Seed-ASR 2.0 (`volc.seedasr.sauc.duration`) adapter.
//!
//! Connects via WebSocket stream (`/bigmodel_async`) or HTTP.
//! Only typed transport failures and HTTP 408/429/5xx are marked retryable;
//! incomplete WebSocket results are discarded before retrying the pure request.
//! Supplier text is preserved apart from surrounding whitespace; remote hotwords
//! remain part of the WebSocket request, independent of transcript correction.

use futures::{SinkExt, StreamExt};
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::Value;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use super::protocol::{
    VolcInboundFrame, build_client_audio_request, build_client_full_request, parse_asr_server_frame,
};

fn retryable_io(error: &std::io::Error) -> bool {
    matches!(
        error.kind(),
        std::io::ErrorKind::ConnectionRefused
            | std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::NotConnected
            | std::io::ErrorKind::NetworkUnreachable
            | std::io::ErrorKind::HostUnreachable
            | std::io::ErrorKind::BrokenPipe
            | std::io::ErrorKind::TimedOut
            | std::io::ErrorKind::UnexpectedEof
    )
}

pub(super) fn http_error(context: &str, error: reqwest::Error) -> String {
    use std::error::Error;

    let mut retryable = error.is_timeout();
    let mut source = error.source();
    while let Some(cause) = source {
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            retryable |= retryable_io(io);
        }
        source = cause.source();
    }
    let message = format!("{context}: {error}");
    if retryable {
        crate::retry::transient(message)
    } else {
        message
    }
}

pub(super) fn websocket_error(
    context: &str,
    error: tokio_tungstenite::tungstenite::Error,
) -> String {
    use tokio_tungstenite::tungstenite::{Error, error::ProtocolError};

    let retryable = match &error {
        Error::Io(error) => retryable_io(error),
        Error::Http(response) => crate::retry::http_status_is_transient(response.status().as_u16()),
        Error::ConnectionClosed | Error::Protocol(ProtocolError::ResetWithoutClosingHandshake) => {
            true
        }
        _ => false,
    };
    let message = format!("{context}: {error}");
    if retryable {
        crate::retry::transient(message)
    } else {
        message
    }
}

pub(super) fn websocket_closed(
    context: &str,
    frame: Option<tokio_tungstenite::tungstenite::protocol::CloseFrame>,
) -> String {
    use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

    let retryable = frame.as_ref().is_none_or(|frame| {
        matches!(
            frame.code,
            CloseCode::Normal
                | CloseCode::Away
                | CloseCode::Error
                | CloseCode::Restart
                | CloseCode::Again
        )
    });
    let message = match frame {
        Some(frame) => format!(
            "{context}: code={}, {}",
            u16::from(frame.code),
            frame.reason
        ),
        None => context.to_string(),
    };
    if retryable {
        crate::retry::transient(message)
    } else {
        message
    }
}

pub const DEFAULT_VOLC_ASR_URL: &str =
    "wss://openspeech.bytedance.com/api/v3/plan/sauc/bigmodel_async";
pub const DEFAULT_VOLC_ASR_RESOURCE_ID: &str = "volc.seedasr.sauc.duration";

#[derive(Clone, Debug)]
pub struct VolcAsrEndpoint {
    pub url: String,
    pub api_key: String,
    pub resource_id: String,
    pub boosting_table_id: Option<String>,
    pub app_id: Option<String>,
    pub access_token: Option<String>,
}

/// Request Volcengine ASR transcription.
/// Uses WebSocket streaming if URL starts with `ws://` or `wss://`, otherwise uses HTTP.
pub async fn transcribe_volc(
    http: &reqwest::Client,
    endpoint: &VolcAsrEndpoint,
    pcm: &[i16],
) -> Result<String, String> {
    if endpoint.url.starts_with("ws://")
        || endpoint.url.starts_with("wss://")
        || endpoint.url.contains("/sauc/")
    {
        transcribe_volc_ws(endpoint, pcm).await
    } else {
        transcribe_volc_http(http, endpoint, pcm).await
    }
}

/// Transcribe speech audio via Volcengine WebSocket API.
pub async fn transcribe_volc_ws(endpoint: &VolcAsrEndpoint, pcm: &[i16]) -> Result<String, String> {
    let ws_url = if endpoint.url.starts_with("https://") {
        endpoint.url.replacen("https://", "wss://", 1)
    } else if endpoint.url.starts_with("http://") {
        endpoint.url.replacen("http://", "ws://", 1)
    } else {
        endpoint.url.clone()
    };

    let mut req = ws_url
        .as_str()
        .into_client_request()
        .map_err(|e| format!("URL 格式错误: {e}"))?;
    let req_headers = req.headers_mut();
    req_headers.insert(
        "X-Api-Key",
        endpoint.api_key.parse().map_err(|e| format!("{e}"))?,
    );
    req_headers.insert(
        "X-Api-Resource-Id",
        endpoint.resource_id.parse().map_err(|e| format!("{e}"))?,
    );
    let (ws_stream, _) = connect_async(req)
        .await
        .map_err(|e| websocket_error("火山 ASR WebSocket 连接失败", e))?;

    let (mut write, mut read) = ws_stream.split();

    // 1. Initial config JSON frame (Strictly following official documentation)
    let mut corpus_obj = serde_json::Map::new();
    if let Some(table_id) = &endpoint.boosting_table_id {
        corpus_obj.insert(
            "boosting_table_id".into(),
            serde_json::Value::String(table_id.clone()),
        );
    }
    let request_obj = serde_json::json!({
        "model_name": "bigmodel",
        "enable_itn": true,
        "enable_punc": true,
        "enable_ddc": true,
        "show_utterances": true,
        "enable_nonstream": false,
        "corpus": corpus_obj
    });
    let config_payload = serde_json::json!({
        "user": { "uid": "ursa_device" },
        "audio": { "format": "pcm", "rate": protocol::SAMPLE_RATE_HZ, "bits": 16, "channel": 1 },
        "request": request_obj
    });
    let config_bytes = serde_json::to_vec(&config_payload).map_err(|e| format!("{e}"))?;
    let first_packet = build_client_full_request(&config_bytes);

    write
        .send(Message::Binary(first_packet.into()))
        .await
        .map_err(|e| websocket_error("发送火山 ASR 起始帧失败", e))?;

    // 2. Stream audio chunks (PCM bytes, send in chunks of ~1600 samples = 100ms)
    let pcm_raw = crate::audio::protocol_frame(pcm);
    let chunk_size = 3200; // 100ms at 16kHz 16-bit mono
    let mut offset = 0;

    while offset < pcm_raw.len() {
        let end = (offset + chunk_size).min(pcm_raw.len());
        let is_last = end == pcm_raw.len();
        let chunk = &pcm_raw[offset..end];
        let audio_packet = build_client_audio_request(chunk, is_last);

        write
            .send(Message::Binary(audio_packet.into()))
            .await
            .map_err(|e| websocket_error("发送火山 ASR 音频帧失败", e))?;

        offset = end;
    }

    // 3. Receive recognized text
    let mut final_text = String::new();
    let mut completed = false;

    while let Some(msg_res) = read.next().await {
        let msg = msg_res.map_err(|e| websocket_error("读取火山 ASR 响应失败", e))?;
        match msg {
            Message::Binary(bytes) => {
                let frame = parse_asr_server_frame(&bytes)?;
                match frame {
                    VolcInboundFrame::Json { flags, payload, .. } => {
                        let val: Value = serde_json::from_slice(&payload)
                            .map_err(|error| format!("火山 ASR 响应非 JSON: {error}"))?;
                        let mut extracted_text = None;
                        if let Some(text) = val.pointer("/result/text").and_then(Value::as_str) {
                            extracted_text = Some(text);
                        } else if let Some(arr) = val.get("result").and_then(Value::as_array) {
                            if let Some(first) = arr.first() {
                                if let Some(text) = first.get("text").and_then(Value::as_str) {
                                    extracted_text = Some(text);
                                }
                            }
                        } else if let Some(text) = val
                            .pointer("/result/utterances/0/text")
                            .and_then(Value::as_str)
                        {
                            extracted_text = Some(text);
                        } else if let Some(text) = val.get("text").and_then(Value::as_str) {
                            extracted_text = Some(text);
                        }

                        if let Some(t) = extracted_text {
                            if !t.trim().is_empty() {
                                final_text = t.trim().to_string();
                            }
                        }

                        // The terminal bit is independent of the optional sequence bit.
                        if flags & 0x02 != 0
                            || val.pointer("/result/is_final").and_then(Value::as_bool)
                                == Some(true)
                            || val.pointer("/result/end").and_then(Value::as_bool) == Some(true)
                            || val.pointer("/result/0/is_final").and_then(Value::as_bool)
                                == Some(true)
                        {
                            completed = true;
                            break;
                        }
                    }
                    VolcInboundFrame::Error { message, code } => {
                        return Err(format!("火山 ASR 报错: code={code:?}, message={message}"));
                    }
                    _ => {}
                }
            }
            Message::Close(frame) => {
                return Err(websocket_closed("火山 ASR 在完整结果前关闭连接", frame));
            }
            _ => {}
        }
    }

    if !completed {
        return Err(crate::retry::transient("火山 ASR 在完整结果前关闭连接"));
    }

    Ok(final_text)
}

/// Request Volcengine ASR transcription via HTTP/WAV (or bridge proxy mode).
pub async fn transcribe_volc_http(
    http: &reqwest::Client,
    endpoint: &VolcAsrEndpoint,
    pcm: &[i16],
) -> Result<String, String> {
    let wav = crate::audio::wav_bytes(pcm, protocol::SAMPLE_RATE_HZ);
    let file = reqwest::multipart::Part::bytes(wav)
        .file_name("utterance.wav")
        .mime_str("audio/wav")
        .map_err(|err| format!("火山听写 request: {err}"))?;

    let form = reqwest::multipart::Form::new()
        .text("model", endpoint.resource_id.clone())
        .part("file", file);

    let mut headers = HeaderMap::new();
    if let Ok(v) = HeaderValue::from_str(&endpoint.api_key) {
        headers.insert("X-Api-Key", v);
    }
    if let Ok(v) = HeaderValue::from_str(&endpoint.resource_id) {
        headers.insert("X-Api-Resource-Id", v);
    }

    let response = http
        .post(&endpoint.url)
        .headers(headers)
        .multipart(form)
        .send()
        .await
        .map_err(|err| http_error("火山听写请求失败", err))?;

    let status = response.status();
    let body = response.text().await.map_err(|err| {
        let message = if status.is_success() {
            http_error("火山听写响应读取失败", err)
        } else {
            format!("火山听写响应读取失败 ({status}): {err}")
        };
        if crate::retry::http_status_is_transient(status.as_u16())
            && !crate::retry::is_transient(&message)
        {
            crate::retry::transient(message)
        } else {
            message
        }
    })?;

    if !status.is_success() {
        let message = format!("火山听写拒绝 ({status}): {body}");
        return Err(if crate::retry::http_status_is_transient(status.as_u16()) {
            crate::retry::transient(message)
        } else {
            message
        });
    }

    let value: serde_json::Value =
        serde_json::from_str(&body).map_err(|err| format!("火山听写响应非 JSON: {err}: {body}"))?;

    let text = value
        .get("text")
        .or_else(|| value.pointer("/result/text"))
        .or_else(|| value.pointer("/data/text"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .map(str::to_string)
        .ok_or_else(|| format!("火山听写响应没有文本: {body}"))?;

    Ok(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn status_endpoint(status: u16) -> String {
        http_reply(status, "fail".into()).await
    }

    async fn http_reply(status: u16, body: String) -> String {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let (mut socket, _) = listener.accept().unwrap();
            socket
                .set_read_timeout(Some(std::time::Duration::from_secs(5)))
                .unwrap();
            let mut request = Vec::new();
            let mut buffer = [0; 4096];
            loop {
                let count = socket.read(&mut buffer).unwrap();
                if count == 0 {
                    return;
                }
                request.extend_from_slice(&buffer[..count]);
                if let Some(end) = request.windows(4).position(|bytes| bytes == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&request[..end]);
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    if request.len() >= end + 4 + length {
                        break;
                    }
                }
            }
            write!(
                socket,
                "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
        });
        format!("http://{address}")
    }

    fn endpoint(url: String) -> VolcAsrEndpoint {
        VolcAsrEndpoint {
            url,
            api_key: "test-key".into(),
            resource_id: DEFAULT_VOLC_ASR_RESOURCE_ID.into(),
            boosting_table_id: None,
            app_id: None,
            access_token: None,
        }
    }

    #[tokio::test]
    async fn transcription_preserves_supplier_text_over_http_and_websocket() {
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let text = "一抹微笑，一模一样，一木、依墨、一墨；emo EMO Emo 伊莫。";
        for body in [
            serde_json::json!({"text": text}),
            serde_json::json!({"result": {"text": text}}),
            serde_json::json!({"data": {"text": text}}),
        ] {
            let url = http_reply(200, body.to_string()).await;
            assert_eq!(
                transcribe_volc(&http, &endpoint(url), &[1, -2])
                    .await
                    .unwrap(),
                text
            );
        }
        for table_id in [None, Some("test-remote-table")] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("ws://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let (socket, _) = listener.accept().await.unwrap();
                let mut websocket = tokio_tungstenite::accept_async(socket).await.unwrap();
                let config = websocket.next().await.unwrap().unwrap().into_data();
                let config: Value = serde_json::from_slice(&config[8..]).unwrap();
                assert_eq!(
                    config
                        .pointer("/request/corpus/boosting_table_id")
                        .and_then(Value::as_str),
                    table_id
                );
                let audio = websocket.next().await.unwrap().unwrap().into_data();
                assert_eq!(audio[1], 0x22);
                assert_eq!(&audio[8..], &[1, 0, 254, 255]);
                let payload = serde_json::json!({"result": {"text": text}}).to_string();
                let mut frame = vec![0x11, 0x92, 0x10, 0];
                frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
                frame.extend_from_slice(payload.as_bytes());
                websocket.send(Message::Binary(frame.into())).await.unwrap();
            });
            let mut endpoint = endpoint(url);
            endpoint.boosting_table_id = table_id.map(str::to_string);
            assert_eq!(
                transcribe_volc(&http, &endpoint, &[1, -2]).await.unwrap(),
                text
            );
            server.await.unwrap();
        }
    }

    #[tokio::test]
    async fn transcription_rejects_invalid_http_payloads() {
        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        for (body, message) in [("not json", "响应非 JSON"), ("{}", "响应没有文本")] {
            let url = http_reply(200, body.into()).await;
            let error = transcribe_volc(&http, &endpoint(url), &[1, -2])
                .await
                .unwrap_err();
            assert!(error.contains(message), "{error}");
            assert!(!crate::retry::is_transient(&error), "{error}");
        }
    }

    #[tokio::test]
    async fn speech_adapters_classify_http_and_websocket_statuses() {
        use super::super::tts::{VolcTtsEndpoint, synthesize_volc};

        let http = reqwest::Client::builder().no_proxy().build().unwrap();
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
            for websocket in [false, true] {
                let url = status_endpoint(status).await;
                let url = if websocket {
                    url.replacen("http://", "ws://", 1)
                } else {
                    url
                };
                let error = transcribe_volc(&http, &endpoint(url), &[1, 2])
                    .await
                    .unwrap_err();
                assert_eq!(
                    crate::retry::is_transient(&error),
                    retryable,
                    "ASR {status}, websocket={websocket}: {error}"
                );

                let url = status_endpoint(status).await;
                let url = if websocket {
                    url.replacen("http://", "ws://", 1)
                } else {
                    url
                };
                let tts = VolcTtsEndpoint {
                    url,
                    api_key: "test-key".into(),
                    resource_id: "seed-tts-2.0".into(),
                    voice_type: "test-voice".into(),
                };
                let error = synthesize_volc(&http, &tts, "hello", "", "1")
                    .await
                    .unwrap_err();
                assert_eq!(
                    crate::retry::is_transient(&error),
                    retryable,
                    "TTS {status}, websocket={websocket}: {error}"
                );
            }
        }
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
            assert_eq!(
                transcribe_volc_ws(&endpoint(url), &[]).await.unwrap(),
                "hello"
            );
        }
        let mut frame = vec![0x11, 0x92, 0x10, 0, 0, 0, 0, 20];
        frame.extend_from_slice(br#"{"text":"hello"}"#);
        let url = websocket_reply(frame, false).await;
        assert!(
            transcribe_volc_ws(&endpoint(url), &[])
                .await
                .unwrap_err()
                .contains("响应长度不符")
        );
        let mut frame = vec![0x11, 0xf0, 0x10, 0];
        frame.extend_from_slice(&45000001_i32.to_be_bytes());
        frame.extend_from_slice(&4_u32.to_be_bytes());
        frame.extend_from_slice(b"busy");
        let url = websocket_reply(frame, false).await;
        assert_eq!(
            transcribe_volc_ws(&endpoint(url), &[]).await.unwrap_err(),
            "火山 ASR 报错: code=Some(45000001), message=busy"
        );
    }

    #[tokio::test]
    async fn speech_adapters_retry_incomplete_websocket_results() {
        use super::super::tts::{VolcTtsEndpoint, synthesize_volc};

        let http = reqwest::Client::new();
        for close in [false, true] {
            let payload = br#"{"result":{"text":"partial"}}"#;
            let mut frame = vec![0x11, 0x91, 0x10, 0, 0, 0, 0, 1];
            frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            frame.extend_from_slice(payload);
            let url = websocket_reply(frame, close).await;
            let error = transcribe_volc(&http, &endpoint(url), &[])
                .await
                .unwrap_err();
            assert!(
                crate::retry::is_transient(&error),
                "ASR close={close}: {error}"
            );

            let frame = vec![0x11, 0xb0, 0, 0, 0, 0, 0, 1, 1, 0, 2, 0];
            let tts = VolcTtsEndpoint {
                url: websocket_reply(frame, close).await,
                api_key: "test-key".into(),
                resource_id: "seed-tts-2.0".into(),
                voice_type: "test-voice".into(),
            };
            let error = synthesize_volc(&http, &tts, "hello", "", "1")
                .await
                .unwrap_err();
            assert!(
                crate::retry::is_transient(&error),
                "TTS close={close}: {error}"
            );
        }
    }

    #[tokio::test]
    async fn speech_adapters_preserve_complete_results_and_permanent_payload_errors() {
        use super::super::tts::{VolcTtsEndpoint, synthesize_volc};

        let http = reqwest::Client::new();
        let mut frame = vec![0x11, 0x93, 0x10, 0, 0xff, 0xff, 0xff, 0xff];
        let payload = br#"{"result":{"text":"EMO"}}"#;
        frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
        frame.extend_from_slice(payload);
        let url = websocket_reply(frame, false).await;
        assert_eq!(
            transcribe_volc(&http, &endpoint(url), &[]).await.unwrap(),
            "EMO"
        );

        let mut frame = vec![0x11, 0x90, 0x10, 0, 0xff, 0xff, 0xff, 0xff];
        frame.extend_from_slice(b"{}");
        let tts = VolcTtsEndpoint {
            url: websocket_reply(frame, false).await,
            api_key: "test-key".into(),
            resource_id: "seed-tts-2.0".into(),
            voice_type: "test-voice".into(),
        };
        assert!(
            synthesize_volc(&http, &tts, "hello", "", "1")
                .await
                .unwrap()
                .is_empty()
        );

        let frame = vec![0x11, 0x90, 0x10, 0, 0, 0, 0, 1, b'{'];
        let url = websocket_reply(frame.clone(), false).await;
        let error = transcribe_volc(&http, &endpoint(url), &[])
            .await
            .unwrap_err();
        assert!(
            !crate::retry::is_transient(&error),
            "ASR invalid JSON: {error}"
        );
        let mut tts = tts;
        tts.url = websocket_reply(frame, false).await;
        let error = synthesize_volc(&http, &tts, "hello", "", "1")
            .await
            .unwrap_err();
        assert!(
            !crate::retry::is_transient(&error),
            "TTS invalid JSON: {error}"
        );
    }

    #[tokio::test]
    async fn speech_adapters_retry_refused_connections_but_reject_invalid_urls() {
        use super::super::tts::{VolcTtsEndpoint, synthesize_volc};

        let http = reqwest::Client::builder().no_proxy().build().unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        for (url, retryable) in [
            (format!("http://{address}"), true),
            (format!("ws://{address}"), true),
            ("http://[invalid".into(), false),
            ("ws://[invalid".into(), false),
        ] {
            let error = transcribe_volc(&http, &endpoint(url.clone()), &[])
                .await
                .unwrap_err();
            assert_eq!(
                crate::retry::is_transient(&error),
                retryable,
                "ASR {url}: {error}"
            );
            let tts = VolcTtsEndpoint {
                url,
                api_key: "test-key".into(),
                resource_id: "seed-tts-2.0".into(),
                voice_type: "test-voice".into(),
            };
            let error = synthesize_volc(&http, &tts, "hello", "", "1")
                .await
                .unwrap_err();
            assert_eq!(
                crate::retry::is_transient(&error),
                retryable,
                "TTS: {error}"
            );
        }
    }

    #[tokio::test]
    async fn speech_synthesis_accepts_terminal_audio_without_json_trailer() {
        use super::super::tts::{VolcTtsEndpoint, synthesize_volc};

        let frame = vec![0x11, 0xb3, 0, 0, 0xff, 0xff, 0xff, 0xff, 1, 0, 2, 0];
        let tts = VolcTtsEndpoint {
            url: websocket_reply(frame, false).await,
            api_key: "test-key".into(),
            resource_id: "seed-tts-2.0".into(),
            voice_type: "test-voice".into(),
        };
        let samples = synthesize_volc(&reqwest::Client::new(), &tts, "hello", "", "1")
            .await
            .unwrap();
        assert_eq!(samples.len(), 2);
    }

    #[tokio::test]
    async fn speech_adapters_retry_http_response_timeouts() {
        use super::super::tts::{VolcTtsEndpoint, synthesize_volc};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            loop {
                let (socket, _) = listener.accept().await.unwrap();
                tokio::spawn(async move {
                    let _socket = socket;
                    std::future::pending::<()>().await;
                });
            }
        });
        let http = reqwest::Client::builder()
            .no_proxy()
            .timeout(std::time::Duration::from_millis(100))
            .build()
            .unwrap();
        let error = transcribe_volc(&http, &endpoint(url.clone()), &[])
            .await
            .unwrap_err();
        assert!(crate::retry::is_transient(&error), "ASR timeout: {error}");
        let tts = VolcTtsEndpoint {
            url,
            api_key: "test-key".into(),
            resource_id: "seed-tts-2.0".into(),
            voice_type: "test-voice".into(),
        };
        let error = synthesize_volc(&http, &tts, "hello", "", "1")
            .await
            .unwrap_err();
        assert!(crate::retry::is_transient(&error), "TTS timeout: {error}");
        server.abort();
    }

    #[tokio::test]
    async fn speech_adapters_preserve_permanent_websocket_close_codes() {
        use super::super::tts::{VolcTtsEndpoint, synthesize_volc};
        use tokio_tungstenite::tungstenite::protocol::CloseFrame;

        let http = reqwest::Client::new();
        for (code, retryable) in [(1002u16, false), (1008, false), (1012, true), (1013, true)] {
            for synthesis in [false, true] {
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
                let error = if synthesis {
                    let tts = VolcTtsEndpoint {
                        url,
                        api_key: "test-key".into(),
                        resource_id: "seed-tts-2.0".into(),
                        voice_type: "test-voice".into(),
                    };
                    synthesize_volc(&http, &tts, "hello", "", "1")
                        .await
                        .unwrap_err()
                } else {
                    transcribe_volc(&http, &endpoint(url), &[])
                        .await
                        .unwrap_err()
                };
                assert_eq!(
                    crate::retry::is_transient(&error),
                    retryable,
                    "close {code}, synthesis={synthesis}: {error}"
                );
            }
        }
    }

    #[test]
    fn test_endpoint_struct() {
        let ep = VolcAsrEndpoint {
            url: DEFAULT_VOLC_ASR_URL.to_string(),
            api_key: "k".into(),
            resource_id: DEFAULT_VOLC_ASR_RESOURCE_ID.into(),
            boosting_table_id: Some("test-table-id".into()),
            app_id: Some("app1".into()),
            access_token: Some("token1".into()),
        };
        assert_eq!(ep.resource_id, "volc.seedasr.sauc.duration");
    }
}
