//! Volcengine Seed-TTS 2.0 (`seed-tts-2.0`) adapter.
//!
//! Supports both WebSocket streaming (`/stream`) and HTTP (`/unidirectional`).
//! The HTTP route also has a chunked PCM path used by the production speaker;
//! the WebSocket route still returns one whole sentence.
//! Only typed transport failures and HTTP 408/429/5xx are marked retryable;
//! incomplete WebSocket audio is discarded before retrying the pure request.

use std::collections::VecDeque;
use std::pin::Pin;

use futures::{SinkExt, Stream, StreamExt, stream};
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::Value;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

use super::asr::{http_error, websocket_closed, websocket_error};
use super::protocol::{VolcInboundFrame, build_client_full_request, parse_volc_server_frame};

pub const DEFAULT_VOLC_TTS_URL: &str =
    "wss://openspeech.bytedance.com/api/v3/plan/tts/unidirectional/stream";
pub const DEFAULT_VOLC_TTS_RESOURCE_ID: &str = "seed-tts-2.0";
pub const DEFAULT_VOLC_TTS_VOICE: &str = "zh_female_vv_uranus_bigtts";

/// The provider's explicit end-of-sentence code on the streamed HTTP route.
const VOLC_TTS_TERMINAL_CODE: i64 = 20_000_000;
/// One streamed response line, bounded before it is parsed.
const STREAM_MAX_LINE_BYTES: usize = 256 * 1024;
/// One streamed response body, bounded across all lines.
const STREAM_MAX_BODY_BYTES: usize = 8 * 1024 * 1024;
/// One sentence's decoded PCM, bounded across all blocks.
const STREAM_MAX_AUDIO_BYTES: usize = 8 * 1024 * 1024;
/// 20 ms at 16 kHz: the short fade-in applied once per sentence.
const STREAM_FADE_SAMPLES: usize = 320;

#[derive(Clone, Debug)]
pub struct VolcTtsEndpoint {
    pub url: String,
    pub api_key: String,
    pub resource_id: String,
    pub voice_type: String,
}

/// Build the Volcengine TTS JSON request payload.
///
/// `heard` is this turn's 听写. Official 2.0 voices take it as `context_texts`
/// (quoted, not spoken). `section_id` keeps that tone across one 应答's sentences.
pub fn build_volc_tts_body(text: &str, voice_type: &str, heard: &str, section_id: &str) -> Value {
    build_volc_tts_body_for(text, voice_type, heard, section_id, "mp3", 24_000)
}

/// Build the request for the chunked route: 16 kHz mono PCM, so every streamed
/// block is already in the socket's format.
pub fn build_volc_tts_pcm_body(
    text: &str,
    voice_type: &str,
    heard: &str,
    section_id: &str,
) -> Value {
    build_volc_tts_body_for(text, voice_type, heard, section_id, "pcm", 16_000)
}

fn build_volc_tts_body_for(
    text: &str,
    voice_type: &str,
    heard: &str,
    section_id: &str,
    format: &str,
    sample_rate: u32,
) -> Value {
    let mut req = serde_json::json!({
        "req_params": {
            "text": text,
            "speaker": voice_type,
            "audio_params": {
                "format": format,
                "sample_rate": sample_rate
            }
        }
    });
    if !heard.is_empty() {
        let additions = serde_json::json!({
            "context_texts": [heard],
            "section_id": section_id,
        });
        req["req_params"]["additions"] = Value::String(additions.to_string());
    }
    req
}

/// Build the required headers for Volcengine OpenSpeech V3 API.
pub fn build_volc_headers(api_key: &str, resource_id: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    if let Ok(v) = HeaderValue::from_str(api_key) {
        headers.insert("X-Api-Key", v);
    }
    if let Ok(v) = HeaderValue::from_str(resource_id) {
        headers.insert("X-Api-Resource-Id", v);
    }
    headers
}

/// Request speech audio (PCM i16) from Volcengine TTS API.
/// If `endpoint.url` starts with `ws://` or `wss://`, connects via WebSocket streaming.
/// Otherwise falls back to HTTP POST.
pub async fn synthesize_volc(
    http: &reqwest::Client,
    endpoint: &VolcTtsEndpoint,
    text: &str,
    heard: &str,
    section_id: &str,
) -> Result<Vec<i16>, String> {
    if endpoint.url.starts_with("ws://")
        || endpoint.url.starts_with("wss://")
        || endpoint.url.ends_with("/stream")
    {
        synthesize_volc_ws(endpoint, text, heard, section_id).await
    } else {
        synthesize_volc_http(http, endpoint, text, heard, section_id).await
    }
}

/// Synthesize speech using Volcengine WebSocket stream API.
pub async fn synthesize_volc_ws(
    endpoint: &VolcTtsEndpoint,
    text: &str,
    heard: &str,
    section_id: &str,
) -> Result<Vec<i16>, String> {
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
        .map_err(|e| websocket_error("火山 TTS WebSocket 连接失败", e))?;

    let (mut write, mut read) = ws_stream.split();

    let json_body = build_volc_tts_body(text, &endpoint.voice_type, heard, section_id);
    let payload = serde_json::to_vec(&json_body).map_err(|e| format!("序列化失败: {e}"))?;
    let packet = build_client_full_request(&payload);

    write
        .send(Message::Binary(packet.into()))
        .await
        .map_err(|e| websocket_error("发送火山 TTS 请求帧失败", e))?;

    let mut all_pcm_bytes = Vec::new();
    let mut completed = false;

    while let Some(msg_res) = read.next().await {
        let msg = msg_res.map_err(|e| websocket_error("读取火山 TTS 响应失败", e))?;
        match msg {
            Message::Binary(bytes) => {
                let frame = parse_volc_server_frame(&bytes)?;
                match frame {
                    VolcInboundFrame::Audio { seq, pcm } => {
                        all_pcm_bytes.extend_from_slice(&pcm);
                        if seq < 0 {
                            completed = true;
                            break;
                        }
                    }
                    VolcInboundFrame::Error { message, code } => {
                        return Err(format!("火山 TTS 报错: code={code:?}, message={message}"));
                    }
                    VolcInboundFrame::Json { seq, payload, .. } => {
                        let val: Value = serde_json::from_slice(&payload)
                            .map_err(|error| format!("火山 TTS 响应非 JSON: {error}"))?;
                        if let Some(code) = val.get("code").and_then(Value::as_i64)
                            && code != 0
                            && code != 3000
                        {
                            let err_msg = val.get("message").and_then(Value::as_str).unwrap_or("");
                            return Err(format!("火山 TTS 响应错误: {err_msg}"));
                        }
                        // Retain the existing terminal JSON markers.
                        let payload_trimmed = payload.as_slice();
                        if seq < 0
                            || seq == 152
                            || payload_trimmed == b"{}"
                            || payload_trimmed == b"{\n}"
                        {
                            completed = true;
                            break;
                        }
                    }
                    _ => {}
                }
            }
            Message::Close(frame) => {
                return Err(websocket_closed("火山 TTS 在完整结果前关闭连接", frame));
            }
            _ => {}
        }
    }

    if !completed {
        return Err(crate::retry::transient("火山 TTS 在完整结果前关闭连接"));
    }

    if all_pcm_bytes.is_empty() {
        return Ok(Vec::new());
    }

    // Volcengine Seed-TTS returns MP3 frames (starting with ID3 tag or 0xff 0xfb / 0xff 0xf3).
    // Decode it to 16kHz mono PCM.
    let pcm = if all_pcm_bytes.starts_with(b"ID3")
        || all_pcm_bytes.starts_with(&[0xff, 0xfb])
        || all_pcm_bytes.starts_with(&[0xff, 0xf3])
    {
        let (rate, decoded) = crate::audio::decode_mp3(&all_pcm_bytes)?;
        crate::audio::resample(&decoded, rate, protocol::SAMPLE_RATE_HZ)
    } else if all_pcm_bytes.starts_with(b"RIFF") {
        let (rate, decoded) = crate::audio::decode_wav(&all_pcm_bytes)?;
        crate::audio::resample(&decoded, rate, protocol::SAMPLE_RATE_HZ)
    } else {
        crate::audio::decode_frame(&all_pcm_bytes).unwrap_or_else(|| {
            all_pcm_bytes
                .as_chunks::<2>()
                .0
                .iter()
                .map(|c| i16::from_le_bytes([c[0], c[1]]))
                .collect()
        })
    };

    Ok(smooth_fade_in(pcm))
}

/// Request speech audio (PCM i16) from Volcengine TTS HTTP API.
pub async fn synthesize_volc_http(
    http: &reqwest::Client,
    endpoint: &VolcTtsEndpoint,
    text: &str,
    heard: &str,
    section_id: &str,
) -> Result<Vec<i16>, String> {
    let payload = build_volc_tts_body(text, &endpoint.voice_type, heard, section_id);
    let headers = build_volc_headers(&endpoint.api_key, &endpoint.resource_id);

    let response = http
        .post(&endpoint.url)
        .headers(headers)
        .json(&payload)
        .send()
        .await
        .map_err(|err| http_error("火山 TTS 请求失败", err))?;

    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        let message = format!("火山 TTS 拒绝 ({status}): {body}");
        return Err(if crate::retry::http_status_is_transient(status.as_u16()) {
            crate::retry::transient(message)
        } else {
            message
        });
    }

    let bytes = response
        .bytes()
        .await
        .map_err(|err| http_error("火山 TTS 读取响应失败", err))?;

    // Streaming JSON lines from HTTP endpoint
    let raw = String::from_utf8_lossy(&bytes);
    let mut all_audio_bytes = Vec::new();
    for line in raw.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if let Ok(json_resp) = serde_json::from_str::<Value>(line) {
            if let Some(code) = json_resp.get("code").and_then(Value::as_i64)
                && code != 0
                && code != 3000
                && code != 20000000
            {
                let msg = json_resp
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                return Err(format!("火山 TTS 服务端报错 (code {code}): {msg}"));
            }
            if let Some(b64_data) = json_resp.get("data").and_then(Value::as_str) {
                let chunk = decode_base64_simple(b64_data)
                    .map_err(|e| format!("火山 TTS base64 解码失败: {e}"))?;
                all_audio_bytes.extend(chunk);
            }
        }
    }

    if all_audio_bytes.is_empty() {
        if bytes.starts_with(b"RIFF") {
            let (rate, pcm) = crate::audio::decode_wav(&bytes)?;
            let resampled = crate::audio::resample(&pcm, rate, protocol::SAMPLE_RATE_HZ);
            return Ok(smooth_fade_in(resampled));
        }
        return Ok(Vec::new());
    }

    let pcm = if all_audio_bytes.starts_with(b"RIFF") {
        let (rate, decoded) = crate::audio::decode_wav(&all_audio_bytes)?;
        crate::audio::resample(&decoded, rate, protocol::SAMPLE_RATE_HZ)
    } else if all_audio_bytes.starts_with(b"ID3")
        || all_audio_bytes.starts_with(&[0xff, 0xfb])
        || all_audio_bytes.starts_with(&[0xff, 0xf3])
        || all_audio_bytes.starts_with(&[0xff, 0xf2])
    {
        let (rate, decoded) = crate::audio::decode_mp3(&all_audio_bytes)?;
        crate::audio::resample(&decoded, rate, protocol::SAMPLE_RATE_HZ)
    } else {
        match crate::audio::decode_mp3(&all_audio_bytes) {
            Ok((rate, decoded)) => crate::audio::resample(&decoded, rate, protocol::SAMPLE_RATE_HZ),
            Err(_) => all_audio_bytes
                .as_chunks::<2>()
                .0
                .iter()
                .map(|c| i16::from_le_bytes([c[0], c[1]]))
                .collect(),
        }
    };

    Ok(smooth_fade_in(pcm))
}

/// Stream one sentence from the Volcengine unidirectional HTTP route.
///
/// The response is `text/plain` JSON lines. `code: 0, data: <base64>` carries
/// 16 kHz mono PCM; `code: 0, data: null` is sentence metadata; the explicit
/// `code: 20000000, data: null` line ends the sentence. The stream yields
/// decoded chunks as they arrive and only ends normally after that terminal
/// line, so a truncated transport is an error rather than a short success.
/// Dropping the returned stream drops the response and cancels the local read.
pub fn synthesize_volc_http_streaming(
    http: &reqwest::Client,
    endpoint: &VolcTtsEndpoint,
    text: &str,
    heard: &str,
    section_id: &str,
) -> crate::SynthesisStream {
    let request = StreamRequest {
        http: http.clone(),
        url: endpoint.url.clone(),
        headers: build_volc_headers(&endpoint.api_key, &endpoint.resource_id),
        payload: build_volc_tts_pcm_body(text, &endpoint.voice_type, heard, section_id),
    };
    Box::pin(stream::unfold(
        VolcHttpStream::new(request),
        |mut state| async move {
            let item = state.next_item().await?;
            Some((item, state))
        },
    ))
}

struct StreamRequest {
    http: reqwest::Client,
    url: String,
    headers: HeaderMap,
    payload: Value,
}

type BodyStream = Pin<Box<dyn Stream<Item = Result<Vec<u8>, String>> + Send>>;

struct VolcHttpStream {
    request: Option<StreamRequest>,
    body: Option<BodyStream>,
    queue: VecDeque<Result<Vec<i16>, String>>,
    line: Vec<u8>,
    /// A trailing byte of a block that ended on an odd PCM boundary.
    carry: Option<u8>,
    /// Samples of the one 20 ms fade-in already applied to this sentence.
    fade: usize,
    body_bytes: usize,
    audio_bytes: usize,
    terminal: bool,
    failed: bool,
}

impl VolcHttpStream {
    fn new(request: StreamRequest) -> Self {
        Self {
            request: Some(request),
            body: None,
            queue: VecDeque::new(),
            line: Vec::new(),
            carry: None,
            fade: 0,
            body_bytes: 0,
            audio_bytes: 0,
            terminal: false,
            failed: false,
        }
    }

    async fn next_item(&mut self) -> Option<Result<Vec<i16>, String>> {
        loop {
            if let Some(item) = self.queue.pop_front() {
                return Some(item);
            }
            if self.failed || self.terminal {
                return None;
            }
            if let Some(body) = self.body.as_mut() {
                match body.next().await {
                    Some(Ok(bytes)) => {
                        self.body_bytes = self.body_bytes.saturating_add(bytes.len());
                        if self.body_bytes > STREAM_MAX_BODY_BYTES {
                            return Some(self.fail("火山 TTS 响应超过长度上限"));
                        }
                        self.feed(&bytes);
                    }
                    Some(Err(message)) => return Some(self.fail(message)),
                    None => {
                        if self.terminal {
                            return None;
                        }
                        return Some(self.fail("火山 TTS 在终止标记前结束响应"));
                    }
                }
            } else {
                let request = self.request.take().expect("stream request sent once");
                let response = match request
                    .http
                    .post(&request.url)
                    .headers(request.headers)
                    .json(&request.payload)
                    .send()
                    .await
                {
                    Ok(response) => response,
                    Err(error) => return Some(self.fail(http_error("火山 TTS 请求失败", error))),
                };
                let status = response.status();
                if !status.is_success() {
                    return Some(self.fail(stream_status_error(status)));
                }
                let body = response.bytes_stream().map(|item| match item {
                    Ok(bytes) => Ok(bytes.to_vec()),
                    Err(error) => Err(http_error("火山 TTS 读取响应失败", error)),
                });
                self.body = Some(Box::pin(body));
            }
        }
    }

    fn fail(&mut self, message: impl Into<String>) -> Result<Vec<i16>, String> {
        self.failed = true;
        Err(message.into())
    }

    fn push_failure(&mut self, message: impl Into<String>) {
        self.failed = true;
        self.queue.push_back(Err(message.into()));
    }

    /// Split complete lines out of the network buffer and parse them.
    fn feed(&mut self, bytes: &[u8]) {
        self.line.extend_from_slice(bytes);
        while let Some(position) = self.line.iter().position(|byte| *byte == b'\n') {
            let mut raw: Vec<u8> = self.line.drain(..=position).collect();
            raw.pop();
            if raw.last() == Some(&b'\r') {
                raw.pop();
            }
            if raw.len() > STREAM_MAX_LINE_BYTES {
                self.push_failure("火山 TTS 响应行超过长度上限");
                return;
            }
            let line = match std::str::from_utf8(&raw) {
                Ok(line) => line,
                Err(_) => {
                    self.push_failure("火山 TTS 响应行不是 UTF-8");
                    return;
                }
            };
            match self.handle_line(line) {
                Ok(()) => {}
                Err(message) => {
                    self.push_failure(message);
                    return;
                }
            }
            if self.failed {
                return;
            }
        }
        if self.line.len() > STREAM_MAX_LINE_BYTES {
            self.push_failure("火山 TTS 响应行超过长度上限");
        }
    }

    fn handle_line(&mut self, line: &str) -> Result<(), String> {
        let line = line.trim();
        if line.is_empty() {
            return Ok(());
        }
        let value: Value =
            serde_json::from_str(line).map_err(|_| "火山 TTS 响应行不是 JSON".to_string())?;
        let code = value
            .get("code")
            .and_then(Value::as_i64)
            .ok_or_else(|| "火山 TTS 响应缺少整数 code".to_string())?;
        if code == VOLC_TTS_TERMINAL_CODE {
            match value.get("data") {
                None | Some(Value::Null) => {}
                Some(Value::String(data)) => self.push_audio(&decode_base64_strict(data)?)?,
                Some(_) => return Err("火山 TTS 终止行 data 类型无效".into()),
            }
            if self.carry.is_some() {
                return Err("火山 TTS 音频字节数为奇数".into());
            }
            self.terminal = true;
            Ok(())
        } else if code == 0 {
            match value.get("data") {
                None | Some(Value::Null) => Ok(()),
                Some(Value::String(data)) => self.push_audio(&decode_base64_strict(data)?),
                Some(_) => Err("火山 TTS 音频行 data 类型无效".into()),
            }
        } else {
            Err(format!("火山 TTS 服务端报错 (code {code})"))
        }
    }

    fn push_audio(&mut self, bytes: &[u8]) -> Result<(), String> {
        if bytes.is_empty() {
            return Ok(());
        }
        let mut samples = Vec::with_capacity(bytes.len() / 2 + 1);
        let mut index = 0;
        if let Some(low) = self.carry.take() {
            samples.push(i16::from_le_bytes([low, bytes[0]]));
            index = 1;
        }
        while index + 1 < bytes.len() {
            samples.push(i16::from_le_bytes([bytes[index], bytes[index + 1]]));
            index += 2;
        }
        if index < bytes.len() {
            self.carry = Some(bytes[index]);
        }
        self.audio_bytes = self.audio_bytes.saturating_add(samples.len() * 2);
        if self.audio_bytes > STREAM_MAX_AUDIO_BYTES {
            return Err("火山 TTS 音频超过长度上限".into());
        }
        self.apply_fade(&mut samples);
        if !samples.is_empty() {
            self.queue.push_back(Ok(samples));
        }
        Ok(())
    }

    fn apply_fade(&mut self, samples: &mut [i16]) {
        for sample in samples {
            if self.fade >= STREAM_FADE_SAMPLES {
                break;
            }
            let factor = self.fade as f32 / STREAM_FADE_SAMPLES as f32;
            *sample = (*sample as f32 * factor) as i16;
            self.fade += 1;
        }
    }
}

fn stream_status_error(status: reqwest::StatusCode) -> String {
    let message = format!("火山 TTS 拒绝 ({status})");
    if crate::retry::http_status_is_transient(status.as_u16()) {
        crate::retry::transient(message)
    } else {
        message
    }
}

/// Strict standard base64. Padding and alphabet are validated so a truncated or
/// corrupted block cannot decode into plausible audio.
fn decode_base64_strict(input: &str) -> Result<Vec<u8>, String> {
    let bytes = input.as_bytes();
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    if !bytes.len().is_multiple_of(4) {
        return Err("火山 TTS base64 长度不是 4 的倍数".into());
    }
    let mut out = Vec::with_capacity(bytes.len() / 4 * 3);
    for (index, chunk) in bytes.chunks(4).enumerate() {
        let last = index + 1 == bytes.len() / 4;
        let pad = if chunk[3] == b'=' {
            if !last {
                return Err("火山 TTS base64 填充出现在中间".into());
            }
            if chunk[2] == b'=' { 2 } else { 1 }
        } else {
            if chunk[2] == b'=' {
                return Err("火山 TTS base64 填充无效".into());
            }
            0
        };
        let mut value = 0u32;
        for (position, byte) in chunk.iter().enumerate() {
            let six = if *byte == b'=' {
                if position < 2 || !last {
                    return Err("火山 TTS base64 填充位置无效".into());
                }
                0
            } else {
                base64_six(*byte)?
            };
            value = (value << 6) | u32::from(six);
        }
        out.push((value >> 16) as u8);
        if pad < 2 {
            out.push((value >> 8) as u8);
        }
        if pad < 1 {
            out.push(value as u8);
        }
    }
    Ok(out)
}

fn base64_six(byte: u8) -> Result<u8, String> {
    match byte {
        b'A'..=b'Z' => Ok(byte - b'A'),
        b'a'..=b'z' => Ok(byte - b'a' + 26),
        b'0'..=b'9' => Ok(byte - b'0' + 52),
        b'+' => Ok(62),
        b'/' => Ok(63),
        _ => Err("火山 TTS base64 含无效字符".into()),
    }
}

fn smooth_fade_in(mut pcm: Vec<i16>) -> Vec<i16> {
    let ramp_len = 320.min(pcm.len());
    for (i, sample) in pcm[..ramp_len].iter_mut().enumerate() {
        let factor = i as f32 / ramp_len as f32;
        *sample = (*sample as f32 * factor) as i16;
    }
    pcm
}

fn decode_base64_simple(input: &str) -> Result<Vec<u8>, String> {
    let trimmed = input.trim();
    let mut out = Vec::with_capacity(trimmed.len() * 3 / 4);
    let mut buf = 0u32;
    let mut bits = 0u32;
    for &b in trimmed.as_bytes() {
        if b == b'=' {
            break;
        }
        let val = match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            b'\r' | b'\n' | b' ' | b'\t' => continue,
            _ => return Err(format!("invalid base64 char: {b}")),
        };
        buf = (buf << 6) | (val as u32);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_volc_tts_body() {
        let req = build_volc_tts_body("你好", "zh_female_vv_uranus_bigtts", "", "1");
        assert_eq!(req["req_params"]["speaker"], "zh_female_vv_uranus_bigtts");
        assert_eq!(req["req_params"]["text"], "你好");
        assert_eq!(req["req_params"]["audio_params"]["format"], "mp3");
        assert_eq!(req["req_params"]["audio_params"]["sample_rate"], 24000);
        assert!(req["req_params"].get("additions").is_none());

        let quoted = build_volc_tts_body(
            "那我们不去了。",
            "zh_female_vv_uranus_bigtts",
            "我今天难过",
            "7",
        );
        let additions: Value =
            serde_json::from_str(quoted["req_params"]["additions"].as_str().unwrap()).unwrap();
        assert_eq!(additions["context_texts"][0], "我今天难过");
        assert_eq!(additions["section_id"], "7");
    }

    #[test]
    fn test_build_volc_tts_pcm_body() {
        let req = build_volc_tts_pcm_body("你好", "zh_female_vv_uranus_bigtts", "", "1");
        assert_eq!(req["req_params"]["audio_params"]["format"], "pcm");
        assert_eq!(req["req_params"]["audio_params"]["sample_rate"], 16_000);
        assert_eq!(req["req_params"]["text"], "你好");
    }

    #[test]
    fn strict_base64_validates_padding_and_alphabet() {
        assert_eq!(decode_base64_strict("AQID").unwrap(), vec![1, 2, 3]);
        assert_eq!(decode_base64_strict("AQ==").unwrap(), vec![1]);
        assert!(decode_base64_strict("@@@@").is_err());
        assert!(decode_base64_strict("AQI").is_err());
        assert!(decode_base64_strict("A=ID").is_err());
    }

    #[test]
    fn test_build_volc_headers() {
        let headers = build_volc_headers("test-key", "seed-tts-2.0");
        assert_eq!(
            headers.get("X-Api-Key").unwrap().to_str().unwrap(),
            "test-key"
        );
        assert_eq!(
            headers.get("X-Api-Resource-Id").unwrap().to_str().unwrap(),
            "seed-tts-2.0"
        );
    }
}
