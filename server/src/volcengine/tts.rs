//! Volcengine Seed-TTS 2.0 (`seed-tts-2.0`) adapter.
//!
//! Supports both WebSocket streaming (`/stream`) and HTTP (`/unidirectional`).

use futures::{SinkExt, StreamExt};
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::Value;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;

use super::protocol::{build_client_full_request, parse_volc_server_frame, VolcInboundFrame};

pub const DEFAULT_VOLC_TTS_URL: &str = "wss://openspeech.bytedance.com/api/v3/plan/tts/unidirectional/stream";
pub const DEFAULT_VOLC_TTS_RESOURCE_ID: &str = "seed-tts-2.0";
pub const DEFAULT_VOLC_TTS_VOICE: &str = "zh_female_vv_uranus_bigtts";

#[derive(Clone, Debug)]
pub struct VolcTtsEndpoint {
    pub url: String,
    pub api_key: String,
    pub resource_id: String,
    pub voice_type: String,
}

/// Build the Volcengine TTS JSON request payload.
pub fn build_volc_tts_body(
    text: &str,
    voice_type: &str,
) -> Value {
    serde_json::json!({
        "req_params": {
            "text": text,
            "speaker": voice_type,
            "audio_format": "pcm",
            "sample_rate": protocol::SAMPLE_RATE_HZ
        }
    })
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
) -> Result<Vec<i16>, String> {
    if endpoint.url.starts_with("ws://") || endpoint.url.starts_with("wss://") {
        synthesize_volc_ws(endpoint, text).await
    } else {
        synthesize_volc_http(http, endpoint, text).await
    }
}

/// Synthesize speech using Volcengine WebSocket stream API.
pub async fn synthesize_volc_ws(
    endpoint: &VolcTtsEndpoint,
    text: &str,
) -> Result<Vec<i16>, String> {
    let mut req = endpoint
        .url
        .as_str()
        .into_client_request()
        .map_err(|e| format!("URL 格式错误: {e}"))?;

    let req_headers = req.headers_mut();
    req_headers.insert("X-Api-Key", endpoint.api_key.parse().map_err(|e| format!("{e}"))?);
    req_headers.insert("X-Api-Resource-Id", endpoint.resource_id.parse().map_err(|e| format!("{e}"))?);

    let (ws_stream, _) = connect_async(req)
        .await
        .map_err(|e| format!("火山 TTS WebSocket 连接失败: {e}"))?;

    let (mut write, mut read) = ws_stream.split();

    let json_body = build_volc_tts_body(text, &endpoint.voice_type);
    let payload = serde_json::to_vec(&json_body).map_err(|e| format!("序列化失败: {e}"))?;
    let packet = build_client_full_request(&payload);

    write
        .send(Message::Binary(packet.into()))
        .await
        .map_err(|e| format!("发送火山 TTS 请求帧失败: {e}"))?;

    let mut all_pcm_bytes = Vec::new();

    while let Some(msg_res) = read.next().await {
        let msg = msg_res.map_err(|e| format!("读取火山 TTS 响应失败: {e}"))?;
        match msg {
            Message::Binary(bytes) => {
                let frame = parse_volc_server_frame(&bytes)?;
                match frame {
                    VolcInboundFrame::Audio { pcm, .. } => {
                        all_pcm_bytes.extend_from_slice(&pcm);
                    }
                    VolcInboundFrame::Error { message, code } => {
                        return Err(format!("火山 TTS 报错: code={code:?}, message={message}"));
                    }
                    VolcInboundFrame::Json { seq, payload, .. } => {
                        // Terminal packet check:
                        // Volcengine OpenSpeech V3 emits a terminal JSON packet when synthesis finishes:
                        // either seq < 0, or seq == 152 (0x98 finish event), or payload is empty JSON "{}"
                        let payload_trimmed = payload.as_slice();
                        if seq < 0
                            || seq == 152
                            || payload_trimmed == b"{}"
                            || payload_trimmed == b"{\n}"
                        {
                            break;
                        }
                        if let Ok(val) = serde_json::from_slice::<Value>(&payload) {
                            if let Some(code) = val.get("code").and_then(Value::as_i64)
                                && code != 0
                                && code != 3000
                            {
                                let err_msg = val.get("message").and_then(Value::as_str).unwrap_or("");
                                return Err(format!("火山 TTS 响应错误: {err_msg}"));
                            }
                        }
                    }
                    _ => {}
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    if all_pcm_bytes.is_empty() {
        return Ok(Vec::new());
    }

    // Volcengine Seed-TTS returns MP3 frames (starting with ID3 tag or 0xff 0xfb / 0xff 0xf3).
    // Decode it to 16kHz mono PCM.
    let pcm = if all_pcm_bytes.starts_with(b"ID3") || all_pcm_bytes.starts_with(&[0xff, 0xfb]) || all_pcm_bytes.starts_with(&[0xff, 0xf3]) {
        let (rate, decoded) = crate::audio::decode_mp3(&all_pcm_bytes)?;
        crate::audio::resample(&decoded, rate, protocol::SAMPLE_RATE_HZ)
    } else if all_pcm_bytes.starts_with(b"RIFF") {
        let (rate, decoded) = crate::audio::decode_wav(&all_pcm_bytes)?;
        crate::audio::resample(&decoded, rate, protocol::SAMPLE_RATE_HZ)
    } else {
        crate::audio::decode_frame(&all_pcm_bytes)
            .unwrap_or_else(|| {
                all_pcm_bytes
                    .chunks_exact(2)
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
) -> Result<Vec<i16>, String> {
    let payload = build_volc_tts_body(text, &endpoint.voice_type);
    let headers = build_volc_headers(&endpoint.api_key, &endpoint.resource_id);

    let response = http
        .post(&endpoint.url)
        .headers(headers)
        .json(&payload)
        .send()
        .await
        .map_err(|err| format!("火山 TTS 请求失败: {err}"))?;

    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        return Err(format!("火山 TTS 拒绝 ({status}): {body}"));
    }

    let bytes = response
        .bytes()
        .await
        .map_err(|err| format!("火山 TTS 读取响应失败: {err}"))?;

    // Streaming JSON lines from HTTP endpoint
    let raw = String::from_utf8_lossy(&bytes);
    let mut all_pcm = Vec::new();
    for line in raw.lines() {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        if let Ok(json_resp) = serde_json::from_str::<Value>(line) {
            if let Some(code) = json_resp.get("code").and_then(Value::as_i64)
                && code != 0
                && code != 3000
            {
                let msg = json_resp
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                return Err(format!("火山 TTS 服务端报错 (code {code}): {msg}"));
            }
            if let Some(b64_data) = json_resp.get("data").and_then(Value::as_str) {
                let audio_bytes = decode_base64_simple(b64_data)
                    .map_err(|e| format!("火山 TTS base64 解码失败: {e}"))?;
                if audio_bytes.starts_with(b"RIFF") {
                    let (rate, pcm) = crate::audio::decode_wav(&audio_bytes)?;
                    let resampled = crate::audio::resample(&pcm, rate, protocol::SAMPLE_RATE_HZ);
                    all_pcm.extend(resampled);
                } else if audio_bytes.starts_with(b"ID3") || audio_bytes.starts_with(&[0xff, 0xfb]) {
                    // MP3 frame fallback if any
                } else {
                    let pcm: Vec<i16> = audio_bytes
                        .chunks_exact(2)
                        .map(|c| i16::from_le_bytes([c[0], c[1]]))
                        .collect();
                    all_pcm.extend(pcm);
                }
            }
        }
    }

    if all_pcm.is_empty() && bytes.starts_with(b"RIFF") {
        let (rate, pcm) = crate::audio::decode_wav(&bytes)?;
        let resampled = crate::audio::resample(&pcm, rate, protocol::SAMPLE_RATE_HZ);
        return Ok(smooth_fade_in(resampled));
    }

    Ok(smooth_fade_in(all_pcm))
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
        let req = build_volc_tts_body("你好", "zh_female_vv_uranus_bigtts");
        assert_eq!(req["req_params"]["speaker"], "zh_female_vv_uranus_bigtts");
        assert_eq!(req["req_params"]["text"], "你好");
        assert_eq!(req["req_params"]["audio_format"], "pcm");
        assert_eq!(req["req_params"]["sample_rate"], 16000);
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
