//! Volcengine Seed-TTS 2.0 (`seed-tts-2.0`) adapter.
//!
//! Uses `X-Api-Resource-Id: seed-tts-2.0` and `Authorization: Bearer <token>`.

use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
use serde_json::Value;

pub const DEFAULT_VOLC_TTS_URL: &str =
    "https://openspeech.bytedance.com/api/v3/plan/tts/unidirectional";
pub const DEFAULT_VOLC_TTS_RESOURCE_ID: &str = "seed-tts-2.0";

#[derive(Clone, Debug)]
pub struct VolcTtsEndpoint {
    pub url: String,
    pub api_key: String,
    pub resource_id: String,
    pub voice_type: String,
}

/// Build the Volcengine TTS JSON request payload.
pub fn build_volc_tts_body(text: &str, voice_type: &str, reqid: &str, sample_rate: u32) -> Value {
    serde_json::json!({
        "user": {
            "uid": "ursa_device"
        },
        "audio": {
            "voice_type": voice_type,
            "encoding": "wav",
            "rate": sample_rate
        },
        "request": {
            "text": text,
            "reqid": reqid
        }
    })
}

/// Build the required headers for Volcengine OpenSpeech V3 API.
pub fn build_volc_headers(api_key: &str, resource_id: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    let auth_val = format!("Bearer {api_key}");
    if let Ok(v) = HeaderValue::from_str(&auth_val) {
        headers.insert(AUTHORIZATION, v);
    }
    if let Ok(v) = HeaderValue::from_str(resource_id) {
        headers.insert("X-Api-Resource-Id", v);
    }
    if let Ok(v) = HeaderValue::from_str(api_key) {
        headers.insert("X-Api-Access-Key", v);
    }
    headers
}

/// Request speech audio (PCM i16) from Volcengine TTS HTTP API.
pub async fn synthesize_volc_http(
    http: &reqwest::Client,
    endpoint: &VolcTtsEndpoint,
    text: &str,
) -> Result<Vec<i16>, String> {
    let reqid = uuid_string();
    let payload = build_volc_tts_body(text, &endpoint.voice_type, &reqid, protocol::SAMPLE_RATE_HZ);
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

    // Check if the response is JSON with an error code
    if let Ok(json_resp) = serde_json::from_slice::<Value>(&bytes) {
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
        // If data field has base64 string
        if let Some(b64_data) = json_resp.get("data").and_then(Value::as_str) {
            let audio_bytes = decode_base64_simple(b64_data)
                .map_err(|e| format!("火山 TTS base64 解码失败: {e}"))?;
            let (rate, pcm) = crate::audio::decode_wav(&audio_bytes)?;
            let resampled = crate::audio::resample(&pcm, rate, protocol::SAMPLE_RATE_HZ);
            return Ok(smooth_fade_in(resampled));
        }
    }

    // Direct binary WAV audio response
    let (rate, pcm) = crate::audio::decode_wav(&bytes)?;
    let resampled = crate::audio::resample(&pcm, rate, protocol::SAMPLE_RATE_HZ);
    Ok(smooth_fade_in(resampled))
}

fn smooth_fade_in(mut pcm: Vec<i16>) -> Vec<i16> {
    let ramp_len = 320.min(pcm.len());
    for (i, sample) in pcm[..ramp_len].iter_mut().enumerate() {
        let factor = i as f32 / ramp_len as f32;
        *sample = (*sample as f32 * factor) as i16;
    }
    pcm
}

fn uuid_string() -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    format!("req_{now:x}")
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
        let req = build_volc_tts_body(
            "你好",
            "zh_female_shuangkuaisisi_moon_bigtts",
            "req123",
            16000,
        );
        assert_eq!(
            req["audio"]["voice_type"],
            "zh_female_shuangkuaisisi_moon_bigtts"
        );
        assert_eq!(req["request"]["text"], "你好");
        assert_eq!(req["request"]["reqid"], "req123");
        assert_eq!(req["audio"]["rate"], 16000);
    }

    #[test]
    fn test_build_volc_headers() {
        let headers = build_volc_headers("test-key", "seed-tts-2.0");
        assert_eq!(
            headers.get(AUTHORIZATION).unwrap().to_str().unwrap(),
            "Bearer test-key"
        );
        assert_eq!(
            headers.get("X-Api-Resource-Id").unwrap().to_str().unwrap(),
            "seed-tts-2.0"
        );
        assert_eq!(
            headers.get("X-Api-Access-Key").unwrap().to_str().unwrap(),
            "test-key"
        );
    }

    #[test]
    fn test_base64_simple() {
        let text = "Hello world";
        let decoded = decode_base64_simple("SGVsbG8gd29ybGQ=").unwrap();
        assert_eq!(decoded, text.as_bytes());
    }
}
