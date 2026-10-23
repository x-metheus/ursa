//! Volcengine Seed-ASR 2.0 (`volc.seedasr.sauc.duration`) adapter.
//!
//! Connects via WebSocket or HTTP to Volcengine OpenSpeech V3 API.

use reqwest::header::HeaderMap;

pub const DEFAULT_VOLC_ASR_URL: &str =
    "wss://openspeech.bytedance.com/api/v3/plan/sauc/bigmodel_async";
pub const DEFAULT_VOLC_ASR_RESOURCE_ID: &str = "volc.seedasr.sauc.duration";

#[derive(Clone, Debug)]
pub struct VolcAsrEndpoint {
    pub url: String,
    pub api_key: String,
    pub resource_id: String,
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
    headers.insert("X-Api-Resource-Id", endpoint.resource_id.parse().unwrap());
    headers.insert(
        "Authorization",
        format!("Bearer {}", endpoint.api_key).parse().unwrap(),
    );
    headers.insert("X-Api-Access-Key", endpoint.api_key.parse().unwrap());

    let response = http
        .post(&endpoint.url)
        .headers(headers)
        .multipart(form)
        .send()
        .await
        .map_err(|err| format!("火山听写请求失败: {err}"))?;

    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|err| format!("火山听写响应读取失败: {err}"))?;

    if !status.is_success() {
        return Err(format!("火山听写拒绝 ({status}): {body}"));
    }

    let value: serde_json::Value =
        serde_json::from_str(&body).map_err(|err| format!("火山听写响应非 JSON: {err}: {body}"))?;

    // Try OpenAI style {"text": "..."} or Volcengine style {"result": {"text": "..."}}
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

    #[test]
    fn test_endpoint_struct() {
        let ep = VolcAsrEndpoint {
            url: DEFAULT_VOLC_ASR_URL.to_string(),
            api_key: "k".into(),
            resource_id: DEFAULT_VOLC_ASR_RESOURCE_ID.into(),
        };
        assert_eq!(ep.resource_id, "volc.seedasr.sauc.duration");
    }
}
