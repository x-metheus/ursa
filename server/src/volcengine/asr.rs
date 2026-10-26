//! Volcengine Seed-ASR 2.0 (`volc.seedasr.sauc.duration`) adapter.
//!
//! Connects via WebSocket stream (`/bigmodel_async`) or HTTP.

use futures::{SinkExt, StreamExt};
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::Value;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::Message;

use super::protocol::{
    build_client_audio_request, build_client_full_request, parse_volc_server_frame, VolcInboundFrame,
};

pub const DEFAULT_VOLC_ASR_URL: &str = "wss://openspeech.bytedance.com/api/v3/plan/sauc/bigmodel_async";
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
pub async fn transcribe_volc_ws(
    endpoint: &VolcAsrEndpoint,
    pcm: &[i16],
) -> Result<String, String> {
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
    req_headers.insert("X-Api-Key", endpoint.api_key.parse().map_err(|e| format!("{e}"))?);
    req_headers.insert("X-Api-Resource-Id", endpoint.resource_id.parse().map_err(|e| format!("{e}"))?);
    let (ws_stream, _) = connect_async(req)
        .await
        .map_err(|e| format!("火山 ASR WebSocket 连接失败: {e}"))?;

    let (mut write, mut read) = ws_stream.split();

    // 1. Initial config JSON frame (Strictly following official documentation)
    let mut corpus_obj = serde_json::Map::new();
    if let Some(table_id) = &endpoint.boosting_table_id {
        corpus_obj.insert("boosting_table_id".into(), serde_json::Value::String(table_id.clone()));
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
        .map_err(|e| format!("发送火山 ASR 起始帧失败: {e}"))?;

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
            .map_err(|e| format!("发送火山 ASR 音频帧失败: {e}"))?;

        offset = end;
    }

    // 3. Receive recognized text
    let mut final_text = String::new();

    while let Some(msg_res) = read.next().await {
        let msg = msg_res.map_err(|e| format!("读取火山 ASR 响应失败: {e}"))?;
        match msg {
            Message::Binary(bytes) => {
                let frame = parse_volc_server_frame(&bytes)?;
                match frame {
                    VolcInboundFrame::Json { flags, payload, .. } => {
                        if let Ok(val) = serde_json::from_slice::<Value>(&payload) {
                            let mut extracted_text = None;
                            if let Some(text) = val.pointer("/result/text").and_then(Value::as_str) {
                                extracted_text = Some(text);
                            } else if let Some(arr) = val.get("result").and_then(Value::as_array) {
                                if let Some(first) = arr.first() {
                                    if let Some(text) = first.get("text").and_then(Value::as_str) {
                                        extracted_text = Some(text);
                                    }
                                }
                            } else if let Some(text) = val.pointer("/result/utterances/0/text").and_then(Value::as_str) {
                                extracted_text = Some(text);
                            } else if let Some(text) = val.get("text").and_then(Value::as_str) {
                                extracted_text = Some(text);
                            }

                            if let Some(t) = extracted_text {
                                if !t.trim().is_empty() {
                                    final_text = t.trim().to_string();
                                }
                            }

                            // Final packet is signaled by flags == 0x03 or is_final == true
                            if flags == 0x03
                                || val.pointer("/result/is_final").and_then(Value::as_bool) == Some(true)
                                || val.pointer("/result/end").and_then(Value::as_bool) == Some(true)
                                || val.pointer("/result/0/is_final").and_then(Value::as_bool) == Some(true)
                            {
                                break;
                            }
                        }
                    }
                    VolcInboundFrame::Error { message, code } => {
                        return Err(format!("火山 ASR 报错: code={code:?}, message={message}"));
                    }
                    _ => {}
                }
            }
            Message::Close(_) => break,
            _ => {}
        }
    }

    // Normalize frequent homophone misrecognitions for device name
    let normalized = normalize_device_aliases(final_text);
    Ok(normalized)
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
        .map_err(|err| format!("火山听写请求失败: {err}"))?;

    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|err| format!("火山听写响应读取失败: {err}"))?;

    if !status.is_success() {
        return Err(format!("火山听写拒绝 ({status}): {body}"));
    }

    let value: serde_json::Value = serde_json::from_str(&body)
        .map_err(|err| format!("火山听写响应非 JSON: {err}: {body}"))?;

    let text = value
        .get("text")
        .or_else(|| value.pointer("/result/text"))
        .or_else(|| value.pointer("/data/text"))
        .and_then(serde_json::Value::as_str)
        .map(str::trim)
        .map(str::to_string)
        .ok_or_else(|| format!("火山听写响应没有文本: {body}"))?;

    Ok(normalize_device_aliases(text))
}

/// Post-processing normalization for common device name homophone misrecognitions.
pub fn normalize_device_aliases(text: String) -> String {
    text.replace("emo", "伊莫")
        .replace("EMO", "伊莫")
        .replace("Emo", "伊莫")
        .replace("一抹", "伊莫")
        .replace("一模", "伊莫")
        .replace("一木", "伊莫")
        .replace("依墨", "伊莫")
        .replace("一墨", "伊莫")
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
            boosting_table_id: Some("test-table-id".into()),
            app_id: Some("app1".into()),
            access_token: Some("token1".into()),
        };
        assert_eq!(ep.resource_id, "volc.seedasr.sauc.duration");
    }
}
