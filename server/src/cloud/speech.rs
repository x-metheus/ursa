//! 听写 and 合成 over HTTP: the provider calls behind the speech seams and the
//! WAV and resample helpers they use.

use std::sync::Arc;

use serde_json::Value;

use crate::config::Endpoint;
use server::{Synthesize, Transcribe};

pub(super) fn transcribe(http: reqwest::Client, endpoint: Endpoint) -> Transcribe {
    Arc::new(move |pcm| {
        let http = http.clone();
        let endpoint = endpoint.clone();
        Box::pin(async move {
            if pcm.is_empty() {
                return Ok(String::new());
            }
            if endpoint.is_volc_agent_plan() {
                let volc_ep = server::volcengine::asr::VolcAsrEndpoint {
                    url: endpoint.base_url.clone(),
                    api_key: endpoint.api_key.clone(),
                    resource_id: endpoint.model.clone(),
                };
                server::volcengine::asr::transcribe_volc(&http, &volc_ep, &pcm).await
            } else {
                transcribe_http(&http, &endpoint, &pcm).await
            }
        })
    })
}

pub(super) fn synthesize(
    http: reqwest::Client,
    endpoint: Endpoint,
    voice: Option<String>,
) -> Synthesize {
    Arc::new(move |text, heard, generation| {
        let http = http.clone();
        let endpoint = endpoint.clone();
        let voice = voice.clone();
        Box::pin(async move {
            if text.is_empty() {
                return Ok(Vec::new());
            }
            if endpoint.is_volc_agent_plan() {
                let voice = voice
                    .as_deref()
                    .unwrap_or(server::volcengine::tts::DEFAULT_VOLC_TTS_VOICE);
                let volc_ep = server::volcengine::tts::VolcTtsEndpoint {
                    url: endpoint.base_url.clone(),
                    api_key: endpoint.api_key.clone(),
                    resource_id: endpoint.model.clone(),
                    voice_type: voice.to_string(),
                };
                server::volcengine::tts::synthesize_volc(
                    &http,
                    &volc_ep,
                    &text,
                    &heard,
                    &generation.to_string(),
                )
                .await
            } else {
                synthesize_http(&http, &endpoint, voice.as_deref(), &text).await
            }
        })
    })
}

/// 合成 that streams one sentence's PCM as the provider produces it.
///
/// The Volcengine unidirectional HTTP route streams PCM blocks. Every other
/// route keeps its verified whole-sentence result and is adapted to a one-chunk
/// stream, so the session has one speaker path either way.
pub(super) fn synthesize_streaming(
    http: reqwest::Client,
    endpoint: Endpoint,
    voice: Option<String>,
) -> server::StreamingSynthesize {
    let buffered = synthesize(http.clone(), endpoint.clone(), voice.clone());
    Arc::new(move |text, heard, generation| {
        if text.is_empty() {
            return Box::pin(futures::stream::once(async { Ok(Vec::new()) }))
                as server::SynthesisStream;
        }
        if streams_volc_http(&endpoint) {
            let voice = voice
                .as_deref()
                .unwrap_or(server::volcengine::tts::DEFAULT_VOLC_TTS_VOICE);
            let volc_ep = server::volcengine::tts::VolcTtsEndpoint {
                url: endpoint.base_url.clone(),
                api_key: endpoint.api_key.clone(),
                resource_id: endpoint.model.clone(),
                voice_type: voice.to_string(),
            };
            return server::volcengine::tts::synthesize_volc_http_streaming(
                &http,
                &volc_ep,
                &text,
                &heard,
                &generation.to_string(),
            );
        }
        let buffered = Arc::clone(&buffered);
        Box::pin(futures::stream::once(async move {
            (buffered)(text, heard, generation).await
        })) as server::SynthesisStream
    })
}

/// Whether this route is the Volcengine unidirectional HTTP stream (not its
/// `/stream` WebSocket variant and not an OpenAI-compatible endpoint).
pub(super) fn streams_volc_http(endpoint: &Endpoint) -> bool {
    endpoint.is_volc_agent_plan()
        && !endpoint.base_url.starts_with("ws://")
        && !endpoint.base_url.starts_with("wss://")
        && !endpoint.base_url.ends_with("/stream")
}

pub(super) async fn transcribe_http(
    http: &reqwest::Client,
    endpoint: &Endpoint,
    pcm: &[i16],
) -> Result<String, String> {
    let wav = wav_bytes(pcm, protocol::SAMPLE_RATE_HZ);
    let file = reqwest::multipart::Part::bytes(wav)
        .file_name("utterance.wav")
        .mime_str("audio/wav")
        .map_err(|err| format!("听写 request: {err}"))?;
    let form = reqwest::multipart::Form::new()
        .text("model", endpoint.model.clone())
        .part("file", file);
    let url = format!("{}/audio/transcriptions", endpoint.base_url);
    let response = http
        .post(url)
        .bearer_auth(&endpoint.api_key)
        .multipart(form)
        .send()
        .await
        .map_err(|err| speech_http_error("听写 request failed", err))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|err| speech_http_error("听写 response", err))?;
    if !status.is_success() {
        return Err(speech_http_status(
            format!("听写 refused ({status}): {body}"),
            status,
        ));
    }
    let value: Value = serde_json::from_str(&body)
        .map_err(|err| format!("听写 response was not JSON: {err}: {body}"))?;
    value
        .get("text")
        .and_then(Value::as_str)
        .map(str::trim)
        .map(str::to_string)
        .ok_or_else(|| format!("听写 response had no text: {body}"))
}

pub(super) async fn synthesize_http(
    http: &reqwest::Client,
    endpoint: &Endpoint,
    voice: Option<&str>,
    text: &str,
) -> Result<Vec<i16>, String> {
    let url = format!("{}/audio/speech", endpoint.base_url);
    let mut body = serde_json::json!({
        "model": endpoint.model,
        "input": text,
        "response_format": "wav",
    });
    if let Some(voice) = voice {
        body["voice"] = serde_json::Value::String(voice.to_string());
    }
    let response = http
        .post(url)
        .bearer_auth(&endpoint.api_key)
        .json(&body)
        .send()
        .await
        .map_err(|err| speech_http_error("合成 request failed", err))?;
    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        return Err(speech_http_status(
            format!("合成 refused ({status}): {body}"),
            status,
        ));
    }
    let bytes = response
        .bytes()
        .await
        .map_err(|err| speech_http_error("合成 response", err))?;
    let (rate, pcm) = decode_wav(&bytes)?;
    let mut resampled = resample(&pcm, rate, protocol::SAMPLE_RATE_HZ);
    // 平滑消除云端 TTS 首段自带的直流偏置与编码器起音突变 (20ms 淡入)
    let ramp_len = 320.min(resampled.len());
    for (i, sample) in resampled[..ramp_len].iter_mut().enumerate() {
        let factor = i as f32 / ramp_len as f32;
        *sample = (*sample as f32 * factor) as i16;
    }
    Ok(resampled)
}

fn speech_http_error(stage: &str, error: reqwest::Error) -> String {
    let message = format!("{stage}: {error}");
    if error.is_timeout() || error.is_connect() || error.is_body() {
        server::retry::transient(message)
    } else {
        message
    }
}

fn speech_http_status(message: String, status: reqwest::StatusCode) -> String {
    if matches!(status.as_u16(), 408 | 429 | 500..=599) {
        server::retry::transient(message)
    } else {
        message
    }
}

pub(crate) fn wav_bytes(pcm: &[i16], sample_rate: u32) -> Vec<u8> {
    let data_len = (pcm.len() * 2) as u32;
    let mut out = Vec::with_capacity(44 + pcm.len() * 2);
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&(36 + data_len).to_le_bytes());
    out.extend_from_slice(b"WAVE");
    out.extend_from_slice(b"fmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&sample_rate.to_le_bytes());
    out.extend_from_slice(&(sample_rate * 2).to_le_bytes());
    out.extend_from_slice(&2u16.to_le_bytes());
    out.extend_from_slice(&16u16.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&data_len.to_le_bytes());
    for sample in pcm {
        out.extend_from_slice(&sample.to_le_bytes());
    }
    out
}

pub(crate) fn decode_wav(bytes: &[u8]) -> Result<(u32, Vec<i16>), String> {
    if bytes.len() < 12 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WAVE" {
        return Err("合成 did not return a WAV".into());
    }
    let mut offset = 12usize;
    let mut audio_format = None;
    let mut channels = None;
    let mut rate = None;
    let mut bits = None;
    let mut data = None;
    while offset + 8 <= bytes.len() {
        let id = &bytes[offset..offset + 4];
        let size = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
        let start = offset + 8;
        if start + size > bytes.len() {
            return Err("合成 WAV is truncated".into());
        }
        if id == b"fmt " && size >= 16 {
            audio_format = Some(u16::from_le_bytes([bytes[start], bytes[start + 1]]));
            channels = Some(u16::from_le_bytes([bytes[start + 2], bytes[start + 3]]));
            rate = Some(u32::from_le_bytes(
                bytes[start + 4..start + 8].try_into().unwrap(),
            ));
            bits = Some(u16::from_le_bytes([bytes[start + 14], bytes[start + 15]]));
        } else if id == b"data" {
            data = Some(&bytes[start..start + size]);
        }
        offset = start + size + (size % 2);
    }
    let (Some(1), Some(channels), Some(rate), Some(16), Some(data)) =
        (audio_format, channels, rate, bits, data)
    else {
        return Err(format!(
            "合成 WAV must be 16-bit PCM (format {audio_format:?}, channels {channels:?}, bits {bits:?})"
        ));
    };
    if channels == 0 {
        return Err("合成 WAV has no channels".into());
    }
    let interleaved: Vec<i16> = data
        .as_chunks::<2>()
        .0
        .iter()
        .map(|chunk| i16::from_le_bytes([chunk[0], chunk[1]]))
        .collect();
    let width = channels as usize;
    let mono = if width == 1 {
        interleaved
    } else {
        interleaved
            .chunks(width)
            .filter(|frame| frame.len() == width)
            .map(|frame| {
                let sum: i32 = frame.iter().map(|sample| i32::from(*sample)).sum();
                (sum / channels as i32) as i16
            })
            .collect()
    };
    Ok((rate, mono))
}

pub(crate) fn resample(input: &[i16], from: u32, to: u32) -> Vec<i16> {
    if from == 0 || to == 0 || input.is_empty() || from == to {
        return input.to_vec();
    }
    let out_len = (input.len() as u64 * u64::from(to) / u64::from(from)) as usize;
    let mut out = Vec::with_capacity(out_len);
    for index in 0..out_len {
        let src = index as f64 * f64::from(from) / f64::from(to);
        let left = src.floor() as usize;
        let frac = (src - left as f64) as f32;
        let a = f32::from(input[left.min(input.len() - 1)]);
        let b = f32::from(input[(left + 1).min(input.len() - 1)]);
        let mixed = a + (b - a) * frac;
        out.push(
            mixed
                .round()
                .clamp(f32::from(i16::MIN), f32::from(i16::MAX)) as i16,
        );
    }
    out
}
