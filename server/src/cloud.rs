//! OpenAI-compatible 听写 and 合成, and a Rig streaming completion.
//!
//! `SessionDoubles` calls these closures synchronously from the pipeline.
//! 听写 and 合成 therefore block the worker until the HTTP call finishes.
//! The text model returns a stream immediately and lets Rig pull chat-completion
//! chunks. Rig is not used for transcription or audio generation.

use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use rig_core::completion::CompletionRequest;
use rig_core::providers::openai::wire::OpenAIConfig;
use rig_core::streaming::{Item, StreamEvent};
use serde_json::Value;

use server::CompletionStream;

use crate::config::{Config, Endpoint};

pub fn doubles(config: &Config) -> server::SessionDoubles {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap_or_else(|err| refuse(format!("http client: {err}")));
    server::SessionDoubles {
        transcribe: transcribe(http.clone(), config.transcribe.clone()),
        complete: complete(config.text.clone()),
        synthesize: synthesize(
            http,
            config.synthesize.clone(),
            config.synthesize_voice.clone(),
        ),
    }
}

fn transcribe(
    http: reqwest::Client,
    endpoint: Endpoint,
) -> Arc<dyn Fn(&[i16]) -> String + Send + Sync> {
    Arc::new(move |pcm| {
        if pcm.is_empty() {
            return String::new();
        }
        match wait(transcribe_http(&http, &endpoint, pcm)) {
            Ok(text) => text,
            Err(err) => refuse(err),
        }
    })
}

fn synthesize(
    http: reqwest::Client,
    endpoint: Endpoint,
    voice: String,
) -> Arc<dyn Fn(&str) -> Vec<i16> + Send + Sync> {
    Arc::new(move |text| {
        if text.is_empty() {
            return Vec::new();
        }
        match wait(synthesize_http(&http, &endpoint, &voice, text)) {
            Ok(pcm) => pcm,
            Err(err) => refuse(err),
        }
    })
}

fn complete(endpoint: Endpoint) -> Arc<dyn Fn(&str) -> CompletionStream + Send + Sync> {
    let model = OpenAIConfig::new(endpoint.api_key.clone())
        .with_base_url(endpoint.base_url.clone())
        .client()
        .chat(endpoint.model.clone());
    Arc::new(move |transcript| {
        if transcript.is_empty() {
            return Box::pin(futures::stream::empty()) as CompletionStream;
        }
        let model = model.clone();
        let transcript = transcript.to_string();
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        tokio::spawn(async move {
            let mut streamed = match model.stream(CompletionRequest::new(transcript)) {
                Ok(streamed) => streamed,
                Err(err) => refuse(format!("text model refused the completion: {err}")),
            };
            while let Some(item) = streamed.next().await {
                match item {
                    Ok(Item::Event(StreamEvent::Text { text, .. })) => {
                        if text.is_empty() {
                            continue;
                        }
                        if tx.send(text).is_err() {
                            break;
                        }
                    }
                    Ok(_) => {}
                    Err(err) => refuse(format!("text model refused the completion: {err}")),
                }
            }
        });
        Box::pin(futures::stream::unfold(rx, |mut rx| async move {
            let text = rx.recv().await?;
            Some((text, rx))
        })) as CompletionStream
    })
}

async fn transcribe_http(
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
        .map_err(|err| format!("听写 request failed: {err}"))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|err| format!("听写 response: {err}"))?;
    if !status.is_success() {
        return Err(format!("听写 refused ({status}): {body}"));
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

async fn synthesize_http(
    http: &reqwest::Client,
    endpoint: &Endpoint,
    voice: &str,
    text: &str,
) -> Result<Vec<i16>, String> {
    let url = format!("{}/audio/speech", endpoint.base_url);
    let response = http
        .post(url)
        .bearer_auth(&endpoint.api_key)
        .json(&serde_json::json!({
            "model": endpoint.model,
            "input": text,
            "voice": voice,
            "response_format": "wav",
        }))
        .send()
        .await
        .map_err(|err| format!("合成 request failed: {err}"))?;
    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        return Err(format!("合成 refused ({status}): {body}"));
    }
    let bytes = response
        .bytes()
        .await
        .map_err(|err| format!("合成 response: {err}"))?;
    let (rate, pcm) = decode_wav(&bytes)?;
    Ok(resample(&pcm, rate, protocol::SAMPLE_RATE_HZ))
}

fn wait<T>(future: impl Future<Output = T>) -> T {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(future))
}

fn refuse(message: impl std::fmt::Display) -> ! {
    eprintln!("{message}");
    std::process::exit(1);
}

fn wav_bytes(pcm: &[i16], sample_rate: u32) -> Vec<u8> {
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

fn decode_wav(bytes: &[u8]) -> Result<(u32, Vec<i16>), String> {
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
        .chunks_exact(2)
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

fn resample(input: &[i16], from: u32, to: u32) -> Vec<i16> {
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
