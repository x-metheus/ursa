//! 听写 and 合成 provider calls behind the speech seams, and the
//! WAV and resample helpers they use.

use std::sync::Arc;

use serde_json::Value;

use crate::config::Endpoint;
use crate::voice_server::{
    OpenSynthesis, RecordingAudio, SynthesisError, SynthesisErrorKind, SynthesisInput,
    SynthesisSession, Transcribe,
};

mod audio;
mod errors;
mod volcengine;

use audio::{decode_wav, resample, wav_bytes};
use volcengine::{asr, tts};

pub fn transcribe(http: reqwest::Client, endpoint: Endpoint) -> Transcribe {
    Arc::new(move |audio| {
        let http = http.clone();
        let endpoint = endpoint.clone();
        Box::pin(async move {
            if endpoint.is_volc_agent_plan() {
                let volc_ep = asr::VolcAsrEndpoint {
                    url: endpoint.base_url.clone(),
                    api_key: endpoint.api_key.clone(),
                    resource_id: endpoint.model.clone(),
                };
                asr::transcribe(&http, &volc_ep, audio).await
            } else {
                let pcm = protocol::decode_pcm(&collect_recording(audio).await)
                    .ok_or("recording PCM has an odd byte length")?;
                if pcm.is_empty() {
                    return Ok(String::new());
                }
                transcribe_http(&http, &endpoint, &pcm).await
            }
        })
    })
}

async fn collect_recording(mut audio: RecordingAudio) -> Vec<u8> {
    let mut pcm = Vec::new();
    while let Some(chunk) = audio.recv().await {
        pcm.extend(chunk);
    }
    pcm
}

/// Open synthesis sessions for the configured speech provider.
pub fn synthesize_streaming(
    http: reqwest::Client,
    endpoint: Endpoint,
    voice: Option<String>,
) -> OpenSynthesis {
    if endpoint.is_volc_agent_plan() {
        let endpoint = Arc::new(tts::VolcTtsEndpoint {
            url: endpoint.base_url,
            api_key: endpoint.api_key,
            resource_id: endpoint.model,
            voice_type: voice.unwrap_or_else(|| tts::DEFAULT_VOLC_TTS_VOICE.to_owned()),
        });
        let pool = tts::ConnectionPool::default();
        return Arc::new(move |context| {
            tts::open(endpoint.clone(), pool.clone(), context, Default::default())
        });
    }
    Arc::new(move |_| {
        let http = http.clone();
        let endpoint = endpoint.clone();
        let voice = voice.clone();
        SynthesisSession::spawn(move |mut input, audio| async move {
            let mut text = String::new();
            loop {
                match input.recv().await {
                    Some(SynthesisInput::Text(increment)) => text.push_str(&increment),
                    Some(SynthesisInput::Finish) => break,
                    None => return Ok(()),
                }
            }
            if !text.is_empty() {
                let pcm = synthesize_http(&http, &endpoint, voice.as_deref(), &text)
                    .await
                    .map_err(|error| SynthesisError::new(SynthesisErrorKind::Provider, error))?;
                let _ = audio.send(Ok(pcm)).await;
            }
            Ok(())
        })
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

async fn synthesize_http(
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
        errors::transient(message)
    } else {
        message
    }
}

fn speech_http_status(message: String, status: reqwest::StatusCode) -> String {
    if matches!(status.as_u16(), 408 | 429 | 500..=599) {
        errors::transient(message)
    } else {
        message
    }
}
