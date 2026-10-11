//! OpenAI-compatible 听写, 合成, and embedding, and a Rig agent that streams the 应答.
//!
//! `SessionDoubles` calls these closures synchronously from the pipeline.
//! 听写 and 合成 therefore block the worker until the HTTP call finishes.
//! The text model returns a stream immediately and lets Rig pull chat-completion
//! chunks. 记忆 lives in the server data directory. This module only turns the
//! loaded view into a Rig prompt. A 应答 is stored after playback, and removed
//! if that playback is 打断. Rig is not used for transcription or audio generation.
//! Embedding uses the same OpenAI client as the text model.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::StreamExt;
use rig::agent::{Agent, AgentBuilder, MultiTurnStreamItem};
use rig::completion::Message;
use rig::providers::openai::wire::OpenAIConfig;
use rig::streaming::{Item, StreamEvent};
use rig::tool::rmcp::McpClientHandler;
use rig::tool::server::ToolServer;
use rig::tool::{Tool, ToolContext};
use rmcp::model::{ClientCapabilities, ClientInfo, Implementation};
use rmcp::service::RunningService;
use rmcp::transport::StreamableHttpClientTransport;
use serde_json::Value;
use tokio::task::JoinHandle;

use server::{
    CompletionStream, FinishedTurn, PromptView, TEXT_CHAR_LIMIT, TextTarget, TextWriter,
    WriteOutcome,
};

use crate::config::{Config, Endpoint};

const WEATHER_MCP_URL: &str = "https://nws.caseyjhand.com/mcp";

struct AgentSession {
    /// 应答. Has the write tool.
    reply: Agent,
    /// 摘要. Same model, no write tool.
    summary: Agent,
    _mcp: RunningService<
        rmcp::service::RoleClient,
        McpClientHandler<rig::tool::server::ToolServerHandle>,
    >,
}

pub async fn doubles(config: &Config) -> Result<server::SessionDoubles, String> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .unwrap_or_else(|err| refuse(format!("http client: {err}")));
    let session = Arc::new(agent_session(config).await?);
    Ok(server::SessionDoubles {
        transcribe: transcribe(http.clone(), config.transcribe.clone()),
        complete: complete(Arc::clone(&session)),
        synthesize: synthesize(
            http,
            config.synthesize.clone(),
            config.synthesize_voice.clone(),
        ),
        summarize: summarize(Arc::clone(&session)),
        embed: embed(config.embed.clone()),
    })
}

async fn agent_session(config: &Config) -> Result<AgentSession, String> {
    let mcp_url = std::env::var("WEATHER_MCP_URL").unwrap_or_else(|_| WEATHER_MCP_URL.to_string());
    tracing::info!(url = %mcp_url, "天气");
    let tools = ToolServer::new().tool(WriteText).run();
    let client_info = ClientInfo::new(
        ClientCapabilities::default(),
        Implementation::new("ursa", "0.1.0"),
    );
    let mcp = McpClientHandler::new(client_info, tools.clone())
        .connect(StreamableHttpClientTransport::from_uri(mcp_url))
        .await
        .map_err(|err| format!("weather mcp: {err}"))?;
    let names: Vec<_> = tools
        .static_tool_defs()
        .into_iter()
        .map(|def| def.name)
        .collect();
    tracing::info!(tools = %names.join(", "), "天气工具");

    let endpoint = &config.text;
    let mut reply = AgentBuilder::new(
        OpenAIConfig::new(endpoint.api_key.clone())
            .with_base_url(endpoint.base_url.clone())
            .client()
            .chat(endpoint.model.clone()),
    )
    .default_max_turns(4)
    .tool_server_handle(tools);
    let mut summary = AgentBuilder::new(
        OpenAIConfig::new(endpoint.api_key.clone())
            .with_base_url(endpoint.base_url.clone())
            .client()
            .chat(endpoint.model.clone()),
    )
    .default_max_turns(1);
    if config.disable_thinking {
        let params = serde_json::json!({
            "chat_template_kwargs": {"enable_thinking": false},
            "reasoning_effort": "none",
            "thinking": {"type": "disabled"}
        });
        reply = reply.additional_params(params.clone());
        summary = summary.additional_params(params);
    }
    Ok(AgentSession {
        reply: reply.build(),
        summary: summary.build(),
        _mcp: mcp,
    })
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
    voice: Option<String>,
) -> Arc<dyn Fn(&str) -> Vec<i16> + Send + Sync> {
    Arc::new(move |text| {
        if text.is_empty() {
            return Vec::new();
        }
        match wait(synthesize_http(&http, &endpoint, voice.as_deref(), text)) {
            Ok(pcm) => pcm,
            Err(err) => refuse(err),
        }
    })
}

fn embed(endpoint: Endpoint) -> Arc<dyn Fn(&str) -> Result<Vec<f32>, String> + Send + Sync> {
    let model = OpenAIConfig::new(endpoint.api_key)
        .with_base_url(endpoint.base_url)
        .client()
        .embedding(endpoint.model, None);
    Arc::new(move |text| {
        if text.is_empty() {
            return Ok(Vec::new());
        }
        match wait(model.embed_text(text)) {
            Ok(embedding) => Ok(embedding
                .vec
                .into_iter()
                .map(|value| value as f32)
                .collect()),
            Err(err) => Err(format!("embedding failed: {err}")),
        }
    })
}

fn complete(
    session: Arc<AgentSession>,
) -> Arc<dyn Fn(&str, &PromptView) -> CompletionStream + Send + Sync> {
    Arc::new(move |transcript, view| {
        if transcript.is_empty() {
            return Box::pin(futures::stream::empty()) as CompletionStream;
        }
        let session = Arc::clone(&session);
        let history: Vec<Message> = view
            .recent
            .iter()
            .flat_map(|turn| {
                [
                    Message::user(turn.heard.clone()),
                    Message::assistant(turn.reply.clone()),
                ]
            })
            .collect();
        let transcript = transcript.to_string();
        let mut prompt = transcript;
        if !view.retrieved.is_empty() {
            prompt = format!(
                "和这句话相关的更早应答：\n{}\n\n{prompt}",
                view.retrieved.join("\n")
            );
        }
        if let Some(summary) = view
            .summary
            .as_deref()
            .filter(|summary| !summary.is_empty())
        {
            prompt = format!("更早的对话已经收成摘要：{summary}\n\n{prompt}");
        }
        let writer = view.writer();
        let preamble = system_prompt(&view.persona, &view.profile);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            let context = ToolContext::new().with_scope(Arc::new(writer));
            let mut run = session
                .reply
                .prompt(prompt)
                .history(history)
                .max_turns(4)
                .tool_context(context);
            if let Some(preamble) = preamble {
                run = run.preamble(preamble);
            }
            let mut streamed = run.stream();
            while let Some(item) = streamed.next().await {
                match item {
                    Ok(MultiTurnStreamItem::StreamAssistantItem(Item::Event(
                        StreamEvent::Text { text, .. },
                    ))) => {
                        if text.is_empty() {
                            continue;
                        }
                        if tx.send(text).is_err() {
                            return;
                        }
                    }
                    Ok(MultiTurnStreamItem::ToolCall { tool_call }) => {
                        tracing::info!(tool = %tool_call.function.name, "调用工具");
                    }
                    Ok(_) => {}
                    Err(err) => refuse(format!("text model refused the completion: {err}")),
                }
            }
        });
        Box::pin(AbortOnDrop { rx, task }) as CompletionStream
    })
}

fn summarize(
    session: Arc<AgentSession>,
) -> Arc<dyn Fn(Option<&str>, &[FinishedTurn], &str, &str) -> String + Send + Sync> {
    Arc::new(move |previous, fallen, persona, profile| {
        let preamble = system_prompt(persona, profile);
        let mut prompt = String::from(
            "把下面挤出最近对话的听写和应答折成一条摘要。保留稳定事实和还没说完的话题。只写摘要本身。\n",
        );
        if let Some(previous) = previous.filter(|text| !text.is_empty()) {
            prompt.push_str("已有摘要：");
            prompt.push_str(previous);
            prompt.push('\n');
        }
        for turn in fallen {
            prompt.push_str("听写：");
            prompt.push_str(&turn.heard);
            prompt.push_str("\n应答：");
            prompt.push_str(&turn.reply);
            prompt.push('\n');
        }
        let session = Arc::clone(&session);
        wait(async move {
            let mut run = session.summary.prompt(prompt).max_turns(1);
            if let Some(preamble) = preamble {
                run = run.preamble(preamble);
            }
            let mut streamed = run.stream();
            let mut summary = String::new();
            while let Some(item) = streamed.next().await {
                match item {
                    Ok(MultiTurnStreamItem::StreamAssistantItem(Item::Event(
                        StreamEvent::Text { text, .. },
                    ))) => summary.push_str(&text),
                    Ok(_) => {}
                    Err(err) => refuse(format!("text model refused the summary: {err}")),
                }
            }
            summary
        })
    })
}

/// Dropping the stream aborts the provider task, so a 打断 does not leave it running.
struct AbortOnDrop {
    rx: tokio::sync::mpsc::UnboundedReceiver<String>,
    task: JoinHandle<()>,
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl futures::Stream for AbortOnDrop {
    type Item = String;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx)
    }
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
    tracing::error!("{message}");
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

/// Hermes order: 人格 verbatim, then 档案 with its character count.
/// Empty slots are omitted. Usage notes stay empty until the wording is settled.
fn system_prompt(persona: &str, profile: &str) -> Option<String> {
    let mut parts = Vec::new();
    if !persona.is_empty() {
        parts.push(persona.to_string());
    }
    if !profile.is_empty() {
        let used = profile.chars().count();
        parts.push(format!("档案 {used}/{TEXT_CHAR_LIMIT}\n{profile}"));
    }
    if parts.is_empty() {
        None
    } else {
        Some(parts.join("\n\n"))
    }
}

struct WriteText;

#[derive(Debug)]
struct WriteTextError(String);

impl std::fmt::Display for WriteTextError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for WriteTextError {}

impl Tool for WriteText {
    const NAME: &'static str = "write_text";
    type Args = Value;
    type Output = Value;
    type Error = WriteTextError;

    fn description(&self) -> String {
        "整份替换人格或档案。超过字数上限则不写入，并返回当前正文。".to_string()
    }

    fn parameters(&self) -> Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "target": { "type": "string", "enum": ["人格", "档案"] },
                "text": { "type": "string" }
            },
            "required": ["target", "text"]
        })
    }

    async fn call(
        &self,
        context: &mut ToolContext,
        args: Self::Args,
    ) -> Result<Self::Output, Self::Error> {
        let Some(writer) = context.scope::<TextWriter>() else {
            return Err(WriteTextError("这次调用不能写人格或档案".into()));
        };
        let target = match args.get("target").and_then(Value::as_str) {
            Some("人格") => TextTarget::Persona,
            Some("档案") => TextTarget::Profile,
            _ => return Err(WriteTextError("目标只能是人格或档案".into())),
        };
        let Some(text) = args.get("text").and_then(Value::as_str) else {
            return Err(WriteTextError("缺少正文".into()));
        };
        Ok(match writer.write(target, text) {
            WriteOutcome::Staged => serde_json::json!({ "ok": true }),
            WriteOutcome::OverLimit { current } => {
                serde_json::json!({ "ok": false, "current": current })
            }
        })
    }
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
