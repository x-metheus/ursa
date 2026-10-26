//! OpenAI-compatible 听写, 合成, and embedding, and a Rig agent that streams the 应答.
//!
//! Every call returns a future the pipeline awaits inside its 打断 `select!`, so
//! dropping it drops the reqwest request: no thread is parked, and a 打断 does
//! not wait for the provider. That cancels the local wait and output, not the
//! provider's own work or billing.
//!
//! The text model returns a stream and lets Rig pull chat-completion chunks.
//! 记忆 lives in the server data directory. This module only turns the loaded
//! view into a Rig prompt. A 应答 is stored after the client reports it played.
//! Rig handles text completion and tools; 听写, 合成, and embedding use reqwest.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::StreamExt;
use rig::agent::{
    Agent, AgentBuilder, AgentHook, HookContext, InvalidToolCallAction, InvalidToolCallContext,
    InvalidToolCallReason, MultiTurnStreamItem,
};
use rig::completion::Message;
use rig::providers::openai::wire::OpenAIConfig;
use rig::streaming::{Item, StreamEvent};
use rig::tool::rmcp::McpClientHandler;
use rig::tool::server::ToolServer;
use rig::tool::{Tool, ToolContext};
use rmcp::model::{ClientCapabilities, ClientInfo, Implementation};
use rmcp::service::RunningService;
use rmcp::transport::StreamableHttpClientTransport;
use rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig;
use serde_json::Value;
use tokio::task::JoinHandle;

use server::{
    CompletionStream, FinishedTurn, PromptView, TEXT_CHAR_LIMIT, TaskTools, TextTarget, TextWriter,
    WriteOutcome,
};

use crate::config::{Config, Endpoint};

struct AgentSession {
    /// 应答 and background work. Share the same tools and model.
    reply: Agent,
    /// 摘要. Same model, no tools.
    summary: Agent,
    _mcp: Option<
        RunningService<
            rmcp::service::RoleClient,
            McpClientHandler<rig::tool::server::ToolServerHandle>,
        >,
    >,
}

pub async fn doubles(config: &Config) -> Result<server::SessionDoubles, String> {
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(60))
        .build()
        .map_err(|err| format!("http client: {err}"))?;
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
    let tools = ToolServer::new().tool(WriteText).tool(ScheduledTasks).run();
    let mcp = match std::env::var("URSA_MCP_URL")
        .ok()
        .filter(|url| !url.trim().is_empty())
    {
        Some(url) => connect_mcp(&url, tools.clone()).await,
        None => None,
    };

    let endpoint = &config.text;
    let chat = |endpoint: &Endpoint| {
        OpenAIConfig::new(endpoint.api_key.clone())
            .with_base_url(endpoint.base_url.clone())
            .client()
            .chat(endpoint.model.clone())
    };
    let mut reply = AgentBuilder::new(chat(endpoint))
        .default_max_turns(4)
        .add_hook(InvalidToolCallHook)
        .tool_server_handle(tools);
    let mut summary = AgentBuilder::new(chat(endpoint)).default_max_turns(1);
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
#[derive(Clone)]
struct InvalidToolCallHook;

impl AgentHook for InvalidToolCallHook {
    async fn on_invalid_tool_call(
        &self,
        _ctx: &HookContext,
        event: &InvalidToolCallContext,
    ) -> Option<InvalidToolCallAction> {
        match &event.reason {
            InvalidToolCallReason::UnknownTool | InvalidToolCallReason::DisallowedByToolChoice => {
                let normalized = event.tool_name.replace('_', "-");
                if let Some(target) = event.allowed_tools.iter().find(|tool| {
                    tool.replace('_', "-").eq_ignore_ascii_case(&normalized)
                        || tool.eq_ignore_ascii_case(&event.tool_name)
                }) {
                    tracing::info!(
                        from = %event.tool_name,
                        to = %target,
                        "自动修复模型工具名拼写"
                    );
                    Some(InvalidToolCallAction::repair(target))
                } else {
                    Some(InvalidToolCallAction::retry(format!(
                        "工具 `{}` 不存在。当前可用工具有：{:?}。请选择正确的工具名重试，若无需工具请直接回答。",
                        event.tool_name, event.allowed_tools
                    )))
                }
            }
            InvalidToolCallReason::MalformedArguments { error } => {
                Some(InvalidToolCallAction::retry(format!(
                    "调用工具 `{}` 的参数不是合法的 JSON 对象 ({error})。请修正参数为合法 JSON 后重试。",
                    event.tool_name
                )))
            }
            _ => Some(InvalidToolCallAction::retry(
                "工具调用无效，请检查工具名与参数后重试。",
            )),
        }
    }
}

async fn connect_mcp(
    url: &str,
    tools: rig::tool::server::ToolServerHandle,
) -> Option<
    RunningService<
        rmcp::service::RoleClient,
        McpClientHandler<rig::tool::server::ToolServerHandle>,
    >,
> {
    tracing::info!(url, "MCP");
    let client_info = ClientInfo::new(
        ClientCapabilities::default(),
        Implementation::new("ursa", "0.1.0"),
    );
    let mut transport_config = StreamableHttpClientTransportConfig::with_uri(url);
    if let Some(token) = std::env::var("URSA_MCP_TOKEN")
        .ok()
        .filter(|token| !token.trim().is_empty())
    {
        transport_config = transport_config.auth_header(token.trim());
    }
    match McpClientHandler::new(client_info, tools.clone())
        .connect(StreamableHttpClientTransport::from_config(transport_config))
        .await
    {
        Ok(mcp) => {
            let names: Vec<_> = tools
                .static_tool_defs()
                .into_iter()
                .map(|def| def.name)
                .collect();
            tracing::info!(tools = %names.join(", "), "MCP 工具");
            Some(mcp)
        }
        Err(err) => {
            tracing::warn!("MCP 连不上，应答不带这些工具: {err}");
            None
        }
    }
}

fn transcribe(
    http: reqwest::Client,
    endpoint: Endpoint,
) -> Arc<dyn Fn(Arc<[i16]>) -> server::BoxFuture<Result<String, String>> + Send + Sync> {
    Arc::new(move |pcm| {
        let http = http.clone();
        let endpoint = endpoint.clone();
        Box::pin(async move {
            if pcm.is_empty() {
                return Ok(String::new());
            }
            if endpoint.is_volcengine() {
                let boosting_table_id = std::env::var("URSA_TRANSCRIBE_BOOSTING_TABLE_ID")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .or_else(|| Some("ccfc290c-eade-4ec5-8c44-8dc43df6c598".to_string()));
                let app_id = std::env::var("URSA_TRANSCRIBE_APP_ID")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .or_else(|| Some("8855166912".to_string()));
                let access_token = std::env::var("URSA_TRANSCRIBE_ACCESS_TOKEN")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .or_else(|| Some("yizVq0ipv9-iLS8Cia8GhGiB9IFPuALi".to_string()));
                let volc_ep = server::volcengine::asr::VolcAsrEndpoint {
                    url: endpoint.base_url.clone(),
                    api_key: endpoint.api_key.clone(),
                    resource_id: endpoint.model.clone(),
                    boosting_table_id,
                    app_id,
                    access_token,
                };
                server::volcengine::asr::transcribe_volc(&http, &volc_ep, &pcm).await
            } else {
                transcribe_http(&http, &endpoint, &pcm).await
            }
        })
    })
}

fn synthesize(
    http: reqwest::Client,
    endpoint: Endpoint,
    voice: Option<String>,
) -> Arc<dyn Fn(String, String, u64) -> server::BoxFuture<Result<Vec<i16>, String>> + Send + Sync> {
    Arc::new(move |text, heard, generation| {
        let http = http.clone();
        let endpoint = endpoint.clone();
        let voice = voice.clone();
        Box::pin(async move {
            if text.is_empty() {
                return Ok(Vec::new());
            }
            if endpoint.is_volcengine() {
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

fn embed(
    endpoint: Endpoint,
) -> Arc<dyn Fn(String) -> server::BoxFuture<Result<Vec<f32>, String>> + Send + Sync> {
    let http = reqwest::Client::new();
    Arc::new(move |text| {
        let http = http.clone();
        let endpoint = endpoint.clone();
        Box::pin(async move {
            if text.is_empty() {
                return Ok(Vec::new());
            }
            embed_http(&http, &endpoint, &text).await
        })
    })
}

fn complete(
    session: Arc<AgentSession>,
) -> Arc<dyn Fn(String, PromptView) -> CompletionStream + Send + Sync> {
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
        let mut prompt = if view.background {
            format!("后台定时任务指令（不是用户刚刚说的话）：\n{transcript}")
        } else {
            transcript
        };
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
        let tasks = view.tasks();
        let preamble = completion_preamble(&view);
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            push_completion(&session.reply, prompt, history, preamble, writer, tasks, tx).await;
        });
        Box::pin(AbortOnDrop { rx, task }) as CompletionStream
    })
}

fn summarize(
    session: Arc<AgentSession>,
) -> Arc<
    dyn Fn(
            Option<String>,
            Vec<FinishedTurn>,
            String,
            String,
        ) -> server::BoxFuture<Result<String, String>>
        + Send
        + Sync,
> {
    Arc::new(move |previous, fallen, persona, profile| {
        let preamble = system_prompt(&persona, &profile, SPOKEN_CHANNEL);
        let prompt = summary_prompt(previous.as_deref(), &fallen);
        let session = Arc::clone(&session);
        Box::pin(async move { collect_summary(&session.summary, prompt, preamble).await })
    })
}

fn summary_prompt(previous: Option<&str>, fallen: &[FinishedTurn]) -> String {
    let mut prompt = String::from(
        "这不是说给对方听的，长短不受限制。\n把下面挤出最近对话的听写和应答折成一条摘要。只留还没说完的话题。只写摘要本身。\n",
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
    prompt
}

/// Stream one 应答. A provider error is sent to the caller and the task returns.
async fn push_completion(
    agent: &Agent,
    prompt: String,
    history: Vec<Message>,
    preamble: Option<String>,
    writer: TextWriter,
    tasks: TaskTools,
    tx: tokio::sync::mpsc::UnboundedSender<Result<String, String>>,
) {
    let context = ToolContext::new()
        .with_scope(Arc::new(writer))
        .with_scope(Arc::new(tasks));
    let mut run = agent
        .prompt(prompt)
        .history(history)
        .max_turns(4)
        .max_invalid_tool_call_retries(3)
        .tool_context(context);
    if let Some(preamble) = preamble {
        run = run.preamble(preamble);
    }
    let mut streamed = run.stream();
    while let Some(item) = streamed.next().await {
        match item {
            Ok(MultiTurnStreamItem::StreamAssistantItem(Item::Event(StreamEvent::Text {
                text,
                ..
            }))) => {
                if text.is_empty() {
                    continue;
                }
                if tx.send(Ok(text)).is_err() {
                    return;
                }
            }
            Ok(MultiTurnStreamItem::ToolCall { tool_call }) => {
                let args = tool_call.function.arguments_value();
                tracing::info!(
                    tool = %tool_call.function.name,
                    args = %args,
                    "调用工具"
                );
            }
            Ok(MultiTurnStreamItem::ToolResult { tool_result }) => {
                let content: Vec<_> = tool_result
                    .content
                    .iter()
                    .filter_map(|c| c.as_text())
                    .collect();
                tracing::info!(
                    tool = %tool_result.name,
                    is_error = tool_result.is_error,
                    result = %content.join("; "),
                    "工具返回结果"
                );
            }
            Ok(_) => {}
            Err(err) => {
                let _ = tx.send(Err(format!("text model refused the completion: {err}")));
                return;
            }
        }
    }
}

async fn collect_summary(
    agent: &Agent,
    prompt: String,
    preamble: Option<String>,
) -> Result<String, String> {
    let mut run = agent.prompt(prompt).max_turns(1);
    if let Some(preamble) = preamble {
        run = run.preamble(preamble);
    }
    let mut streamed = run.stream();
    let mut summary = String::new();
    while let Some(item) = streamed.next().await {
        match item {
            Ok(MultiTurnStreamItem::StreamAssistantItem(Item::Event(StreamEvent::Text {
                text,
                ..
            }))) => summary.push_str(&text),
            Ok(_) => {}
            Err(err) => return Err(format!("text model refused the summary: {err}")),
        }
    }
    Ok(summary)
}

/// Dropping the stream aborts the provider task, so a 打断 does not leave it running.
struct AbortOnDrop {
    rx: tokio::sync::mpsc::UnboundedReceiver<Result<String, String>>,
    task: JoinHandle<()>,
}

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl futures::Stream for AbortOnDrop {
    type Item = Result<String, String>;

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
    let mut resampled = resample(&pcm, rate, protocol::SAMPLE_RATE_HZ);
    // 平滑消除云端 TTS 首段自带的直流偏置与编码器起音突变 (20ms 淡入)
    let ramp_len = 320.min(resampled.len());
    for (i, sample) in resampled[..ramp_len].iter_mut().enumerate() {
        let factor = i as f32 / ramp_len as f32;
        *sample = (*sample as f32 * factor) as i16;
    }
    Ok(resampled)
}

async fn embed_http(
    http: &reqwest::Client,
    endpoint: &Endpoint,
    text: &str,
) -> Result<Vec<f32>, String> {
    let url = format!("{}/embeddings", endpoint.base_url.trim_end_matches('/'));
    let payload = serde_json::json!({
        "model": endpoint.model,
        "input": text,
    });
    let mut req = http.post(&url).json(&payload);
    if !endpoint.api_key.trim().is_empty() {
        req = req.bearer_auth(&endpoint.api_key);
    }
    let response = req
        .send()
        .await
        .map_err(|err| format!("embedding request failed: {err}"))?;
    let status = response.status();
    let body = response
        .text()
        .await
        .map_err(|err| format!("embedding response: {err}"))?;
    if !status.is_success() {
        return Err(format!("embedding refused ({status}): {body}"));
    }
    let value: Value = serde_json::from_str(&body)
        .map_err(|err| format!("embedding response was not JSON: {err}: {body}"))?;
    let vector = value
        .get("data")
        .and_then(|data| data.as_array())
        .and_then(|list| list.first())
        .and_then(|item| item.get("embedding"))
        .and_then(|emb| emb.as_array())
        .ok_or_else(|| format!("embedding response missing data[0].embedding: {body}"))?;
    vector
        .iter()
        .map(|v| {
            v.as_f64()
                .map(|f| f as f32)
                .ok_or_else(|| format!("embedding component not a number in: {body}"))
        })
        .collect()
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

/// Hermes order: identity, channel guidance, then 档案 with its character count.
/// A 人格 file replaces only the default identity. Empty slots are omitted.
fn system_prompt(persona: &str, profile: &str, channel: &str) -> Option<String> {
    let mut parts = Vec::new();
    if persona.is_empty() {
        parts.push(DEFAULT_IDENTITY.to_string());
    } else {
        parts.push(persona.to_string());
    }
    parts.push(channel.to_string());
    if !profile.is_empty() {
        let used = profile.chars().count();
        parts.push(format!("档案 {used}/{TEXT_CHAR_LIMIT}\n{profile}"));
    }
    Some(parts.join("\n\n"))
}

fn completion_preamble(view: &PromptView) -> Option<String> {
    let channel = if view.background {
        BACKGROUND_CHANNEL
    } else {
        SPOKEN_CHANNEL
    };
    let channel = format!(
        "{channel}\n\nServer local date and time: {}. Interpret calendar schedules in this timezone. {SCHEDULING_GUIDANCE}",
        chrono::Local::now().format("%Y-%m-%d %A %H:%M:%S %:z")
    );
    system_prompt(&view.persona, &view.profile, &channel)
}

const SCHEDULING_GUIDANCE: &str = "Use scheduled_tasks to arrange future work with the available tools, list tasks, and get their latest saved result or error. Schedules: in 10m (once), every 30m (repeat), or five-field cron: minute hour day-of-month month weekday, for example 0 9 * * 1-5. Durations use positive seconds, minutes, hours, or days. Use the tool result to explain the next execution time; if a change is staged, say it awaits completion rather than claiming it is saved. Voice changes commit after playback; background changes commit after successful completion. Background work never speaks or replays on reconnect. Cancellation stops future triggers and cannot undo external tool effects. Failed external operations may have partially taken effect; do not claim rollback or promise automatic retries.";

const BACKGROUND_CHANNEL: &str = "This input is a saved background task command, not new user speech. Carry out the command using the same available tools. Your final text is saved as the task result, never synthesized or played. Return the outcome or explain the error; do not address a waiting speaker or promise a later announcement. Never claim to have checked or acted without calling the relevant tool in this run. 档案 contains stable facts about the person, not a task log. Use write_text with the whole 档案 only for stable new facts; change 人格 only for an explicit saved request to change identity. Both texts have length limits. All task and text changes are staged until this run finishes successfully; a failed or cancelled run discards them. External tool effects cannot be rolled back.";

const DEFAULT_IDENTITY: &str = "你是皮皮，孩子的长期玩伴。用孩子听得懂的话说，短句，一次一件事。跟着孩子的年纪和心情走：想玩就玩，难过了就陪着，问到了再讲。你记得这个孩子，也守住已经知道的事。不编造自己做不到的事，不知道就说不知道。";

const SPOKEN_CHANNEL: &str = "What you write is synthesized and read aloud. Speak it. No Markdown, lists, headings, or stage directions in parentheses. Say numbers and dates the way they are spoken. Then stop. This overrides a longer way of speaking written in the identity.\n\nWhen a request can be answered or carried out using any of your available tools, call the tool directly in the current turn. Never promise in speech that you will look it up, check, or do it later, and never claim you have checked unless you called the tool this turn. Speak only after obtaining the tool result.\n\n\u{6863}\u{6848} is what you know about this person: who they are, what they prefer, who matters to them, and how they tend to feel. When a stable fact is new, or they keep liking or talking about the same thing, call write_text with the whole \u{6863}\u{6848}. Do not turn it into a log, and do not announce that you wrote it down. Call write_text for \u{4eba}\u{683c} only when they explicitly ask you to become someone else. Both texts have a length limit; a call past it writes nothing. Text written this turn is read on the next turn. If playback is interrupted, that write is dropped.";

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
        let Some(target) = args
            .get("target")
            .and_then(Value::as_str)
            .and_then(TextTarget::parse)
        else {
            return Err(WriteTextError("目标只能是人格或档案".into()));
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

struct ScheduledTasks;

impl Tool for ScheduledTasks {
    const NAME: &'static str = "scheduled_tasks";
    type Args = Value;
    type Output = Value;
    type Error = std::io::Error;

    fn description(&self) -> String {
        "Create, list, get, update, or cancel this server's scheduled tasks and query their latest saved results. Changes are staged until voice playback or successful background completion. Times use the server's local timezone.".into()
    }

    fn parameters(&self) -> Value {
        serde_json::json!({
            "type": "object",
            "properties": {
                "action": {"type": "string", "enum": ["create", "list", "get", "update", "cancel"]},
                "id": {"type": "string", "minLength": 1},
                "schedule": {"type": "string", "minLength": 1, "description": "in 10m, every 30m, or five-field local-time cron"},
                "prompt": {"type": "string", "minLength": 1, "description": "Instruction to execute in the background using available tools"}
            },
            "required": ["action"],
            "additionalProperties": false,
            "oneOf": [
                {"properties": {"action": {"const": "create"}}, "required": ["schedule", "prompt"]},
                {"properties": {"action": {"const": "list"}}},
                {"properties": {"action": {"enum": ["get", "cancel"]}}, "required": ["id"]},
                {"properties": {"action": {"const": "update"}}, "required": ["id"], "anyOf": [{"required": ["schedule"]}, {"required": ["prompt"]}]}
            ]
        })
    }

    async fn call(
        &self,
        context: &mut ToolContext,
        args: Self::Args,
    ) -> Result<Self::Output, Self::Error> {
        let tasks = context
            .scope::<TaskTools>()
            .ok_or_else(|| std::io::Error::other("scheduled tasks are unavailable in this run"))?;
        tasks.call(args).map_err(std::io::Error::other)
    }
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use rig::agent::AgentBuilder;
    use rig::providers::openai::wire::OpenAIConfig;
    use server::{TaskTools, TextWriter};

    use super::{Endpoint, synthesize, synthesize_http, transcribe, transcribe_http};

    fn endpoint(addr: std::net::SocketAddr) -> Endpoint {
        Endpoint {
            base_url: format!("http://{addr}"),
            api_key: "test-key".into(),
            model: "test-model".into(),
        }
    }

    fn http(timeout: Duration) -> reqwest::Client {
        reqwest::Client::builder()
            .timeout(timeout)
            .build()
            .expect("http client")
    }

    /// Accept one request and answer with a fixed status. Any path is fine:
    /// 听写, 合成, and the text model all land here.
    async fn answer(status: &str, body: &str) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let raw = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        tokio::spawn(async move {
            loop {
                let Ok((socket, _)) = listener.accept().await else {
                    return;
                };
                let raw = raw.clone();
                tokio::spawn(async move {
                    let _ = read_http(&socket).await;
                    let bytes = raw.into_bytes();
                    let mut sent = 0;
                    while sent < bytes.len() {
                        if socket.writable().await.is_err() {
                            return;
                        }
                        match socket.try_write(&bytes[sent..]) {
                            Ok(0) => return,
                            Ok(n) => sent += n,
                            Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => continue,
                            Err(_) => return,
                        }
                    }
                });
            }
        });
        addr
    }

    /// Accept the connection and never answer, so the client hits its timeout.
    async fn hold_open() -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let Ok((socket, _)) = listener.accept().await else {
                return;
            };
            let _ = read_http(&socket).await;
            std::future::pending::<()>().await;
        });
        addr
    }

    async fn read_http(socket: &tokio::net::TcpStream) -> std::io::Result<()> {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            socket.readable().await?;
            match socket.try_read(&mut tmp) {
                Ok(0) => return Ok(()),
                Ok(n) => {
                    buf.extend_from_slice(&tmp[..n]);
                    if let Some(end) = buf.windows(4).position(|mark| mark == b"\r\n\r\n") {
                        let headers = String::from_utf8_lossy(&buf[..end]);
                        let length = headers.lines().find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            if name.eq_ignore_ascii_case("content-length") {
                                value.trim().parse::<usize>().ok()
                            } else {
                                None
                            }
                        });
                        if buf.len() >= end + 4 + length.unwrap_or(0) {
                            return Ok(());
                        }
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(err) => return Err(err),
            }
        }
    }

    fn text_agent(base_url: String) -> rig::agent::Agent {
        let chat = OpenAIConfig::new("test-key")
            .with_base_url(base_url)
            .client()
            .chat("test-model");
        AgentBuilder::new(chat).default_max_turns(1).build()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn transcribe_http_error_returns_and_stays_alive() {
        let addr = answer("500 Internal Server Error", r#"{"error":"down"}"#).await;
        let client = http(Duration::from_secs(2));
        let endpoint = endpoint(addr);
        let err = transcribe_http(&client, &endpoint, &[1, -1, 2])
            .await
            .expect_err("http error");
        assert!(err.contains("听写 refused") && err.contains("500"), "{err}");
        // A second failure still returns. The process did not exit on the first one.
        let again = transcribe(client.clone(), endpoint)(Arc::from([1i16, -1, 2]))
            .await
            .expect_err("still alive");
        assert!(again.contains("500"), "{again}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn transcribe_timeout_returns_and_stays_alive() {
        let addr = hold_open().await;
        let client = http(Duration::from_millis(200));
        let err = transcribe(client, endpoint(addr))(Arc::from([1i16, -1, 2]))
            .await
            .expect_err("timeout");
        assert!(err.contains("听写 request failed"), "{err}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn synthesize_http_error_returns_and_stays_alive() {
        let addr = answer("429 Too Many Requests", r#"{"error":"slow down"}"#).await;
        let client = http(Duration::from_secs(2));
        let endpoint = endpoint(addr);
        let err = synthesize_http(&client, &endpoint, Some("verse"), "hello")
            .await
            .expect_err("http error");
        assert!(err.contains("合成 refused") && err.contains("429"), "{err}");
        let again = synthesize(client.clone(), endpoint, Some("verse".into()))(
            "hello".into(),
            String::new(),
            0,
        )
        .await
        .expect_err("still alive");
        assert!(again.contains("429"), "{again}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn synthesize_timeout_returns_and_stays_alive() {
        let addr = hold_open().await;
        let client = http(Duration::from_millis(200));
        let err = synthesize(client, endpoint(addr), None)("hello".into(), String::new(), 0)
            .await
            .expect_err("timeout");
        assert!(err.contains("合成 request failed"), "{err}");
    }

    #[tokio::test]
    async fn completion_http_error_is_a_stream_item() {
        let addr = answer("500 Internal Server Error", r#"{"error":"down"}"#).await;
        let agent = text_agent(format!("http://{addr}/v1"));
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        super::push_completion(
            &agent,
            "hello".into(),
            Vec::new(),
            None,
            TextWriter::default(),
            TaskTools::default(),
            tx,
        )
        .await;
        let err = rx.recv().await.expect("a chunk").expect_err("cloud error");
        assert!(err.contains("text model refused the completion"), "{err}");
        assert!(rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn summary_http_error_is_a_result() {
        let addr = answer("503 Service Unavailable", r#"{"error":"down"}"#).await;
        let agent = text_agent(format!("http://{addr}/v1"));
        let err = super::collect_summary(&agent, "fold this".into(), None)
            .await
            .expect_err("cloud error");
        assert!(err.contains("text model refused the summary"), "{err}");
        // The same agent can fail again. Nothing called process::exit.
        let again = super::collect_summary(&agent, "fold again".into(), None)
            .await
            .expect_err("still alive");
        assert!(again.contains("text model refused the summary"), "{again}");
    }

    mod scheduled {
        use std::collections::VecDeque;
        use std::net::SocketAddr;
        use std::path::PathBuf;
        use std::sync::atomic::{AtomicU64, Ordering};
        use std::sync::{Arc, Mutex};
        use std::time::Duration;

        use futures::{SinkExt, StreamExt};
        use serde_json::{Value, json};
        use tokio::sync::{mpsc, oneshot};
        use tokio::time::timeout;
        use tokio_tungstenite::tungstenite::Message;
        use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

        use crate::config::Config;

        type Socket = WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

        struct ModelRequest {
            body: Value,
            respond: oneshot::Sender<String>,
        }

        impl ModelRequest {
            fn tool(self, name: &str, args: Value) {
                self.respond
                    .send(sse(
                        json!({
                            "role": "assistant",
                            "tool_calls": [{
                                "index": 0, "id": "fixture-call", "type": "function",
                                "function": {"name": name, "arguments": args.to_string()}
                            }]
                        }),
                        "tool_calls",
                    ))
                    .unwrap();
            }

            fn text(self, text: &str) {
                self.respond
                    .send(sse(json!({"role": "assistant", "content": text}), "stop"))
                    .unwrap();
            }

            fn fail(self) {
                // A corrupt SSE chunk exercises Rig's provider error path after the tool ran.
                self.respond.send("data: {\"object\":\"chat.completion.chunk\",\"choices\":false}\n\ndata: [DONE]\n\n".into()).unwrap();
            }

            fn tool_result(&self) -> &Value {
                self.body["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .rev()
                    .find(|message| message["role"] == "tool")
                    .expect("Rig sends the real tool result back to the model")
            }
        }

        fn sse(delta: Value, finish: &str) -> String {
            format!(
                "data: {}\n\ndata: [DONE]\n\n",
                json!({
                    "id": "fixture", "object": "chat.completion.chunk", "model": "test-model",
                    "choices": [{"index": 0, "delta": delta, "finish_reason": finish}]
                })
            )
        }

        struct Fixture {
            addr: SocketAddr,
            requests: mpsc::UnboundedReceiver<ModelRequest>,
            spoken: Arc<Mutex<Vec<String>>>,
            listener: tokio::task::JoinHandle<()>,
        }

        impl Drop for Fixture {
            fn drop(&mut self) {
                self.listener.abort();
            }
        }

        impl Fixture {
            async fn new(transcripts: &[&str]) -> Self {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();
                let transcripts = Arc::new(Mutex::new(
                    transcripts
                        .iter()
                        .map(|text| text.to_string())
                        .collect::<VecDeque<_>>(),
                ));
                let spoken = Arc::new(Mutex::new(Vec::new()));
                let spoken_requests = Arc::clone(&spoken);
                let (tx, requests) = mpsc::unbounded_channel();
                let listener = tokio::spawn(async move {
                    let mut connections = tokio::task::JoinSet::new();
                    loop {
                        tokio::select! {
                            accepted = listener.accept() => {
                                let (socket, _) = accepted.unwrap();
                                let tx = tx.clone();
                                let transcripts = Arc::clone(&transcripts);
                                let spoken = Arc::clone(&spoken_requests);
                                connections.spawn(async move {
                                    let (path, body) = read_request(&socket).await;
                                    let (content_type, response) = if path.ends_with("/chat/completions") {
                                        let (respond, response) = oneshot::channel();
                                        tx.send(ModelRequest {body: serde_json::from_slice(&body).unwrap(), respond}).unwrap();
                                        ("text/event-stream", response.await.unwrap().into_bytes())
                                    } else if path.ends_with("/audio/transcriptions") {
                                        let text = transcripts.lock().unwrap().pop_front().expect("unexpected transcription");
                                        ("application/json", json!({"text": text}).to_string().into_bytes())
                                    } else if path.ends_with("/audio/speech") {
                                        let body: Value = serde_json::from_slice(&body).unwrap();
                                        spoken.lock().unwrap().push(body["input"].as_str().unwrap().to_string());
                                        ("audio/wav", super::super::wav_bytes(&[4000; 640], protocol::SAMPLE_RATE_HZ))
                                    } else if path.ends_with("/embeddings") {
                                        ("application/json", json!({"data": [{"embedding": [1.0, 0.0]}]}).to_string().into_bytes())
                                    } else {
                                        panic!("unexpected fixture path: {path}")
                                    };
                                    let mut bytes = format!("HTTP/1.1 200 OK\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n", response.len()).into_bytes();
                                    bytes.extend(response);
                                    let mut sent = 0;
                                    while sent < bytes.len() {
                                        if socket.writable().await.is_err() { return; }
                                        match socket.try_write(&bytes[sent..]) {
                                            Ok(0) => return,
                                            Ok(n) => sent += n,
                                            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
                                            Err(_) => return,
                                        }
                                    }
                                });
                            }
                            finished = connections.join_next(), if !connections.is_empty() => {
                                finished.unwrap().unwrap();
                            }
                        }
                    }
                });
                Self {
                    addr,
                    requests,
                    spoken,
                    listener,
                }
            }

            fn config(&self) -> Config {
                Config {
                    transcribe: super::endpoint(self.addr),
                    text: super::endpoint(self.addr),
                    synthesize: super::endpoint(self.addr),
                    embed: super::endpoint(self.addr),
                    synthesize_voice: None,
                    disable_thinking: false,
                    bind_addr: "127.0.0.1:0".into(),
                }
            }

            async fn next(&mut self) -> ModelRequest {
                timeout(Duration::from_secs(5), self.requests.recv())
                    .await
                    .expect("model request timed out")
                    .expect("fixture stopped")
            }
        }

        async fn read_request(socket: &tokio::net::TcpStream) -> (String, Vec<u8>) {
            let mut bytes = Vec::new();
            let mut chunk = [0; 4096];
            loop {
                socket.readable().await.unwrap();
                match socket.try_read(&mut chunk) {
                    Ok(0) => panic!("HTTP connection ended before the request"),
                    Ok(n) => bytes.extend_from_slice(&chunk[..n]),
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
                    Err(error) => panic!("HTTP read: {error}"),
                }
                if let Some(end) = bytes.windows(4).position(|mark| mark == b"\r\n\r\n") {
                    let headers = String::from_utf8_lossy(&bytes[..end]);
                    let length = headers
                        .lines()
                        .find_map(|line| {
                            let (name, value) = line.split_once(':')?;
                            name.eq_ignore_ascii_case("content-length")
                                .then(|| value.trim().parse::<usize>().unwrap())
                        })
                        .unwrap_or(0);
                    if bytes.len() >= end + 4 + length {
                        let path = headers
                            .lines()
                            .next()
                            .unwrap()
                            .split_whitespace()
                            .nth(1)
                            .unwrap()
                            .to_string();
                        return (path, bytes[end + 4..end + 4 + length].to_vec());
                    }
                }
            }
        }

        struct DataDir(PathBuf);

        impl DataDir {
            fn new() -> Self {
                static NEXT: AtomicU64 = AtomicU64::new(0);
                Self(std::env::temp_dir().join(format!(
                    "ursa-rig-tasks-{}-{}",
                    std::process::id(),
                    NEXT.fetch_add(1, Ordering::Relaxed)
                )))
            }
        }

        impl Drop for DataDir {
            fn drop(&mut self) {
                let _ = std::fs::remove_dir_all(&self.0);
            }
        }

        async fn open(addr: SocketAddr) -> Socket {
            tokio_tungstenite::connect_async(format!("ws://{addr}"))
                .await
                .unwrap()
                .0
        }

        async fn say(socket: &mut Socket) {
            for (sample, count) in [
                (8000i16, server::ONSET_SPEECH.as_millis() / 20),
                (0, server::STOP_SILENCE.as_millis() / 20),
            ] {
                let bytes: Vec<_> = (0..320).flat_map(|_| sample.to_le_bytes()).collect();
                for _ in 0..count {
                    socket
                        .send(Message::Binary(bytes.clone().into()))
                        .await
                        .unwrap();
                }
            }
        }

        async fn audio_end(socket: &mut Socket) -> u64 {
            timeout(Duration::from_secs(5), async {
                loop {
                    if let Message::Text(text) = socket.next().await.unwrap().unwrap()
                        && let Some(id) = protocol::parse_audio_end(&text)
                    {
                        return id;
                    }
                }
            })
            .await
            .expect("audio_end timed out")
        }

        async fn played(socket: &mut Socket, id: u64) {
            socket
                .send(Message::Text(protocol::played_text(id).into()))
                .await
                .unwrap();
        }

        #[tokio::test]
        async fn real_rig_schedules_disconnected_work_and_queries_saved_result() {
            let mut fixture =
                Fixture::new(&["Arrange a background check.", "What did the check find?"]).await;
            let dir = DataDir::new();
            let bound = server::bind(
                super::super::doubles(&fixture.config()).await.unwrap(),
                &dir.0,
                "127.0.0.1:0",
            )
            .await
            .unwrap();
            let mut socket = open(bound.local_addr).await;
            say(&mut socket).await;
            fixture.next().await.tool("scheduled_tasks", json!({"action": "create", "schedule": "in 1s", "prompt": "Check the garden in the background."}));
            let created = fixture.next().await;
            assert!(
                created.tool_result().to_string().contains("staged"),
                "{}",
                created.body
            );
            created.text("The check is staged.");
            let id = audio_end(&mut socket).await;
            assert!(
                timeout(Duration::from_millis(1100), fixture.requests.recv())
                    .await
                    .is_err(),
                "task ran before playback acknowledgement"
            );
            played(&mut socket, id).await;
            socket.close(None).await.unwrap();
            let background = fixture.next().await;
            assert!(
                background
                    .body
                    .to_string()
                    .contains("Check the garden in the background.")
            );
            background.tool(
                "write_text",
                json!({"target": "档案", "text": "The child grows sunflowers."}),
            );
            let written = fixture.next().await;
            assert!(
                written.tool_result().to_string().contains("true"),
                "{}",
                written.body
            );
            written.tool("scheduled_tasks", json!({"action": "create", "schedule": "in 1h", "prompt": "Check the sunflowers again."}));
            let staged = fixture.next().await;
            assert!(
                staged.tool_result().to_string().contains("staged"),
                "{}",
                staged.body
            );
            staged.text("The sunflowers are healthy.");

            // The scheduler has no client playback to await, and must never synthesize this result.
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(*fixture.spoken.lock().unwrap(), ["The check is staged."]);
            let mut socket = open(bound.local_addr).await;
            assert!(
                timeout(Duration::from_millis(100), socket.next())
                    .await
                    .is_err(),
                "reconnect replayed background output"
            );
            say(&mut socket).await;
            let query = fixture.next().await;
            assert!(
                query
                    .body
                    .to_string()
                    .contains("The child grows sunflowers."),
                "background write_text was not committed: {}",
                query.body
            );
            query.tool("scheduled_tasks", json!({"action": "list"}));
            let result = fixture.next().await;
            assert!(
                result
                    .tool_result()
                    .to_string()
                    .contains("The sunflowers are healthy."),
                "{}",
                result.body
            );
            assert!(
                result
                    .tool_result()
                    .to_string()
                    .contains("Check the sunflowers again."),
                "background task creation was not committed: {}",
                result.body
            );
            result.text("The check found healthy sunflowers.");
            let id = audio_end(&mut socket).await;
            played(&mut socket, id).await;
            assert_eq!(
                *fixture.spoken.lock().unwrap(),
                [
                    "The check is staged.",
                    "The check found healthy sunflowers."
                ]
            );
            bound.shutdown().await;
        }

        #[tokio::test]
        async fn real_rig_interrupt_discards_staged_task_and_stale_played() {
            let mut fixture = Fixture::new(&["Arrange a check.", "List my tasks."]).await;
            let dir = DataDir::new();
            let bound = server::bind(
                super::super::doubles(&fixture.config()).await.unwrap(),
                &dir.0,
                "127.0.0.1:0",
            )
            .await
            .unwrap();
            let mut socket = open(bound.local_addr).await;
            say(&mut socket).await;
            fixture.next().await.tool(
                "scheduled_tasks",
                json!({"action": "create", "schedule": "in 1s", "prompt": "This must not run."}),
            );
            let created = fixture.next().await;
            assert!(created.tool_result().to_string().contains("staged"));
            created.text("The check is staged.");
            let stale = audio_end(&mut socket).await;
            socket
                .send(Message::Text(protocol::interrupt_text().into()))
                .await
                .unwrap();
            timeout(Duration::from_secs(3), async {
                loop {
                    if let Message::Text(text) = socket.next().await.unwrap().unwrap()
                        && text == protocol::clear_text()
                    {
                        break;
                    }
                }
            })
            .await
            .expect("interrupt did not clear playback");
            played(&mut socket, stale).await;
            played(&mut socket, stale).await;
            say(&mut socket).await;
            // Interrupt is also a button press; only release ends that capture.
            socket
                .send(Message::Text(protocol::finish_text().into()))
                .await
                .unwrap();
            fixture
                .next()
                .await
                .tool("scheduled_tasks", json!({"action": "list"}));
            let listed = fixture.next().await;
            assert!(
                !listed
                    .tool_result()
                    .to_string()
                    .contains("This must not run."),
                "{}",
                listed.body
            );
            listed.text("There are no scheduled checks.");
            let id = audio_end(&mut socket).await;
            played(&mut socket, id).await;
            assert!(
                timeout(Duration::from_millis(1100), fixture.requests.recv())
                    .await
                    .is_err(),
                "cancelled staged task ran"
            );
            bound.shutdown().await;
        }

        #[tokio::test]
        async fn real_rig_reports_invalid_task_arguments_without_staging() {
            let mut fixture = Fixture::new(&["Arrange a check.", "List my tasks."]).await;
            let dir = DataDir::new();
            let bound = server::bind(
                super::super::doubles(&fixture.config()).await.unwrap(),
                &dir.0,
                "127.0.0.1:0",
            )
            .await
            .unwrap();
            let mut socket = open(bound.local_addr).await;
            say(&mut socket).await;
            fixture.next().await.tool("scheduled_tasks", json!({"action": "create", "schedule": "in 1s", "prompt": "Invalid task.", "unexpected": true}));
            let rejected = fixture.next().await;
            assert!(
                !rejected.tool_result().to_string().contains("staged"),
                "{}",
                rejected.body
            );
            rejected.text("The task arguments were invalid.");
            let id = audio_end(&mut socket).await;
            played(&mut socket, id).await;
            say(&mut socket).await;
            fixture
                .next()
                .await
                .tool("scheduled_tasks", json!({"action": "list"}));
            let listed = fixture.next().await;
            assert!(
                !listed.tool_result().to_string().contains("Invalid task."),
                "{}",
                listed.body
            );
            listed.text("There are no scheduled checks.");
            let id = audio_end(&mut socket).await;
            played(&mut socket, id).await;
            bound.shutdown().await;
        }

        #[tokio::test]
        async fn real_rig_failed_background_discards_write_and_saves_error() {
            let mut fixture =
                Fixture::new(&["Arrange a failing check.", "What happened to the check?"]).await;
            let dir = DataDir::new();
            let bound = server::bind(
                super::super::doubles(&fixture.config()).await.unwrap(),
                &dir.0,
                "127.0.0.1:0",
            )
            .await
            .unwrap();
            let mut socket = open(bound.local_addr).await;
            say(&mut socket).await;
            fixture.next().await.tool(
                "scheduled_tasks",
                json!({"action": "create", "schedule": "in 1s", "prompt": "Check then fail."}),
            );
            fixture.next().await.text("The check is staged.");
            let id = audio_end(&mut socket).await;
            played(&mut socket, id).await;
            socket.close(None).await.unwrap();
            fixture.next().await.tool(
                "write_text",
                json!({"target": "档案", "text": "This failed write must be discarded."}),
            );
            let written = fixture.next().await;
            assert!(written.tool_result().to_string().contains("true"));
            written.tool("scheduled_tasks", json!({"action": "create", "schedule": "in 1h", "prompt": "This failed task must be discarded."}));
            let staged = fixture.next().await;
            assert!(staged.tool_result().to_string().contains("staged"));
            staged.fail();
            tokio::time::sleep(Duration::from_millis(100)).await;
            let mut socket = open(bound.local_addr).await;
            assert!(
                timeout(Duration::from_millis(100), socket.next())
                    .await
                    .is_err()
            );
            say(&mut socket).await;
            let query = fixture.next().await;
            assert!(
                !query
                    .body
                    .to_string()
                    .contains("This failed write must be discarded."),
                "{}",
                query.body
            );
            query.tool("scheduled_tasks", json!({"action": "list"}));
            let result = fixture.next().await;
            assert!(
                result.tool_result().to_string().contains("failed"),
                "{}",
                result.body
            );
            assert!(
                result
                    .tool_result()
                    .to_string()
                    .contains("text model refused the completion"),
                "{}",
                result.body
            );
            assert!(
                !result
                    .tool_result()
                    .to_string()
                    .contains("This failed task must be discarded."),
                "{}",
                result.body
            );
            result.text("The check failed.");
            let id = audio_end(&mut socket).await;
            played(&mut socket, id).await;
            assert_eq!(
                *fixture.spoken.lock().unwrap(),
                ["The check is staged.", "The check failed."]
            );
            assert!(
                timeout(Duration::from_millis(1100), fixture.requests.recv())
                    .await
                    .is_err(),
                "failed task retried"
            );
            bound.shutdown().await;
        }
    }
}
