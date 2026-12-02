use std::{
    path::Path,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
};

use axum::{
    Json, Router,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use futures::{SinkExt, StreamExt};
use protocol::voice::DownlinkAudio;
use rig::{
    AgentBuilder,
    http_client::ReqwestClient,
    providers::openai::wire::OpenAIConfig,
    tool::{DynamicTool, ToolOutput, rmcp::McpClientHandler, server::ToolServer},
};
use rmcp::{model::ClientConfig, transport::StreamableHttpClientTransport};
use serde_json::{Value, json};
use server::{
    agent::scheduled_tasks::ScheduleClock,
    agent::{Agent, ConversationId, Reply, SpokenTurn},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    sync::{Notify, mpsc, oneshot},
    task::JoinHandle,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{Message, client::IntoClientRequest},
};
use tokio_util::sync::CancellationToken;

#[path = "../support/asr_ws.rs"]
mod asr_ws;
#[path = "../support/tts_ws.rs"]
mod tts_ws;

pub const HANDOFF: &str = "Investigate the station's historical readings in the background.";
pub const LOOKUP: &str = "What did subagent one report?";
pub const CANCEL: &str = "Stop subagent one now.";
pub const ANNOUNCE: &str = "In ten seconds, remind me of the archived station reading.";
pub const ANNOUNCE_SECOND: &str = "In twenty seconds, announce tomorrow's station forecast.";
pub const RECORD: &str = "In five seconds, save the current station reading quietly.";
pub const ANNOUNCE_INTERVAL: &str = "Every ten seconds, announce the current station reading.";
pub const EDIT_SCHEDULE: &str = "For scheduled task one, check the north station instead.";
pub const SCHEDULE_RESULTS: &str = "Look up the recent executions of scheduled task one.";
pub const ANNOUNCE_THIRD: &str = "In thirty seconds, announce the current station reading.";

pub struct Fixture {
    directory: tempfile::TempDir,
    address: String,
    asr: asr_ws::Fixture,
    tts: tts_ws::Fixture,
    pub models: mpsc::UnboundedReceiver<Request>,
    pub calls: mpsc::UnboundedReceiver<Request>,
    pub speech: mpsc::UnboundedReceiver<String>,
    mcp_call_count: Arc<AtomicUsize>,
    _server: AbortOnDrop,
}

struct AbortOnDrop(JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl Fixture {
    pub async fn start() -> Self {
        Self::start_with_speech_gate(None).await
    }

    pub async fn start_with_speech_gate(gate: Option<(&'static str, Arc<Notify>)>) -> Self {
        let (model_tx, models) = mpsc::unbounded_channel();
        let (mcp_tx, calls) = mpsc::unbounded_channel();
        let mcp_call_count = Arc::new(AtomicUsize::new(0));
        let count = mcp_call_count.clone();
        let (speech_tx, speech) = mpsc::unbounded_channel();
        let gate = Mutex::new(gate);
        let tts = tts_ws::Fixture::start(
            move |_, text| speech_tx.send(text.to_owned()).is_ok(),
            move |text| tts_ws::Reply {
                pcm: vec![1, 0, 2, 0],
                tail: gate
                    .lock()
                    .expect("speech gate lock poisoned")
                    .take_if(|(gated_text, _)| *gated_text == text)
                    .map(|(_, release)| tts_ws::Tail { release, pcm: None }),
            },
        )
        .await;
        let asr = asr_ws::Fixture::start(transcribe).await;
        let app = Router::new()
            .route(
                "/chat/completions",
                post(move |Json(body)| model(model_tx.clone(), body)),
            )
            .route(
                "/mcp",
                post(move |Json(body)| mcp(mcp_tx.clone(), count.clone(), body)),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            directory: tempfile::tempdir().unwrap(),
            address,
            asr,
            tts,
            models,
            calls,
            speech,
            mcp_call_count,
            _server: AbortOnDrop(server),
        }
    }

    #[allow(dead_code)] // Used by the MCP receipt restart tests.
    pub fn mcp_call_count(&self) -> usize {
        self.mcp_call_count.load(Ordering::Relaxed)
    }

    pub fn data(&self) -> &Path {
        self.directory.path()
    }

    pub fn transcription_url(&self) -> &str {
        &self.asr.url
    }

    pub fn synthesis_url(&self) -> &str {
        &self.tts.url
    }

    pub async fn agent(&self) -> Agent {
        self.start_agent(None).await
    }

    pub async fn start_agent(&self, clock: Option<Arc<dyn ScheduleClock>>) -> Agent {
        let tools = ToolServer::new().run();
        tools.add_dynamic_tool(DynamicTool::new(
            "fixture_profile_update".try_into().unwrap(),
            "Foreground-only profile management fixture",
            json!({"type":"object"}),
            |_| Box::pin(async { Ok(ToolOutput::text("fixture profile updated")) }),
        ));
        let mcp = McpClientHandler::new(ClientConfig::default(), tools.clone())
            .connect(StreamableHttpClientTransport::from_uri(format!(
                "{}/mcp",
                self.address
            )))
            .await
            .unwrap();
        let client = OpenAIConfig::new("fixture")
            .with_base_url(&self.address)
            .connect(ReqwestClient::default());
        let model = client.chat("fixture").erase();
        let rig = AgentBuilder::new(model.clone())
            .tool_server_handle(tools)
            .build();
        let embedding = client.embedding("fixture", None).erase();
        match clock {
            Some(clock) => Agent::start_with_schedule_clock(
                rig,
                model,
                embedding,
                self.data(),
                Some(mcp),
                clock,
            ),
            None => Agent::start(rig, model, embedding, self.data(), Some(mcp)),
        }
        .unwrap()
    }

    pub async fn voice(&self, binary: &str) -> (Child, String) {
        self.spawn_voice(binary, Stdio::null()).await
    }

    #[allow(dead_code)] // Used by #33 tests that inspect server stderr logs.
    pub async fn voice_with_stderr(&self, binary: &str) -> (Child, String) {
        self.spawn_voice(binary, Stdio::piped()).await
    }

    async fn spawn_voice(&self, binary: &str, stderr: Stdio) -> (Child, String) {
        let mut cmd = Command::new(binary);
        cmd.current_dir(self.data())
            .env_clear()
            .env("URSA_PROVIDER_TEST_API_KEY", "fixture")
            .env("URSA_PROVIDER_TEST_ASR_API_KEY", "fixture")
            .env("URSA_PROVIDER_TEST_ASR_KIND", "volc_agent_plan")
            .env("URSA_PROVIDER_TEST_TTS_API_KEY", "fixture")
            .env("URSA_PROVIDER_TEST_TTS_KIND", "volc_agent_plan")
            .env("URSA_TEXT_PROVIDER", "test")
            .env("URSA_TEXT_BASE_URL", &self.address)
            .env("URSA_TEXT_MODEL", "fixture")
            .env("URSA_TRANSCRIBE_PROVIDER", "test_asr")
            .env("URSA_TRANSCRIBE_BASE_URL", self.transcription_url())
            .env("URSA_TRANSCRIBE_MODEL", "fixture")
            .env("URSA_SYNTHESIZE_PROVIDER", "test_tts")
            .env("URSA_SYNTHESIZE_BASE_URL", self.synthesis_url())
            .env("URSA_SYNTHESIZE_MODEL", "fixture")
            .env("URSA_MCP_URL", format!("{}/mcp", self.address))
            .env("URSA_BIND_ADDR", "127.0.0.1:0")
            .env("URSA_DATA_DIR", self.data())
            .stdout(Stdio::piped())
            .stderr(stderr)
            .kill_on_drop(true);
        let mut child = cmd.spawn().unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let address = lines.next_line().await.unwrap().expect("listening address");
        (child, address)
    }
}

pub struct Request {
    pub body: Value,
    answer: oneshot::Sender<Value>,
}

impl Request {
    pub fn answer(self, value: Value) {
        self.answer.send(value).unwrap();
    }

    pub fn respond_late(self, value: Value) {
        let _ = self.answer.send(value);
    }

    pub fn offer(&self, expected: &str) {
        assert!(
            self.body["tools"]
                .as_array()
                .unwrap()
                .iter()
                .any(|tool| tool["function"]["name"] == expected),
            "missing {expected} in {}",
            self.body["tools"]
        );
    }

    pub fn tool_reply(&self, expected: &str) -> Value {
        let content = &self.body["messages"].as_array().unwrap().last().unwrap()["content"];
        let text = content
            .as_str()
            .unwrap_or_else(|| content[0]["text"].as_str().unwrap());
        assert!(text.contains(expected), "expected {expected} in {text}");
        serde_json::from_str(text).unwrap()
    }
}

pub fn tool(name: &str, arguments: Value) -> Value {
    json!({"type":"function", "function":{"name":name,"arguments":arguments.to_string()}})
}

pub fn handoff() -> Value {
    handoff_with_unknown(json!([]))
}

pub fn handoff_with_unknown(unknown_operations: Value) -> Value {
    tool(
        "task",
        json!({
            "goal":"Investigate the station history",
            "verified_facts":["The current reading is 17"],
            "remaining_work":"Check the archived readings",
            "unknown_operations":unknown_operations,
        }),
    )
}

async fn exchange(events: mpsc::UnboundedSender<Request>, body: Value) -> Option<Value> {
    let (answer, reply) = oneshot::channel();
    events.send(Request { body, answer }).unwrap();
    reply.await.ok()
}

#[path = "../support/profile.rs"]
mod profile;

async fn model(events: mpsc::UnboundedSender<Request>, request: Value) -> Response {
    if let Some(response) = profile::no_profile_edits(&request) {
        return response;
    }
    let stream = request["stream"] == true;
    let Some(mut response) = exchange(events, request).await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    let finish = if let Some(calls) = response["tool_calls"].as_array_mut() {
        for (i, call) in calls.iter_mut().enumerate() {
            call["id"] = json!(format!("call_{i}"));
            if stream {
                call["index"] = json!(i);
            }
        }
        "tool_calls"
    } else {
        "stop"
    };
    response["role"] = json!("assistant");
    if !stream {
        return Json(
            json!({"id":"fixture","object":"chat.completion","created":1,"model":"fixture",
            "choices":[{"index":0,"message":response,"finish_reason":finish}]}),
        )
        .into_response();
    }
    let chunk = |delta: Value, reason: Option<&str>| {
        format!(
            "data: {}\n\n",
            json!({"id":"fixture","object":"chat.completion.chunk","created":1,
            "model":"fixture","choices":[{"index":0,"delta":delta,"finish_reason":reason}]})
        )
    };
    (
        [("content-type", "text/event-stream")],
        format!(
            "{}{}data: [DONE]\n\n",
            chunk(response, None),
            chunk(json!({}), Some(finish))
        ),
    )
        .into_response()
}

async fn mcp(
    events: mpsc::UnboundedSender<Request>,
    count: Arc<AtomicUsize>,
    request: Value,
) -> Response {
    let result = match request["method"].as_str().unwrap() {
        "initialize" => json!({"protocolVersion":request["params"]["protocolVersion"],
            "capabilities":{"tools":{}}, "serverInfo":{"name":"station-fixture","version":"1"}}),
        "notifications/initialized" | "notifications/cancelled" => {
            return StatusCode::ACCEPTED.into_response();
        }
        "tools/list" => {
            json!({"tools":[{"name":"station_reading","description":"Read a local fixture station",
            "inputSchema":{"type":"object","properties":{"station":{"type":"string"}},"required":["station"]}}]})
        }
        "tools/call" => {
            count.fetch_add(1, Ordering::Relaxed);
            let Some(value) = exchange(events, request["params"].clone()).await else {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            };
            if value.is_null() {
                return StatusCode::BAD_GATEWAY.into_response();
            }
            if value.is_object() {
                value
            } else {
                json!({"content":[{"type":"text","text":value}],"isError":false})
            }
        }
        other => panic!("unexpected MCP method {other}"),
    };
    Json(json!({"jsonrpc":"2.0","id":request["id"],"result":result})).into_response()
}

fn transcribe(pcm: &[u8]) -> &'static str {
    let [sample, 0] = pcm else {
        panic!("unexpected PCM {pcm:?}");
    };
    match sample {
        1 => HANDOFF,
        2 => LOOKUP,
        3 => CANCEL,
        4 => "I'm still waiting for that archived station reading.",
        5 => "For that same archive, also check the timestamp of the reading.",
        6 => "Forget the archive. I only want tomorrow's station forecast now.",
        7 => "What is two plus two?",
        8 => "What did subagent two report?",
        9 => ANNOUNCE,
        10 => ANNOUNCE_SECOND,
        11 => RECORD,
        12 => ANNOUNCE_INTERVAL,
        13 => EDIT_SCHEDULE,
        14 => SCHEDULE_RESULTS,
        15 => "Look up the recent executions of scheduled task two.",
        16 => "Drop tomorrow's forecast. For that same archive, also check the timestamp.",
        17 => ANNOUNCE_THIRD,
        _ => panic!("unexpected PCM sample {sample}"),
    }
}

pub async fn ask(agent: &Agent, text: &str, cancel: CancellationToken) -> mpsc::Receiver<Reply> {
    agent
        .ask(SpokenTurn::new(
            ConversationId::default(),
            text,
            vec![],
            cancel,
        ))
        .await
        .unwrap()
}

pub async fn segment(replies: &mut mpsc::Receiver<Reply>) -> String {
    let mut segment = String::new();
    loop {
        match replies.recv().await {
            Some(Reply::Segment { text, .. }) => segment.push_str(&text),
            Some(Reply::SegmentEnd) => return segment,
            Some(Reply::Background(_)) => panic!("Standalone Agent emitted an automatic result"),
            Some(Reply::Failed) => panic!("Agent reply failed"),
            None => panic!("Agent closed before ending the segment"),
        }
    }
}

pub struct Device(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Device {
    pub async fn connect(address: &str) -> Self {
        Self::connect_request(address).await
    }

    pub async fn connect_request(request: impl IntoClientRequest + Unpin) -> Self {
        Self(tokio_tungstenite::connect_async(request).await.unwrap().0)
    }

    pub async fn send(&mut self, event: Value) {
        self.0
            .send(Message::Text(event.to_string().into()))
            .await
            .unwrap();
    }

    pub async fn receive(&mut self) -> Value {
        let wire = self.0.next().await.unwrap().unwrap();
        serde_json::from_str(wire.to_text().unwrap()).unwrap()
    }

    pub async fn ask(&mut self, sample: u8) {
        self.send(json!({"type":"button_down"})).await;
        assert_eq!(self.receive().await, json!({"type":"recording"}));
        self.record_sample(sample).await;
    }

    pub async fn record_sample(&mut self, sample: u8) {
        self.0
            .send(Message::Binary(vec![sample, 0].into()))
            .await
            .unwrap();
        self.send(json!({"type":"button_up"})).await;
    }

    pub async fn receive_audio(&mut self) -> DownlinkAudio {
        let wire = self.0.next().await.unwrap().unwrap();
        let Message::Binary(bytes) = wire else {
            panic!("expected binary PCM for the Spoken segment, got {wire:?}");
        };
        DownlinkAudio::decode(&bytes).unwrap()
    }

    pub async fn segment_end(&mut self) -> u64 {
        let audio = self.receive_audio().await;
        assert_eq!(audio.samples, [1, 2]);
        let segment = audio.segment;
        assert_eq!(
            self.receive().await,
            json!({"type":"segment_end","segment":segment})
        );
        segment
    }

    pub async fn finish_segment(&mut self) -> u64 {
        let segment = self.segment_end().await;
        self.send(json!({"type":"playback_ack","segment":segment}))
            .await;
        assert_eq!(
            self.receive().await,
            json!({"type":"playback_confirmed","segment":segment})
        );
        segment
    }

    pub async fn disconnect(mut self) {
        self.0.close(None).await.unwrap();
    }

    #[allow(dead_code)] // #34 uses this to fence the connection's close handshake.
    pub async fn disconnect_confirmed(mut self) {
        self.0.close(None).await.unwrap();
        assert!(matches!(self.0.next().await, Some(Ok(Message::Close(_)))));
    }
}
