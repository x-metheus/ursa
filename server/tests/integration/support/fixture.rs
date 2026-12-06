use std::{
    collections::{HashMap, VecDeque},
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
use protocol::voice::{
    CONNECTION_ID_HEADER, DeviceEvent, DownlinkAudio, PlayoutCursor, TurnEpoch, TurnOrigin,
    UplinkAudio, VoiceEvent,
};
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
    tungstenite::{
        Message, client::IntoClientRequest, handshake::client::Request as UpgradeRequest,
    },
};
use tokio_util::sync::CancellationToken;

#[path = "asr_ws.rs"]
pub(crate) mod asr_ws;
#[path = "tts_ws.rs"]
pub(crate) mod tts_ws;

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

use super::profile;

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
            Some(Reply::Working) => {}
            Some(Reply::Background(_)) => panic!("Standalone Agent emitted an automatic result"),
            Some(Reply::Failed) => panic!("Agent reply failed"),
            None => panic!("Agent closed before ending the segment"),
        }
    }
}

pub fn upgrade_request(address: &str, id: uuid::Uuid) -> UpgradeRequest {
    let mut request = address.into_client_request().unwrap();
    request
        .headers_mut()
        .insert(CONNECTION_ID_HEADER, id.to_string().parse().unwrap());
    request
}

pub struct Device {
    socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    received: VecDeque<Message>,
    last_user: Option<TurnEpoch>,
    active: Option<TurnEpoch>,
    segments: HashMap<u64, TurnEpoch>,
}

impl Device {
    pub async fn connect(address: &str) -> Self {
        Self::connect_with_id(address, uuid::Uuid::new_v4()).await
    }

    pub async fn connect_with_id(address: &str, id: uuid::Uuid) -> Self {
        let request = upgrade_request(address, id);
        Self {
            socket: tokio_tungstenite::connect_async(request).await.unwrap().0,
            received: VecDeque::new(),
            last_user: None,
            active: None,
            segments: HashMap::new(),
        }
    }

    pub async fn send_frame(&mut self, frame: Message) {
        self.socket.send(frame).await.unwrap();
    }

    pub async fn next_frame(&mut self) -> Message {
        match self.received.pop_front() {
            Some(frame) => frame,
            None => self.socket.next().await.unwrap().unwrap(),
        }
    }

    pub async fn flush(&mut self) {
        self.socket.flush().await.unwrap();
    }

    pub async fn send_event(&mut self, event: DeviceEvent) {
        self.send_frame(Message::Text(event.encode_text().unwrap().into()))
            .await;
    }

    pub fn user_epoch(&self) -> TurnEpoch {
        self.last_user.expect("the device has pressed BOOT")
    }

    pub async fn acquire(&mut self) -> TurnEpoch {
        self.acquire_with_cursor(None).await
    }

    async fn acquire_with_cursor(&mut self, interrupted: Option<PlayoutCursor>) -> TurnEpoch {
        let epoch = self
            .last_user
            .map_or(TurnEpoch::FIRST_USER, |epoch| epoch.next().unwrap());
        self.last_user = Some(epoch);
        self.send_event(DeviceEvent::AcquireFloor { epoch, interrupted })
            .await;
        epoch
    }

    pub async fn press(&mut self) {
        self.press_with_cursor(None).await;
    }

    pub async fn press_with_cursor(&mut self, interrupted: Option<PlayoutCursor>) {
        let epoch = self.acquire_with_cursor(interrupted).await;
        if let Some(previous) = self.active {
            assert_eq!(
                self.receive().await,
                VoiceEvent::TurnEnded { epoch: previous }
            );
        }
        assert_eq!(
            self.receive().await,
            VoiceEvent::TurnStarted {
                epoch,
                origin: TurnOrigin::User
            }
        );
    }

    pub async fn cancel(&mut self) {
        let epoch = self.user_epoch();
        self.send_event(DeviceEvent::CancelFloor { epoch }).await;
        assert_eq!(self.receive().await, VoiceEvent::TurnEnded { epoch });
    }

    pub async fn ask(&mut self, sample: u8) {
        self.press().await;
        self.record_sample(sample).await;
    }

    pub async fn send_audio(&mut self, epoch: TurnEpoch, pcm: &[u8]) {
        self.send_frame(Message::Binary(
            UplinkAudio { epoch, pcm }.encode().unwrap().into(),
        ))
        .await;
    }

    pub async fn record_sample(&mut self, sample: u8) {
        self.record(&[sample, 0]).await;
    }

    pub async fn record(&mut self, pcm: &[u8]) {
        let epoch = self.user_epoch();
        self.send_audio(epoch, pcm).await;
        self.send_event(DeviceEvent::CommitFloor { epoch }).await;
    }

    async fn voice_frame(&mut self) -> Message {
        loop {
            match self.next_frame().await {
                Message::Ping(_) => self.flush().await,
                Message::Pong(_) => {}
                voice => return voice,
            }
        }
    }

    fn observe_control(&mut self, message: &Message) -> VoiceEvent {
        let event = VoiceEvent::decode_text(message.to_text().unwrap().as_bytes()).unwrap();
        match event {
            VoiceEvent::TurnStarted { epoch, origin } => {
                assert_eq!(origin, epoch.origin());
                assert_eq!(
                    self.active.replace(epoch),
                    None,
                    "prior turn needs a terminal"
                );
            }
            VoiceEvent::TurnEnded { epoch } | VoiceEvent::TurnFailed { epoch } => {
                assert_eq!(self.active.take(), Some(epoch));
            }
            VoiceEvent::SegmentEnd { epoch, .. } | VoiceEvent::TurnState { epoch, .. } => {
                assert_eq!(self.active, Some(epoch));
            }
        }
        event
    }

    pub async fn receive(&mut self) -> VoiceEvent {
        loop {
            let frame = self.voice_frame().await;
            let event = self.observe_control(&frame);
            if !matches!(event, VoiceEvent::TurnState { .. }) {
                return event;
            }
        }
    }

    pub async fn expect_end(&mut self) {
        let epoch = self.active.expect("a turn is active");
        assert_eq!(self.receive().await, VoiceEvent::TurnEnded { epoch });
    }

    pub async fn expect_segment_end(&mut self, segment: u64) {
        let epoch = self.active.expect("a turn is active");
        assert_eq!(
            self.receive().await,
            VoiceEvent::SegmentEnd { epoch, segment }
        );
    }

    pub async fn receive_audio(&mut self) -> DownlinkAudio {
        loop {
            let frame = self.voice_frame().await;
            if let Message::Binary(bytes) = frame {
                let audio = DownlinkAudio::decode(&bytes).unwrap();
                assert_eq!(self.active, Some(audio.epoch));
                let previous = self.segments.insert(audio.segment, audio.epoch);
                assert!(
                    previous.is_none_or(|epoch| epoch == audio.epoch),
                    "segment ID reused"
                );
                return audio;
            }
            // Tool progress and proactive floor transitions can precede PCM.
            assert!(
                matches!(
                    self.observe_control(&frame),
                    VoiceEvent::TurnState { .. }
                        | VoiceEvent::TurnEnded { .. }
                        | VoiceEvent::TurnStarted {
                            origin: TurnOrigin::Proactive,
                            ..
                        }
                ),
                "expected PCM, got {frame:?}"
            );
        }
    }

    pub async fn segment_end(&mut self) -> u64 {
        let audio = self.receive_audio().await;
        assert_eq!(audio.samples, [1, 2]);
        self.expect_segment_end(audio.segment).await;
        audio.segment
    }

    pub async fn acknowledge(&mut self, segment: u64) {
        let epoch = self
            .segments
            .get(&segment)
            .copied()
            .unwrap_or(TurnEpoch::FIRST_USER);
        self.send_event(DeviceEvent::PlaybackAck { epoch, segment })
            .await;
        // The transport observes an earlier ACK before answering the ping.
        // Preserve subsequent voice frames for the test's next read.
        let marker = tokio_tungstenite::tungstenite::Bytes::from_static(b"ack barrier");
        self.send_frame(Message::Ping(marker.clone())).await;
        loop {
            match self.socket.next().await.unwrap().unwrap() {
                Message::Pong(payload) if payload == marker => return,
                Message::Ping(_) => self.flush().await,
                frame => self.received.push_back(frame),
            }
        }
    }

    pub async fn finish_segment(&mut self) -> u64 {
        let segment = self.segment_end().await;
        self.acknowledge(segment).await;
        segment
    }

    pub async fn disconnect(mut self) {
        self.socket.close(None).await.unwrap();
    }

    #[allow(dead_code)] // #34 uses this to fence the connection's close handshake.
    pub async fn disconnect_confirmed(mut self) {
        self.socket.close(None).await.unwrap();
        loop {
            match self.next_frame().await {
                Message::Close(_) => return,
                frame @ Message::Text(_) => assert!(matches!(
                    self.observe_control(&frame),
                    VoiceEvent::TurnEnded { .. } | VoiceEvent::TurnState { .. }
                )),
                frame => panic!("unexpected message before close: {frame:?}"),
            }
        }
    }
}
