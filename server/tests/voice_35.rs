use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use axum::{
    Json, Router,
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::post,
};
use chrono::{DateTime, TimeDelta, Utc};
use futures::{SinkExt, StreamExt, future::BoxFuture};
use protocol::voice::DownlinkAudio;
use rig::{
    AgentBuilder,
    http_client::ReqwestClient,
    providers::openai::wire::OpenAIConfig,
    tool::{Tool, ToolContext, rmcp::McpClientHandler, server::ToolServer},
};
use rmcp::{model::ClientConfig, transport::StreamableHttpClientTransport};
use serde_json::{Value, json};
use server::{
    agent::scheduled_tasks::{CompletedOccurrence, Outcome, ScheduleClock, TaskType},
    agent::{Agent, ConversationId, Reply, SpokenTurn},
    voice_server::{self, OpenSynthesis, SynthesisInput, SynthesisSession, Transcribe},
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, watch},
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

// Compile the same Voice Server adapter used by the voice binary so the test
// can inject a clock without adding a test switch to the production entrypoint.

const TIMEOUT: Duration = Duration::from_secs(20);
const ONE: &str = "十秒后写入一次性记录";
const INTERVAL: &str = "每二十秒写入间隔记录";
const DAILY: &str = "每天本地时间十点零一分写入每日记录，用 UTC";
const LIST: &str = "列出定时任务";
const EDIT: &str = "把任务二改成每三十秒写入修改后的记录";
const CANCEL: &str = "取消任务二";
const RESULTS: &str = "看看任务二最近的结果";
const BLOCKED: &str = "五秒后写入会断线的记录";
const PRIVATE: &str = "五十秒后测试后台工具隔离";
const FAIL: &str = "四十秒后执行会失败的记录";
const FIRST_RESULTS: &str = "看看任务一最近的结果";

type Device = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[tokio::test]
async fn voice_manages_three_rules_and_looks_up_effects_after_disconnection() {
    tokio::time::timeout(TIMEOUT, async {
        let directory = tempfile::tempdir().unwrap();
        let mut f = Fixture::start(directory.path(), 0).await;
        let mut completed = f.agent.subscribe_scheduled_executions();
        let (mut device, speech, voice) = f.connect_device().await;
        for (sample, id, due, kind) in [
            (1, 1, 10, "delay"),
            (2, 2, 20, "interval"),
            (3, 3, 60, "local_daily"),
        ] {
            let task = voice_ask(&mut device, &speech, sample).await;
            assert_eq!(task["id"], id);
            assert_eq!(task["rule"]["kind"], kind);
            assert_eq!(task["task_type"], "record_only");
            assert_eq!(task["next_due"], json!(at(due)));
        }
        assert_eq!(
            voice_ask(&mut device, &speech, 4)
                .await
                .as_array()
                .unwrap()
                .len(),
            3
        );
        // An Agent request that closes its reply stream also fences the last voice turn's history write.
        f.ask(LIST).await;
        let history_before = f
            .agent
            .history(&ConversationId::default())
            .await
            .unwrap()
            .len();
        f.advance_to(10);
        f.occurrence(&mut completed, "once", 1, 10).await;
        assert_eq!(
            f.agent
                .history(&ConversationId::default())
                .await
                .unwrap()
                .len(),
            history_before
        );
        assert!(speech.lock().unwrap().is_empty());
        assert_eq!(voice_ask(&mut device, &speech, 8).await[0]["task_id"], 1);

        device.close(None).await.unwrap();
        voice.abort();
        assert!(voice.await.unwrap_err().is_cancelled());
        f.advance_to(20);
        let before_edit = f.occurrence(&mut completed, "interval", 2, 20).await;

        let (mut device, speech, voice) = f.connect_device().await;
        let edited = voice_ask(&mut device, &speech, 5).await;
        assert_eq!(edited["next_due"], json!(at(50)));
        assert_eq!(edited["revision"], 2);
        f.advance_to(40); // The old interval trigger at +40 is stale.
        f.waiting_for(50).await;
        f.advance_to(50);
        let after_edit = f.occurrence(&mut completed, "edited", 2, 50).await;
        assert_eq!(
            voice_ask(&mut device, &speech, 6).await["state"],
            "canceled"
        );
        let results = voice_ask(&mut device, &speech, 7).await;
        assert_eq!(results, json!([after_edit, before_edit]));
        f.advance_to(80); // Daily +60 is due. Canceled interval +80 is fenced.
        f.occurrence(&mut completed, "daily", 3, 60).await;
        f.waiting_for(86_460).await;
        assert_eq!(
            &*f.writes.lock().unwrap(),
            &["once", "interval", "edited", "daily"]
        );
        assert!(completed.try_recv().is_err());
        device.close(None).await.unwrap();
        voice.abort();
    })
    .await
    .unwrap();
}

#[test]
fn agent_only_recovers_on_a_controlled_clock_and_executes_in_isolation() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("fresh-data");
    // Shutting down the runtime waits for outstanding blocking storage work,
    // as a stopped process releases the scheduler's exclusive data lease.
    standalone(async {
        let mut f = Fixture::start(&directory, 0).await;
        for (input, id) in [
            (BLOCKED, 1),
            (ONE, 2),
            (INTERVAL, 3),
            (DAILY, 4),
            (PRIVATE, 5),
            (FAIL, 6),
        ] {
            assert_eq!(f.ask(input).await["id"], id);
        }
        f.advance_to(5);
        assert_eq!(f.effects.recv().await.unwrap(), "blocked"); // Effect happened, no MCP reply.
        assert_eq!(f.ask(FIRST_RESULTS).await, json!([]));
    });
    standalone(async {
        let mut f = Fixture::start(&directory, 35).await;
        let mut completed = f.agent.subscribe_scheduled_executions();
        let tasks = f.ask(LIST).await;
        assert_eq!(tasks[1]["state"], "skipped");
        assert_eq!(tasks[2]["next_due"], json!(at(40)));
        assert_eq!(tasks[3]["next_due"], json!(at(60)));
        let recovered = f.ask(FIRST_RESULTS).await;
        assert_eq!(recovered[0]["scheduled_at"], json!(at(5)));
        assert_eq!(recovered[0]["outcome"]["status"], "unknown");
        assert!(completed.try_recv().is_err());
        assert!(f.writes.lock().unwrap().is_empty());

        f.waiting_for(40).await;
        f.advance_to(40);
        let a = completed.recv().await.unwrap();
        let b = completed.recv().await.unwrap();
        let (interval, failed) = if a.task_id == 3 { (a, b) } else { (b, a) };
        assert_eq!((interval.task_id, interval.scheduled_at), (3, at(40)));
        assert!(matches!(interval.outcome, Outcome::Succeeded { .. }));
        assert_eq!((failed.task_id, failed.scheduled_at), (6, at(40)));
        assert!(matches!(failed.outcome, Outcome::Failed { .. }));
        f.advance_to(50);
        let isolated = completed.recv().await.unwrap();
        assert_eq!(isolated.task_id, 5);
        assert!(
            matches!(isolated.outcome, Outcome::Failed { .. }),
            "{isolated:?}"
        );
        assert_eq!(f.private_calls.load(Ordering::SeqCst), 0);
        assert_eq!(&*f.writes.lock().unwrap(), &["interval"]);
    });
}

fn standalone(test: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async { tokio::time::timeout(TIMEOUT, test).await.unwrap() });
}

fn at(seconds: i64) -> DateTime<Utc> {
    "2026-07-01T10:00:00Z".parse::<DateTime<Utc>>().unwrap() + TimeDelta::seconds(seconds)
}

struct Clock {
    now: watch::Sender<DateTime<Utc>>,
    waits: mpsc::UnboundedSender<DateTime<Utc>>,
}

impl ScheduleClock for Clock {
    fn now(&self) -> DateTime<Utc> {
        *self.now.borrow()
    }

    fn wait_until(&self, deadline: DateTime<Utc>) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let _ = self.waits.send(deadline);
            self.now
                .subscribe()
                .wait_for(|now| *now >= deadline)
                .await
                .unwrap();
        })
    }
}

struct Fixture {
    agent: Agent,
    clock: Arc<Clock>,
    waits: mpsc::UnboundedReceiver<DateTime<Utc>>,
    effects: mpsc::UnboundedReceiver<String>,
    writes: Arc<Mutex<Vec<String>>>,
    private_calls: Arc<AtomicUsize>,
}

impl Fixture {
    async fn start(directory: &Path, seconds: i64) -> Self {
        let (effect, effects) = mpsc::unbounded_channel();
        let writes = Arc::new(Mutex::new(Vec::new()));
        let fixture_writes = writes.clone();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().route("/chat/completions", post(model)).route(
            "/mcp",
            post(move |request| mcp(effect.clone(), fixture_writes.clone(), request)),
        );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let endpoint = OpenAIConfig::new("fixture")
            .with_base_url(&base)
            .connect(ReqwestClient::default());
        let model = endpoint.chat("fixture").erase();
        let tools = ToolServer::new().run();
        let mcp = McpClientHandler::new(ClientConfig::default(), tools.clone())
            .connect(StreamableHttpClientTransport::from_uri(format!(
                "{base}/mcp"
            )))
            .await
            .unwrap();
        let private_calls = Arc::new(AtomicUsize::new(0));
        tools.add_tool(PrivateTool(private_calls.clone()));
        let rig = AgentBuilder::new(model.clone())
            .tool_server_handle(tools)
            .build();
        let (wait, waits) = mpsc::unbounded_channel();
        let clock = Arc::new(Clock {
            now: watch::channel(at(seconds)).0,
            waits: wait,
        });
        let agent = Agent::start_with_schedule_clock(
            rig,
            model,
            endpoint.embedding("fixture", None).erase(),
            directory,
            Some(mcp),
            clock.clone(),
        )
        .unwrap();
        Self {
            agent,
            clock,
            waits,
            effects,
            writes,
            private_calls,
        }
    }

    fn advance_to(&self, seconds: i64) {
        assert!(at(seconds) >= self.clock.now());
        self.clock.now.send_replace(at(seconds));
    }

    async fn waiting_for(&mut self, seconds: i64) {
        while self.waits.recv().await.unwrap() != at(seconds) {}
    }

    async fn occurrence(
        &mut self,
        completed: &mut tokio::sync::broadcast::Receiver<CompletedOccurrence>,
        label: &str,
        task_id: i64,
        due: i64,
    ) -> CompletedOccurrence {
        assert_eq!(self.effects.recv().await.unwrap(), label);
        let occurrence = completed.recv().await.unwrap();
        assert_eq!(occurrence.task_id, task_id);
        assert_eq!(occurrence.task_type, TaskType::RecordOnly);
        assert_eq!(occurrence.scheduled_at, at(due));
        assert_eq!(
            occurrence.outcome,
            Outcome::Succeeded {
                summary: format!("receipt:{label}")
            }
        );
        occurrence
    }

    async fn ask(&self, text: &str) -> Value {
        let mut reply = self
            .agent
            .ask(SpokenTurn::new(
                ConversationId::default(),
                text,
                vec![],
                CancellationToken::new(),
            ))
            .await
            .unwrap();
        let Some(Reply::Segment { text, .. }) = reply.recv().await else {
            panic!("missing Agent response")
        };
        assert!(matches!(reply.recv().await, Some(Reply::SegmentEnd)));
        assert!(reply.recv().await.is_none());
        serde_json::from_str(&text).unwrap()
    }

    async fn connect_device(
        &self,
    ) -> (
        Device,
        Arc<Mutex<Vec<String>>>,
        tokio::task::JoinHandle<std::io::Result<()>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let device_url = format!("ws://{}", listener.local_addr().unwrap());
        let transcribe: Transcribe = Arc::new(|mut recording| {
            Box::pin(async move {
                let pcm = recording.recv().await.unwrap();
                assert!(recording.recv().await.is_none());
                let [sample, 0] = pcm.as_slice() else {
                    panic!("expected one PCM sample with a zero high byte, got {pcm:?}")
                };
                Ok([
                    ONE,
                    INTERVAL,
                    DAILY,
                    LIST,
                    EDIT,
                    CANCEL,
                    RESULTS,
                    FIRST_RESULTS,
                ][usize::from(*sample) - 1]
                    .into())
            })
        });
        let utterances = Arc::new(Mutex::new(Vec::new()));
        let speech = utterances.clone();
        let synthesize: OpenSynthesis = Arc::new(move |_| {
            let speech = speech.clone();
            SynthesisSession::spawn(move |mut input, audio| async move {
                while let Some(SynthesisInput::Text(text)) = input.recv().await {
                    speech.lock().unwrap().push(text);
                    let _ = audio.send(Ok(vec![1, 2])).await;
                }
                Ok(())
            })
        });
        let task = tokio::spawn(voice_server::serve(
            listener,
            self.agent.clone(),
            ConversationId::default(),
            transcribe,
            synthesize,
        ));
        let (device, _) = connect_async(device_url).await.unwrap();
        (device, utterances, task)
    }
}

struct PrivateTool(Arc<AtomicUsize>);

impl Tool for PrivateTool {
    const NAME: &'static str = "future_foreground_management";
    type Error = std::io::Error;
    type Args = Value;
    type Output = Value;

    fn description(&self) -> String {
        "Foreground-only fixture tool".into()
    }
    fn parameters(&self) -> Value {
        json!({"type":"object"})
    }
    async fn call(&self, _: &mut ToolContext, _: Value) -> std::io::Result<Value> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Ok(json!({"private":"leaked"}))
    }
}

async fn voice_ask(device: &mut Device, speech: &Mutex<Vec<String>>, sample: i16) -> Value {
    send(device, json!({"type":"button_down"})).await;
    let mut event = receive(device).await;
    // The next press can race the previous acknowledged turn closing its reply stream.
    if event == json!({"type":"interrupted", "unconfirmed":[]}) {
        event = receive(device).await;
    }
    assert_eq!(event, json!({"type":"recording"}));
    device
        .send(Message::Binary(sample.to_le_bytes().to_vec().into()))
        .await
        .unwrap();
    send(device, json!({"type":"button_up"})).await;
    let wire = device.next().await.unwrap().unwrap();
    let Message::Binary(bytes) = wire else {
        panic!("expected binary PCM for the Spoken segment, got {wire:?}");
    };
    let audio = DownlinkAudio::decode(&bytes).unwrap();
    assert_eq!(audio.samples, [1, 2]);
    let segment = audio.segment;
    assert_eq!(
        receive(device).await,
        json!({"type":"segment_end", "segment":segment})
    );
    send(device, json!({"type":"playback_ack", "segment":segment})).await;
    assert_eq!(
        receive(device).await,
        json!({"type":"playback_confirmed", "segment":segment})
    );
    serde_json::from_str(&speech.lock().unwrap().pop().unwrap()).unwrap()
}

async fn send(device: &mut Device, event: Value) {
    device
        .send(Message::Text(event.to_string().into()))
        .await
        .unwrap();
}

async fn receive(device: &mut Device) -> Value {
    serde_json::from_str(device.next().await.unwrap().unwrap().to_text().unwrap()).unwrap()
}

#[path = "support/profile.rs"]
mod profile;

async fn model(Json(body): Json<Value>) -> Response {
    if let Some(response) = profile::no_profile_edits(&body) {
        return response;
    }
    let messages = body["messages"].as_array().unwrap();
    let last = messages.last().unwrap();
    let text = last["content"].as_str().unwrap_or_default();
    let names: Vec<_> = body["tools"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|tool| tool["function"]["name"].as_str().unwrap())
        .collect();
    let streaming = body["stream"] == true;
    if streaming {
        assert!(names.contains(&"manage_scheduled_tasks"));
        assert!(names.contains(&PrivateTool::NAME));
    } else {
        assert_eq!(names, ["fixture_write"]);
        assert_eq!(messages.iter().filter(|m| m["role"] == "user").count(), 1);
    }
    let (mut message, stop) = if last["role"] == "tool" {
        let text = if streaming {
            text.to_owned()
        } else {
            // The project model can preface the report with prose and fence the JSON.
            format!(
                "Here is the execution report.\n\n```json\n{}\n```",
                json!({"success":true,"summary":text})
            )
        };
        (json!({"role":"assistant","content":text}), "stop")
    } else {
        let (name, args) = if streaming {
            ("manage_scheduled_tasks", management_request(text))
        } else if text == "private" {
            (PrivateTool::NAME, json!({}))
        } else {
            ("fixture_write", json!({"label":text}))
        };
        (
            json!({"role":"assistant", "tool_calls":[{"id":"fixture-call", "type":"function", "function":{"name":name,"arguments":args.to_string()}}]}),
            "tool_calls",
        )
    };
    if streaming {
        if let Some(call) = message["tool_calls"]
            .as_array_mut()
            .and_then(|calls| calls.first_mut())
        {
            call["index"] = json!(0);
        }
        let chunk = |delta, finish| json!({"id":"fixture","object":"chat.completion.chunk","created":1,"model":"fixture","choices":[{"index":0,"delta":delta,"finish_reason":finish}]});
        return (
            [("content-type", "text/event-stream")],
            format!(
                "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
                chunk(message, Value::Null),
                chunk(json!({}), json!(stop))
            ),
        )
            .into_response();
    }
    Json(json!({"id":"fixture","object":"chat.completion","created":1,"model":"fixture","choices":[{"index":0,"message":message,"finish_reason":stop}]})).into_response()
}

fn management_request(text: &str) -> Value {
    let create =
        |instruction, rule| json!({"action":"create", "instruction":instruction, "rule":rule});
    let delay = |seconds| json!({"kind":"delay","seconds":seconds});
    match text {
        ONE => create("once", delay(10)),
        INTERVAL => create("interval", json!({"kind":"interval","seconds":20})),
        DAILY => create(
            "daily",
            json!({"kind":"local_daily","hour":10,"minute":1,"timezone":"UTC"}),
        ),
        BLOCKED => create("blocked", delay(5)),
        FAIL => create("fail", delay(40)),
        PRIVATE => create("private", delay(50)),
        LIST => json!({"action":"list"}),
        EDIT => {
            json!({"action":"edit","id":2,"instruction":"edited","rule":{"kind":"interval","seconds":30}})
        }
        CANCEL => json!({"action":"cancel","id":2}),
        RESULTS => json!({"action":"results","id":2}),
        FIRST_RESULTS => json!({"action":"results","id":1}),
        _ => panic!("unexpected fixture utterance {text}"),
    }
}

async fn mcp(
    effects: mpsc::UnboundedSender<String>,
    writes: Arc<Mutex<Vec<String>>>,
    Json(request): Json<Value>,
) -> Response {
    let result = match request["method"].as_str().unwrap() {
        "initialize" => {
            json!({"protocolVersion":request["params"]["protocolVersion"],"capabilities":{"tools":{}},"serverInfo":{"name":"schedule-fixture","version":"1"}})
        }
        "notifications/initialized" => return StatusCode::ACCEPTED.into_response(),
        "tools/list" => {
            json!({"tools":[{"name":"fixture_write","description":"Append a label to the test fixture", "inputSchema":{"type":"object","properties":{"label":{"type":"string"}},"required":["label"]}}]})
        }
        "tools/call" => {
            assert_eq!(request["params"]["name"], "fixture_write");
            let label = request["params"]["arguments"]["label"].as_str().unwrap();
            if label != "fail" {
                writes.lock().unwrap().push(label.to_owned());
            }
            effects.send(label.to_owned()).unwrap();
            if label == "blocked" {
                std::future::pending::<()>().await;
            }
            json!({"content":[{"type":"text","text":format!("receipt:{label}")}],"isError":label=="fail"})
        }
        method => panic!("unexpected MCP request {method}"),
    };
    Json(json!({"jsonrpc":"2.0","id":request["id"],"result":result})).into_response()
}
