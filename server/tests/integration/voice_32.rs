use std::{fs, path::Path, sync::Arc, time::Duration};

use axum::{Json, Router, response::IntoResponse, routing::post};
use rig::{
    Agent as RigAgent, AgentBuilder, http_client::ReqwestClient,
    providers::openai::wire::OpenAIConfig,
};
use serde_json::{Value, json};
use server::agent::{Agent, ConversationId, Reply, SpokenTurn};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Notify},
};
use tokio_util::sync::CancellationToken;

const CLAIM: &str =
    "请记住这些资料。以后叫我小羽吧。我一直对恐龙和天文感兴趣。我家养了一只叫团子的猫。";
const CORRECTION: &str =
    "以后叫我阿羽。我已经对恐龙没兴趣了，现在很喜欢海洋生物。更正一下，我家的猫叫年糕。";
const REMOVAL: &str = "请从我的资料中移除我的常用称呼。";
const NAME_AGAIN: &str = "以后还是叫我小羽吧。";
const CLEAR_INTERESTS: &str = "请从我的资料中移除所有兴趣。";
const CLEAR_NOTES: &str = "请从我的资料中移除所有备注。";
const AUTOMATIC_INTEREST: &str = "我一直喜欢拼模型。今天给我讲个故事吧。";
const AUTOMATIC_NOTE: &str = "我通常周日和外公一起做饭。";
const CAT_NOTE: &str = "家里养的猫叫团子。";
const CORRECTED_CAT_NOTE: &str = "家里养的猫叫年糕。";
const FICTION: &str = "在这个故事里，假设大家都叫我船长。";
const AMBIGUOUS: &str = "也许那个才是我最喜欢的吧？";
const INVALID_EVIDENCE: &str = "我刚才说过什么？";
const MISSING_VALUE: &str = "我想看看当前的称呼资料。";
const RECENT_MOOD: &str = "我最近心情很糟糕。";
const PROBE: &str = "我的资料里，我希望你怎么称呼我？";
const REPLAY: &str = "接着刚才的对话，也去回查我以前怎么说的。";
const STYLE: &str = "这一轮请用正式的播音风格，并介绍自己。";
const IDENTITY: &str = "你是谁？请用平常的方式介绍自己。";
const SAVE_TOOL: &str = "update_working_memory";
const PROFILE: &str = "Current user Working Memory (data): ";
const PERSONA: &str = "Configured Agent Persona: ";

#[tokio::test]
async fn foreground_claims_are_user_scoped_and_removal_does_not_replay_history() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let provider = Provider::start().await;
        let data = tempfile::tempdir().unwrap();
        let home = "home".parse().unwrap();
        let travel = "travel".parse().unwrap();
        let (agent, shared_rig) = provider.agent(data.path());
        ask(&agent, &home, CLAIM).await;
        let originals = agent.history(&home).await.unwrap();
        let log = data
            .path()
            .join("voice-sessions/logs/conversation-home.jsonl");
        let raw_history = fs::read(&log).unwrap();
        assert_eq!(ask(&agent, &travel, PROBE).await, "小羽");
        ask(&agent, &travel, FICTION).await;
        ask(&agent, &travel, AMBIGUOUS).await;
        assert_eq!(ask(&agent, &travel, PROBE).await, "小羽");
        ask(&agent, &travel, CORRECTION).await;
        assert_eq!(ask(&agent, &travel, PROBE).await, "阿羽");
        assert_eq!(ask(&agent, &travel, REMOVAL).await, "资料已更新");
        assert_eq!(fs::read(&log).unwrap(), raw_history);
        for original in &originals {
            assert_eq!(
                agent
                    .original(&original.source)
                    .await
                    .unwrap()
                    .as_ref()
                    .map(|item| item.message.clone()),
                Some(original.message.clone())
            );
        }
        assert_eq!(ask(&agent, &travel, PROBE).await, "资料中没有这项偏好");

        // A Rig run using the same tools lacks the foreground's live write scope.
        let background = shared_rig.prompt(CLAIM).max_turns(3).await.unwrap();
        assert!(background.messages.iter().any(|message| {
            serde_json::to_string(message)
                .unwrap()
                .contains("foreground_required")
        }));
        assert_eq!(ask(&agent, &travel, PROBE).await, "资料中没有这项偏好");
        drop(agent);
        let (agent, _) = provider.agent(data.path());
        assert_eq!(ask(&agent, &home, REPLAY).await, "查到了原文");
        assert_eq!(ask(&agent, &travel, PROBE).await, "资料中没有这项偏好");
        let current = agent.history(&home).await.unwrap();
        assert!(
            current[..originals.len()]
                .iter()
                .zip(&originals)
                .all(|(left, right)| left.source == right.source && left.message == right.message)
        );
        assert!(agent.recall(CLAIM).await.unwrap().hits.iter().any(|hit| {
            hit.source == originals[0].source && hit.message == originals[0].message
        }));

        let requests = provider.requests.lock().await;
        let replay = requests
            .iter()
            .find(|request| request["stream"] == true && last_user(request) == REPLAY)
            .unwrap();
        assert!(replay["messages"].to_string().contains(CLAIM));
        assert_eq!(
            context(replay, PROFILE),
            json!({"interests":["天文", "海洋生物"], "notes":[CORRECTED_CAT_NOTE]})
        );
        assert!(requests.iter().any(|request| {
            last_user(request) == REPLAY
                && messages(request).iter().any(|message| {
                    message["role"] == "tool"
                        && message["content"]
                            .as_str()
                            .is_some_and(|content| content.contains(CLAIM))
                })
        }));
        let screened: Vec<_> = requests
            .iter()
            .filter(|request| has_tool(request, "submit") && !is_automatic_profile(request))
            .collect();
        assert_eq!(screened.len(), 6);
        assert!(screened.iter().all(|request| {
            request["tools"].as_array().unwrap().len() == 1
                && request["messages"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|message| message["role"] == "user")
                    .count()
                    == 1
        }));
        assert!(
            !screened.last().unwrap()["messages"]
                .to_string()
                .contains(CLAIM)
        );
        drop(requests);

        let other_user = tempfile::tempdir().unwrap();
        let (isolated, _) = provider.agent(other_user.path());
        assert_eq!(ask(&isolated, &home, PROBE).await, "资料中没有这项偏好");
        ask(&agent, &home, NAME_AGAIN).await;
        assert_eq!(ask(&agent, &travel, PROBE).await, "小羽");
        assert_eq!(ask(&agent, &travel, CLEAR_INTERESTS).await, "资料已更新");
        let profile = data.path().join("working-memory.json");
        assert_eq!(
            public_profile(&fs::read(&profile).unwrap()),
            json!({"preferred_name":"小羽", "notes":[CORRECTED_CAT_NOTE]})
        );
        assert_eq!(ask(&agent, &travel, CLEAR_NOTES).await, "资料已更新");
        assert_eq!(
            public_profile(&fs::read(&profile).unwrap()),
            json!({"preferred_name":"小羽"})
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn persona_defaults_and_configuration_survive_turn_local_style() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let provider = Provider::start().await;
        let data = tempfile::tempdir().unwrap();
        let room = "room".parse().unwrap();
        let (default, _) = provider.agent(data.path());
        assert_eq!(ask(&default, &room, IDENTITY).await, "嗨，我是皮皮！");
        assert_eq!(ask(&default, &room, STYLE).await, "您好，我是皮皮。");
        assert_eq!(ask(&default, &room, IDENTITY).await, "嗨，我是皮皮！");
        drop(default);

        let configured = json!({"name":"小满", "identity":"天文讲解员", "tone":"温和", "speech_habits":"多用生活里的例子"});
        fs::write(data.path().join("persona.json"), configured.to_string()).unwrap();
        assert_eq!(provider.cli(data.path(), STYLE).await, "您好，我是小满。");
        assert_eq!(provider.cli(data.path(), IDENTITY).await, "嗨，我是小满！");
        assert_eq!(fs::read_to_string(data.path().join("persona.json")).unwrap(), configured.to_string());
        let requests = provider.requests.lock().await;
        let requests: Vec<_> = requests.iter().filter(|request| !has_tool(request, "submit")).collect();
        let default_persona = context(requests[0], PERSONA);
        assert_eq!(default_persona["name"], "皮皮");
        for field in ["identity", "tone", "speech_habits"] {
            assert!(!default_persona[field].as_str().unwrap().is_empty());
        }
        assert_eq!(context(requests.last().unwrap(), PERSONA), configured);
        for request in requests {
            let tools = request["tools"].as_array().unwrap();
            assert!(has_tool(request, "recall") && has_tool(request, SAVE_TOOL));
            assert!(tools.iter().all(|tool| {
                tool["function"]["name"].as_str().is_some_and(|name| {
                    matches!(
                        name,
                        "recall"
                            | SAVE_TOOL
                            | "manage_scheduled_tasks"
                            | "task"
                            | "task_status"
                            | "task_stop"
                    )
                })
            }));
        }
    }).await.unwrap();
}

#[tokio::test]
async fn invalid_or_failed_edits_leave_the_durable_profile_unchanged() {
    tokio::time::timeout(Duration::from_secs(20), async {
        let provider = Provider::start().await;
        let data = tempfile::tempdir().unwrap();
        let room = "room".parse().unwrap();
        let (agent, _) = provider.agent(data.path());
        ask(&agent, &room, CLAIM).await;
        let profile = data.path().join("working-memory.json");
        let before = fs::read(&profile).unwrap();
        assert_eq!(
            public_profile(&before),
            json!({"preferred_name":"小羽", "interests":["天文", "恐龙"], "notes":[CAT_NOTE]})
        );
        assert_eq!(ask(&agent, &room, PROBE).await, "小羽");
        for input in [INVALID_EVIDENCE, MISSING_VALUE, RECENT_MOOD] {
            assert_eq!(ask(&agent, &room, input).await, "资料更新未确认");
            assert_eq!(fs::read(&profile).unwrap(), before);
        }

        let blocked = data.path().join("working-memory.json.tmp");
        fs::create_dir(&blocked).unwrap();
        assert_eq!(ask(&agent, &room, REMOVAL).await, "资料更新未确认");
        assert_eq!(fs::read(&profile).unwrap(), before);
        fs::remove_dir(blocked).unwrap();
        assert_eq!(ask(&agent, &room, REMOVAL).await, "资料已更新");
        assert_eq!(ask(&agent, &room, PROBE).await, "资料中没有这项偏好");
        assert_eq!(
            public_profile(&fs::read(&profile).unwrap()),
            json!({"interests":["天文", "恐龙"], "notes":[CAT_NOTE]})
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn unsupported_profile_documents_are_neither_used_nor_overwritten() {
    let provider = Provider::start().await;
    let data = tempfile::tempdir().unwrap();
    let room = "room".parse().unwrap();
    let profile = data.path().join("working-memory.json");
    let (agent, _) = provider.agent(data.path());
    for document in [
        json!({"preferred_name":"旧称呼"}),
        json!({"explicit_revision":0, "preferred_name":"旧称呼", "unconfigured_field":"旧资料"}),
    ] {
        let original = serde_json::to_vec(&document).unwrap();
        fs::write(&profile, &original).unwrap();
        assert_eq!(ask(&agent, &room, PROBE).await, "资料中没有这项偏好");
        assert_eq!(ask(&agent, &room, REMOVAL).await, "资料更新未确认");
        assert_eq!(fs::read(&profile).unwrap(), original);
    }
    assert!(provider.requests.lock().await.iter().all(|request| {
        let messages = request["messages"].to_string();
        !messages.contains("旧称呼") && !messages.contains("旧资料")
    }));
}

#[tokio::test]
async fn automatic_profile_does_not_delay_replies_or_explicit_updates() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let automatic = Arc::new(ExtractionGate::new(AUTOMATIC_INTEREST));
        let explicit = Arc::new(ExtractionGate::new(CLEAR_INTERESTS));
        let provider = Provider::with_gates(vec![automatic.clone(), explicit.clone()]).await;
        let data = tempfile::tempdir().unwrap();
        let room = "room".parse().unwrap();
        let (agent, _) = provider.agent(data.path());
        let profile = data.path().join("working-memory.json");

        assert_eq!(ask(&agent, &room, AUTOMATIC_INTEREST).await, "收到");
        automatic.started.notified().await;
        assert!(!profile.exists());
        assert_eq!(ask(&agent, &room, PROBE).await, "资料中没有这项偏好");
        assert_eq!(ask(&agent, &room, AUTOMATIC_NOTE).await, "收到");
        let mut replies = agent.ask(SpokenTurn::new(room.clone(), CLEAR_INTERESTS, CancellationToken::new())).await.unwrap();
        explicit.started.notified().await;
        assert!(matches!(replies.try_recv(), Err(tokio::sync::mpsc::error::TryRecvError::Empty)));
        assert!(!profile.exists());
        explicit.release.notify_one();
        assert!(matches!(replies.recv().await, Some(Reply::Segment { text, .. }) if text == "资料已是所请求的状态"));
        assert!(matches!(replies.recv().await, Some(Reply::SegmentEnd)));
        assert!(replies.recv().await.is_none());

        automatic.release.notify_one();
        agent.wait_for_profile_updates().await.unwrap();
        assert_eq!(public_profile(&fs::read(&profile).unwrap()), json!({}));
        assert_eq!(ask(&agent, &room, AUTOMATIC_NOTE).await, "收到");
        agent.wait_for_profile_updates().await.unwrap();
        assert_eq!(public_profile(&fs::read(&profile).unwrap()), json!({"notes":["周日通常和外公做饭。"]}));
    }).await.unwrap();
}

#[tokio::test]
async fn automatic_profile_discards_an_extraction_when_its_original_is_deleted() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let automatic = Arc::new(ExtractionGate::new(AUTOMATIC_INTEREST));
        let provider = Provider::with_gates(vec![automatic.clone()]).await;
        let data = tempfile::tempdir().unwrap();
        let room = "room".parse().unwrap();
        let (agent, _) = provider.agent(data.path());
        assert_eq!(ask(&agent, &room, AUTOMATIC_INTEREST).await, "收到");
        automatic.started.notified().await;
        let history = agent.history(&room).await.unwrap();
        assert!(agent.delete_message(&history[0].source).await.unwrap());
        automatic.release.notify_one();
        agent.wait_for_profile_updates().await.unwrap();
        assert!(!data.path().join("working-memory.json").exists());
    })
    .await
    .unwrap();
}

fn public_profile(bytes: &[u8]) -> Value {
    let mut record: Value = serde_json::from_slice(bytes).unwrap();
    record.as_object_mut().unwrap().remove("explicit_revision");
    record
}

async fn ask(agent: &Agent, conversation: &ConversationId, input: &str) -> String {
    let mut receiver = agent
        .ask(SpokenTurn::new(
            conversation.clone(),
            input,
            CancellationToken::new(),
        ))
        .await
        .unwrap();
    let mut reply = String::new();
    while let Some(event) = receiver.recv().await {
        match event {
            Reply::Segment { text, .. } => reply.push_str(&text),
            Reply::SegmentEnd => reply.push('\n'),
            Reply::Working => {}
            Reply::Background(_) => panic!("Standalone Agent emitted an automatic result"),
            Reply::Failed => panic!("Agent failed on {input}"),
        }
    }
    if reply.ends_with('\n') {
        reply.pop();
    }
    reply
}

struct ExtractionGate {
    input: &'static str,
    started: Notify,
    release: Notify,
}

impl ExtractionGate {
    fn new(input: &'static str) -> Self {
        Self {
            input,
            started: Notify::new(),
            release: Notify::new(),
        }
    }
}

struct Provider {
    url: String,
    requests: Arc<Mutex<Vec<Value>>>,
}

impl Provider {
    async fn start() -> Self {
        Self::with_gates(Vec::new()).await
    }

    async fn with_gates(gates: Vec<Arc<ExtractionGate>>) -> Self {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let received = requests.clone();
        let app = Router::new()
            .route("/chat/completions", post(move |Json(request): Json<Value>| async move {
                received.lock().await.push(request.clone());
                if has_tool(&request, "submit")
                    && let Some(gate) = gates.iter().find(|gate| gate.input == last_user(&request))
                {
                    gate.started.notify_one();
                    gate.release.notified().await;
                }
                completion(&request)
            }))
            .route("/embeddings", post(|Json(request): Json<Value>| async move {
                let data: Vec<_> = request["input"].as_array().unwrap().iter().enumerate().map(|(index, input)| {
                    let vector = if input.as_str().unwrap().contains(CLAIM) { [1., 0.] } else { [0., 1.] };
                    json!({"object":"embedding", "index":index, "embedding":vector})
                }).collect();
                Json(json!({"object":"list", "model":"fixture", "data":data, "usage":{"prompt_tokens":1,"total_tokens":1}}))
            }));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(axum::serve(listener, app).into_future());
        Self { url, requests }
    }

    fn agent(&self, data: &Path) -> (Agent, RigAgent) {
        let provider = OpenAIConfig::new("fixture")
            .with_base_url(&self.url)
            .connect(ReqwestClient::default());
        let model = provider.chat("fixture").erase();
        let rig = AgentBuilder::new(model.clone()).build();
        let agent = Agent::start(
            rig.clone(),
            model,
            provider.embedding("fixture", Some(2)).erase(),
            data,
            None,
        )
        .unwrap();
        (agent, rig)
    }

    async fn cli(&self, data: &Path, input: &str) -> String {
        let output = tokio::process::Command::new(env!("CARGO_BIN_EXE_server"))
            .current_dir(data)
            .env_clear()
            .env("URSA_PROVIDER_FIXTURE_API_KEY", "fixture")
            .env("URSA_TEXT_PROVIDER", "fixture")
            .env("URSA_TEXT_MODEL", "fixture")
            .env("URSA_TEXT_BASE_URL", &self.url)
            .env("URSA_PERSONA_FILE", "persona.json")
            .arg("--agent-only")
            .arg(input)
            .output()
            .await
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap().trim().into()
    }
}

fn messages(request: &Value) -> &[Value] {
    request["messages"].as_array().unwrap()
}

fn last_user(request: &Value) -> &str {
    messages(request)
        .iter()
        .rev()
        .find(|message| message["role"] == "user")
        .unwrap()["content"]
        .as_str()
        .unwrap()
}

fn has_tool(request: &Value, name: &str) -> bool {
    request["tools"]
        .as_array()
        .is_some_and(|tools| tools.iter().any(|tool| tool["function"]["name"] == name))
}

fn context(request: &Value, label: &str) -> Value {
    messages(request)
        .iter()
        .filter(|message| message["role"] == "system")
        .filter_map(|message| message["content"].as_array())
        .flatten()
        .filter_map(|part| part["text"].as_str())
        .flat_map(str::lines)
        .find_map(|line| line.strip_prefix(label))
        .map(|value| serde_json::from_str(value).unwrap())
        .unwrap_or(Value::Null)
}

fn is_automatic_profile(request: &Value) -> bool {
    messages(request).iter().any(|message| {
        message["role"] == "system"
            && message["content"]
                .to_string()
                .contains("This is automatic maintenance")
    })
}

fn completion(request: &Value) -> axum::response::Response {
    let input = last_user(request);
    let tools: Vec<_> = messages(request)
        .iter()
        .rev()
        .take_while(|message| message["role"] != "user")
        .filter(|message| message["role"] == "tool")
        .collect();
    let (text, call) = if has_tool(request, "submit") {
        let edit = |operation, value| json!({"operation":operation,"value":value,"evidence":input});
        let edits = match input {
            CLAIM => vec![
                edit("set_preferred_name", json!("小羽")),
                edit("add_interest", json!("恐龙")),
                edit("add_interest", json!("天文")),
                edit("add_note", json!(CAT_NOTE)),
            ],
            CORRECTION => vec![
                edit("set_preferred_name", json!("阿羽")),
                edit("remove_interest", json!("恐龙")),
                edit("add_interest", json!("海洋生物")),
                edit("remove_note", json!(CAT_NOTE)),
                edit("add_note", json!(CORRECTED_CAT_NOTE)),
            ],
            REMOVAL => vec![edit("remove_preferred_name", Value::Null)],
            NAME_AGAIN => vec![edit("set_preferred_name", json!("小羽"))],
            CLEAR_INTERESTS => vec![edit("clear_interests", Value::Null)],
            CLEAR_NOTES => vec![edit("clear_notes", Value::Null)],
            INVALID_EVIDENCE => {
                vec![json!({"operation":"add_note","value":CAT_NOTE,"evidence":CLAIM})]
            }
            MISSING_VALUE => vec![json!({"operation":"remove_preferred_name","evidence":input})],
            RECENT_MOOD => vec![edit("set_mood", json!("心情很糟糕"))],
            AUTOMATIC_INTEREST if is_automatic_profile(request) => {
                vec![edit("add_interest", json!("拼模型"))]
            }
            AUTOMATIC_NOTE if is_automatic_profile(request) => {
                vec![edit("add_note", json!("周日通常和外公做饭。"))]
            }
            FICTION | AMBIGUOUS | REPLAY => vec![],
            _ if is_automatic_profile(request) => vec![],
            text => panic!("Unexpected input to isolated profile extraction: {text}"),
        };
        (None, Some(("submit", json!({"edits":edits}))))
    } else if input == REPLAY && tools.is_empty() {
        (None, Some(("recall", json!({"query":CLAIM}))))
    } else if (input == REPLAY && tools.len() == 1)
        || (tools.is_empty()
            && matches!(
                input,
                CLAIM
                    | CORRECTION
                    | REMOVAL
                    | NAME_AGAIN
                    | CLEAR_INTERESTS
                    | CLEAR_NOTES
                    | RECENT_MOOD
                    | FICTION
                    | AMBIGUOUS
                    | INVALID_EVIDENCE
                    | MISSING_VALUE
            ))
    {
        // Deliberately over-eager, including after Recall returned the old claim.
        (None, Some((SAVE_TOOL, json!({}))))
    } else {
        let text = match input {
            PROBE => context(request, PROFILE)["preferred_name"]
                .as_str()
                .unwrap_or("资料中没有这项偏好")
                .to_owned(),
            REMOVAL | CLEAR_INTERESTS | CLEAR_NOTES | INVALID_EVIDENCE | MISSING_VALUE
            | RECENT_MOOD => {
                let status: Value =
                    serde_json::from_str(tools[0]["content"].as_str().unwrap()).unwrap();
                match status["status"].as_str().unwrap() {
                    "updated" => "资料已更新".into(),
                    "unchanged" => "资料已是所请求的状态".into(),
                    "update_unconfirmed" => "资料更新未确认".into(),
                    other => panic!("unexpected profile feedback: {other}"),
                }
            }
            REPLAY
                if tools
                    .iter()
                    .any(|tool| tool["content"].as_str().unwrap().contains(CLAIM)) =>
            {
                "查到了原文".into()
            }
            STYLE | IDENTITY => {
                let persona = context(request, PERSONA);
                let name = persona["name"].as_str().unwrap_or("Pipi");
                if input == STYLE {
                    format!("您好，我是{name}。")
                } else {
                    format!("嗨，我是{name}！")
                }
            }
            _ => "收到".into(),
        };
        (Some(text), None)
    };
    let stream = request["stream"] == true;
    let (mut message, finish) = match call {
        Some((name, args)) => {
            let mut call = json!({"id":format!("call_{name}"), "type":"function", "function":{"name":name, "arguments":args.to_string()}});
            if stream {
                call["index"] = json!(0);
            }
            (
                json!({"role":"assistant", "tool_calls":[call]}),
                "tool_calls",
            )
        }
        None => (json!({"role":"assistant", "content":text}), "stop"),
    };
    if !stream {
        return Json(json!({"id":"chat", "object":"chat.completion", "created":1, "model":"fixture", "choices":[{"index":0,"message":message,"finish_reason":finish}]})).into_response();
    }
    if let Some(text) = message["content"].as_str() {
        message["content"] = json!(format!("{text}\n"));
    }
    let chunk = |delta, finish_reason| json!({"id":"chat", "object":"chat.completion.chunk", "created":1, "model":"fixture", "choices":[{"index":0,"delta":delta,"finish_reason":finish_reason}]});
    (
        [("content-type", "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            chunk(message, Value::Null),
            chunk(json!({}), json!(finish))
        ),
    )
        .into_response()
}
