use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use axum::{Json, Router, http::StatusCode, response::IntoResponse, routing::post};
use rig::{AgentBuilder, http_client::ReqwestClient, providers::openai::wire::OpenAIConfig};
use rig_memory::{DirStore, Store};
use serde_json::{Value, json};
use server::agent::{Agent, ConversationId, Observation, Reply, SpokenTurn};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Notify},
};
use tokio_util::sync::CancellationToken;

const TARGET: &str = "The peregrine falcon nests beneath the clock tower.";
const CONTROL: &str = "The sourdough starter lives in a blue ceramic jar.";
const OTHER: &str = "The harbor pilot uses the eastern lighthouse.";
const QUERY: &str = "Where did the raptor build its home?";
const FOLLOW_UP: &str = "Continue from the recent and earlier context.";
const TOOL_QUERY: &str = "Use recall to find the raptor's home.";

#[path = "voice_30/deletion.rs"]
mod deletion;
#[path = "voice_30/observation_storage.rs"]
mod observation_storage;
#[path = "support/profile.rs"]
mod profile;
#[path = "voice_30/projection.rs"]
mod projection;

#[tokio::test]
async fn long_conversation_preserves_originals_and_recalls_sources_after_restart() {
    tokio::time::timeout(Duration::from_secs(25), async {
        let provider = Provider::start().await;
        let directory = tempfile::tempdir().unwrap();
        let main: ConversationId = "field-notes".parse().unwrap();
        let other: ConversationId = "harbor".parse().unwrap();
        let agent = provider.agent(directory.path());
        ask(&agent, &other, OTHER).await;
        ask(&agent, &main, TARGET).await;
        for turn in 1..24 {
            let text = if turn == 13 {
                CONTROL.to_owned()
            } else {
                format!("Field note {turn}: the weather was ordinary.")
            };
            ask(&agent, &main, &text).await;
        }
        let original = agent.history(&main).await.unwrap();
        let target = original
            .iter()
            .find(|entry| contains(&entry.message, TARGET))
            .unwrap();
        let control = original
            .iter()
            .find(|entry| contains(&entry.message, CONTROL))
            .unwrap();
        assert_ne!(target.source, control.source);
        let observations = wait_for_observations(&agent, &main, |notes| {
            notes.iter().any(|item| item.reflection && item.sources.contains(&target.source))
                && notes.iter().any(|item| item.sources.contains(&control.source))
        }).await;
        assert!(observations.iter().any(|observation| observation.reflection
            && observation.text.contains("Falcon observation")
            && observation.sources.contains(&target.source)));
        assert!(
            observations
                .iter()
                .any(|observation| observation.text.contains("Blue jar observation")
                    && observation.sources.contains(&control.source)
                    && !observation.sources.contains(&target.source))
        );
        assert!(agent.observations(&other).await.unwrap().is_empty());
        drop(agent);

        let store = DirStore::open(directory.path().join("voice-sessions")).unwrap();
        let log = store.read_log("conversation-field-notes").unwrap();
        let raw_history = String::from_utf8(log).unwrap();
        assert!(raw_history.contains(TARGET));
        assert!(raw_history.contains(CONTROL));
        assert!(!raw_history.contains("Falcon observation"));
        let saved = rig_memory::load(&store, "conversation-field-notes").unwrap();
        assert_eq!(saved.entries().map(|entry| entry.id).collect::<Vec<_>>(), original.iter().map(|entry| entry.source.message_id).collect::<Vec<_>>());
        let agent = provider.agent(directory.path());
        assert_eq!(agent.observations(&main).await.unwrap(), observations);
        ask(&agent, &main, FOLLOW_UP).await;
        let requests = provider.requests.lock().await.clone();
        assert!(requests.iter().any(
            |request| request.to_string().contains("Observe older messages")
                && request.to_string().contains(TARGET)
        ));
        assert!(requests.iter().any(|request| {
            request
                .to_string()
                .contains("Compress earlier observations")
        }));
        let next = requests
            .iter()
            .find(|request| {
                request["stream"] == true && request["messages"].to_string().contains(FOLLOW_UP)
            })
            .unwrap();
        let context = next["messages"].to_string();
        assert!(context.contains("Falcon observation"));
        assert!(context.contains("Field note 23: the weather was ordinary."));
        assert!(!context.contains(TARGET));
        assert!(!context.contains(OTHER));
        assert_eq!(
            &agent.history(&main).await.unwrap()[..original.len()],
            original
        );

        let results = agent.recall(QUERY).await.unwrap();
        assert!(results.indexed_sources >= original.len());
        assert_eq!(results.hits[0].source, target.source);
        assert_eq!(results.hits[0].message, target.message);
        assert_eq!(agent.original(&results.hits[0].source).await.unwrap().as_ref(), Some(target));
        let retained = agent
            .recall("Where is the fermented dough culture kept?")
            .await
            .unwrap();
        assert_eq!(retained.hits[0], *control);
        let harbor = agent
            .recall("Which beacon guides the port navigator?")
            .await
            .unwrap();
        assert_eq!(harbor.hits[0].source.conversation, other);
        assert!(contains(&harbor.hits[0].message, OTHER));

        ask(&agent, &other, TOOL_QUERY).await;
        let requests = provider.requests.lock().await;
        let tool_response = requests
            .iter()
            .filter(|request| request["stream"] == true)
            .find_map(|request| {
                request["messages"].as_array()?.iter().find(|message| {
                    message["role"] == "tool" && message["tool_call_id"] == "recall_fixture"
                })
            })
            .expect("real Rig turn receives the Recall tool result");
        let tool_result: Value = serde_json::from_str(tool_response["content"].as_str().unwrap()).unwrap();
        assert_eq!(tool_result["hits"][0]["source"], json!(target.source));
        assert_eq!(tool_result["hits"][0]["text"], TARGET);
        assert!(!tool_result.to_string().contains(TOOL_QUERY));
        drop(requests);
        let harbor_log = String::from_utf8(store.read_log("conversation-harbor").unwrap()).unwrap();
        assert!(!harbor_log.contains(TARGET));
        assert!(!harbor_log.contains("recall_fixture"));
        assert!(
            agent
                .history(&other)
                .await
                .unwrap()
                .iter()
                .all(|entry| !contains(&entry.message, TARGET))
        );
        println!("{}", json!({
            "issue": 30, "store": "Rig DirStore", "observed_conversation": main,
            "observations_before_restart": observations.len(),
            "reflections_before_restart": observations.iter().filter(|item| item.reflection).count(),
            "recent_original_in_next_context": true, "observation_in_next_context": true,
            "indexed_sources": results.indexed_sources, "target_source": target.source,
            "independent_control_source": control.source, "cross_conversation_tool_hit": true,
        }));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn failed_observation_keeps_original_context_until_retry() {
    tokio::time::timeout(Duration::from_secs(15), async {
        let provider = Provider::start().await;
        let directory = tempfile::tempdir().unwrap();
        let agent = provider.agent(directory.path());
        let conversation = ConversationId::default();
        ask(&agent, &conversation, TARGET).await;
        for turn in 1..7 {
            ask(&agent, &conversation, &format!("Note {turn}")).await;
        }
        provider
            .fail_next_observation
            .store(true, Ordering::Relaxed);
        provider
            .observation_gate
            .armed
            .store(true, Ordering::Relaxed);
        ask(&agent, &conversation, "trigger failing observation").await;
        provider.observation_gate.entered.notified().await;

        // The observer cannot return before the next foreground reply finishes.
        ask(&agent, &conversation, "answer while observation is pending").await;
        let first = streamed_request(&provider, "answer while observation is pending").await;
        assert!(first["messages"].to_string().contains(TARGET));
        assert!(agent.observations(&conversation).await.unwrap().is_empty());
        provider.observation_gate.release.notify_one();
        wait_for_observations(&agent, &conversation, |notes| !notes.is_empty()).await;
        ask(&agent, &conversation, "use saved observation").await;
        let second = streamed_request(&provider, "use saved observation").await;
        assert!(!second["messages"].to_string().contains(TARGET));
        assert!(
            second["messages"]
                .to_string()
                .contains("Falcon observation")
        );
        assert_eq!(agent.observations(&conversation).await.unwrap().len(), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn failed_input_save_stops_before_calling_the_provider() {
    let provider = Provider::start().await;
    let directory = tempfile::tempdir().unwrap();
    let conversation = ConversationId::default();
    let agent = provider.agent(directory.path());
    let path = directory.path().join("voice-sessions/.rig-memory.lock");
    std::fs::create_dir_all(&path).unwrap();
    let mut replies = agent
        .ask(SpokenTurn::new(
            conversation.clone(),
            TARGET,
            Vec::new(),
            CancellationToken::new(),
        ))
        .await
        .unwrap();
    assert!(matches!(replies.recv().await, Some(Reply::Failed)));
    assert!(replies.recv().await.is_none());
    assert!(provider.requests.lock().await.is_empty());
    std::fs::remove_dir(path).unwrap();
    assert!(agent.history(&conversation).await.unwrap().is_empty());
    ask(&agent, &conversation, CONTROL).await;
}

async fn wait_for_observations(
    agent: &Agent,
    conversation: &ConversationId,
    ready: impl Fn(&[Observation]) -> bool,
) -> Vec<Observation> {
    loop {
        let observations = agent.observations(conversation).await.unwrap();
        if ready(&observations) {
            return observations;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn streamed_request(provider: &Provider, text: &str) -> Value {
    provider
        .requests
        .lock()
        .await
        .iter()
        .find(|request| request["stream"] == true && request["messages"].to_string().contains(text))
        .expect("fixture got the requested foreground turn")
        .clone()
}

fn contains(message: &rig::completion::Message, text: &str) -> bool {
    serde_json::to_string(message).unwrap().contains(text)
}

async fn ask(agent: &Agent, conversation: &ConversationId, text: &str) {
    let mut replies = agent
        .ask(SpokenTurn::new(
            conversation.clone(),
            text,
            Vec::new(),
            CancellationToken::new(),
        ))
        .await
        .unwrap();
    let mut spoke = false;
    while let Some(reply) = replies.recv().await {
        match reply {
            Reply::Segment { .. } => spoke = true,
            Reply::SegmentEnd => {}
            Reply::Background(_) => panic!("Standalone Agent emitted an automatic result"),
            Reply::Failed => panic!("Agent turn failed for {text}"),
        }
    }
    assert!(spoke, "Agent did not answer {text}");
}

#[derive(Default)]
struct ProviderGate {
    armed: AtomicBool,
    entered: Notify,
    release: Notify,
}

impl ProviderGate {
    async fn pause_once(&self) {
        if self.armed.swap(false, Ordering::Relaxed) {
            self.entered.notify_one();
            self.release.notified().await;
        }
    }
}

struct Provider {
    url: String,
    requests: Arc<Mutex<Vec<Value>>>,
    fail_next_observation: Arc<AtomicBool>,
    observation_gate: Arc<ProviderGate>,
    query_gate: Arc<ProviderGate>,
    recall_reply_gate: Arc<ProviderGate>,
}

impl Provider {
    async fn start() -> Self {
        let requests = Arc::new(Mutex::new(Vec::new()));
        let chat_requests = requests.clone();
        let fail_next_observation = Arc::new(AtomicBool::new(false));
        let fail = fail_next_observation.clone();
        let observation_gate = Arc::new(ProviderGate::default());
        let observer = observation_gate.clone();
        let query_gate = Arc::new(ProviderGate::default());
        let query = query_gate.clone();
        let recall_reply_gate = Arc::new(ProviderGate::default());
        let recall_reply = recall_reply_gate.clone();
        let app = Router::new()
            .route(
                "/chat/completions",
                post(move |Json(body): Json<Value>| async move {
                    chat_requests.lock().await.push(body.clone());
                    if let Some(response) = profile::no_profile_edits(&body) {
                        return response;
                    }
                    if body["stream"] != true {
                        observer.pause_once().await;
                        if fail.swap(false, Ordering::Relaxed) {
                            return StatusCode::BAD_REQUEST.into_response();
                        }
                    } else if body["messages"].as_array().is_some_and(|messages| {
                        messages.iter().any(|message| {
                            message["role"] == "tool" && message["tool_call_id"] == "recall_fixture"
                        })
                    }) {
                        recall_reply.pause_once().await;
                    }
                    chat(body)
                }),
            )
            .route(
                "/embeddings",
                post(move |Json(body): Json<Value>| async move {
                    if body["input"] == json!([QUERY]) {
                        query.pause_once().await;
                    }
                    embeddings(Json(body)).await
                }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(axum::serve(listener, app).into_future());
        Self {
            url,
            requests,
            fail_next_observation,
            observation_gate,
            query_gate,
            recall_reply_gate,
        }
    }

    fn agent(&self, path: &std::path::Path) -> Agent {
        let provider = OpenAIConfig::new("fixture")
            .with_base_url(&self.url)
            .connect(ReqwestClient::default());
        let model = provider.chat("voice-fixture").erase();
        Agent::start(
            AgentBuilder::new(model.clone()).build(),
            model,
            provider.embedding("recall-fixture", Some(4)).erase(),
            path,
            None,
        )
        .unwrap()
    }
}

fn chat(request: Value) -> axum::response::Response {
    let messages = request["messages"].to_string();
    if request["stream"] == true && projection::rejects(&request) {
        return StatusCode::BAD_REQUEST.into_response();
    }
    if request["stream"] != true {
        let fixture_answer = projection::completion(&request, &messages);
        let reflects = messages.contains("Compress earlier observations");
        let falcon = messages.contains(if reflects {
            "Falcon observation"
        } else {
            TARGET
        });
        let jar = messages.contains(if reflects {
            "Blue jar observation"
        } else {
            CONTROL
        });
        let text = if let Some(answer) = fixture_answer.as_deref() {
            answer
        } else if falcon && jar && reflects {
            "Falcon observation: a raptor nests near a landmark. Blue jar observation: baking culture."
        } else if falcon && jar {
            "Falcon observation: the peregrine nested near the tall landmark in the field notes. The user supplied the location as an observation. Blue jar observation: the user keeps a baking culture in a ceramic jar."
        } else if falcon && reflects {
            "Falcon observation: a raptor nests near a landmark."
        } else if falcon {
            "Falcon observation: the peregrine nested near the tall landmark in the field notes. The user supplied the location as an observation."
        } else if jar {
            "Blue jar observation: the user keeps a baking culture in a ceramic jar."
        } else {
            "Observation: these entries cover ordinary weather alongside earlier field notes."
        };
        return Json(json!({"id":"chat","object":"chat.completion","created":1,"model":"voice-fixture",
            "choices":[{"index":0,"message":{"role":"assistant","content":text},"finish_reason":"stop"}]})).into_response();
    }
    let use_tool = messages.contains(TOOL_QUERY) && !messages.contains("\"role\":\"tool\"");
    let (delta, reason) = if let Some(calls) = projection::tool_calls(&request) {
        (json!({"role":"assistant","tool_calls":calls}), "tool_calls")
    } else if use_tool {
        (
            json!({"role":"assistant","tool_calls":[{"index":0,"id":"recall_fixture","type":"function",
            "function":{"name":"recall","arguments":json!({"query":QUERY}).to_string()}}]}),
            "tool_calls",
        )
    } else {
        (
            json!({"role":"assistant","content":"Understood.\n"}),
            "stop",
        )
    };
    let chunk = |delta, finish_reason| {
        json!({"id":"chat","object":"chat.completion.chunk","created":1,
        "model":"voice-fixture","choices":[{"index":0,"delta":delta,"finish_reason":finish_reason}]})
    };
    (
        [("content-type", "text/event-stream")],
        format!(
            "data: {}\n\ndata: {}\n\ndata: [DONE]\n\n",
            chunk(delta, Value::Null),
            chunk(json!({}), json!(reason))
        ),
    )
        .into_response()
}

async fn embeddings(Json(request): Json<Value>) -> Json<Value> {
    let data: Vec<_> = request["input"]
        .as_array()
        .unwrap()
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let text = item.as_str().unwrap();
            let vector = if text.contains("peregrine") || text.contains("raptor") {
                [1.0, 0.0, 0.0, 0.0]
            } else if text.contains("sourdough") || text.contains("fermented dough") {
                [0.0, 1.0, 0.0, 0.0]
            } else if text.contains("lighthouse") || text.contains("beacon") {
                [0.0, 0.0, 1.0, 0.0]
            } else {
                [0.0, 0.0, 0.0, 1.0]
            };
            json!({"object":"embedding","embedding":vector,"index":index})
        })
        .collect();
    Json(
        json!({"object":"list","model":"recall-fixture","data":data,"usage":{"prompt_tokens":1,"total_tokens":1}}),
    )
}
