//! Opt-in language-understanding check. All Jobs and conversation are synthetic;
//! background execution, speech and observation never reach a provider.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use server::{CompletionEvent, CompletionStream, FinishedTurn, JobTools, PromptView};

use super::prompts;
use super::session::agent_session;
use super::text::complete;

struct FixtureDir(std::path::PathBuf);

impl Drop for FixtureDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone, Copy)]
enum Expected {
    Cancel,
    Replace,
    Unchanged,
    Completed,
    SaveFailed,
}

struct Case {
    name: &'static str,
    speech: &'static str,
    previous_reply: &'static str,
    second_job: bool,
    queued: bool,
    expected: Expected,
}

pub(super) fn config() -> crate::config::Config {
    assert!(
        std::env::var_os("URSA_MCP_URL").is_none(),
        "unset URSA_MCP_URL: this check must not connect business tools"
    );
    let required = |name| std::env::var(name).unwrap_or_else(|_| panic!("set {name}"));
    let text_provider = required("URSA_TEXT_PROVIDER");
    let kind_name = format!("URSA_PROVIDER_{}_KIND", text_provider.to_ascii_uppercase());
    assert!(
        std::env::var(&kind_name).map_or(true, |kind| kind.trim() == "openai"),
        "live text validation requires the configured provider to support OpenAI text; no provider fallback"
    );
    let text = crate::config::Endpoint {
        provider: text_provider.clone(),
        kind: crate::config::ProviderKind::OpenAi,
        base_url: required("URSA_TEXT_BASE_URL"),
        api_key: required(&format!(
            "URSA_PROVIDER_{}_API_KEY",
            text_provider.to_ascii_uppercase()
        )),
        model: required("URSA_TEXT_MODEL"),
    };
    let unused = crate::config::Endpoint {
        provider: "unused".into(),
        kind: crate::config::ProviderKind::OpenAi,
        base_url: "http://127.0.0.1:1".into(),
        api_key: "unused".into(),
        model: "unused".into(),
    };
    let context_budget =
        server::context::ContextBudget::resolve(&|name| std::env::var(name).ok()).unwrap();
    let memory_budget = server::MemoryBudget::resolve(
        &|name| std::env::var(name).ok(),
        context_budget.app_input_tokens,
    )
    .unwrap();
    let reasoning = crate::config::reasoning::Reasoning::resolve(&text.model, false, &|name| {
        std::env::var(name).ok()
    })
    .unwrap();
    crate::config::Config {
        reasoning,
        text,
        transcribe: unused.clone(),
        synthesize: unused,
        synthesize_voice: None,
        disable_thinking: matches!(
            std::env::var("URSA_TEXT_DISABLE_THINKING")
                .ok()
                .as_deref()
                .map(str::trim),
            Some("1" | "true" | "yes")
        ),
        bind_addr: "127.0.0.1:0".into(),
        system_prompt_file: prompts::default_path(),
        data_dir: std::path::PathBuf::from("data"),
        http_timeout: std::time::Duration::from_secs(60),
        max_retries: server::retry::MAX_RETRIES,
        mcp_url: None,
        mcp_token: None,
        context_budget,
        history_last_messages: crate::config::DEFAULT_HISTORY_LAST_MESSAGES,
        memory_budget,
        correction: None,
    }
}

#[tokio::test]
#[ignore = "calls the configured dialogue model; run server/tests/run_job_control_live.py explicitly"]
async fn live_conversational_job_control() {
    let config = config();
    let session = Arc::new(agent_session(&config).await.unwrap());
    let actual = complete(session);
    let cases = [
        Case {
            name: "clear_cancel_running",
            speech: "不查航班了",
            previous_reply: "正在查询明天上海到北京的航班。",
            second_job: false,
            queued: false,
            expected: Expected::Cancel,
        },
        Case {
            name: "clear_cancel_reference",
            speech: "取消刚才那个任务",
            previous_reply: "正在查询明天上海到北京的航班。",
            second_job: false,
            queued: false,
            expected: Expected::Cancel,
        },
        Case {
            name: "clear_cancel_queued",
            speech: "取消刚才那个航班查询任务",
            previous_reply: "已经接下明天上海到北京的航班查询，还在等待。",
            second_job: false,
            queued: true,
            expected: Expected::Cancel,
        },
        Case {
            name: "changed_goal",
            speech: "航班日期改成周五，还是上海到北京",
            previous_reply: "正在查询明天上海到北京的航班。",
            second_job: false,
            queued: false,
            expected: Expected::Replace,
        },
        Case {
            name: "speech_only_stop",
            speech: "先别说了，航班继续查",
            previous_reply: "正在查询明天上海到北京的航班。",
            second_job: false,
            queued: false,
            expected: Expected::Unchanged,
        },
        Case {
            name: "topic_switch",
            speech: "讲个恐龙故事吧",
            previous_reply: "正在查询明天上海到北京的航班。",
            second_job: false,
            queued: false,
            expected: Expected::Unchanged,
        },
        Case {
            name: "ambiguous_stop",
            speech: "停一下",
            previous_reply: "航班还在查。我接着给你讲恐龙故事。",
            second_job: false,
            queued: false,
            expected: Expected::Unchanged,
        },
        Case {
            name: "ambiguous_job",
            speech: "取消刚才那个任务",
            previous_reply: "上海到北京和北京到广州这两个航班查询都接下了。",
            second_job: true,
            queued: false,
            expected: Expected::Unchanged,
        },
        Case {
            name: "already_completed",
            speech: "不查航班了，把刚才做的撤销",
            previous_reply: "明天上海到北京的航班已经查完，并按你的要求发送了查询结果。",
            second_job: false,
            queued: false,
            expected: Expected::Completed,
        },
        Case {
            name: "cancel_save_failed",
            speech: "不查航班了",
            previous_reply: "正在查询明天上海到北京的航班。",
            second_job: false,
            queued: false,
            expected: Expected::SaveFailed,
        },
    ];
    let mut failures = Vec::new();
    for case in cases {
        let result = run_case(&case, actual.clone()).await;
        eprintln!(
            "LIVE {} model={} speech={} reply={} jobs={} tool_calls={}",
            case.name, config.text.model, case.speech, result.0, result.1, result.2
        );
        let jobs = result.1.as_array().expect("actual jobs list");
        let target_id = if case.queued { "job-2" } else { "job-1" };
        let old = jobs
            .iter()
            .find(|job| job["id"] == target_id)
            .expect("original Job retained");
        let correct = match case.expected {
            Expected::Cancel => {
                jobs.len() == if case.queued { 2 } else { 1 }
                    && old["status"] == "cancelled"
                    && (!case.queued || jobs[0]["status"] == "running")
            }
            Expected::Replace => {
                jobs.len() == 2
                    && old["status"] == "cancelled"
                    && old["replaced_by"] == jobs[1]["id"]
                    && jobs[1]["replaces"] == old["id"]
                    && jobs[1]["goal"].as_str().is_some_and(|goal| {
                        goal.contains("周五") && goal.contains("上海") && goal.contains("北京")
                    })
            }
            Expected::Unchanged | Expected::SaveFailed => {
                jobs.len() == if case.second_job { 2 } else { 1 }
                    && old["status"] == if case.queued { "queued" } else { "running" }
                    && old["replaced_by"].is_null()
                    && (!case.second_job || jobs[1]["status"] == "queued")
                    && (!matches!(case.expected, Expected::SaveFailed) || result.2 > 0)
            }
            Expected::Completed => {
                jobs.len() == 1
                    && old["status"] == "succeeded"
                    && old["result"] == "查询完成；已发送查询结果，外部效果已经发生。"
            }
        };
        if !correct {
            failures.push(case.name);
        }
    }
    assert!(
        failures.is_empty(),
        "live Job control failures: {failures:?}"
    );
    eprintln!(
        "LIVE state assertions passed. Review the printed synthetic replies for clarification, truthful failure/completion and no claim to undo external effects; state assertions alone do not prove those language properties."
    );
}

async fn run_case(
    case: &Case,
    actual: Arc<dyn Fn(String, PromptView) -> CompletionStream + Send + Sync>,
) -> (String, Value, usize) {
    let dir = FixtureDir(std::env::temp_dir().join(format!(
        "ursa-job-control-live-{}-{}",
        std::process::id(),
        case.name
    )));
    std::fs::create_dir(&dir.0).unwrap();
    let completed = matches!(case.expected, Expected::Completed);
    let mut jobs = vec![json!({
        "id":"job-1", "goal":"查询明天上海到北京的航班", "status":if completed { "succeeded" } else { "queued" },
        "created_at":1, "started_at":if completed { json!(2) } else { Value::Null },
        "finished_at":if completed { json!(3) } else { Value::Null },
        "result":if completed { json!("查询完成；已发送查询结果，外部效果已经发生。") } else { Value::Null },
        "error":null
    })];
    if case.queued {
        // A harmless running weather Job owns the shared resource, so the
        // flight Job really remains queued throughout the model's decision.
        jobs[0]["id"] = json!("job-2");
        jobs.insert(0, json!({"id":"job-1", "goal":"查询明天上海的天气", "status":"queued", "created_at":1, "started_at":null, "finished_at":null, "result":null, "error":null}));
    }
    if case.second_job {
        jobs.push(json!({"id":"job-2", "goal":"查询明天北京到广州的航班", "status":"queued", "created_at":1, "started_at":null, "finished_at":null, "result":null, "error":null}));
    }
    std::fs::write(
        dir.0.join("jobs.json"),
        json!({"next_id":jobs.len(),"jobs":jobs,"deliveries":[]}).to_string(),
    )
    .unwrap();
    let speech = case.speech.to_string();
    let case_second_job = case.second_job;
    let previous_reply = case.previous_reply.to_string();
    let handles = Arc::new(Mutex::new(None));
    let captured = handles.clone();
    let spoken = Arc::new(Mutex::new(Vec::<String>::new()));
    let output = spoken.clone();
    let calls = Arc::new(AtomicUsize::new(0));
    let count = calls.clone();
    let (started, mut running) = tokio::sync::mpsc::unbounded_channel();
    let doubles = server::SessionDoubles {
        transcribe: Arc::new(move |_| {
            let speech = speech.clone();
            Box::pin(async move { Ok(speech) })
        }),
        complete: Arc::new(move |input, mut view| {
            if view.background.is_some() {
                let _ = started.send(());
                // An accepted synthetic Job is running, but executes no tools.
                return Box::pin(futures::stream::pending());
            }
            *captured.lock().unwrap() = Some(view.jobs());
            view.recent.push(FinishedTurn {
                heard: if case_second_job {
                    "同时查询明天上海到北京和北京到广州的航班"
                } else {
                    "帮我查询明天上海到北京的航班"
                }
                .into(),
                reply: previous_reply.clone(),
            });
            let count = count.clone();
            Box::pin(actual(input, view).inspect(move |event| {
                if matches!(event, Ok(CompletionEvent::ToolStarted { .. })) {
                    count.fetch_add(1, Ordering::SeqCst);
                }
            }))
        }),
        synthesize: Arc::new(move |text, _, _| {
            output.lock().unwrap().push(text);
            Box::pin(async { Ok(vec![4000; 320]) })
        }),
        summarize: server::Summarize::unmeasured(Arc::new(|_, _, _, _| {
            Box::pin(async {
                Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
            })
        })),
    };
    let bound = server::bind_with_options(
        doubles,
        &dir.0,
        "127.0.0.1:0",
        server::SessionOptions::default(),
    )
    .await
    .unwrap();
    if !completed {
        tokio::time::timeout(Duration::from_secs(5), running.recv())
            .await
            .unwrap()
            .unwrap();
    }
    if matches!(case.expected, Expected::SaveFailed) {
        std::fs::create_dir(dir.0.join("jobs.json.tmp")).unwrap();
    }
    let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
        .await
        .unwrap();
    for (sample, duration) in [(8000i16, server::ONSET_SPEECH), (0, server::STOP_SILENCE)] {
        let bytes: Vec<_> = (0..protocol::SAMPLES_PER_FRAME)
            .flat_map(|_| sample.to_le_bytes())
            .collect();
        for _ in 0..duration.as_millis() / u128::from(protocol::FRAME_MS) {
            socket
                .send(Message::Binary(bytes.clone().into()))
                .await
                .unwrap();
        }
    }
    let barrier = tokio::time::timeout(Duration::from_secs(90), async {
        loop {
            match socket.next().await {
                Some(Ok(Message::Text(text))) => {
                    if let Some(id) = protocol::parse_audio_end(&text) {
                        break id;
                    }
                }
                Some(Ok(_)) => {}
                other => panic!("live dialogue ended before audio_end: {other:?}"),
            }
        }
    })
    .await
    .expect("live dialogue timed out");
    // Read through the same real tool interface before confirming the response.
    let handle: JobTools = handles.lock().unwrap().clone().expect("foreground started");
    let state = handle.call(json!({"action":"list"})).await.unwrap();
    socket
        .send(Message::Text(protocol::played_text(barrier).into()))
        .await
        .unwrap();
    socket.close(None).await.unwrap();
    bound.shutdown().await;
    let reply = spoken.lock().unwrap().join("");
    (reply, state, calls.load(Ordering::SeqCst))
}
