//! Opt-in real-model evaluation with synthetic tools and temporary session data.
//! The optional configured TTS route only receives these synthetic sentences.
mod fixtures;

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use super::super::{session, speech, text};
use super::real_rig;
use futures::{SinkExt, StreamExt};
use rig::core::tool::ManagedToolSink;
use rig::tool::RegisteredTool;
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;
use tracing_subscriber::{Layer, layer::SubscriberExt};

#[derive(Clone, Default)]
struct Measurements(Arc<Mutex<Vec<Value>>>, Arc<tokio::sync::Notify>);

struct Fields(serde_json::Map<String, Value>);
impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().into(), json!(format!("{value:?}")));
    }
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().into(), json!(value));
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().into(), json!(value));
    }
}
impl<S: tracing::Subscriber> Layer<S> for Measurements {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut fields = Fields(Default::default());
        event.record(&mut fields);
        if matches!(
            fields.0.get("event").and_then(Value::as_str),
            Some(
                "voice_milestone"
                    | "model_dispatch"
                    | "model_first_text"
                    | "model_usage"
                    | "prompt_parts"
            )
        ) {
            fields.0.remove("message");
            let played =
                fields.0.get("stage").and_then(Value::as_str) == Some("playback_confirmed");
            self.0.lock().unwrap().push(Value::Object(fields.0));
            if played {
                self.1.notify_one();
            }
        }
    }
}

struct Scratch(std::path::PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

async fn sample(group: &str, number: usize, events: &Measurements) -> Value {
    let (case, transcript) = fixtures::CASES[number % fixtures::CASES.len()];
    let mut config = crate::config::load().expect("configured project routes");
    assert!(
        config.mcp_url.is_none(),
        "evaluation must never connect business MCP"
    );
    let scratch = Scratch(std::env::temp_dir().join(format!(
        "ursa-voice-eval-{}-{group}-{number}",
        std::process::id()
    )));
    std::fs::create_dir(&scratch.0).unwrap();
    // Baseline prompt is pinned to the pre-V3 commit for attributable comparisons.
    if group != "final" {
        let baseline = std::process::Command::new("git")
            .args(["show", "cf24f40:server/prompts/default.md"])
            .output()
            .unwrap();
        assert!(
            baseline.status.success(),
            "baseline prompt commit unavailable"
        );
        config.system_prompt_file = scratch.0.join("baseline.md");
        std::fs::write(&config.system_prompt_file, baseline.stdout).unwrap();
    }
    let effort = match group {
        "default" => "default",
        "none" => "none",
        _ => "low",
    };
    config.reasoning = crate::config::reasoning::Reasoning::resolve(
        &config.text.model,
        config.disable_thinking,
        &|name| (name == "URSA_VOICE_REASONING").then(|| effort.into()),
    )
    .unwrap();
    let session = Arc::new(session::agent_session(&config).await.unwrap());
    let calls = Arc::new(Mutex::new(Vec::new()));
    let tools = fixtures::tools(Arc::clone(&calls), case);
    if matches!(group, "selected" | "final") {
        session.mcp_sink().add_managed_tools(tools);
    } else {
        session.tools.add_managed_tools(
            tools
                .into_iter()
                .map(|tool| session::owned_tool(RegisteredTool::from_dynamic(tool)))
                .collect(),
        );
    }
    let ready = Arc::new(Mutex::new(None));
    let mark = Arc::clone(&ready);
    let spoken = Arc::new(Mutex::new(Vec::new()));
    let speech = Arc::clone(&spoken);
    let http = reqwest::Client::builder()
        .timeout(config.http_timeout)
        .build()
        .unwrap();
    let tts = speech::synthesize(
        http,
        config.synthesize.clone(),
        config.synthesize_voice.clone(),
    );
    let mock_tts = std::env::var("URSA_VOICE_EVAL_TTS").as_deref() == Ok("mock");
    let doubles = server::SessionDoubles {
        transcribe: Arc::new(move |_| {
            *mark.lock().unwrap() = Some(Instant::now());
            Box::pin(async move { Ok(transcript.into()) })
        }),
        complete: text::complete(session),
        synthesize: Arc::new(move |text, heard, generation| {
            speech.lock().unwrap().push(text.clone());
            let tts = Arc::clone(&tts);
            Box::pin(async move {
                if mock_tts {
                    Ok(vec![1i16; 320])
                } else {
                    tts(text, heard, generation).await
                }
            })
        }),
        summarize: server::Summarize::unmeasured(Arc::new(|_, _, _, _| {
            Box::pin(async {
                Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
            })
        })),
    };
    let offset = events.0.lock().unwrap().len();
    let bound = server::bind(doubles, &scratch.0, "127.0.0.1:0")
        .await
        .unwrap();
    let mut socket = real_rig::open(bound.local_addr).await;
    let started = Instant::now();
    real_rig::say(&mut socket).await;
    let mut first_packet = None;
    let result = tokio::time::timeout(Duration::from_secs(90), async {
        while let Some(frame) = socket.next().await {
            match frame.map_err(|e| e.to_string())? {
                Message::Binary(_) => {
                    if first_packet.is_none() {
                        first_packet = ready.lock().unwrap().map(|at| at.elapsed().as_millis());
                    }
                }
                Message::Text(text) => {
                    if let Some(id) = protocol::parse_segment_end(&text) {
                        // This synthetic client acknowledges receipt immediately;
                        // there is no hardware playback measurement in this harness.
                        real_rig::played(&mut socket, id).await;
                    }
                    if let Some(id) = protocol::parse_audio_end(&text) {
                        real_rig::played(&mut socket, id).await;
                        return Ok::<_, String>(());
                    }
                    if text.contains("\"type\":\"error\"") {
                        return Err(text.to_string());
                    }
                }
                _ => {}
            }
        }
        Err("connection closed before final audio marker".into())
    })
    .await;
    let confirmed = if matches!(&result, Ok(Ok(()))) {
        tokio::time::timeout(Duration::from_secs(2), events.1.notified())
            .await
            .is_ok()
    } else {
        false
    };
    let elapsed = started.elapsed().as_millis();
    bound.shutdown().await;
    let error = match result {
        Ok(Ok(())) if confirmed => None,
        Ok(Ok(())) => Some("playback receipt confirmation not observed".into()),
        Ok(Err(e)) => Some(e),
        Err(_) => Some("sample timed out".into()),
    };
    let measurements = events.0.lock().unwrap()[offset..].to_vec();
    json!({"group":group,"number":number,"case":case,"reasoning":effort,"tts":if mock_tts {"mock"} else {"configured"},"ok":error.is_none(),"error":error,"client_first_packet_since_transcript_ms":first_packet,"complete_ms":elapsed,"spoken":*spoken.lock().unwrap(),"calls":*calls.lock().unwrap(),"measurements":measurements})
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "calls configured model/TTS with synthetic tools; run tools/voice-eval.py"]
async fn live_voice_response_comparison() {
    let events = Measurements::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(events.clone()))
        .unwrap();
    let count: usize = std::env::var("URSA_VOICE_EVAL_COUNT")
        .unwrap_or_else(|_| "20".into())
        .parse()
        .unwrap();
    let groups = std::env::var("URSA_VOICE_EVAL_GROUPS")
        .unwrap_or_else(|_| "default,low,none,selected,final".into());
    let groups = groups.split(',').collect::<Vec<_>>();
    assert!(
        groups
            .iter()
            .all(|group| matches!(*group, "default" | "low" | "none" | "selected" | "final"))
    );
    let mut output =
        std::fs::File::create(std::env::var("URSA_VOICE_EVAL_OUTPUT").expect("output path"))
            .unwrap();
    let mut errors = 0;
    for number in 0..count {
        // Rotate order each round to expose cache/network order effects.
        for step in 0..groups.len() {
            let group = groups[(step + number) % groups.len()];
            let record = sample(group, number, &events).await;
            errors += usize::from(record["ok"] != true);
            writeln!(output, "{record}").unwrap();
            output.flush().unwrap();
            println!(
                "VOICE_EVAL group={group} sample={number} case={} ok={} first_packet_ms={} complete_ms={}",
                record["case"],
                record["ok"],
                record["client_first_packet_since_transcript_ms"],
                record["complete_ms"]
            );
        }
    }
    assert_eq!(errors, 0, "all failures retained in evaluation output");
}
