mod delivery;
mod history;
mod relatedness;
mod scheduled_execution;

use crate::support::fixture::{self, Device, Fixture, Request, segment, tool};
use server::{
    config::{Endpoint, ProviderKind},
    providers::speech,
    voice_server,
};

use std::{io, sync::Arc, time::Duration};

use protocol::voice::{PlayoutCursor, TurnEpoch, TurnOrigin, VoiceEvent};
use serde_json::{Value, json};
use server::agent::{
    Agent, ConversationId, SubagentCompletion, SubagentId, SubagentState,
    scheduled_tasks::ScheduleClock,
};
use tokio::{
    net::TcpListener,
    sync::{Notify, broadcast, mpsc},
    task::JoinHandle,
    time::timeout,
};
use tokio_util::sync::CancellationToken;
use tracing::Level;
use tracing_subscriber::{Layer as _, filter::filter_fn, layer::SubscriberExt as _};

const TIMEOUT: Duration = Duration::from_secs(12);
const ARCHIVE: &str = "Investigate the station history";
const FORECAST: &str = "Find tomorrow's station forecast";
const ARCHIVED: &str = "The archived reading was 12.";
const FORECASTED: &str = "Tomorrow's station forecast is clear.";

#[tokio::test]
async fn waiting_user_hears_completion_after_the_active_spoken_segment() {
    timeout(TIMEOUT, async {
        let mut system = System::start().await;
        let mut device = system.connect().await;
        let subagent = system.handoff(&mut device, 1, 1, ARCHIVE).await;
        begin(&mut device, 4).await;
        system.classify(&[ARCHIVE], &["related"]).await;
        system
            .model()
            .await
            .answer(text("I’m still checking the archive."));
        let waiting = system
            .spoken(&mut device, "I’m still checking the archive.")
            .await;
        let completed = system.finish(subagent, 1, ARCHIVED).await;
        device.acknowledge(waiting).await;
        let result = system.spoken(&mut device, ARCHIVED).await;
        device.acknowledge(waiting).await;
        assert!(system.delivery_events.try_recv().is_err());
        device.acknowledge(result).await;
        system.delivery_event(&completed, "Confirmed");
        device.acknowledge(result).await;
        assert!(system.delivery_events.try_recv().is_err());
        let lookup = system.begin_query(&mut device, &completed).await;
        let prompt = lookup.body.to_string();
        assert!(prompt.contains("still checking the archive."));
        assert!(prompt.contains(ARCHIVED));
        system
            .query_reply(&mut device, &completed, ARCHIVED, lookup)
            .await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn recording_wins_and_supplemental_reply_reuses_completed_facts() {
    timeout(TIMEOUT, async {
        let mut system = System::start().await;
        let mut device = system.connect().await;
        let subagent = system.handoff(&mut device, 1, 1, ARCHIVE).await;
        press(&mut device).await;
        // The device stays recording until the #33 post-persistence event arrives.
        // Any early result audio precedes the expected result below and fails the test.
        let completed = system.finish(subagent, 1, ARCHIVED).await;
        device.acknowledge(90_000).await;
        device.record_sample(5).await;
        system.classify(&[ARCHIVE], &["related"]).await;
        let foreground = system.model().await;
        assert!(foreground.body.to_string().contains(ARCHIVED));
        foreground.answer(json!({"tool_calls":[station("timestamp")]}));
        let timestamp = system.fixture.calls.recv().await.unwrap();
        assert_eq!(timestamp.body["arguments"]["station"], "timestamp");
        timestamp.answer(json!("08:00 UTC"));
        let next = system.model().await;
        assert!(next.body.to_string().contains("08:00 UTC"));
        next.answer(text("That reading was recorded at 08:00 UTC."));
        let result = system.spoken(&mut device, ARCHIVED).await;
        assert!(system.delivery_events.try_recv().is_err());
        device.acknowledge(result).await;
        system.delivery_event(&completed, "Confirmed");
        system
            .hear(&mut device, "That reading was recorded at 08:00 UTC.")
            .await;
        let later = system.handoff(&mut device, 1, 2, FORECAST).await;
        let later = system.finish(later, 2, FORECASTED).await;
        system.hear(&mut device, FORECASTED).await;
        system.delivery_event(&later, "Confirmed");
        system.query(&mut device, &completed, ARCHIVED).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn changed_goal_retires_both_pending_and_finished_reports_from_automatic_delivery() {
    timeout(TIMEOUT, async {
        for finishes_during_recording in [false, true] {
            let mut system = System::start().await;
            let mut device = system.connect().await;
            let old = system.handoff(&mut device, 1, 1, ARCHIVE).await;
            press(&mut device).await;
            let old = if finishes_during_recording {
                Ok(system.finish(old, 1, ARCHIVED).await)
            } else {
                Err(old)
            };
            device.record_sample(6).await;
            system.classify(&[ARCHIVE], &["obsolete"]).await;
            let foreground = system.model().await;
            assert!(!foreground.body.to_string().contains(ARCHIVED));
            foreground.answer(handoff(FORECAST));
            let new = system.enter_subagent().await;
            let acceptance = system.spoken(&mut device, "subagent-2").await;
            let retired = match old {
                Ok(completion) => completion,
                Err(mcp) => system.finish(mcp, 1, ARCHIVED).await,
            };
            let replacement = system.finish(new, 2, FORECASTED).await;
            device.acknowledge(acceptance).await;
            let result = system.spoken(&mut device, FORECASTED).await;
            device.acknowledge(result).await;
            system.delivery_event(&replacement, "Confirmed");
            let lookup = system.begin_query(&mut device, &retired).await;
            let messages = lookup.body["messages"].as_array().unwrap();
            assert!(messages.iter().any(|message| message["role"] == "assistant"
                && message["content"].to_string().contains("subagent-2")));
            assert!(lookup.body.to_string().contains(FORECASTED));
            system
                .query_reply(&mut device, &retired, ARCHIVED, lookup)
                .await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_short_press_ends_before_a_waiting_proactive_turn_starts() {
    timeout(TIMEOUT, async {
        let mut system = System::start().await;
        let mut device = system.connect().await;
        let subagent = system.handoff(&mut device, 1, 1, ARCHIVE).await;
        device.press().await;
        let completed = system.finish(subagent, 1, ARCHIVED).await;
        let offered = system.offered_events.recv().await.unwrap();
        assert!(offered.contains(&completed.report.id.0));

        device.cancel().await;
        assert_eq!(
            device.receive().await,
            VoiceEvent::TurnStarted {
                epoch: TurnEpoch::FIRST_PROACTIVE,
                origin: TurnOrigin::Proactive,
            }
        );
        let segment = system.spoken(&mut device, ARCHIVED).await;
        device.acknowledge(segment).await;
        device.expect_end().await;
        system.delivery_event(&completed, "Confirmed");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn unrelated_reply_finishes_before_idle_delivery_and_positive_interruption_is_terminal() {
    timeout(TIMEOUT, async {
        let mut system = System::start().await;
        let mut device = system.connect().await;
        let (subagent, acceptance) = system.submit(&mut device, 1, 1, ARCHIVE).await;
        // The Subagent's external operation is still in flight when the user interrupts
        // the acceptance segment. It must finish under the original Subagent ID.
        device.press().await;
        device.acknowledge(acceptance).await;
        let completed = system.finish(subagent, 1, ARCHIVED).await;
        device.record_sample(7).await;
        system.classify(&[ARCHIVE], &["unrelated"]).await;
        let unrelated = system.model().await;
        assert!(!unrelated.body.to_string().contains(ARCHIVED));
        let messages = unrelated.body["messages"].as_array().unwrap();
        assert!(messages.iter().all(|message| message["role"] != "assistant"
            || !message["content"].to_string().contains("subagent-1")));
        unrelated.answer(text("Four."));
        system.hear(&mut device, "Four.").await;
        device.expect_end().await;
        assert_eq!(
            device.receive().await,
            VoiceEvent::TurnStarted {
                epoch: TurnEpoch::FIRST_PROACTIVE,
                origin: TurnOrigin::Proactive,
            }
        );
        let interrupted = system.spoken(&mut device, ARCHIVED).await;
        device
            .press_with_cursor(Some(PlayoutCursor {
                segment: interrupted,
                played_samples: 1,
            }))
            .await;
        system.delivery_event(&completed, "Settled interrupted");
        device.acknowledge(interrupted).await;
        assert!(system.delivery_events.try_recv().is_err());
        device.record_sample(7).await;
        let new = system.model().await;
        assert_eq!(new.body["stream"], true);
        assert!(!new.body.to_string().contains(ARCHIVED));
        new.answer(handoff(FORECAST));
        let later = system.enter_subagent().await;
        system.hear(&mut device, "subagent-2").await;
        let later = system.finish(later, 2, FORECASTED).await;
        device.expect_end().await;
        assert_eq!(
            device.receive().await,
            VoiceEvent::TurnStarted {
                epoch: TurnEpoch::FIRST_PROACTIVE.next().unwrap(),
                origin: TurnOrigin::Proactive,
            }
        );
        let active = system.spoken(&mut device, FORECASTED).await;
        device.acknowledge(interrupted).await;
        assert!(system.delivery_events.try_recv().is_err());
        device.acknowledge(active).await;
        system.delivery_event(&later, "Confirmed");
        device.disconnect_confirmed().await;
        let mut device = system.connect().await;
        device.acknowledge(interrupted).await;
        system.query(&mut device, &completed, ARCHIVED).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn reconnect_delivers_unleased_and_offline_reports_in_the_same_conversation() {
    timeout(TIMEOUT, async {
        let mut system = System::start().await;
        let mut device = system.connect().await;
        let archive = system.handoff(&mut device, 1, 1, ARCHIVE).await;
        begin(&mut device, 1).await;
        system.classify(&[ARCHIVE], &["unrelated"]).await;
        system.model().await.answer(handoff(FORECAST));
        let forecast = system.enter_subagent().await;
        system.hear(&mut device, "subagent-2").await;

        device.press().await;
        let archive = system.finish(archive, 1, ARCHIVED).await;
        device.disconnect_confirmed().await;
        let forecast = system.finish(forecast, 2, FORECASTED).await;

        let mut reconnected = system.connect().await;
        for summary in [ARCHIVED, FORECASTED] {
            assert!(matches!(
                reconnected.receive().await,
                VoiceEvent::TurnStarted {
                    origin: TurnOrigin::Proactive,
                    ..
                }
            ));
            let segment = system.spoken(&mut reconnected, summary).await;
            reconnected.acknowledge(segment).await;
            reconnected.acknowledge(segment).await;
            reconnected.expect_end().await;
        }
        let query = system.begin_query(&mut reconnected, &archive).await;
        let prompt = query.body["messages"].to_string();
        assert_eq!(prompt.matches(ARCHIVED).count(), 1, "{prompt}");
        assert_eq!(prompt.matches(FORECASTED).count(), 1, "{prompt}");
        system
            .query_reply(&mut reconnected, &archive, ARCHIVED, query)
            .await;
        system.query(&mut reconnected, &forecast, FORECASTED).await;
    })
    .await
    .unwrap();
}

struct System {
    fixture: Fixture,
    agent: Agent,
    completions: broadcast::Receiver<SubagentCompletion>,
    delivery_events: mpsc::UnboundedReceiver<String>,
    offered_events: mpsc::UnboundedReceiver<String>,
    classification_events: mpsc::UnboundedReceiver<String>,
    address: String,
    server: JoinHandle<std::io::Result<()>>,
    _tracing: tracing::subscriber::DefaultGuard,
}

struct TraceWriter {
    output: Vec<u8>,
    delivery: mpsc::UnboundedSender<String>,
    offered_events: mpsc::UnboundedSender<String>,
    classification: mpsc::UnboundedSender<String>,
}

impl io::Write for TraceWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.output.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for TraceWriter {
    fn drop(&mut self) {
        let line = String::from_utf8_lossy(&self.output);
        if line.contains("Offered background result delivery") {
            let _ = self.offered_events.send(line.into_owned());
        } else if line.contains("Passed through background result classification")
            || line.contains("Scanning full Subagent records for active goals")
        {
            let _ = self.classification.send(line.into_owned());
        } else if line.contains("background result delivery") {
            let _ = self.delivery.send(line.into_owned());
        }
    }
}

impl Drop for System {
    fn drop(&mut self) {
        self.server.abort();
    }
}

impl System {
    async fn start() -> Self {
        Self::start_with_speech(None, None).await
    }

    async fn start_with_speech(
        transcribe: Option<voice_server::Transcribe>,
        speech_gate: Option<(&'static str, Arc<Notify>)>,
    ) -> Self {
        Self::start_with(None, transcribe, speech_gate).await
    }

    async fn start_with(
        clock: Option<Arc<dyn ScheduleClock>>,
        transcribe: Option<voice_server::Transcribe>,
        speech_gate: Option<(&'static str, Arc<Notify>)>,
    ) -> Self {
        // These tests use Tokio's current-thread runtime, so the per-test
        // subscriber also sees the spawned Voice Server and Agent tasks.
        let (delivery, delivery_events) = mpsc::unbounded_channel();
        let (offered, offered_events) = mpsc::unbounded_channel();
        let (classification, classification_events) = mpsc::unbounded_channel();
        // Capture the delivery events without storing spans across fixture lifetimes.
        let events = tracing_subscriber::fmt::layer()
            .with_ansi(false)
            .without_time()
            .with_writer(move || TraceWriter {
                output: Vec::new(),
                delivery: delivery.clone(),
                offered_events: offered.clone(),
                classification: classification.clone(),
            })
            .with_filter(filter_fn(|metadata| {
                metadata.is_event()
                    && (metadata.target() == "server::agent::background_results"
                        || (metadata.target() == "ursa::voice"
                            && *metadata.level() <= Level::DEBUG))
            }));
        let subscriber = tracing_subscriber::registry().with(events);
        let tracing = tracing::subscriber::set_default(subscriber);
        let fixture = Fixture::start_with_speech_gate(speech_gate).await;
        let agent = fixture.start_agent(clock).await;
        let completions = agent.subagent_reports();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("ws://{}", listener.local_addr().unwrap());
        let route = |base_url: &str| Endpoint {
            provider: "fixture".into(),
            kind: ProviderKind::VolcAgentPlan,
            base_url: base_url.into(),
            api_key: "fixture".into(),
            model: "fixture".into(),
        };
        let server = tokio::spawn(voice_server::serve(
            listener,
            agent.clone(),
            ConversationId::default(),
            transcribe.unwrap_or_else(|| speech::transcribe(route(fixture.transcription_url()))),
            speech::synthesize_streaming(route(fixture.synthesis_url()), None),
        ));
        Self {
            fixture,
            agent,
            completions,
            delivery_events,
            offered_events,
            classification_events,
            address,
            server,
            _tracing: tracing,
        }
    }

    fn delivery_event(&mut self, completion: &SubagentCompletion, event: &str) {
        self.result_delivery_event(&completion.report.id.0, event);
    }

    fn result_delivery_event(&mut self, result: &str, event: &str) {
        let observed = self
            .delivery_events
            .try_recv()
            .expect("Agent delivery event was already reported");
        assert!(
            observed.contains(&format!("{event} background result delivery")),
            "{observed}"
        );
        assert!(observed.contains(result), "{observed}");
        eprint!("{observed}");
    }

    fn classification_event(&mut self, event: &str) {
        let observed = self
            .classification_events
            .try_recv()
            .expect("classification event was already reported");
        assert!(observed.contains(event), "{observed}");
    }

    fn full_classification_events(&mut self) {
        // The slow path scans active goals before and after classification.
        for _ in 0..2 {
            self.classification_event("Scanning full Subagent records for active goals");
        }
        assert!(self.classification_events.try_recv().is_err());
    }

    async fn connect(&self) -> Device {
        Device::connect(&self.address).await
    }

    async fn model(&mut self) -> Request {
        self.fixture.models.recv().await.unwrap()
    }

    async fn classify(&mut self, goals: &[&str], decisions: &[&str]) {
        let request = self.model().await;
        assert_ne!(
            request.body["stream"], true,
            "foreground began before result policy: {}",
            request.body
        );
        let prompt = request.body["messages"].to_string();
        for goal in goals {
            assert!(prompt.contains(goal), "missing {goal} in {prompt}");
        }
        request.answer(text(&serde_json::to_string(decisions).unwrap()));
    }

    async fn enter_subagent(&mut self) -> Request {
        let background = self.model().await;
        background.offer("station_reading");
        assert!(!background.body.to_string().contains("task_status"));
        background.answer(json!({"tool_calls":[station("archive")]}));
        let mcp = self.fixture.calls.recv().await.unwrap();
        assert_eq!(mcp.body["arguments"]["station"], "archive");
        mcp
    }

    async fn submit(
        &mut self,
        device: &mut Device,
        sample: u8,
        id: u8,
        goal: &str,
    ) -> (Request, u64) {
        begin(device, sample).await;
        let foreground = self.model().await;
        foreground.offer("task");
        foreground.answer(handoff(goal));
        let subagent = self.enter_subagent().await;
        let acceptance = self.spoken(device, &format!("subagent-{id}")).await;
        (subagent, acceptance)
    }

    async fn handoff(&mut self, device: &mut Device, sample: u8, id: u8, goal: &str) -> Request {
        let (subagent, acceptance) = self.submit(device, sample, id, goal).await;
        device.acknowledge(acceptance).await;
        subagent
    }

    async fn finish(&mut self, mcp: Request, id: u8, summary: &str) -> SubagentCompletion {
        mcp.answer(json!(summary));
        let background = self.model().await;
        assert!(background.body.to_string().contains(summary));
        background.answer(text(
            &json!({"kind":"success","summary":summary}).to_string(),
        ));
        let event = self.completions.recv().await.unwrap();
        assert_eq!(event.subagent_id, SubagentId(format!("subagent-{id}")));
        let saved = self.agent.lookup_subagent(&event.subagent_id).unwrap();
        assert_eq!(event.goal, saved.request.goal);
        assert_eq!(event.origin, saved.origin);
        assert_eq!(
            saved.state,
            SubagentState::Finished {
                report: event.report.clone()
            }
        );
        eprintln!(
            "durable completion {} on {:?}",
            event.report.id.0, event.origin.connection
        );
        event
    }

    async fn spoken(&mut self, device: &mut Device, contains: &str) -> u64 {
        let id = device.segment_end().await;
        let speech = self.fixture.speech.recv().await.unwrap();
        assert!(
            speech.contains(contains),
            "expected {contains:?}, got {speech:?}"
        );
        eprintln!("segment {id} ended with {speech:?}");
        id
    }

    async fn hear(&mut self, device: &mut Device, contains: &str) {
        let id = self.spoken(device, contains).await;
        device.acknowledge(id).await;
    }

    async fn begin_query(
        &mut self,
        device: &mut Device,
        completion: &SubagentCompletion,
    ) -> Request {
        let sample = if completion.subagent_id.0 == "subagent-1" {
            2
        } else {
            8
        };
        begin(device, sample).await;
        let foreground = self.model().await;
        foreground.offer("task_status");
        foreground
    }

    async fn query(&mut self, device: &mut Device, completion: &SubagentCompletion, summary: &str) {
        let foreground = self.begin_query(device, completion).await;
        self.query_reply(device, completion, summary, foreground)
            .await;
    }

    async fn query_reply(
        &mut self,
        device: &mut Device,
        completion: &SubagentCompletion,
        summary: &str,
        foreground: Request,
    ) {
        foreground.answer(
            json!({"tool_calls":[tool("task_status", json!({"subagent_id": completion.subagent_id}))]}),
        );
        let answer = self.model().await;
        let subagent = answer.tool_reply("finished");
        assert_eq!(subagent["report"]["id"], completion.report.id.0);
        assert_eq!(subagent["report"]["outcome"]["summary"], summary);
        answer.answer(text(summary));
        self.hear(device, summary).await;
    }
}

async fn press(device: &mut Device) {
    device.press().await;
}

async fn begin(device: &mut Device, sample: u8) {
    press(device).await;
    device.record_sample(sample).await;
}

fn handoff(goal: &str) -> Value {
    json!({"tool_calls":[tool("task", json!({
        "goal":goal,
        "verified_facts":[],
        "remaining_work":"Check the fixture",
        "unknown_operations":[],
    }))]})
}

fn station(name: &str) -> Value {
    tool("station_reading", json!({"station":name}))
}

fn text(content: &str) -> Value {
    json!({"content":content})
}

fn classification_goals(request: &Request) -> Value {
    let message = request.body["messages"].as_array().unwrap().last().unwrap();
    assert_eq!(message["role"], "user");
    let content = &message["content"];
    let text = content
        .as_str()
        .unwrap_or_else(|| content[0]["text"].as_str().unwrap());
    let data: Value = serde_json::from_str(text).unwrap();
    data["goals"].clone()
}
