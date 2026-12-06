use std::{io, sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use futures::{FutureExt, future::BoxFuture};
use protocol::voice::PlayoutCursor;
use serde_json::{Value, json};
use server::{
    agent::scheduled_tasks::{CompletedOccurrence, ScheduleClock},
    agent::{Agent, BackgroundResultId, ConversationId},
};
use tokio::{
    net::TcpListener,
    sync::{broadcast, mpsc, watch},
    task::JoinHandle,
    time::timeout,
};

use crate::support::fixture::{
    self, ANNOUNCE, ANNOUNCE_INTERVAL, ANNOUNCE_SECOND, ANNOUNCE_THIRD, Device, Fixture, RECORD,
    Request, tool,
};
use server::{
    config::{Endpoint, ProviderKind},
    providers::speech,
    voice_server,
};

use tokio_util::sync::CancellationToken;

const LIMIT: Duration = Duration::from_secs(20);
const ARCHIVE: &str = "Read the archived station report";
const FORECAST: &str = "Check tomorrow's station forecast";
const CURRENT: &str = "Read the current station";
const NORTH: &str = "Read the north station";

#[tokio::test]
async fn only_explicit_announcement_plays_when_the_conversation_is_idle() {
    timeout(LIMIT, async {
        let mut f = Fixture::start().await;
        let voice = Voice::start(&f, 0).await;
        let mut completed = voice.agent.subscribe_scheduled_executions();
        let (mut trace, _guard) = delivery_trace();
        let mut device = voice.connect().await;

        begin(&mut device, 11).await;
        manage(&mut f, create(CURRENT, 5, "delay", true)).await;
        authorize(&mut f, RECORD, CURRENT, false).await;
        let rejected = f.models.recv().await.unwrap();
        assert_eq!(
            rejected.tool_reply("explicit reminder")["status"],
            "rejected"
        );
        rejected.answer(text("No announcement was scheduled."));
        let segment = hear(&mut f, &mut device, "No announcement was scheduled").await;
        device.acknowledge(segment).await;

        begin(&mut device, 11).await;
        let mut forged = create(CURRENT, 5, "delay", true);
        forged["origin"] = json!({"conversation":"invented","connection":"invented"});
        manage(&mut f, forged).await;
        let rejected = f.models.recv().await.unwrap();
        let error = rejected.body["messages"]
            .as_array()
            .unwrap()
            .last()
            .unwrap();
        assert_eq!(error["role"], "tool");
        assert_eq!(error["content"], "the tool failed");
        rejected.answer(text("No task was created."));
        let segment = hear(&mut f, &mut device, "No task was created").await;
        device.acknowledge(segment).await;

        let quiet = schedule(
            &mut f,
            &mut device,
            11,
            RECORD,
            create(CURRENT, 5, "delay", false),
        )
        .await;
        assert_eq!(quiet["id"], 1, "both rejected requests made no writes");
        assert_eq!(quiet["task_type"], "record_only");
        let reminder = schedule(
            &mut f,
            &mut device,
            9,
            ANNOUNCE,
            create(ARCHIVE, 10, "delay", true),
        )
        .await;
        assert_eq!(reminder["id"], 2);
        assert_eq!(reminder["task_type"], "announce");

        voice.advance(5);
        let record = finish(
            &mut f,
            &mut completed,
            CURRENT,
            "Current reading is 17.",
            1,
            5,
        )
        .await;
        assert_eq!(json!(record)["task_type"], "record_only");
        quiet_device(&mut device).await;
        voice.advance(10);
        let event = finish(
            &mut f,
            &mut completed,
            ARCHIVE,
            "Archive reading was 28.",
            2,
            10,
        )
        .await;
        observed(&mut trace, event.id, "Offered").await;
        let segment = hear(&mut f, &mut device, "Archive reading was 28.").await;
        device.acknowledge(segment).await;
        observed(&mut trace, event.id, "Confirmed").await;
        device.acknowledge(segment).await;
        let saved = lookup(&mut f, &mut device, 2).await;
        assert_eq!(saved, json!([event]));
        let originals = voice
            .agent
            .history(&ConversationId::default())
            .await
            .unwrap();
        let original = originals
            .iter()
            .find(|row| row.message == rig::completion::Message::user(ANNOUNCE))
            .unwrap();
        assert_eq!(
            saved[0]["announcement"]["origin"]["turn"],
            json!(original.source)
        );
        assert!(
            saved[0]["announcement"]["origin"]
                .get("connection")
                .is_none()
        );
        assert_eq!(saved[0]["announcement"]["goal"], ARCHIVE);
        quiet_device(&mut device).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn recording_and_open_classification_merge_related_results_and_retire_changed_goals() {
    timeout(LIMIT, async {
        let mut f = Fixture::start().await;
        let voice = Voice::start(&f, 0).await;
        let mut completed = voice.agent.subscribe_scheduled_executions();
        let (mut trace, _guard) = delivery_trace();
        let mut device = voice.connect().await;
        schedule(
            &mut f,
            &mut device,
            9,
            ANNOUNCE,
            create(ARCHIVE, 10, "delay", true),
        )
        .await;
        schedule(
            &mut f,
            &mut device,
            10,
            ANNOUNCE_SECOND,
            create(FORECAST, 20, "delay", true),
        )
        .await;
        schedule(
            &mut f,
            &mut device,
            17,
            ANNOUNCE_THIRD,
            create(CURRENT, 30, "delay", true),
        )
        .await;

        press(&mut device).await;
        voice.advance(10);
        let first = finish(
            &mut f,
            &mut completed,
            ARCHIVE,
            "Archive reading was 28.",
            1,
            10,
        )
        .await;
        observed(&mut trace, first.id, "Offered").await;
        quiet_device(&mut device).await;
        device.record_sample(16).await;
        let classify = classification(&mut f, first.id, ARCHIVE).await;
        assert!(classify.body.to_string().contains("check the timestamp"));
        voice.advance(20);
        let late = finish(
            &mut f,
            &mut completed,
            FORECAST,
            "Obsolete forecast.",
            2,
            20,
        )
        .await;
        observed(&mut trace, late.id, "Offered").await;
        classify.answer(text(r#"["related"]"#));
        let catch_up = classification(&mut f, late.id, FORECAST).await;
        voice.advance(30);
        let after_cutoff = finish(
            &mut f,
            &mut completed,
            CURRENT,
            "Current reading is 17.",
            3,
            30,
        )
        .await;
        observed(&mut trace, after_cutoff.id, "Offered").await;
        catch_up.answer(text(r#"["obsolete"]"#));

        let foreground = f.models.recv().await.unwrap();
        assert_eq!(foreground.body["stream"], true);
        let prompt = foreground.body.to_string();
        assert!(prompt.contains("Archive reading was 28."));
        assert!(
            !prompt.contains("Obsolete forecast.") && !prompt.contains("Current reading is 17.")
        );
        foreground.answer(text("The archive timestamp was 10:00."));
        let merged = hear(&mut f, &mut device, "Archive reading was 28.").await;
        device.acknowledge(merged).await;
        observed(&mut trace, first.id, "Confirmed").await;
        let foreground = hear(&mut f, &mut device, "timestamp was 10:00").await;
        device.acknowledge(merged).await;
        quiet_device(&mut device).await;
        device.acknowledge(foreground).await;
        let idle = hear(&mut f, &mut device, "Current reading is 17.").await;
        device.acknowledge(idle).await;
        observed(&mut trace, after_cutoff.id, "Confirmed").await;
        assert_eq!(lookup(&mut f, &mut device, 2).await, json!([late]));
        quiet_device(&mut device).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn offline_recurrences_announce_to_the_current_connection_and_remain_queryable() {
    timeout(LIMIT, async {
        let mut f = Fixture::start().await;
        let voice = Voice::start(&f, 0).await;
        let mut completed = voice.agent.subscribe_scheduled_executions();
        let (mut trace, _guard) = delivery_trace();
        let mut device = voice.connect().await;
        schedule(
            &mut f,
            &mut device,
            12,
            ANNOUNCE_INTERVAL,
            create(CURRENT, 10, "interval", true),
        )
        .await;
        begin(&mut device, 13).await;
        manage(&mut f, json!({"action":"edit","id":1,"instruction":NORTH})).await;
        let result = f.models.recv().await.unwrap();
        let task = result.tool_reply("announce");
        assert_eq!(task["revision"], 2);
        result.answer(text("The north station is now scheduled."));
        let segment = hear(&mut f, &mut device, "now scheduled").await;
        device.acknowledge(segment).await;

        voice.advance(10);
        let first = finish(
            &mut f,
            &mut completed,
            NORTH,
            "North station at ten.",
            1,
            10,
        )
        .await;
        observed(&mut trace, first.id, "Offered").await;
        let interrupted = hear(&mut f, &mut device, "North station at ten.").await;
        device
            .press_with_cursor(Some(PlayoutCursor {
                segment: interrupted,
                played_samples: 1,
            }))
            .await;
        observed(&mut trace, first.id, "Settled interrupted").await;
        device.acknowledge(interrupted).await;
        device.cancel().await;
        quiet_device(&mut device).await;
        device.disconnect_confirmed().await;

        voice.advance(20);
        let offline = finish(
            &mut f,
            &mut completed,
            NORTH,
            "North station offline.",
            1,
            20,
        )
        .await;
        let mut reconnected = voice.connect().await;
        let segment = hear(&mut f, &mut reconnected, "North station offline.").await;
        reconnected.acknowledge(segment).await;
        reconnected.expect_end().await;
        voice.advance(30);
        let other_connection = finish(
            &mut f,
            &mut completed,
            NORTH,
            "North station on another connection.",
            1,
            30,
        )
        .await;
        let segment = hear(
            &mut f,
            &mut reconnected,
            "North station on another connection.",
        )
        .await;
        reconnected.acknowledge(segment).await;
        let saved = lookup(&mut f, &mut reconnected, 1).await;
        assert_eq!(saved, json!([other_connection, offline, first]));
        for occurrence in saved.as_array().unwrap() {
            assert_eq!(
                occurrence["announcement"]["origin"],
                task["announcement_origin"]
            );
            assert_eq!(occurrence["announcement"]["goal"], NORTH);
        }
        assert_eq!(task["next_due"], json!(at(10)));
        quiet_device(&mut reconnected).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn restart_reads_old_announcement_origins_and_voices_each_new_occurrence() {
    timeout(LIMIT, async {
        let mut f = Fixture::start().await;
        let voice = Voice::start(&f, 0).await;
        let mut completed = voice.agent.subscribe_scheduled_executions();
        let mut device = voice.connect().await;
        schedule(
            &mut f,
            &mut device,
            12,
            ANNOUNCE_INTERVAL,
            create(CURRENT, 10, "interval", true),
        )
        .await;
        schedule(
            &mut f,
            &mut device,
            9,
            ANNOUNCE,
            create(ARCHIVE, 15, "delay", true),
        )
        .await;
        device.disconnect_confirmed().await;
        voice.advance(10);
        let saved = finish(
            &mut f,
            &mut completed,
            CURRENT,
            "Reading before shutdown.",
            1,
            10,
        )
        .await;
        let mut reports = voice.agent.subagent_reports();
        voice.stop().await;
        assert!(completed.recv().await.is_err());
        assert!(reports.recv().await.is_err());
        add_old_connection_fields(&f);

        let restarted = Voice::start(&f, 35).await;
        let mut completed = restarted.agent.subscribe_scheduled_executions();
        let mut device = restarted.connect().await;
        quiet_device(&mut device).await;
        begin(&mut device, 14).await;
        manage(&mut f, json!({"action":"list"})).await;
        let list = f.models.recv().await.unwrap();
        let entries = list.tool_reply("skipped");
        assert_eq!(entries[0]["next_due"], json!(at(40)));
        assert_eq!(entries[1]["state"], "skipped");
        list.answer(text("Loaded the schedule after restart."));
        let segment = hear(&mut f, &mut device, "after restart").await;
        device.acknowledge(segment).await;
        assert_eq!(lookup(&mut f, &mut device, 2).await, json!([]));
        assert_eq!(lookup(&mut f, &mut device, 1).await, json!([saved]));
        assert!(f.models.try_recv().is_err());

        let mut occurrences = vec![saved];
        for due in [40, 50] {
            restarted.advance(due);
            let next = finish(
                &mut f,
                &mut completed,
                CURRENT,
                "Reading after restart.",
                1,
                due,
            )
            .await;
            let segment = hear(&mut f, &mut device, "Reading after restart.").await;
            device.acknowledge(segment).await;
            device.acknowledge(segment).await;
            device.expect_end().await;
            assert_eq!(next.announcement, occurrences[0].announcement);
            assert_ne!(next.id, occurrences[0].id);
            occurrences.insert(0, next);
        }
        assert_eq!(lookup(&mut f, &mut device, 1).await, json!(occurrences));
        let history = restarted
            .agent
            .history(&ConversationId::default())
            .await
            .unwrap();
        let delivered: Vec<_> = history
            .into_iter()
            .filter_map(|entry| entry.background_result)
            .collect();
        assert_eq!(
            delivered,
            [
                BackgroundResultId::ScheduledExecution(occurrences[1].id),
                BackgroundResultId::ScheduledExecution(occurrences[0].id),
            ]
        );
        assert!(completed.try_recv().is_err());
        quiet_device(&mut device).await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn headless_agent_schedules_quiet_work_without_a_speech_adapter() {
    timeout(LIMIT, async {
        let mut f = Fixture::start().await;
        let clock = Arc::new(Clock(watch::channel(at(0)).0));
        let agent = f.start_agent(Some(clock.clone())).await;
        let mut completed = agent.subscribe_scheduled_executions();

        let mut reply = fixture::ask(&agent, ANNOUNCE, CancellationToken::new()).await;
        manage(&mut f, create(ARCHIVE, 10, "delay", true)).await;
        let denied = f.models.recv().await.unwrap();
        assert_eq!(denied.tool_reply("connected device")["status"], "rejected");
        denied.answer(text("A spoken reminder needs a connected device."));
        assert!(
            fixture::segment(&mut reply)
                .await
                .contains("needs a connected device")
        );
        assert!(reply.recv().await.is_none());

        let mut reply = fixture::ask(&agent, RECORD, CancellationToken::new()).await;
        manage(&mut f, create(CURRENT, 5, "delay", false)).await;
        let saved = f.models.recv().await.unwrap();
        assert_eq!(saved.tool_reply("record_only")["id"], 1);
        saved.answer(text("Scheduled quietly."));
        assert_eq!(fixture::segment(&mut reply).await, "Scheduled quietly.");
        assert!(reply.recv().await.is_none());
        clock.0.send_replace(at(5));
        let result = finish(
            &mut f,
            &mut completed,
            CURRENT,
            "Recorded from headless Agent.",
            1,
            5,
        )
        .await;
        assert!(result.announcement.is_none());
    })
    .await
    .unwrap();
}

fn add_old_connection_fields(f: &Fixture) {
    let db = rusqlite::Connection::open(f.data().join("scheduled-tasks.sqlite3")).unwrap();
    let previous_connection = uuid::Uuid::new_v4().to_string();
    assert_eq!(
        db.execute(
            "UPDATE task SET spec = json_set(spec, '$.announcement_origin.connection', ?1)",
            [&previous_connection],
        )
        .unwrap(),
        2
    );
    assert_eq!(
        db.execute(
            "UPDATE execution SET announcement = json_set(announcement, '$.origin.connection', ?1)",
            [&previous_connection],
        )
        .unwrap(),
        1
    );
}

struct Voice {
    clock: Arc<Clock>,
    agent: Agent,
    server: JoinHandle<io::Result<()>>,
    address: String,
}

impl Voice {
    async fn start(f: &Fixture, seconds: i64) -> Self {
        let clock = Arc::new(Clock(watch::channel(at(seconds)).0));
        let agent = f.start_agent(Some(clock.clone())).await;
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
            speech::transcribe(route(f.transcription_url())),
            speech::synthesize_streaming(route(f.synthesis_url()), None),
        ));
        Self {
            clock,
            agent,
            server,
            address,
        }
    }

    async fn connect(&self) -> Device {
        Device::connect(&self.address).await
    }

    fn advance(&self, seconds: i64) {
        assert!(at(seconds) > self.clock.now());
        self.clock.0.send_replace(at(seconds));
    }

    async fn stop(mut self) {
        self.server.abort();
        assert!((&mut self.server).await.unwrap_err().is_cancelled());
    }
}

impl Drop for Voice {
    fn drop(&mut self) {
        self.server.abort();
    }
}

struct Clock(watch::Sender<DateTime<Utc>>);

impl ScheduleClock for Clock {
    fn now(&self) -> DateTime<Utc> {
        *self.0.borrow()
    }

    fn wait_until(&self, deadline: DateTime<Utc>) -> BoxFuture<'_, ()> {
        async move {
            self.0
                .subscribe()
                .wait_for(|now| *now >= deadline)
                .await
                .unwrap();
        }
        .boxed()
    }
}

fn at(seconds: i64) -> DateTime<Utc> {
    "2026-07-01T10:00:00Z".parse::<DateTime<Utc>>().unwrap() + TimeDelta::seconds(seconds)
}

fn create(instruction: &str, seconds: i64, kind: &str, announce: bool) -> Value {
    let mut request =
        json!({"action":"create","instruction":instruction,"rule":{"kind":kind,"seconds":seconds}});
    if announce {
        request["task_type"] = json!("announce");
    }
    request
}

async fn manage(f: &mut Fixture, request: Value) {
    let foreground = f.models.recv().await.unwrap();
    foreground.offer("manage_scheduled_tasks");
    foreground.answer(json!({"tool_calls":[tool("manage_scheduled_tasks", request)]}));
}

async fn authorize(f: &mut Fixture, utterance: &str, goal: &str, allowed: bool) {
    let assessment = f.models.recv().await.unwrap();
    assert_ne!(assessment.body["stream"], true);
    let prompt = assessment.body["messages"].to_string();
    assert!(
        prompt.contains(utterance) && prompt.contains(goal),
        "{prompt}"
    );
    assessment.answer(text(if allowed { "true" } else { "false" }));
}

async fn schedule(
    f: &mut Fixture,
    device: &mut Device,
    sample: u8,
    utterance: &str,
    request: Value,
) -> Value {
    begin(device, sample).await;
    let announce = request["task_type"] == "announce";
    let goal = request["instruction"].as_str().unwrap().to_owned();
    manage(f, request).await;
    if announce {
        authorize(f, utterance, &goal, true).await;
    }
    let reply = f.models.recv().await.unwrap();
    let task = reply.tool_reply(if announce { "announce" } else { "record_only" });
    reply.answer(text("Scheduled successfully."));
    let segment = hear(f, device, "Scheduled successfully").await;
    device.acknowledge(segment).await;
    task
}

async fn classification(f: &mut Fixture, id: i64, goal: &str) -> Request {
    let request = f.models.recv().await.unwrap();
    assert_ne!(request.body["stream"], true);
    let prompt = request.body["messages"].to_string();
    assert!(
        prompt.contains(goal) && prompt.contains(&format!(r#"scheduled_execution\":{id}"#)),
        "{prompt}"
    );
    request
}

async fn finish(
    f: &mut Fixture,
    events: &mut broadcast::Receiver<CompletedOccurrence>,
    goal: &str,
    summary: &str,
    task: i64,
    seconds: i64,
) -> CompletedOccurrence {
    let run = f.models.recv().await.unwrap();
    run.offer("station_reading");
    assert!(
        !run.body["tools"]
            .to_string()
            .contains("manage_scheduled_tasks")
    );
    assert!(run.body["messages"].to_string().contains(goal));
    run.answer(json!({"tool_calls":[tool("station_reading", json!({"station":goal}))]}));
    let call = f.calls.recv().await.unwrap();
    assert_eq!(call.body["arguments"]["station"], goal);
    call.answer(json!(summary));
    let report = f.models.recv().await.unwrap();
    assert!(report.body["messages"].to_string().contains(summary));
    report.answer(text(&json!({"success":true,"summary":summary}).to_string()));
    let occurrence = events.recv().await.unwrap();
    assert_eq!(occurrence.task_id, task);
    assert_eq!(occurrence.scheduled_at, at(seconds));
    assert_eq!(
        json!(occurrence.outcome),
        json!({"status":"succeeded","summary":summary})
    );
    eprintln!(
        "committed occurrence {} for task {task} at +{seconds}s",
        occurrence.id
    );
    occurrence
}

async fn lookup(f: &mut Fixture, device: &mut Device, task: i64) -> Value {
    begin(device, if task == 1 { 14 } else { 15 }).await;
    manage(f, json!({"action":"results","id":task})).await;
    let reply = f.models.recv().await.unwrap();
    let rows = reply.tool_reply("[");
    reply.answer(text("I found the stored results."));
    let segment = hear(f, device, "stored results").await;
    device.acknowledge(segment).await;
    rows
}

async fn press(device: &mut Device) {
    device.press().await;
}

async fn begin(device: &mut Device, sample: u8) {
    press(device).await;
    device.record_sample(sample).await;
}

async fn hear(f: &mut Fixture, device: &mut Device, expected: &str) -> u64 {
    let segment = device.segment_end().await;
    let spoken = f.speech.recv().await.unwrap();
    assert!(
        spoken.contains(expected),
        "expected {expected:?}, heard {spoken:?}"
    );
    eprintln!("segment {segment} ended: {spoken}");
    segment
}

async fn quiet_device(device: &mut Device) {
    assert!(
        timeout(Duration::from_millis(100), async {
            loop {
                let event = device.receive().await;
                if !matches!(event, protocol::voice::VoiceEvent::TurnEnded { .. }) {
                    return event;
                }
            }
        })
        .await
        .is_err(),
        "unexpected device output"
    );
}

fn text(content: &str) -> Value {
    json!({"content":content})
}

struct TraceWriter(Vec<u8>, mpsc::UnboundedSender<String>);

impl io::Write for TraceWriter {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for TraceWriter {
    fn drop(&mut self) {
        let line = String::from_utf8_lossy(&self.0);
        if line.contains("background result delivery") {
            let _ = self.1.send(line.into_owned());
        }
    }
}

fn delivery_trace() -> (
    mpsc::UnboundedReceiver<String>,
    tracing::subscriber::DefaultGuard,
) {
    let (send, receive) = mpsc::unbounded_channel();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_env_filter("server::agent::background_results=trace,ursa::voice=debug")
        .with_writer(move || TraceWriter(Vec::new(), send.clone()))
        .finish();
    (receive, tracing::subscriber::set_default(subscriber))
}

async fn observed(trace: &mut mpsc::UnboundedReceiver<String>, id: i64, event: &str) {
    let line = trace.recv().await.unwrap();
    assert!(
        line.contains(&format!("{event} background result delivery"))
            && line.contains(&format!("ScheduledExecution({id})")),
        "{line}"
    );
    eprint!("{line}");
}
