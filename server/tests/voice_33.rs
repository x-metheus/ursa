#[path = "voice_33/fixture.rs"]
mod fixture;

use std::{fs, time::Duration};

use fixture::{CANCEL, Device, Fixture, HANDOFF, LOOKUP, ask, handoff, segment, tool};
use serde_json::{Value, json};
use server::agent::{ConversationId, Subagent, SubagentId, SubagentOutcome, SubagentState};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    time::timeout,
};
use tokio_util::sync::CancellationToken;

const TIMEOUT: Duration = Duration::from_secs(15);
const SERVER_BINARY: &str = env!("CARGO_BIN_EXE_server");
const ACK: &str = "I’ve handed this task to subagent-1 to continue in the background.";

#[tokio::test]
async fn agent_reads_rig_0_46_conversation_and_report_with_stable_ids() {
    timeout(TIMEOUT, async {
        let fixture = Fixture::start().await;
        let logs = fixture.data().join("voice-sessions/logs");
        fs::create_dir_all(&logs).unwrap();
        fs::write(
            logs.join("conversation-default.jsonl"),
            include_bytes!("voice_33/rig_0_46_0/conversation-default.jsonl"),
        )
        .unwrap();
        fs::write(
            fixture.data().join("voice-jobs.json"),
            include_bytes!("voice_33/rig_0_46_0/voice-jobs.json"),
        )
        .unwrap();

        let agent = fixture.agent().await;
        let history = agent.history(&ConversationId::default()).await.unwrap();
        let expected_history: Value =
            serde_json::from_str(include_str!("voice_33/rig_0_46_0/expected-history.json"))
                .unwrap();
        assert_eq!(json!(history), expected_history);

        let subagent = agent.lookup_subagent(&SubagentId("job-1".into())).unwrap();
        assert_eq!(subagent.origin.turn, history[0].source);
        let SubagentState::Finished { report } = subagent.state else {
            panic!("the saved subagent should have a finished Report");
        };
        let expected_report: Value =
            serde_json::from_str(include_str!("voice_33/rig_0_46_0/expected-report.json")).unwrap();
        assert_eq!(json!(report), expected_report);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn short_query_keeps_multiple_real_calls_and_spoken_segments() {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let agent = fixture.agent().await;
        let mut replies = ask(
            &agent,
            "Compare the three current station readings",
            CancellationToken::new(),
        )
        .await;
        let first = fixture.models.recv().await.unwrap();
        first.offer("station_reading");
        first.answer(json!({"tool_calls":[station("north"),station("east")]}));
        for (station, reading) in [("north", "north: 17"), ("east", "east: 18")] {
            let call = fixture.calls.recv().await.unwrap();
            assert_eq!(call.body["arguments"]["station"], station);
            call.answer(json!(reading));
        }
        let second = fixture.models.recv().await.unwrap();
        let context = second.body["messages"].to_string();
        assert!(context.contains("north: 17") && context.contains("east: 18"));
        second.answer(
            json!({"content":"North is 17 and east is 18.\n","tool_calls":[station("south")]}),
        );
        assert_eq!(segment(&mut replies).await, "North is 17 and east is 18.");
        let south = fixture.calls.recv().await.unwrap();
        assert_eq!(south.body["arguments"]["station"], "south");
        south.answer(json!("south: 19"));
        let last = fixture.models.recv().await.unwrap();
        assert!(last.body["messages"].to_string().contains("south: 19"));
        last.answer(json!({"content":"South is 19.\n"}));
        assert_eq!(segment(&mut replies).await, "South is 19.");
        assert!(replies.recv().await.is_none());
        let history = json!(agent.history(&ConversationId::default()).await.unwrap());
        let transcript = history.to_string();
        for text in ["north: 17", "east: 18", "south: 19", "South is 19."] {
            assert!(transcript.contains(text), "missing {text} in {transcript}");
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn durable_handoff_fences_the_foreground_batch_and_runs_in_isolation() {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let agent = fixture.agent().await;
        let mut completions = agent.subagent_reports();
        let cancel = CancellationToken::new();
        let mut replies = ask(&agent, HANDOFF, cancel.clone()).await;
        let first = fixture.models.recv().await.unwrap();
        first.offer("task");
        first.offer("fixture_profile_update");
        first.answer(json!({"tool_calls":[station("must-not-dispatch"),handoff(),handoff()]}));
        assert_eq!(segment(&mut replies).await, ACK);
        let accepted = stored_subagent(&fixture);
        assert_eq!(accepted.request.goal, "Investigate the station history");
        assert_eq!(
            accepted.request.verified_facts,
            ["The current reading is 17"]
        );
        let origin = accepted.origin.clone();
        assert_eq!(origin.turn.conversation, ConversationId::default());
        assert!(origin.connection.is_none());
        cancel.cancel();
        assert!(replies.recv().await.is_none());
        let history =
            serde_json::to_string(&agent.history(&origin.turn.conversation).await.unwrap())
                .unwrap();
        assert!(history.contains("\"name\":\"task\"") && history.contains("accepted"));
        assert!(!history.contains("must-not-dispatch"));

        let background = fixture.models.recv().await.unwrap();
        let body = background.body.to_string();
        assert!(
            !body.contains(HANDOFF),
            "foreground context leaked into the Subagent"
        );
        assert!(body.contains("The current reading is 17"));
        let names: Vec<_> = background.body["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["function"]["name"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(names, ["station_reading"]);
        let peer = fixture.agent().await;
        assert!(matches!(
            peer.lookup_subagent(&accepted.id).unwrap().state,
            SubagentState::Running
        ));
        let mut peer_completions = peer.subagent_reports();
        background.answer(json!({"tool_calls":[station("archive")]}));
        let archive = fixture.calls.recv().await.unwrap();
        assert_eq!(archive.body["arguments"]["station"], "archive");
        archive.answer(json!("archive: 12"));
        let result = fixture.models.recv().await.unwrap();
        assert!(result.body["messages"].to_string().contains("archive: 12"));
        result.answer(conclusion("success", "Archived reading: 12"));
        let completion = completions.recv().await.unwrap();
        assert_eq!(peer_completions.recv().await.unwrap(), completion);
        assert_eq!(completion.origin, origin);
        assert_eq!(completion.subagent_id, accepted.id);
        assert!(completion.report.unknown_operations.is_empty());
        assert_eq!(
            completion.report.outcome,
            SubagentOutcome::Success {
                summary: "Archived reading: 12".into()
            }
        );
        assert_eq!(
            stored_subagent(&fixture).state,
            SubagentState::Finished {
                report: completion.report
            }
        );
        let stored = stored_subagent(&fixture);
        assert_eq!(agent.lookup_subagent(&accepted.id), Some(stored.clone()));
        assert_eq!(
            agent.stop_subagent(&accepted.id).unwrap(),
            Some(stored.clone())
        );
        agent.wait_for_subagents().await.unwrap();
        assert!(completions.try_recv().is_err());
        drop(peer);
        drop(agent);
        let restarted = fixture.agent().await;
        assert_eq!(
            restarted.lookup_subagent(&accepted.id),
            Some(stored.clone())
        );
        evidence(
            "handoff",
            json!({"origin":stored.origin,"state":stored.state,"background_tools":names}),
        );
        assert!(restarted.subagent_reports().try_recv().is_err());
        assert!(fixture.calls.try_recv().is_err());
        assert!(fixture.models.try_recv().is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn device_hears_a_real_rejection_when_task_acceptance_cannot_be_written() {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let (_voice, address) = fixture.voice(SERVER_BINARY).await;
        fs::create_dir(fixture.data().join("voice-jobs.json.tmp")).unwrap();
        let mut device = Device::connect(&address).await;
        device.ask(1).await;
        let foreground = fixture.models.recv().await.unwrap();
        foreground.offer("task");
        foreground.answer(json!({"tool_calls":[handoff()]}));
        let retry = fixture.models.recv().await.unwrap();
        assert_eq!(retry.tool_reply("rejected")["status"], "rejected");
        retry.answer(json!({"content":"The task could not be saved.\n","tool_calls":[station("current")]}));
        assert_eq!(fixture.speech.recv().await.unwrap(), "The task could not be saved.");
        device.finish_segment().await;
        let current = fixture.calls.recv().await.unwrap();
        assert_eq!(current.body["arguments"]["station"], "current");
        current.answer(json!("current: 17"));
        fixture.models.recv().await.unwrap().answer(json!({"content":"The current station reads 17.\n"}));
        assert_eq!(fixture.speech.recv().await.unwrap(), "The current station reads 17.");
        device.finish_segment().await;
        assert!(!fixture.data().join("voice-jobs.json").exists());
        assert!(fixture.models.try_recv().is_err(), "rejection started a subagent model run");
        assert!(fixture.calls.try_recv().is_err());
        evidence("admission_rejected", json!({"spoken_rejection":true,"foreground_mcp":"current","subagent_record_exists":false}));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn device_reconnects_can_look_up_and_stop_an_in_flight_subagent() {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let (_voice, address) = fixture.voice(SERVER_BINARY).await;
        let mut first = Device::connect(&address).await;
        first.ask(1).await;
        let foreground = fixture.models.recv().await.unwrap();
        foreground.offer("task");
        foreground.answer(json!({"tool_calls":[handoff()]}));
        assert_eq!(fixture.speech.recv().await.unwrap(), ACK);
        let old = first.finish_segment().await;
        let origin = stored_subagent(&fixture).origin;
        assert!(origin.connection.is_some());
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(json!({"tool_calls":[station("archive")]}));
        let archive = fixture.calls.recv().await.unwrap();
        assert_eq!(archive.body["arguments"]["station"], "archive");
        first.disconnect().await;

        let mut second = Device::connect(&address).await;
        second
            .send(json!({"type":"playback_ack","segment":old}))
            .await;
        assert_eq!(
            second.receive().await,
            json!({"type":"playback_ack_ignored","segment":old})
        );
        second.ask(2).await;
        let lookup = fixture.models.recv().await.unwrap();
        assert!(lookup.body["messages"].to_string().contains(LOOKUP));
        lookup.answer(json!({"tool_calls":[subagent_tool("task_status")]}));
        let running = fixture.models.recv().await.unwrap();
        assert_eq!(running.tool_reply("running")["status"], "running");
        running.answer(json!({"content":"Subagent one is still running.\n"}));
        assert_eq!(
            fixture.speech.recv().await.unwrap(),
            "Subagent one is still running."
        );
        assert!(second.finish_segment().await > old);

        second.ask(3).await;
        let cancel = fixture.models.recv().await.unwrap();
        assert!(cancel.body["messages"].to_string().contains(CANCEL));
        cancel.answer(json!({"tool_calls":[subagent_tool("task_stop")]}));
        let stopped = fixture.models.recv().await.unwrap();
        let stopped_task = stopped.tool_reply("cancelled");
        assert_eq!(stopped_task["report"]["outcome"]["kind"], "cancelled");
        assert_eq!(
            stopped_task["report"]["unknown_operations"][0]["tool"],
            "station_reading"
        );
        stopped.answer(
            json!({"content":"Subagent one stopped, but the remote reading outcome is unknown.\n"}),
        );
        assert_eq!(
            fixture.speech.recv().await.unwrap(),
            "Subagent one stopped, but the remote reading outcome is unknown."
        );
        second.finish_segment().await;
        let stored = stored_subagent(&fixture);
        assert_eq!(stored.origin, origin);
        assert_eq!(serde_json::to_value(stored).unwrap(), stopped_task);
        evidence(
            "cancel_after_reconnect",
            json!({"old_ack_ignored":old,"subagent":stopped_task}),
        );

        // A late remote answer cannot overwrite the cancellation or start a model turn.
        archive.respond_late(json!("archive: 12"));
        second.ask(2).await;
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(json!({"tool_calls":[subagent_tool("task_status")]}));
        let after = fixture.models.recv().await.unwrap();
        assert_eq!(after.tool_reply("cancelled"), stopped_task);
        after.answer(json!({"content":"Subagent one remains cancelled.\n"}));
        assert_eq!(
            fixture.speech.recv().await.unwrap(),
            "Subagent one remains cancelled."
        );
        second.finish_segment().await;
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn subagent_finishes_after_button_interrupt_and_reports_to_the_next_voice_turn() {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let (mut voice, address) = fixture.voice_with_stderr(SERVER_BINARY).await;
        let mut process_events = BufReader::new(voice.stderr.take().unwrap()).lines();
        let mut device = Device::connect(&address).await;
        device.ask(1).await;
        fixture.models.recv().await.unwrap().answer(json!({"tool_calls":[handoff()]}));
        assert_eq!(fixture.speech.recv().await.unwrap(), ACK);
        let old = device.segment_end().await;
        let background = fixture.models.recv().await.unwrap();

        device.send(json!({"type":"button_down"})).await;
        assert_eq!(device.receive().await, json!({"type":"interrupted","unconfirmed":[old]}));
        assert_eq!(device.receive().await, json!({"type":"recording"}));
        device.send(json!({"type":"playback_ack","segment":old})).await;
        assert_eq!(device.receive().await, json!({"type":"playback_ack_ignored","segment":old}));
        background.answer(conclusion("insufficient_information", "Which year should I check?"));
        wait_for_finished_event(&mut process_events).await;
        let completed = stored_subagent(&fixture);
        assert!(matches!(completed.state, SubagentState::Finished { report } if matches!(report.outcome, SubagentOutcome::InsufficientInformation { .. })));

        // The completion occurred while recording. Continue the existing voice request.
        device.record_sample(2).await;
        let policy = fixture.models.recv().await.unwrap();
        assert_ne!(policy.body["stream"], true);
        policy.answer(json!({"content":"[\"related\"]"}));
        fixture.models.recv().await.unwrap().answer(json!({"tool_calls":[subagent_tool("task_status")]}));
        let lookup = fixture.models.recv().await.unwrap();
        assert_eq!(lookup.tool_reply("insufficient_information")["report"]["outcome"]["summary"], "Which year should I check?");
        lookup.answer(json!({"content":"I can continue once you tell me the year.\n"}));
        assert_eq!(fixture.speech.recv().await.unwrap(), "The task needs more information. Which year should I check?");
        device.finish_segment().await;
        assert_eq!(fixture.speech.recv().await.unwrap(), "I can continue once you tell me the year.");
        let next = device.finish_segment().await;
        assert!(next > old);
        evidence("button_interrupt", json!({"interrupted_segment":old,"late_ack_ignored":old,"lookup_segment_confirmed":next}));
    }).await.unwrap();
}

#[tokio::test]
async fn subagent_can_complete_offline_and_be_queried_on_a_new_connection() {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let (mut voice, address) = fixture.voice_with_stderr(SERVER_BINARY).await;
        let mut process_events = BufReader::new(voice.stderr.take().unwrap()).lines();
        let mut device = Device::connect(&address).await;
        device.ask(1).await;
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(json!({"tool_calls":[handoff()]}));
        assert_eq!(fixture.speech.recv().await.unwrap(), ACK);
        device.finish_segment().await;
        let background = fixture.models.recv().await.unwrap();
        device.disconnect().await;
        background.answer(conclusion("success", "The archive is ready"));
        wait_for_finished_event(&mut process_events).await;
        let completed = stored_subagent(&fixture);
        assert!(matches!(completed.state, SubagentState::Finished { .. }));

        let mut device = Device::connect(&address).await;
        device.ask(2).await;
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(json!({"tool_calls":[subagent_tool("task_status")]}));
        let lookup = fixture.models.recv().await.unwrap();
        assert_eq!(
            lookup.tool_reply("success"),
            serde_json::to_value(completed).unwrap()
        );
        lookup.answer(json!({"content":"The archive is ready.\n"}));
        assert_eq!(
            fixture.speech.recv().await.unwrap(),
            "The archive is ready."
        );
        device.finish_segment().await;
        evidence(
            "offline_completion",
            json!({"result_lookup_after_reconnect":true}),
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn restart_preserves_an_unknown_effect_and_never_redispatches_it() {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let (mut voice, address) = fixture.voice(SERVER_BINARY).await;
        let mut device = Device::connect(&address).await;
        device.ask(1).await;
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(json!({"tool_calls":[handoff()]}));
        assert_eq!(fixture.speech.recv().await.unwrap(), ACK);
        device.finish_segment().await;
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(json!({"tool_calls":[station("archive")]}));
        let issued = fixture.calls.recv().await.unwrap();
        assert_eq!(issued.body["arguments"]["station"], "archive");
        let before = stored_subagent(&fixture);
        assert!(matches!(before.state, SubagentState::Running));
        voice.kill().await.unwrap();
        issued.respond_late(json!("unobserved archive result"));
        drop(device);

        let agent = fixture.agent().await;
        let after = agent
            .lookup_subagent(&SubagentId("subagent-1".into()))
            .unwrap();
        assert_eq!(after, stored_subagent(&fixture));
        assert_eq!(after.origin, before.origin);
        let SubagentState::Finished { report: result } = after.state else {
            panic!("expected recovered result");
        };
        assert_eq!(result.id.0, "subagent-1-result");
        assert!(matches!(
            result.outcome,
            SubagentOutcome::UncertainExternalOutcome { .. }
        ));
        assert_eq!(result.unknown_operations.len(), 1);
        assert_eq!(
            result.unknown_operations[0].arguments,
            json!({"station":"archive"})
        );
        agent.wait_for_subagents().await.unwrap();
        assert!(fixture.models.try_recv().is_err());
        assert!(fixture.calls.try_recv().is_err());
        evidence(
            "restart_during_mcp",
            json!({"result":result,"redispatches":0}),
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn handoff_retains_a_foreground_transport_failure_even_if_the_model_omits_it() {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let agent = fixture.agent().await;
        let mut completions = agent.subagent_reports();
        let mut replies = ask(&agent, HANDOFF, CancellationToken::new()).await;
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(json!({"tool_calls":[station("archive")]}));
        let issued = fixture.calls.recv().await.unwrap();
        assert_eq!(issued.body["arguments"]["station"], "archive");
        issued.answer(Value::Null);
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(json!({"tool_calls":[handoff()]}));
        assert_eq!(segment(&mut replies).await, ACK);
        assert!(replies.recv().await.is_none());
        let background = fixture.models.recv().await.unwrap();
        assert!(
            background.body["messages"]
                .to_string()
                .contains("station_reading")
        );
        background.answer(json!({"tool_calls":[station("archive")]}));
        let denied = fixture.models.recv().await.unwrap();
        assert!(
            denied.body["messages"]
                .to_string()
                .contains("unknown earlier outcome")
        );
        denied.answer(conclusion("success", "Attempted to confirm the archive"));
        let result = completions.recv().await.unwrap().report;
        assert!(matches!(
            result.outcome,
            SubagentOutcome::UncertainExternalOutcome { .. }
        ));
        assert_eq!(
            result.unknown_operations,
            stored_subagent(&fixture).request.unknown_operations
        );
        assert_eq!(
            result.unknown_operations[0].arguments,
            json!({"station":"archive"})
        );
        assert!(fixture.calls.try_recv().is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn model_failure_produces_a_distinct_durable_failed_result() {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let agent = fixture.agent().await;
        let mut completions = agent.subagent_reports();
        let mut replies = ask(&agent, HANDOFF, CancellationToken::new()).await;
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(json!({"tool_calls":[handoff()]}));
        assert_eq!(segment(&mut replies).await, ACK);
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(json!({"content":"Malformed result"}));
        let completion = completions.recv().await.unwrap();
        assert!(matches!(
            completion.report.outcome,
            SubagentOutcome::Failed { .. }
        ));
        assert!(completion.report.unknown_operations.is_empty());
        assert_eq!(
            stored_subagent(&fixture).state,
            SubagentState::Finished {
                report: completion.report
            }
        );
    })
    .await
    .unwrap();
}

async fn wait_for_finished_event(
    lines: &mut tokio::io::Lines<BufReader<tokio::process::ChildStderr>>,
) {
    while let Some(line) = lines.next_line().await.unwrap() {
        if line.contains("Subagent finished") {
            return;
        }
    }
    panic!("voice exited before a subagent report was saved");
}

fn evidence(scenario: &str, facts: Value) {
    println!(
        "{}",
        json!({"issue":33,"scenario":scenario,"evidence":facts})
    );
}

fn stored_subagent(fixture: &Fixture) -> Subagent {
    let bytes = fs::read(fixture.data().join("voice-jobs.json")).unwrap();
    let mut subagents: Vec<Subagent> = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(subagents.len(), 1);
    subagents.pop().unwrap()
}

fn station(name: &str) -> Value {
    tool("station_reading", json!({"station":name}))
}

fn subagent_tool(name: &str) -> Value {
    tool(name, json!({"subagent_id":"subagent-1"}))
}

fn conclusion(kind: &str, summary: &str) -> Value {
    json!({"content":json!({"kind":kind,"summary":summary}).to_string()})
}
