use std::{
    fs, io,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use rig::{completion::Message, conversation::Conversation};
use serde_json::{Value, json};
use tokio::{sync::mpsc, time::timeout};
use tokio_util::sync::CancellationToken;

use super::{
    ReportAttempt, Subagent, SubagentId, SubagentOutcome, SubagentReport, SubagentState, Subagents,
    TaskOrigin, TaskRequest,
    fixture::{self, Fixture, HANDOFF, ask, handoff, segment, tool},
};
use crate::{
    agent::{Agent, BackgroundResultId, ConnectionId, ConversationId, conversations::SourceRef},
    agent_only::run_agent_only,
};

const TIMEOUT: Duration = Duration::from_secs(10);
const SUMMARY: &str = "Archived reading: 12";

#[test]
fn incompatible_task_request_and_report_fields_leave_saved_records_untouched() {
    let data = tempfile::tempdir().unwrap();
    let path = data.path().join("voice-jobs.json");
    let subagents = Subagents::open(data.path()).unwrap();
    let origin = TaskOrigin {
        turn: SourceRef::new(
            &ConversationId::default(),
            Conversation::default().push(Message::user("Check the archive")),
        ),
        connection: None,
    };
    let request = TaskRequest {
        goal: "Check the archive".into(),
        verified_facts: Vec::new(),
        remaining_work: "Read the station history".into(),
        unknown_operations: Vec::new(),
    };
    let (accepted, _) = subagents.accept(origin, request).unwrap();
    subagents.stop(&accepted.id).unwrap().unwrap();
    let records: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    drop(subagents);
    for (legacy, current) in [("handoff", "request"), ("result", "report")] {
        let mut records = records.clone();
        let record = records[0].as_object_mut().unwrap();
        let field = record.remove(current).unwrap();
        record.insert(legacy.into(), field);
        let bytes = serde_json::to_vec(&records).unwrap();
        fs::write(&path, &bytes).unwrap();

        let error = Subagents::open(data.path())
            .err()
            .expect("startup should reject incompatible Subagent records");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(fs::read(&path).unwrap(), bytes);
    }
}

#[test]
fn report_retry_after_a_staging_failure_keeps_new_sibling_records() {
    let data = tempfile::tempdir().unwrap();
    let subagents = Subagents::open(data.path()).unwrap();
    let owner = &subagents.0;
    let mut reports = subagents.reports();
    let origin = TaskOrigin {
        turn: SourceRef::new(
            &ConversationId::default(),
            Conversation::default().push(Message::user("Check the archive")),
        ),
        connection: None,
    };
    let request = TaskRequest {
        goal: "Check the archive".into(),
        verified_facts: Vec::new(),
        remaining_work: "Read the station history".into(),
        unknown_operations: Vec::new(),
    };
    let (first, _) = subagents.accept(origin.clone(), request.clone()).unwrap();
    let outcome = SubagentOutcome::Success {
        summary: SUMMARY.into(),
    };
    let staging = data.path().join("voice-jobs.json.tmp");
    fs::create_dir(&staging).unwrap();
    let mut prepared = None;
    let mut attempt = || {
        owner.try_commit_report(
            &mut owner.state.lock().unwrap(),
            &first.id,
            &outcome,
            &mut prepared,
        )
    };
    assert!(matches!(attempt().unwrap(), ReportAttempt::Retry(_)));
    assert!(reports.is_empty());
    assert_eq!(subagents.lookup(&first.id), Some(first.clone()));

    fs::remove_dir(staging).unwrap();
    let (sibling, _) = subagents.accept(origin, request).unwrap();
    assert!(matches!(attempt().unwrap(), ReportAttempt::Done));
    let completion = reports.try_recv().unwrap();
    assert_eq!(completion.subagent_id, first.id);
    assert_eq!(subagents.lookup(&sibling.id), Some(sibling.clone()));
    let bytes = fs::read(owner.file.path()).unwrap();
    assert_eq!(visible_subagent(&bytes, &sibling.id), sibling);
    assert_eq!(visible_report(&bytes, &first.id), completion.report);
}

#[tokio::test]
async fn verified_report_commits_after_two_failed_directory_syncs_without_replay() {
    timeout(TIMEOUT, async {
        let normal_mcp_calls = archive_without_sync_failure().await;
        let mut fixture = Fixture::start().await;
        let agent = fixture.agent().await;
        let mut completions = agent.subagent_reports();
        let id = SubagentId("subagent-1".into());
        start_archive(&mut fixture, &agent, &id).await;

        let finish = archive_reading(&mut fixture).await;
        let previous = agent.lookup_subagent(&id).unwrap();
        assert!(matches!(previous.state, SubagentState::Running));
        let (release, mut failed_syncs) = pause_sync(&agent);
        finish.answer(conclusion());

        let first = failed_syncs.recv().await.unwrap();
        let staged = visible_report(&first, &id);
        assert_eq!(staged.id.0, "subagent-1-result");
        assert_eq!(
            staged.outcome,
            SubagentOutcome::Success {
                summary: SUMMARY.into()
            }
        );
        assert_eq!(failed_syncs.recv().await.unwrap(), first);
        assert_eq!(agent.lookup_subagent(&id), Some(previous));
        assert!(completions.is_empty());

        release.cancel();
        let completion = timeout(Duration::from_secs(2), completions.recv())
            .await
            .expect("directory sync recovery must publish the original Report")
            .unwrap();
        assert_eq!(completion.subagent_id, id);
        assert_eq!(completion.report, staged);
        assert_eq!(failed_syncs.recv().await.unwrap(), first);
        while let Ok(bytes) = failed_syncs.try_recv() {
            assert_eq!(bytes, first);
        }
        assert_eq!(
            agent.lookup_subagent(&id).unwrap().state,
            SubagentState::Finished { report: staged }
        );
        agent.wait_for_subagents().await.unwrap();
        assert!(completions.is_empty());
        assert!(fixture.models.try_recv().is_err());
        assert!(fixture.calls.try_recv().is_err());
        assert_eq!(fixture.mcp_call_count(), normal_mcp_calls);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn single_text_waits_for_a_temporary_report_sync_failure() {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let agent = fixture.agent().await;
        let mut completions = agent.subagent_reports();
        let run = tokio::spawn(run_agent_only(
            agent.clone(),
            ConversationId::default(),
            Some(HANDOFF.into()),
        ));
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(json!({"tool_calls":[handoff()]}));
        let finish = archive_reading(&mut fixture).await;
        let (release, mut failed_syncs) = pause_sync(&agent);
        finish.answer(conclusion());
        assert_eq!(
            failed_syncs.recv().await.unwrap(),
            failed_syncs.recv().await.unwrap()
        );
        assert!(!run.is_finished());
        assert!(completions.is_empty());
        release.cancel();
        run.await.unwrap().unwrap();
        assert_eq!(completions.try_recv().unwrap().subagent_id.0, "subagent-1");
        assert!(completions.is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn single_text_returns_a_report_verification_error() {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let agent = fixture.agent().await;
        let completions = agent.subagent_reports();
        let run = tokio::spawn(run_agent_only(
            agent.clone(),
            ConversationId::default(),
            Some(HANDOFF.into()),
        ));
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(json!({"tool_calls":[handoff()]}));
        let finish = archive_reading(&mut fixture).await;
        let previous = agent
            .lookup_subagent(&SubagentId("subagent-1".into()))
            .unwrap();
        let attempts = AtomicUsize::new(0);
        agent.subagents.0.file.set_before_sync(move |path| {
            match attempts.fetch_add(1, Ordering::Relaxed) {
                0 => (),
                1 => fs::write(path, b"[]")?,
                _ => panic!("a verification mismatch must freeze the store before syncing"),
            }
            Err(io::Error::other("test directory sync error"))
        });
        finish.answer(conclusion());
        let error = run.await.unwrap().unwrap_err().to_string();
        assert!(
            error.contains("Could not commit Report for subagent-1"),
            "{error}"
        );
        assert!(
            error.contains("visible document could not be verified"),
            "{error}"
        );
        assert_eq!(agent.lookup_subagent(&previous.id), Some(previous));
        assert!(completions.is_empty());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn rejected_acceptance_and_stop_are_rolled_back_before_report_and_reopen() {
    timeout(TIMEOUT, async {
        let normal_mcp_calls = archive_without_sync_failure().await;
        let mut fixture = Fixture::start().await;
        let agent = fixture.agent().await;
        let mut completions = agent.subagent_reports();
        let id = SubagentId("subagent-1".into());
        let rejected_id = SubagentId("subagent-2".into());
        start_archive(&mut fixture, &agent, &id).await;
        let finish = archive_reading(&mut fixture).await;
        let previous = agent.lookup_subagent(&id).unwrap();
        let committed = fs::read(agent.subagents.0.file.path()).unwrap();
        let (attempts, mut syncs) = mpsc::unbounded_channel();
        let count = AtomicUsize::new(0);
        agent.subagents.0.file.set_before_sync(move |path| {
            attempts.send(fs::read(path)?).unwrap();
            match count.fetch_add(1, Ordering::Relaxed) {
                // The acceptance, stop, and natural Report each miss two syncs.
                0 | 1 | 3 | 4 | 6 | 7 => Err(io::Error::other("test directory sync error")),
                _ => Ok(()),
            }
        });

        assert_rejected(
            &mut fixture,
            &agent,
            HANDOFF,
            handoff(),
            "Task acceptance could not be saved.",
        )
        .await;
        assert_rejected(
            &mut fixture,
            &agent,
            fixture::CANCEL,
            stop_call(&id.0),
            "The stop could not be saved.",
        )
        .await;
        assert_eq!(agent.lookup_subagent(&id), Some(previous));
        assert_eq!(agent.lookup_subagent(&rejected_id), None);
        assert!(completions.is_empty());
        assert!(fixture.models.try_recv().is_err());

        finish.answer(conclusion());
        agent
            .wait_for_subagents()
            .await
            .expect("a rejected write must leave the Report owner able to commit");
        let completion = completions.try_recv().unwrap();
        assert_eq!(completion.report.id.0, "subagent-1-result");
        assert_eq!(
            completion.report.outcome,
            SubagentOutcome::Success {
                summary: SUMMARY.into()
            }
        );
        let accepted = syncs.try_recv().unwrap();
        assert_eq!(
            visible_subagent(&accepted, &rejected_id).state,
            SubagentState::Accepted
        );
        assert_eq!(syncs.try_recv().unwrap(), accepted);
        assert_eq!(syncs.try_recv().unwrap(), committed);
        let stopped = syncs.try_recv().unwrap();
        assert!(matches!(
            visible_report(&stopped, &id).outcome,
            SubagentOutcome::Cancelled { .. }
        ));
        assert_eq!(syncs.try_recv().unwrap(), stopped);
        assert_eq!(syncs.try_recv().unwrap(), committed);
        let report = syncs.try_recv().unwrap();
        assert_eq!(visible_report(&report, &id), completion.report);
        assert_eq!(syncs.try_recv().unwrap(), report);
        assert_eq!(syncs.try_recv().unwrap(), report);
        assert!(syncs.try_recv().is_err());
        assert_eq!(
            agent.lookup_subagent(&id).unwrap().state,
            SubagentState::Finished {
                report: completion.report.clone()
            }
        );
        assert_eq!(agent.lookup_subagent(&rejected_id), None);
        assert!(completions.is_empty());
        assert!(fixture.models.try_recv().is_err());
        assert!(fixture.calls.try_recv().is_err());
        assert_eq!(fixture.mcp_call_count(), normal_mcp_calls);

        let conversation = completion.origin.turn.conversation.clone();
        let connection = ConnectionId(uuid::Uuid::new_v4());
        let before = agent.result_delivery(conversation.clone(), connection);
        assert_eq!(
            before.next_idle().unwrap().id,
            BackgroundResultId::SubagentReport(completion.report.id.clone())
        );
        before.close();
        drop(before);
        let owner = Arc::downgrade(&agent.subagents.0);
        drop(agent);
        while owner.strong_count() > 0 {
            tokio::task::yield_now().await;
        }
        let reopened = fixture.agent().await;
        let after = reopened.result_delivery(conversation, connection);
        assert!(after.next_idle().is_none(), "the live outbox starts empty");
        after.close();
        let reopened_completions = reopened.subagent_reports();
        let saved = query_status(&mut fixture, &reopened, &id, "finished").await;
        assert_eq!(
            serde_json::from_value::<SubagentReport>(saved["report"].clone()).unwrap(),
            completion.report
        );
        let missing = query_status(&mut fixture, &reopened, &rejected_id, "not_found").await;
        assert_eq!(missing["subagent_id"], rejected_id.0);
        assert!(reopened_completions.is_empty());
        assert!(fixture.models.try_recv().is_err());
        assert_eq!(fixture.mcp_call_count(), normal_mcp_calls);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn single_text_reports_an_unknown_stop_when_restoration_cannot_be_synced() {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let agent = fixture.agent().await;
        let completions = agent.subagent_reports();
        let id = SubagentId("subagent-1".into());
        start_archive(&mut fixture, &agent, &id).await;
        let finish = archive_reading(&mut fixture).await;
        let previous = agent.lookup_subagent(&id).unwrap();
        let committed = fs::read(agent.subagents.0.file.path()).unwrap();
        let (release, mut attempts) = pause_sync(&agent);

        let run = tokio::spawn(run_agent_only(
            agent.clone(),
            ConversationId::default(),
            Some(fixture::CANCEL.into()),
        ));
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(json!({"tool_calls":[stop_call(&id.0)]}));
        let response = fixture.models.recv().await.unwrap();
        let unknown = response.tool_reply("unknown");
        assert_eq!(unknown["status"], "unknown");
        assert_eq!(unknown["subagent_id"], id.0);
        response.answer(json!({"content":"I could not determine whether the stop was saved.\n"}));
        let error = run.await.unwrap().unwrap_err().to_string();
        assert!(error.contains("write outcome is unknown"), "{error}");
        assert!(error.contains("could not confirm restoration"), "{error}");

        let candidate = attempts.try_recv().unwrap();
        assert!(matches!(
            visible_report(&candidate, &id).outcome,
            SubagentOutcome::Cancelled { .. }
        ));
        assert_eq!(attempts.try_recv().unwrap(), candidate);
        assert_eq!(attempts.try_recv().unwrap(), committed);
        assert_eq!(attempts.try_recv().unwrap(), committed);
        assert_eq!(agent.lookup_subagent(&id), Some(previous));
        release.cancel();
        finish.answer(conclusion());
        let owner = Arc::downgrade(&agent.subagents.0);
        drop(agent);
        while owner.strong_count() > 0 {
            tokio::task::yield_now().await;
        }
        assert!(attempts.try_recv().is_err());
        assert!(completions.is_empty());
        assert!(fixture.models.try_recv().is_err());
        assert_eq!(fixture.mcp_call_count(), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn pending_report_preserves_siblings_and_rejects_new_task_and_stop_writes() {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        let agent = fixture.agent().await;
        let mut completions = agent.subagent_reports();
        let [first, second, third, rejected] =
            [1, 2, 3, 4].map(|n| SubagentId(format!("subagent-{n}")));
        start_archive(&mut fixture, &agent, &first).await;
        let first_finish = archive_reading(&mut fixture).await;
        start_archive(&mut fixture, &agent, &second).await;
        let second_finish = archive_reading(&mut fixture).await;
        start_archive(&mut fixture, &agent, &third).await;
        let third_call = request_reading(&mut fixture).await;
        let previous = [&first, &second, &third].map(|id| agent.lookup_subagent(id).unwrap());

        let (release, mut attempts) = pause_sync(&agent);
        first_finish.answer(conclusion());
        let staged = attempts.recv().await.unwrap();
        second_finish.answer(conclusion());
        third_call.answer(json!("archive: 12"));
        assert_rejected(
            &mut fixture,
            &agent,
            HANDOFF,
            handoff(),
            "Task acceptance could not be saved.",
        )
        .await;
        assert_rejected(
            &mut fixture,
            &agent,
            fixture::CANCEL,
            stop_call(&first.0),
            "The stop could not be saved.",
        )
        .await;
        assert_eq!(attempts.recv().await.unwrap(), staged);
        assert!(completions.is_empty());
        assert!(fixture.models.try_recv().is_err());
        assert_eq!(
            [&first, &second, &third].map(|id| agent.lookup_subagent(id).unwrap()),
            previous
        );
        assert_eq!(agent.lookup_subagent(&rejected), None);

        release.cancel();
        let completion = completions.recv().await.unwrap();
        assert_eq!(completion.subagent_id, first);
        assert_eq!(completion.report, visible_report(&staged, &first));
        reading_result(&mut fixture).await.answer(conclusion());
        let mut siblings = Vec::new();
        for _ in 0..2 {
            let completion = completions.recv().await.unwrap();
            assert_eq!(
                completion.report.outcome,
                SubagentOutcome::Success {
                    summary: SUMMARY.into()
                }
            );
            assert!(completion.report.unknown_operations.is_empty());
            assert_eq!(
                agent
                    .lookup_subagent(&completion.subagent_id)
                    .unwrap()
                    .state,
                SubagentState::Finished {
                    report: completion.report
                }
            );
            siblings.push(completion.subagent_id.0);
        }
        siblings.sort();
        assert_eq!(siblings, [second.0, third.0]);
        agent.wait_for_subagents().await.unwrap();
        assert_eq!(agent.lookup_subagent(&rejected), None);
        assert!(completions.is_empty());
        assert!(fixture.models.try_recv().is_err());
        assert!(fixture.calls.try_recv().is_err());
    })
    .await
    .unwrap();
}

async fn query_status(
    fixture: &mut Fixture,
    agent: &Agent,
    id: &SubagentId,
    status: &str,
) -> Value {
    let mut replies = ask(
        agent,
        &format!("What is the status of {id}?"),
        CancellationToken::new(),
    )
    .await;
    fixture
        .models
        .recv()
        .await
        .unwrap()
        .answer(json!({"tool_calls":[tool("task_status", json!({"subagent_id":id}))]}));
    let response = fixture.models.recv().await.unwrap();
    let result = response.tool_reply(status);
    assert_eq!(result["status"], status);
    response.answer(json!({"content":"I checked the task status.\n"}));
    assert_eq!(segment(&mut replies).await, "I checked the task status.");
    assert!(replies.recv().await.is_none());
    result
}

async fn assert_rejected(
    fixture: &mut Fixture,
    agent: &Agent,
    text: &str,
    call: Value,
    reason: &str,
) {
    let mut replies = ask(agent, text, CancellationToken::new()).await;
    fixture
        .models
        .recv()
        .await
        .unwrap()
        .answer(json!({"tool_calls":[call]}));
    let rejection = fixture.models.recv().await.unwrap();
    let reply = rejection.tool_reply("rejected");
    assert_eq!(reply["status"], "rejected");
    assert_eq!(reply["reason"], reason);
    rejection.answer(json!({"content":"The request could not be saved.\n"}));
    assert_eq!(
        segment(&mut replies).await,
        "The request could not be saved."
    );
    assert!(replies.recv().await.is_none());
}

fn stop_call(id: &str) -> Value {
    tool("task_stop", json!({"subagent_id":id}))
}

async fn archive_without_sync_failure() -> usize {
    let mut fixture = Fixture::start().await;
    let agent = fixture.agent().await;
    let mut completions = agent.subagent_reports();
    let id = SubagentId("subagent-1".into());
    start_archive(&mut fixture, &agent, &id).await;
    archive_reading(&mut fixture).await.answer(conclusion());
    assert_eq!(
        completions.recv().await.unwrap().report.outcome,
        SubagentOutcome::Success {
            summary: SUMMARY.into()
        }
    );
    agent.wait_for_subagents().await.unwrap();
    assert!(completions.is_empty());
    assert!(fixture.models.try_recv().is_err());
    assert!(fixture.calls.try_recv().is_err());
    assert_eq!(fixture.mcp_call_count(), 1);
    fixture.mcp_call_count()
}

async fn start_archive(fixture: &mut Fixture, agent: &Agent, id: &SubagentId) {
    let mut replies = ask(agent, HANDOFF, CancellationToken::new()).await;
    fixture
        .models
        .recv()
        .await
        .unwrap()
        .answer(json!({"tool_calls":[handoff()]}));
    assert_eq!(
        segment(&mut replies).await,
        format!("I’ve handed this task to {id} to continue in the background.")
    );
    assert!(replies.recv().await.is_none());
}

async fn request_reading(fixture: &mut Fixture) -> fixture::Request {
    let request = fixture.models.recv().await.unwrap();
    request.offer("station_reading");
    request.answer(json!({"tool_calls":[tool("station_reading", json!({"station":"archive"}))]}));
    let call = fixture.calls.recv().await.unwrap();
    assert_eq!(call.body["arguments"]["station"], "archive");
    call
}

async fn reading_result(fixture: &mut Fixture) -> fixture::Request {
    let finish = fixture.models.recv().await.unwrap();
    assert!(finish.body["messages"].to_string().contains("archive: 12"));
    finish
}

async fn archive_reading(fixture: &mut Fixture) -> fixture::Request {
    request_reading(fixture).await.answer(json!("archive: 12"));
    reading_result(fixture).await
}

fn conclusion() -> Value {
    json!({"content":json!({"kind":"success","summary":SUMMARY}).to_string()})
}

fn pause_sync(agent: &Agent) -> (CancellationToken, mpsc::UnboundedReceiver<Vec<u8>>) {
    let (attempts, receive) = mpsc::unbounded_channel();
    let release = CancellationToken::new();
    let gate = release.clone();
    agent.subagents.0.file.set_before_sync(move |path| {
        let _ = attempts.send(fs::read(path)?);
        if gate.is_cancelled() {
            return Ok(());
        }
        Err(io::Error::other("test directory sync is paused"))
    });
    (release, receive)
}

fn visible_report(bytes: &[u8], id: &SubagentId) -> SubagentReport {
    let SubagentState::Finished { report } = visible_subagent(bytes, id).state else {
        panic!("the replacement should contain a Report for {id}");
    };
    report
}

fn visible_subagent(bytes: &[u8], id: &SubagentId) -> Subagent {
    serde_json::from_slice::<Vec<Subagent>>(bytes)
        .unwrap()
        .into_iter()
        .find(|subagent| &subagent.id == id)
        .expect("subagent in visible replacement")
}
