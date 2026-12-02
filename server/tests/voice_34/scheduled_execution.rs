use chrono::{DateTime, TimeDelta, Utc};
use futures::future::BoxFuture;
use server::agent::{BackgroundResultId, scheduled_tasks::CompletedOccurrence};
use tokio::sync::watch;

use super::*;

const ANNOUNCEMENT: &str = "The archive reading was 28.";

#[tokio::test]
async fn scheduled_execution_offered_before_the_announcement_cutoff_is_classified_and_spoken_once()
{
    timeout(TIMEOUT, async {
        let now = "2026-07-01T10:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let (advance, clock) = watch::channel(now);
        let mut system =
            System::start_with(Some(Arc::new(Clock(clock))), None, |synthesize| synthesize).await;
        let mut completions = system.agent.subscribe_scheduled_executions();
        let mut device = system.connect().await;

        schedule_archive_announcement(&mut system, &mut device).await;

        // Keep the next Voice turn recording until the committed execution is offered.
        press(&mut device).await;
        advance.send_replace(now + TimeDelta::seconds(10));
        let result = complete_archive_announcement(&mut system, &mut completions).await;

        device.record_sample(5).await;
        system.classify(&[ARCHIVE], &["related"]).await;
        let foreground = system.model().await;
        assert_eq!(
            foreground.body["stream"], true,
            "unexpected second classification"
        );
        assert!(foreground.body.to_string().contains(ANNOUNCEMENT));
        foreground.answer(text("I can check the timestamp next."));
        system.hear(&mut device, ANNOUNCEMENT).await;
        system.result_delivery_event(&format!("{result:?}"), "Confirmed");
        system
            .hear(&mut device, "I can check the timestamp next.")
            .await;

        // A subsequent Voice turn gives a replay a chance to surface in speech or policy.
        begin(&mut device, 7).await;
        let next = system.model().await;
        assert_eq!(
            next.body["stream"], true,
            "already delivered execution was classified again"
        );
        next.answer(text("Four."));
        system.hear(&mut device, "Four.").await;
        assert!(system.delivery_events.try_recv().is_err());
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn scheduled_execution_offered_during_classification_is_classified_and_spoken_once() {
    timeout(TIMEOUT, async {
        let now = "2026-07-01T10:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let (advance, clock) = watch::channel(now);
        let mut system =
            System::start_with(Some(Arc::new(Clock(clock))), None, |synthesize| synthesize).await;
        let mut completions = system.agent.subscribe_scheduled_executions();
        let mut device = system.connect().await;
        schedule_archive_announcement(&mut system, &mut device).await;
        system.classification_event("Passed through background result classification");
        let subagent = system.handoff(&mut device, 1, 1, FORECAST).await;
        system.classification_event("Passed through background result classification");
        system.transcription_finished();

        begin(&mut device, 5).await;
        let first = system.model().await;
        assert_ne!(
            first.body["stream"], true,
            "the active goal should be classified"
        );
        assert_eq!(
            classification_goals(&first),
            json!([{"goal": FORECAST, "result_id": {"subagent_report": "subagent-1-result"}}])
        );
        system.transcription_finished();

        // Keep the first snapshot in flight until the committed execution reaches the connection.
        advance.send_replace(now + TimeDelta::seconds(10));
        let result = complete_archive_announcement(&mut system, &mut completions).await;
        first.answer(text(r#"["unrelated"]"#));

        let late = system.model().await;
        assert_ne!(
            late.body["stream"], true,
            "foreground began before the late Scheduled Execution was classified"
        );
        assert_eq!(
            classification_goals(&late),
            json!([{"goal": ARCHIVE, "result_id": result}])
        );
        late.answer(text(r#"["related"]"#));
        let foreground = system.model().await;
        assert_eq!(foreground.body["stream"], true, "unexpected model request");
        assert!(foreground.body.to_string().contains(ANNOUNCEMENT));
        system.full_classification_events();
        foreground.answer(text("I can check the timestamp next."));
        system.hear(&mut device, ANNOUNCEMENT).await;
        system.result_delivery_event(&format!("{result:?}"), "Confirmed");
        system
            .hear(&mut device, "I can check the timestamp next.")
            .await;

        // Cancel the unrelated Task request so it cannot produce speech on the next turn.
        system
            .agent
            .stop_subagent(&SubagentId("subagent-1".into()))
            .unwrap()
            .unwrap();
        subagent.respond_late(json!(FORECASTED));
        begin(&mut device, 7).await;
        let next = system.model().await;
        assert_eq!(
            next.body["stream"], true,
            "already delivered execution was classified again"
        );
        system.classification_event("Passed through background result classification");
        next.answer(text("Four."));
        system.hear(&mut device, "Four.").await;
        assert!(system.delivery_events.try_recv().is_err());
        assert!(system.fixture.speech.try_recv().is_err());
    })
    .await
    .unwrap();
}

async fn schedule_archive_announcement(system: &mut System, device: &mut Device) {
    begin(device, 9).await;
    let schedule = system.model().await;
    schedule.offer("manage_scheduled_tasks");
    schedule.answer(json!({"tool_calls":[tool("manage_scheduled_tasks", json!({
        "action":"create",
        "instruction":ARCHIVE,
        "rule":{"kind":"delay","seconds":10},
        "task_type":"announce",
    }))]}));
    let authorization = system.model().await;
    assert!(authorization.body.to_string().contains(fixture::ANNOUNCE));
    authorization.answer(text("true"));
    let reply = system.model().await;
    assert_eq!(reply.tool_reply("announce")["task_type"], "announce");
    reply.answer(text("I scheduled the announcement."));
    system.hear(device, "I scheduled the announcement.").await;
    system.transcription_finished();
}

async fn complete_archive_announcement(
    system: &mut System,
    completions: &mut broadcast::Receiver<CompletedOccurrence>,
) -> BackgroundResultId {
    let execution = system.model().await;
    assert!(execution.body["messages"].to_string().contains(ARCHIVE));
    execution.answer(text(
        &json!({"success":true,"summary":ANNOUNCEMENT}).to_string(),
    ));
    let completed = completions.recv().await.unwrap();
    let result = BackgroundResultId::ScheduledExecution(completed.id);
    let offered = system.stages.recv().await.unwrap();
    assert!(
        offered.contains("Offered") && offered.contains(&format!("{result:?}")),
        "{offered}"
    );
    result
}

struct Clock(watch::Receiver<DateTime<Utc>>);

impl ScheduleClock for Clock {
    fn now(&self) -> DateTime<Utc> {
        *self.0.borrow()
    }

    fn wait_until(&self, deadline: DateTime<Utc>) -> BoxFuture<'_, ()> {
        let mut clock = self.0.clone();
        Box::pin(async move {
            clock.wait_for(|now| *now >= deadline).await.unwrap();
        })
    }
}
