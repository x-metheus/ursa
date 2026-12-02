use chrono::{DateTime, TimeDelta, Utc};
use futures::future::BoxFuture;
use tokio::sync::watch;

use super::*;

#[tokio::test]
async fn scheduled_execution_offered_before_the_announcement_cutoff_is_classified_and_spoken_once()
{
    timeout(TIMEOUT, async {
        const ANNOUNCEMENT: &str = "The archive reading was 28.";
        let now = "2026-07-01T10:00:00Z".parse::<DateTime<Utc>>().unwrap();
        let (advance, clock) = watch::channel(now);
        let mut system =
            System::start_with(Some(Arc::new(Clock(clock))), None, |synthesize| synthesize).await;
        let mut completions = system.agent.subscribe_scheduled_executions();
        let mut device = system.connect().await;

        begin(&mut device, 9).await;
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
        system
            .hear(&mut device, "I scheduled the announcement.")
            .await;
        assert!(
            system
                .stages
                .try_recv()
                .unwrap()
                .contains("transcription finished")
        );

        // Keep the next Voice turn recording until the committed execution is offered.
        press(&mut device).await;
        advance.send_replace(now + TimeDelta::seconds(10));
        let execution = system.model().await;
        assert!(execution.body["messages"].to_string().contains(ARCHIVE));
        execution.answer(text(
            &json!({"success":true,"summary":ANNOUNCEMENT}).to_string(),
        ));
        let completed = completions.recv().await.unwrap();
        let result = format!("ScheduledExecution({})", completed.id);
        let offered = system.stages.recv().await.unwrap();
        assert!(
            offered.contains("Offered") && offered.contains(&result),
            "{offered}"
        );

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
        let confirmed = system.delivery_events.try_recv().unwrap();
        assert!(
            confirmed.contains("Confirmed") && confirmed.contains(&result),
            "{confirmed}"
        );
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
