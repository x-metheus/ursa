use rig::{completion::Message, message::AssistantContent};
use rig_memory::{DirStore, Files, Store};
use server::agent::{BackgroundResultId, Original};

use super::*;

const REPORT: &str = "The station reading is 12.";
const LOG: &str = "conversation-default";

#[tokio::test]
async fn interrupted_reports_keep_one_history_entry_per_result() {
    timeout(TIMEOUT, async {
        let (mut system, mut device, first, archive, forecast) = interrupt_selected_reports().await;
        let forecast_segment = play_remaining_report(&mut system, &mut device, first).await;

        let conversation = ConversationId::default();
        let history = system.agent.history(&conversation).await.unwrap();
        let deliveries: Vec<_> = history
            .iter()
            .filter(|entry| entry.background_result.is_some())
            .collect();
        let [archived, forecasted] = deliveries.as_slice() else {
            panic!("expected two delivery entries after idle playback, got {deliveries:?}");
        };
        assert_eq!(report_entries(&history), deliveries);
        assert_eq!(
            archived.background_result,
            Some(BackgroundResultId::SubagentReport(
                archive.report.id.clone()
            ))
        );
        assert_eq!(
            forecasted.background_result,
            Some(BackgroundResultId::SubagentReport(
                forecast.report.id.clone()
            ))
        );
        assert_ne!(archived.source, forecasted.source);

        // The next real Conversation write sets this torn append aside for recovery.
        let store = DirStore::open(system.fixture.data().join("voice-sessions")).unwrap();
        let tail = format!(
            "{{\"request\":\"{}\",\"text\":\"{REPORT}",
            archive.report.id.0
        );
        store
            .append_log(
                LOG,
                store.read_log(LOG).unwrap().len() as u64,
                tail.as_bytes(),
            )
            .unwrap();
        let query = system.begin_query(&mut device, &forecast).await;
        let prompt = query.body["messages"].to_string();
        // The torn entry stays out of the prompt. The confirmed delivery fact
        // is the only mention of the Report that played after the interruption.
        assert!(
            !prompt.contains(&archive.report.id.0),
            "the torn Report entry reached the next prompt"
        );
        assert_eq!(prompt.matches(&forecast.report.id.0).count(), 1);
        assert_eq!(
            prompt.matches(": playback confirmed").count(),
            2,
            "the foreground reply and idle Report both reached the next turn"
        );
        assert!(prompt.contains(&format!(
            "Segment {forecast_segment}: playback confirmed (source: report {})",
            forecast.report.id.0
        )));
        system
            .query_reply(&mut device, &forecast, REPORT, query)
            .await;
        device.disconnect_confirmed().await;

        let reopened = system.fixture.agent().await;
        let history = reopened.history(&conversation).await.unwrap();
        let replies = report_entries(&history);
        assert_eq!(
            replies.len(),
            3,
            "explicit lookup should add an ordinary reply"
        );
        assert_eq!(&replies[..2], deliveries);
        let explicit = replies[2];
        assert!(explicit.background_result.is_none());
        assert_eq!(
            reopened.original(&archived.source).await.unwrap().as_ref(),
            Some(*archived)
        );

        let recovery = store
            .files()
            .unwrap()
            .into_iter()
            .find(|name| name.starts_with(&format!("recovered/{LOG}-")))
            .expect("Rig recovered the torn delivery entry");
        assert_eq!(store.read_file(&recovery).unwrap(), tail.as_bytes());
        let unrelated = format!("recovered/conversation-other-{}.part", "a".repeat(64));
        store.write_file(&unrelated, b"unrelated recovery").unwrap();

        assert!(reopened.delete_message(&archived.source).await.unwrap());
        let reopened = system.fixture.agent().await;
        assert!(reopened.original(&archived.source).await.unwrap().is_none());
        let history = reopened.history(&conversation).await.unwrap();
        assert_eq!(report_entries(&history), [*forecasted, explicit]);
        let log = String::from_utf8(store.read_log(LOG).unwrap()).unwrap();
        assert!(
            !log.contains(&archive.report.id.0),
            "deleted result ID remains in the log"
        );
        assert!(log.contains(&forecast.report.id.0));
        assert!(!store.files().unwrap().contains(&recovery));
        assert_eq!(store.read_file(&unrelated).unwrap(), b"unrelated recovery");
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn queued_report_does_not_recreate_its_deleted_history_entry() {
    timeout(TIMEOUT, async {
        let (mut system, mut device, first, _, forecast) = interrupt_selected_reports().await;
        let conversation = ConversationId::default();
        let id = BackgroundResultId::SubagentReport(forecast.report.id);
        let history = system.agent.history(&conversation).await.unwrap();
        let source = &history
            .iter()
            .find(|entry| entry.background_result.as_ref() == Some(&id))
            .expect("the selected Report already has a history entry")
            .source;
        loop {
            match system.agent.delete_message(source).await {
                Ok(deleted) => {
                    assert!(deleted);
                    break;
                }
                Err(error)
                    if error
                        .downcast_ref::<io::Error>()
                        .is_some_and(|error| error.kind() == io::ErrorKind::WouldBlock) =>
                {
                    tokio::task::yield_now().await
                }
                Err(error) => panic!("cannot delete Report history: {error}"),
            }
        }
        play_remaining_report(&mut system, &mut device, first).await;
        let history = system.agent.history(&conversation).await.unwrap();
        assert!(
            history
                .iter()
                .all(|entry| entry.background_result.as_ref() != Some(&id))
        );
    })
    .await
    .unwrap();
}

async fn interrupt_selected_reports()
-> (System, Device, u64, SubagentCompletion, SubagentCompletion) {
    let mut system = System::start().await;
    let mut device = system.connect().await;
    let archive = system.handoff(&mut device, 1, 1, ARCHIVE).await;
    begin(&mut device, 1).await;
    system.classify(&[ARCHIVE], &["unrelated"]).await;
    system.model().await.answer(handoff(FORECAST));
    let forecast = system.enter_subagent().await;
    system.hear(&mut device, "subagent-2").await;

    press(&mut device).await;
    let archive = system.finish(archive, 1, REPORT).await;
    let forecast = system.finish(forecast, 2, REPORT).await;
    assert_ne!(archive.report.id, forecast.report.id);
    device.record_sample(5).await;
    system
        .classify(&[ARCHIVE, FORECAST], &["related", "related"])
        .await;
    let foreground = system.model().await;
    assert_eq!(
        foreground.body["messages"]
            .to_string()
            .matches(REPORT)
            .count(),
        2,
        "both Reports should be selected in the same reply"
    );
    let first = system.spoken(&mut device, REPORT).await;
    device.send(json!({"type":"button_down"})).await;
    assert_eq!(
        device.receive().await,
        json!({"type":"interrupted","unconfirmed":[first]})
    );
    assert_eq!(device.receive().await, json!({"type":"recording"}));
    ack(&mut device, first, false).await;
    drop(foreground);
    (system, device, first, archive, forecast)
}

async fn play_remaining_report(system: &mut System, device: &mut Device, first: u64) -> u64 {
    device.record_sample(7).await;
    system.classify(&[FORECAST], &["unrelated"]).await;
    let reply = system.model().await;
    assert!(
        reply
            .body
            .to_string()
            .contains(&format!("Segment {first}: playback unconfirmed"))
    );
    reply.answer(text("Four."));
    system.hear(device, "Four.").await;
    let second = system.spoken(device, REPORT).await;
    assert_ne!(first, second);
    ack(device, second, true).await;
    second
}

fn report_entries(history: &[Original]) -> Vec<&Original> {
    history
        .iter()
        .filter(|entry| {
            matches!(&entry.message, Message::Assistant(assistant) if assistant.content.iter().any(
                |part| matches!(part, AssistantContent::Text(text) if text.text == REPORT)
            ))
        })
        .collect()
}
