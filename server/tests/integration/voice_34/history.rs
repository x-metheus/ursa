use rig::{completion::Message, message::AssistantContent};
use rig_memory::{DirStore, Files, Store};
use server::agent::{BackgroundResultId, Original};

use super::*;

const REPORT: &str = "The station reading is 12.";
const LOG: &str = "conversation-default";

#[tokio::test]
async fn confirmed_reports_with_identical_text_have_distinct_history_entries() {
    timeout(TIMEOUT, async {
        let (mut system, mut device, foreground, archive, forecast) = select_reports().await;
        foreground.answer(text("Four."));
        let first = system.spoken(&mut device, REPORT).await;
        device.acknowledge(first).await;
        let second = system.spoken(&mut device, REPORT).await;
        assert_ne!(first, second);
        device.acknowledge(first).await;
        device.acknowledge(second).await;
        system.hear(&mut device, "Four.").await;
        device.expect_end().await;

        let conversation = ConversationId::default();
        let foreground_reply = Message::assistant("Four.");
        // TurnEnded can arrive while the Conversation still has a pending writeback.
        let history = loop {
            let history = system.agent.history(&conversation).await.unwrap();
            if report_entries(&history).len() == 2
                && history
                    .iter()
                    .any(|entry| entry.message == foreground_reply)
            {
                break history;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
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
        assert!(
            !prompt.contains(&archive.report.id.0),
            "the torn Report entry reached the next prompt"
        );
        assert!(prompt.contains(REPORT));
        assert!(prompt.contains("Four."));
        system
            .query_reply(&mut device, &forecast, REPORT, query)
            .await;
        device.disconnect_confirmed().await;

        let reopened = system.fixture.agent().await;
        let history = loop {
            let history = reopened.history(&conversation).await.unwrap();
            if report_entries(&history).len() == 3 {
                break history;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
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
async fn prepared_reports_stay_out_of_history_until_playback_is_confirmed() {
    timeout(TIMEOUT, async {
        let (mut system, mut device, foreground, _, _) = select_reports().await;
        let first = system.spoken(&mut device, REPORT).await;
        let history = system
            .agent
            .history(&ConversationId::default())
            .await
            .unwrap();
        assert!(report_entries(&history).is_empty());
        device.acknowledge(first).await;
        foreground.answer(text("Both stations were checked."));
        system.hear(&mut device, REPORT).await;
        system
            .hear(&mut device, "Both stations were checked.")
            .await;
    })
    .await
    .unwrap();
}

async fn select_reports() -> (
    System,
    Device,
    Request,
    SubagentCompletion,
    SubagentCompletion,
) {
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
    (system, device, foreground, archive, forecast)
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
