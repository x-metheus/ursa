use rig::{
    completion::{AssistantContent, AssistantMessage, Message},
    conversation::Conversation,
    message::{CallId, UserContent},
};
use rig_memory::DirStore;
use server::agent::{BackgroundResultId, ConnectionId, Reply, SpokenTurn};

use super::*;

const CONTINUE: &str = "继续刚才那个";

#[tokio::test]
async fn report_relatedness_uses_only_prior_text_from_the_current_conversation() {
    check_report_relatedness(
        &["The archive for the north station"],
        &[fixture::HANDOFF, "The archive for the north station"],
    )
    .await;
}

#[tokio::test]
async fn report_relatedness_takes_four_text_fragments_newest_first() {
    check_report_relatedness(
        &[
            "The south station is out of scope",
            "Use last month's records",
            "Check the evening shift",
            "The archive for the north station",
        ],
        &[
            fixture::HANDOFF,
            "The archive for the north station",
            "Check the evening shift",
            "Use last month's records",
        ],
    )
    .await;
}

async fn check_report_relatedness(fragments: &[&str], expected: &[&str]) {
    timeout(TIMEOUT, async {
        let mut fixture = Fixture::start().await;
        seed_history(&fixture, fragments);
        let agent = fixture.agent().await;
        let results = agent.result_delivery(
            ConversationId::default(),
            ConnectionId(uuid::Uuid::new_v4()),
        );
        let mut reports = agent.subagent_reports();

        results.await_input();
        let mut submission = agent
            .ask(SpokenTurn::delivering(
                results.clone(),
                fixture::HANDOFF,
                vec![],
                CancellationToken::new(),
            ))
            .await
            .unwrap();
        fixture
            .models
            .recv()
            .await
            .unwrap()
            .answer(handoff(ARCHIVE));
        assert!(segment(&mut submission).await.contains("subagent-1"));
        assert!(submission.recv().await.is_none());

        results.await_input();
        fixture.models.recv().await.unwrap().answer(text(
            &json!({"kind":"success","summary":ARCHIVED}).to_string(),
        ));
        let completion = reports.recv().await.unwrap();
        let mut reply = agent
            .ask(SpokenTurn::delivering(
                results.clone(),
                CONTINUE,
                vec![],
                CancellationToken::new(),
            ))
            .await
            .unwrap();
        let classifier = fixture.models.recv().await.unwrap();
        assert_ne!(classifier.body["stream"], true);
        let messages = classifier.body["messages"].as_array().unwrap();
        let request = messages.last().unwrap();
        assert_eq!(request["role"], "user");
        let content = &request["content"];
        let data: Value = serde_json::from_str(
            content
                .as_str()
                .unwrap_or_else(|| content[0]["text"].as_str().unwrap()),
        )
        .unwrap();
        assert_eq!(data["current_request"], CONTINUE);
        assert_eq!(data["recent_requests_newest_first"], json!(expected));
        assert_eq!(data["goals"][0]["goal"], ARCHIVE);
        classifier.answer(text(r#"["related"]"#));

        let Some(Reply::Background(report)) = reply.recv().await else {
            panic!("expected the related Report before the foreground reply");
        };
        assert_eq!(
            report.id,
            BackgroundResultId::SubagentReport(completion.report.id)
        );
        assert_eq!(report.text, ARCHIVED);
        assert_eq!(
            results.take_for_segment(&report.id),
            Some(report.id.clone())
        );

        let foreground = fixture.models.recv().await.unwrap();
        assert!(foreground.body.to_string().contains(ARCHIVED));
        foreground.answer(text("I’ll continue with the archived records."));
        assert_eq!(
            segment(&mut reply).await,
            "I’ll continue with the archived records."
        );
        assert!(reply.recv().await.is_none());

        let conversation = ConversationId::default();
        let entry = agent
            .history(&conversation)
            .await
            .unwrap()
            .into_iter()
            .find(|original| original.background_result.as_ref() == Some(&report.id))
            .unwrap();
        loop {
            match agent.delete_message(&entry.source).await {
                Ok(deleted) => {
                    assert!(deleted);
                    break;
                }
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::WouldBlock) =>
                {
                    tokio::task::yield_now().await
                }
                Err(error) => panic!("delete prepared Report: {error}"),
            }
        }
        let mut stale = agent
            .announce_background_result(&results, report, CancellationToken::new())
            .await
            .unwrap();
        assert!(stale.recv().await.is_none());
        assert!(
            agent
                .history(&conversation)
                .await
                .unwrap()
                .iter()
                .all(|original| original.background_result != entry.background_result)
        );
    })
    .await
    .expect("Report relatedness and delivery should finish");
}

fn seed_history(fixture: &Fixture, fragments: &[&str]) {
    // The text-only Agent entry point cannot create a multi-fragment message.
    let store = DirStore::open(fixture.data().join("voice-sessions")).unwrap();
    let mut history = Conversation::from_messages([
        Message::User {
            content: fragments.iter().copied().map(UserContent::text).collect(),
        },
        Message::Assistant(AssistantMessage::new(vec![AssistantContent::tool_call(
            "previous-call",
            "station_reading".try_into().unwrap(),
            json!({}),
        )])),
        Message::tool_result(
            CallId::from_wire("previous-call"),
            "station_reading".try_into().unwrap(),
            "A different reading from the station tool",
        ),
    ]);
    rig_memory::save(&store, "conversation-default", &mut history).unwrap();
    let mut other = Conversation::from_messages([Message::user("An unrelated conversation")]);
    rig_memory::save(&store, "conversation-other", &mut other).unwrap();
}
