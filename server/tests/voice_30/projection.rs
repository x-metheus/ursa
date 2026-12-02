use rig::{
    conversation::Conversation,
    message::{
        AssistantContent, AssistantMessage, CallId, Message, ToolName, ToolResultContent,
        UserContent,
    },
};
use rig_memory::Files;
use server::agent::{ConnectionId, Original, SourceRef};

use super::*;

const TIMEOUT: Duration = Duration::from_secs(20);
const UNANSWERED: &str = "This recent request never received an answer.";
const HANDOFF: &str = "Have a subagent check the clock tower access.";
const GOAL: &str = "Check which staircase leads to the clock tower.";
const REPORT: &str = "The north staircase leads to the clock tower.";
const EARLY_TOOL: &str = "List schedules in the morning check.";
const LATER_TOOL: &str = "List schedules in the evening check.";
const FIRST_BATCH: &str = "The night watch began before sunrise.";
const FALLBACK_NEIGHBOR: &str = "The west gate is painted yellow.";
const REOBSERVED_NEIGHBOR: &str = "The meridian marker is made of copper.";
const FIRST_SUMMARY: &str = "Night watch observation.";
const EARLY_SUMMARY: &str = "Morning schedule observation.";
const LATER_SUMMARY: &str = "Evening schedule observation.";
const REOBSERVED_SUMMARY: &str = "Reobserved schedules and meridian observation.";
const REUSED_CALL: &str = "schedule_projection_shared";
const EARLY_COMPANION: &str = "schedule_projection_morning";
const LATER_COMPANION: &str = "schedule_projection_evening";
const DELETED_RESULT: &str = "This tool result was deleted.";

#[tokio::test]
async fn deleting_unanswered_request_does_not_restore_covered_originals() {
    tokio::time::timeout(TIMEOUT, async {
        let provider = Provider::start().await;
        let data = tempfile::tempdir().unwrap();
        let agent = provider.agent(data.path());
        let id = ConversationId::default();
        let connection = ConnectionId(uuid::Uuid::new_v4());
        let results = agent.result_delivery(id.clone(), connection);
        let mut reports = agent.subagent_reports();
        let mut handoff = agent
            .ask(SpokenTurn::delivering(results.clone(), HANDOFF, Vec::new(), CancellationToken::new()))
            .await
            .unwrap();
        assert!(matches!(handoff.recv().await, Some(Reply::Segment { .. })), "handoff must be acknowledged");
        assert!(matches!(handoff.recv().await, Some(Reply::SegmentEnd)));
        assert!(handoff.recv().await.is_none());
        assert_eq!(reports.recv().await.unwrap().goal, GOAL);
        for turn in 1..7 {
            match turn {
                3 | 6 => ask(&agent, &id, TARGET).await,
                _ => filler(&agent, &id, turn).await,
            }
        }
        let mut replies = agent
            .ask(SpokenTurn::new(
                id.clone(),
                UNANSWERED,
                Vec::new(),
                CancellationToken::new(),
            ))
            .await
            .unwrap();
        assert!(matches!(replies.recv().await, Some(Reply::Failed)));
        assert!(replies.recv().await.is_none());

        let history = agent.history(&id).await.unwrap();
        let identical: Vec<_> = history
            .iter()
            .filter(|entry| contains(&entry.message, TARGET))
            .collect();
        let [observed, recent] = identical.as_slice() else {
            panic!("expected two originals with the same text, got {identical:?}");
        };
        assert_ne!(observed.source, recent.source);
        let notes = wait_for_observations(&agent, &id, |notes| {
            notes
                .iter()
                .any(|note| note.sources.contains(&observed.source))
        })
        .await;
        assert!(
            notes
                .iter()
                .all(|note| !note.sources.contains(&recent.source))
        );
        let unanswered = original(&history, UNANSWERED);
        assert_eq!(history.last(), Some(unanswered));
        assert!(agent.delete_message(&unanswered.source).await.unwrap());

        results.await_input();
        let mut replies = agent
            .ask(SpokenTurn::delivering(results.clone(), FOLLOW_UP, Vec::new(), CancellationToken::new()))
            .await
            .unwrap();
        let reply = replies.recv().await;
        let requests = provider.requests.lock().await;
        let classifier_input = requests.iter().find_map(|request| {
            let prompt = current_user(request)?;
            prompt.contains("recent_requests_newest_first").then_some(prompt)
        });
        assert!(matches!(reply, Some(Reply::Background(segment)) if segment.text == REPORT), "the classifier must match the result using the four most recent historical user texts: {classifier_input:?}");
        drop(requests);
        assert!(matches!(replies.recv().await, Some(Reply::Segment { .. })));
        assert!(matches!(replies.recv().await, Some(Reply::SegmentEnd)));
        assert!(replies.recv().await.is_none());
        let request = streamed_request(&provider, FOLLOW_UP).await;
        assert_eq!(system_count(&request, "Falcon observation"), 1);
        assert_eq!(user_count(&request, FOLLOW_UP), 1);
        assert!(!request["messages"].to_string().contains(UNANSWERED));
        assert_eq!(
            user_count(&request, TARGET),
            1,
            "only the uncovered equal-text original belongs in the request"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn deleting_old_tool_results_restores_only_the_required_exchange_and_its_note_sources() {
    tokio::time::timeout(TIMEOUT, async {
        let provider = Provider::start().await;
        let data = tempfile::tempdir().unwrap();
        let agent = provider.agent(data.path());
        let id = ConversationId::default();
        for turn in 0..12 {
            match turn {
                0 => ask(&agent, &id, EARLY_TOOL).await,
                1 => ask(&agent, &id, FALLBACK_NEIGHBOR).await,
                4 => ask(&agent, &id, LATER_TOOL).await,
                _ => filler(&agent, &id, turn).await,
            }
        }
        let history = agent.history(&id).await.unwrap();
        let early = original(&history, EARLY_TOOL);
        let neighbor = original(&history, FALLBACK_NEIGHBOR);
        let later = original(&history, LATER_TOOL);
        let result = results_after(&history, EARLY_TOOL);
        let later_result = results_after(&history, LATER_TOOL);
        let deleted_content = tool_result_text(result);
        let notes = wait_for_observations(&agent, &id, |notes| notes.len() == 2).await;
        assert!(notes[0].sources.contains(&result.source));
        assert!(notes[0].sources.contains(&neighbor.source));
        assert!(notes[1].sources.contains(&later.source));
        assert!(notes[1].sources.contains(&later_result.source));

        const BEFORE: &str = "Review the schedule history before deletion.";
        ask(&agent, &id, BEFORE).await;
        let request = streamed_request(&provider, BEFORE).await;
        assert_eq!(system_count(&request, EARLY_SUMMARY), 1);
        assert_eq!(system_count(&request, LATER_SUMMARY), 1);
        assert_eq!(user_count(&request, EARLY_TOOL), 0);
        assert_eq!(user_count(&request, LATER_TOOL), 0);
        assert_eq!(user_count(&request, BEFORE), 1);

        assert!(agent.delete_message(&result.source).await.unwrap());
        assert!(agent.original(&result.source).await.unwrap().is_none());
        let rebuilt = agent.observations(&id).await.unwrap();
        assert_eq!(rebuilt[1], notes[1]);
        assert!(rebuilt[0].sources.contains(&early.source));
        assert!(rebuilt[0].sources.contains(&neighbor.source));
        assert!(!rebuilt[0].sources.contains(&result.source));
        ask(&agent, &id, FOLLOW_UP).await;
        let request = streamed_request(&provider, FOLLOW_UP).await;
        assert_eq!(user_count(&request, FOLLOW_UP), 1);
        assert_eq!(system_count(&request, LATER_SUMMARY), 1);
        assert_eq!(
            user_count(&request, LATER_TOOL),
            0,
            "the later occurrence of the same call ID is still summarized"
        );
        assert_exchange(&request, &deleted_content);
        assert_eq!(
            system_count(&request, EARLY_SUMMARY),
            0,
            "the rebuilt observation must give way to the required raw call"
        );
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn overlapping_background_observation_cannot_hide_required_tool_exchange_after_restart() {
    tokio::time::timeout(TIMEOUT, async {
        let provider = Provider::start().await;
        let data = tempfile::tempdir().unwrap();
        let agent = provider.agent(data.path());
        let id = ConversationId::default();
        for turn in 0..12 {
            match turn {
                0 => ask(&agent, &id, FIRST_BATCH).await,
                4 => ask(&agent, &id, EARLY_TOOL).await,
                5 => ask(&agent, &id, FALLBACK_NEIGHBOR).await,
                8 => ask(&agent, &id, REOBSERVED_NEIGHBOR).await,
                _ => filler(&agent, &id, turn).await,
            }
        }
        let history = agent.history(&id).await.unwrap();
        let deleted = results_after(&history, EARLY_TOOL);
        let deleted_content = tool_result_text(deleted);
        let initial = wait_for_observations(&agent, &id, |notes| notes.len() == 2).await;
        assert!(initial[1].sources.contains(&deleted.source));
        assert!(agent.delete_message(&deleted.source).await.unwrap());
        let after = agent.history(&id).await.unwrap();
        let placeholder = &results_after(&after, EARLY_TOOL).source;
        let rebuilt = agent.observations(&id).await.unwrap();
        assert_eq!(rebuilt[0], initial[0]);
        assert!(!rebuilt[1].sources.contains(placeholder));

        for turn in 12..15 {
            filler(&agent, &id, turn).await;
        }
        let notes = wait_for_observations(&agent, &id, |notes| notes.len() == 3).await;
        assert_eq!(&notes[..2], rebuilt);
        let shared = &original(&history, EARLY_TOOL).source;
        assert!(notes[1].sources.contains(shared) && notes[2].sources.contains(shared));
        assert_exclusive_source(&notes, &original(&history, FALLBACK_NEIGHBOR).source, 1);
        assert_exclusive_source(&notes, &original(&history, REOBSERVED_NEIGHBOR).source, 2);
        assert_exclusive_source(&notes, placeholder, 2);
        assert!(
            notes
                .iter()
                .all(|note| !note.sources.contains(&deleted.source))
        );
        assert_eq!(notes[1].text, EARLY_SUMMARY);
        assert_eq!(notes[2].text, REOBSERVED_SUMMARY);

        const BEFORE: &str = "Review the overlapping schedule history.";
        const RESTARTED: &str = "Review the same schedule history after restart.";
        ask(&agent, &id, BEFORE).await;
        let before = streamed_request(&provider, BEFORE).await;
        drop(agent);
        let restarted = provider.agent(data.path());
        assert_eq!(restarted.observations(&id).await.unwrap(), notes);
        ask(&restarted, &id, RESTARTED).await;
        let after = streamed_request(&provider, RESTARTED).await;
        for (request, input) in [(&before, BEFORE), (&after, RESTARTED)] {
            assert_eq!(system_count(request, FIRST_SUMMARY), 1);
            assert_eq!(user_count(request, FIRST_BATCH), 0);
            assert_eq!(user_count(request, input), 1);
            // The earlier note wins the initial selection. Skipping the later note exposes
            // the placeholder, so its call must stay raw and both notes give way.
            assert_eq!(
                system_count(request, REOBSERVED_SUMMARY),
                0,
                "the overlapping later observation cannot hide the placeholder ({input})"
            );
            assert_eq!(system_count(request, EARLY_SUMMARY), 0);
            assert_exchange(request, &deleted_content);
            assert_eq!(user_count(request, REOBSERVED_NEIGHBOR), 1);
            assert!(
                user_position(request, FALLBACK_NEIGHBOR)
                    < user_position(request, REOBSERVED_NEIGHBOR)
            );
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn selecting_an_observation_does_not_reassign_an_orphaned_tool_result() {
    let provider = Provider::start().await;
    let data = tempfile::tempdir().unwrap();
    let store = DirStore::open(data.path().join("voice-sessions")).unwrap();
    store
        .append_log(
            "conversation-default",
            0,
            include_bytes!("fixtures/legacy-orphan.jsonl"),
        )
        .unwrap();
    store
        .write_file(
            "observations/default.json",
            include_bytes!("fixtures/legacy-orphan-observations.json"),
        )
        .unwrap();
    let note = "Observation of the intervening reply.";
    let agent = provider.agent(data.path());
    let id = ConversationId::default();
    assert_eq!(agent.observations(&id).await.unwrap()[0].text, note);
    ask(&agent, &id, FOLLOW_UP).await;
    let request = streamed_request(&provider, FOLLOW_UP).await;
    assert_eq!(system_count(&request, note), 1);
    let output = request["messages"].to_string();
    assert!(output.contains(REUSED_CALL));
    assert!(!output.contains("Orphaned legacy result"));
    assert!(
        agent
            .history(&id)
            .await
            .unwrap()
            .iter()
            .any(|entry| contains(&entry.message, "Orphaned legacy result"))
    );
}

#[tokio::test]
async fn unmatched_result_group_closes_the_pending_call_before_later_results() {
    let request = replay_legacy_exchange([
        Message::tool_result(
            CallId::from_wire("unrelated-call"),
            ToolName::new("station_reading").unwrap(),
            "Orphaned first result",
        ),
        Message::system("A boundary between result groups"),
    ])
    .await;
    assert_eq!(legacy_tool_result(&request), "No result provided");
}

#[tokio::test]
async fn blank_messages_do_not_end_an_exchange_before_its_result() {
    let request = replay_legacy_exchange([Message::user("  \t"), Message::system("  \n")]).await;
    assert_eq!(legacy_tool_result(&request), "The original station result");
}

async fn replay_legacy_exchange(between: [Message; 2]) -> Value {
    let provider = Provider::start().await;
    let data = tempfile::tempdir().unwrap();
    let tool = ToolName::new("station_reading").unwrap();
    let [first, second] = between;
    let store = DirStore::open(data.path().join("voice-sessions")).unwrap();
    let mut history = Conversation::from_messages([
        Message::user("Read the station."),
        Message::Assistant(AssistantMessage::new(vec![AssistantContent::tool_call(
            REUSED_CALL,
            tool.clone(),
            json!({}),
        )])),
        first,
        second,
        Message::tool_result(
            CallId::from_wire(REUSED_CALL),
            tool,
            "The original station result",
        ),
    ]);
    rig_memory::save(&store, "conversation-default", &mut history).unwrap();
    let agent = provider.agent(data.path());
    ask(&agent, &ConversationId::default(), FOLLOW_UP).await;
    streamed_request(&provider, FOLLOW_UP).await
}

fn legacy_tool_result(request: &Value) -> &str {
    let results: Vec<_> = messages(request)
        .iter()
        .filter(|message| message["role"] == "tool")
        .collect();
    let [result] = results.as_slice() else {
        panic!("expected one result for the station call: {results:?}");
    };
    assert_eq!(result["tool_call_id"], REUSED_CALL);
    result["content"].as_str().unwrap()
}

#[tokio::test]
async fn first_eligible_observation_wins_after_deletion_and_background_reobservation() {
    const DELETED_REQUEST: &str = "The observation source that will be deleted.";
    tokio::time::timeout(TIMEOUT, async {
        let provider = Provider::start().await;
        let data = tempfile::tempdir().unwrap();
        let agent = provider.agent(data.path());
        let id = ConversationId::default();
        for turn in 0..12 {
            match turn {
                4 => ask(&agent, &id, EARLY_TOOL).await,
                5 => ask(&agent, &id, DELETED_REQUEST).await,
                8 => ask(&agent, &id, REOBSERVED_NEIGHBOR).await,
                9 => ask(&agent, &id, LATER_TOOL).await,
                _ => filler(&agent, &id, turn).await,
            }
        }
        let history = agent.history(&id).await.unwrap();
        let deleted = &original(&history, DELETED_REQUEST).source;
        let shared = &original(&history, EARLY_TOOL).source;
        let later_only = &original(&history, REOBSERVED_NEIGHBOR).source;
        let raw_result = &results_after(&history, LATER_TOOL).source;
        let initial = wait_for_observations(&agent, &id, |notes| notes.len() == 2).await;
        assert!(initial[1].sources.contains(deleted));
        assert!(agent.delete_message(deleted).await.unwrap());
        for turn in 12..15 {
            filler(&agent, &id, turn).await;
        }
        let notes = wait_for_observations(&agent, &id, |notes| notes.len() == 3).await;
        assert_eq!(notes[1].text, EARLY_SUMMARY);
        assert_eq!(notes[2].text, REOBSERVED_SUMMARY);
        assert!(notes[1].sources.contains(shared) && notes[2].sources.contains(shared));
        assert_exclusive_source(&notes, later_only, 2);
        assert_exclusive_source(&notes, raw_result, 2);
        drop(agent);

        for input in [
            "Inspect eligible overlapping observations",
            "Inspect them after restart",
        ] {
            let agent = provider.agent(data.path());
            assert_eq!(agent.observations(&id).await.unwrap(), notes);
            ask(&agent, &id, input).await;
            let request = streamed_request(&provider, input).await;
            assert_eq!(system_count(&request, EARLY_SUMMARY), 1);
            assert_eq!(system_count(&request, REOBSERVED_SUMMARY), 0);
            assert_eq!(user_count(&request, EARLY_TOOL), 0);
            assert_eq!(user_count(&request, DELETED_REQUEST), 0);
            assert_eq!(user_count(&request, REOBSERVED_NEIGHBOR), 1);
            let start = user_position(&request, LATER_TOOL);
            let messages = messages(&request);
            let calls = messages[start + 1]["tool_calls"].as_array().unwrap();
            assert_eq!(calls.len(), 2);
            for (result, call) in messages[start + 2..start + 4].iter().zip(calls) {
                assert_eq!(result["role"], "tool");
                assert_eq!(result["tool_call_id"], call["id"]);
                assert_eq!(
                    result["content"],
                    tool_result_text(results_after(&history, LATER_TOOL))
                );
            }
        }
    })
    .await
    .unwrap();
}

async fn filler(agent: &Agent, id: &ConversationId, turn: usize) {
    ask(agent, id, &format!("Schedule projection filler {turn}.")).await;
}

fn original<'a>(history: &'a [Original], text: &str) -> &'a Original {
    history
        .iter()
        .find(|entry| contains(&entry.message, text))
        .expect("fixture original exists")
}

fn results_after<'a>(history: &'a [Original], request: &str) -> &'a Original {
    let start = history
        .iter()
        .position(|entry| contains(&entry.message, request))
        .expect("fixture tool request exists");
    let entry = &history[start + 2];
    let Message::User { content } = &entry.message else {
        panic!("expected a result message after {request}: {entry:?}");
    };
    assert!(
        matches!(
            content.as_slice(),
            [UserContent::ToolResult(_), UserContent::ToolResult(_)]
        ),
        "the fixture must persist both tool results in one message: {content:?}"
    );
    entry
}

fn tool_result_text(entry: &Original) -> String {
    let Message::User { content } = &entry.message else {
        panic!("expected fixture tool result, got {entry:?}");
    };
    let UserContent::ToolResult(result) = &content[0] else {
        panic!("expected fixture tool result, got {content:?}");
    };
    let text = result
        .content
        .iter()
        .find_map(|item| match item {
            ToolResultContent::Text(text) => Some(text.text.clone()),
            ToolResultContent::Json { value } => Some(value.to_string()),
            _ => None,
        })
        .expect("schedule tool returned text");
    assert!(!text.is_empty());
    text
}

fn assert_exclusive_source(notes: &[Observation], source: &SourceRef, index: usize) {
    assert_eq!(
        notes
            .iter()
            .enumerate()
            .filter_map(|(i, note)| note.sources.contains(source).then_some(i))
            .collect::<Vec<_>>(),
        [index]
    );
}

fn messages(request: &Value) -> &[Value] {
    request["messages"]
        .as_array()
        .expect("fixture request contains messages")
}

fn system_count(request: &Value, text: &str) -> usize {
    messages(request)
        .iter()
        .filter(|message| {
            message["role"] == "system" && message["content"].to_string().contains(text)
        })
        .count()
}

fn user_count(request: &Value, text: &str) -> usize {
    messages(request)
        .iter()
        .filter(|message| message["role"] == "user" && message["content"] == text)
        .count()
}

fn user_position(request: &Value, text: &str) -> usize {
    messages(request)
        .iter()
        .position(|message| message["role"] == "user" && message["content"] == text)
        .expect("required raw user message")
}

fn assert_exchange(request: &Value, deleted_content: &str) {
    assert_eq!(user_count(request, EARLY_TOOL), 1);
    let messages = messages(request);
    let start = user_position(request, EARLY_TOOL);
    let assistant = &messages[start + 1];
    assert_eq!(assistant["role"], "assistant");
    let calls: Vec<_> = assistant["tool_calls"]
        .as_array()
        .expect("required raw call message")
        .iter()
        .map(|call| call["id"].as_str().expect("tool call has a wire ID"))
        .collect();
    assert_eq!(calls, [REUSED_CALL, EARLY_COMPANION]);
    let results = &messages[start + 2..start + 4];
    for (result, call) in results.iter().zip(calls) {
        assert_eq!(result["role"], "tool");
        assert_eq!(result["tool_call_id"], call);
        assert_eq!(result["content"], DELETED_RESULT);
    }
    assert_eq!(
        messages
            .iter()
            .filter(|message| message["role"] == "tool")
            .count(),
        2
    );
    assert_eq!(
        user_count(request, FALLBACK_NEIGHBOR),
        1,
        "other originals in the suppressed observation must return as raw history"
    );
    assert!(start + 4 < user_position(request, FALLBACK_NEIGHBOR));
    assert!(
        !messages
            .iter()
            .any(|message| message["content"] == deleted_content),
        "deleted tool output reached the provider"
    );
}

pub(super) fn rejects(request: &Value) -> bool {
    current_user(request) == Some(UNANSWERED)
}

pub(super) fn completion(request: &Value, messages: &str) -> Option<String> {
    if messages.contains("Classify each background goal") {
        let data: Value = serde_json::from_str(current_user(request)?).ok()?;
        let recent = json!([
            TARGET,
            "Schedule projection filler 5.",
            "Schedule projection filler 4.",
            TARGET
        ]);
        let related = data["current_request"] == FOLLOW_UP
            && data["recent_requests_newest_first"] == recent
            && data["goals"][0]["goal"] == GOAL;
        let verdict = if related { "related" } else { "unrelated" };
        return Some(json!([verdict]).to_string());
    }
    if messages.contains("Complete the remaining work in this delegated task")
        && messages.contains(GOAL)
    {
        return Some(json!({"kind":"success", "summary":REPORT}).to_string());
    }
    [
        (REOBSERVED_NEIGHBOR, REOBSERVED_SUMMARY),
        (EARLY_TOOL, EARLY_SUMMARY),
        (LATER_TOOL, LATER_SUMMARY),
        (FIRST_BATCH, FIRST_SUMMARY),
    ]
    .into_iter()
    .find_map(|(source, summary)| messages.contains(source).then(|| summary.to_owned()))
}

pub(super) fn tool_calls(request: &Value) -> Option<Value> {
    let input = current_user(request)?;
    if input == HANDOFF {
        let arguments = json!({"goal":GOAL, "verified_facts":[], "remaining_work":"Check access", "unknown_operations":[]});
        return Some(
            json!([{"index":0, "id":"projection_report", "type":"function", "function":{
                "name":"task", "arguments":arguments.to_string()
            }}]),
        );
    }
    let companion = match input {
        EARLY_TOOL => EARLY_COMPANION,
        LATER_TOOL => LATER_COMPANION,
        _ => return None,
    };
    let call = |index, id| {
        json!({"index":index,"id":id,"type":"function","function":{
            "name":"manage_scheduled_tasks","arguments":"{\"action\":\"list\"}"
        }})
    };
    Some(json!([call(0, REUSED_CALL), call(1, companion)]))
}

fn current_user(request: &Value) -> Option<&str> {
    let message = messages(request).last()?;
    if message["role"] != "user" {
        return None;
    }
    message["content"].as_str()
}
