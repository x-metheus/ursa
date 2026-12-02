use std::{fs, time::Duration};

use rig::{
    conversation::{Conversation, EntryRef},
    message::{AssistantContent, AssistantMessage, CallId, Message, ToolName},
};
use rig_memory::{DirStore, Files};
use serde_json::{Value, json};
use server::agent::{
    Agent, BackgroundResultId, ConnectionId, ConversationId, Delivery, DeliveryPoint,
    DeliverySource, Preheat, Reply, SpokenTurn,
};
use tokio::{sync::mpsc, time::timeout};
use tokio_util::sync::CancellationToken;

#[allow(dead_code)] // The shared fixture also drives device and MCP tests.
#[path = "voice_33/fixture.rs"]
mod fixture;

use fixture::{Fixture, Request};

const LIMIT: Duration = Duration::from_secs(20);
const OBSERVATION: &str = "The archive closes on Tuesday.";
const EXTERNAL_HISTORY: &str = "The archive has three entrances.";
const EXTERNAL_OBSERVATION: &str = "The archive closes on Fridays.";
const PROFILE_NAME: &str = "Aster";
const EXTERNAL_PROFILE_NAME: &str = "Robin";
const FOREGROUND_REPLY: &str = "The archive opens at nine.";
const DELIVERY_SECTION: &str = "\nDelivery of the previous spoken segments";

#[tokio::test]
async fn foreground_request_keeps_static_prefix_ahead_of_playback_state() {
    timeout(LIMIT, async {
        let mut fixture = Fixture::start().await;
        let agent = fixture.agent().await;
        let results = agent.result_delivery(
            ConversationId::default(),
            ConnectionId(uuid::Uuid::new_v4()),
        );
        let mut prefixes = Vec::new();
        for (segment, confirmed) in [(1, false), (2, true)] {
            results.await_input();
            let mut replies = agent
                .ask(SpokenTurn::delivering(
                    results.clone(),
                    format!("Answer question {segment}"),
                    vec![Delivery {
                        segment,
                        source: DeliverySource::Result(BackgroundResultId::ScheduledExecution(1)),
                        point: if confirmed {
                            DeliveryPoint::Acknowledged
                        } else {
                            DeliveryPoint::FirstAudioWritten
                        },
                    }],
                    CancellationToken::new(),
                ))
                .await
                .unwrap();
            let request = fixture.models.recv().await.unwrap();
            let prompt = system_prompt(&request.body);
            let markers = [
                "You are a voice assistant.",
                "Finish short queries in the current turn",
                "When an immediate answer or a quick lookup is enough",
                "Configured Agent Persona:",
                "Current user Working Memory (data):",
                DELIVERY_SECTION,
            ];
            let positions = markers.map(|marker| prompt.find(marker).expect(marker));
            assert!(
                positions.windows(2).all(|pair| pair[0] < pair[1]),
                "system prompt sections out of order: {positions:?}"
            );
            let state = if confirmed {
                "confirmed"
            } else {
                "unconfirmed"
            };
            assert!(prompt.contains(&format!("Segment {segment}: playback {state}")));
            prefixes.push(prompt[..positions[5]].to_owned());
            request.answer(json!({"content":"A short answer."}));
            assert!(matches!(replies.recv().await, Some(Reply::Segment { .. })));
            assert!(matches!(replies.recv().await, Some(Reply::SegmentEnd)));
            assert!(replies.recv().await.is_none());
        }
        assert_eq!(prefixes[0], prefixes[1]);
    })
    .await
    .expect("two foreground requests should finish");
}

#[tokio::test]
async fn foreground_cache_reuses_unchanged_context_and_observes_independent_writes() {
    timeout(LIMIT, async {
        let mut fixture = Fixture::start().await;
        let id = ConversationId::default();
        let store = seed_history(&fixture, &id, 0);
        let history = rig_memory::load(&store, "conversation-default").unwrap();
        let source = history.entries().next().unwrap();
        write_observation(&store, &id, source, OBSERVATION);
        write_profile(&fixture, PROFILE_NAME);
        let agent = fixture.agent().await;

        let first = foreground(&mut fixture, &agent, &id, "First question").await;
        assert!(system_prompt(&first).contains(OBSERVATION));
        assert!(system_prompt(&first).contains(PROFILE_NAME));
        let cold = agent.turn_cache_stats();
        assert_eq!(cold.history_reads, 1);
        assert_eq!(cold.observation_reads, 1);
        assert_eq!(cold.working_memory_reads, 1);
        assert_eq!(cold.observation_hashes, 1);

        let second = foreground(&mut fixture, &agent, &id, "Second question").await;
        assert_eq!(system_prompt(&first), system_prompt(&second));
        let second_messages = messages(&second)
            .iter()
            .map(message_text)
            .collect::<Vec<_>>();
        assert!(second_messages.ends_with(&[
            "First question",
            FOREGROUND_REPLY,
            "Second question"
        ]));
        assert!(!second_messages.contains(&"Where is the archive?"));
        let warm = agent.turn_cache_stats();
        assert_eq!(warm.history_reads, cold.history_reads);
        assert_eq!(warm.observation_reads, cold.observation_reads);
        assert_eq!(warm.observation_hashes, cold.observation_hashes);
        assert_eq!(warm.working_memory_reads, cold.working_memory_reads);
        assert_eq!(warm.hits, cold.hits + 3);

        let external_store = DirStore::open(fixture.data().join("voice-sessions")).unwrap();
        let mut external = rig_memory::load(&external_store, "conversation-default").unwrap();
        external.push(Message::assistant(EXTERNAL_HISTORY));
        rig_memory::save(&external_store, "conversation-default", &mut external).unwrap();
        let third = foreground(&mut fixture, &agent, &id, "Third question").await;
        assert!(
            messages(&third)
                .iter()
                .any(|item| message_text(item) == EXTERNAL_HISTORY)
        );
        let history_changed = agent.turn_cache_stats();
        assert_eq!(history_changed.history_reads, warm.history_reads + 1);
        assert_eq!(
            history_changed.observation_reads,
            warm.observation_reads + 1
        );
        assert_eq!(
            history_changed.observation_hashes,
            warm.observation_hashes + 1
        );
        assert_eq!(
            history_changed.working_memory_reads,
            warm.working_memory_reads
        );

        write_observation(&external_store, &id, source, EXTERNAL_OBSERVATION);
        let fourth = foreground(&mut fixture, &agent, &id, "Fourth question").await;
        assert!(system_prompt(&fourth).contains(EXTERNAL_OBSERVATION));
        assert!(!system_prompt(&fourth).contains(OBSERVATION));
        let observation_changed = agent.turn_cache_stats();
        assert_eq!(
            observation_changed.history_reads,
            history_changed.history_reads
        );
        assert_eq!(
            observation_changed.observation_reads,
            history_changed.observation_reads + 1
        );
        assert_eq!(
            observation_changed.observation_hashes,
            history_changed.observation_hashes + 1
        );
        assert_eq!(
            observation_changed.working_memory_reads,
            history_changed.working_memory_reads
        );

        write_profile(&fixture, EXTERNAL_PROFILE_NAME);
        let fifth = foreground(&mut fixture, &agent, &id, "Fifth question").await;
        assert!(system_prompt(&fifth).contains(EXTERNAL_PROFILE_NAME));
        assert!(!system_prompt(&fifth).contains(PROFILE_NAME));
        let profile_changed = agent.turn_cache_stats();
        assert_eq!(
            profile_changed.history_reads,
            observation_changed.history_reads
        );
        assert_eq!(
            profile_changed.observation_reads,
            observation_changed.observation_reads
        );
        assert_eq!(
            profile_changed.working_memory_reads,
            observation_changed.working_memory_reads + 1
        );
    })
    .await
    .expect("foreground requests and external writes should finish");
}

#[tokio::test]
async fn records_preparation_timings_for_short_and_long_message_histories() {
    timeout(LIMIT, async {
        let mut fixture = Fixture::start().await;
        write_profile(&fixture, PROFILE_NAME);
        let agent = fixture.agent().await;
        for (name, tool_pairs) in [("short", 0), ("long", 30)] {
            let id: ConversationId = name.parse().unwrap();
            let store = seed_history(&fixture, &id, tool_pairs);
            let history = rig_memory::load(&store, &format!("conversation-{id}")).unwrap();
            write_observation(&store, &id, history.entries().last().unwrap(), OBSERVATION);

            let before = agent.turn_cache_stats();
            let preheat = agent.preheat(id.clone());
            while agent.turn_cache_stats().preheat_candidates == before.preheat_candidates {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let candidate = agent.turn_cache_stats();
            let mut delivery = Delivery {
                segment: 1,
                source: DeliverySource::Result(BackgroundResultId::ScheduledExecution(1)),
                point: DeliveryPoint::FirstAudioWritten,
            };
            let body = history_comparison_turn(
                &mut fixture,
                &agent,
                &id,
                "When can I visit the archive?",
                delivery.clone(),
                preheat,
            )
            .await;
            assert_eq!(
                messages(&body)
                    .iter()
                    .filter(|message| message["role"] == "tool")
                    .count(),
                tool_pairs
            );
            let prepared = agent.turn_cache_stats();
            assert_eq!(prepared.preheat_reuses, before.preheat_reuses + 1);
            assert_eq!(prepared.history_reads, candidate.history_reads);
            assert_eq!(prepared.observation_reads, candidate.observation_reads);
            assert_eq!(
                prepared.working_memory_reads,
                candidate.working_memory_reads
            );
            assert_eq!(prepared.observation_hashes, candidate.observation_hashes);
            let timings = prepared
                .latest_timings
                .expect("foreground preparation timings");

            delivery.point = DeliveryPoint::Acknowledged;
            let follow_up = history_comparison_turn(
                &mut fixture,
                &agent,
                &id,
                "Can I visit in the morning?",
                delivery,
                Preheat::default(),
            )
            .await;
            let (prefix, delivery) = system_prompt(&body).split_once(DELIVERY_SECTION).unwrap();
            let (follow_up_prefix, follow_up_delivery) = system_prompt(&follow_up)
                .split_once(DELIVERY_SECTION)
                .unwrap();
            assert!(prefix.contains(OBSERVATION));
            assert!(prefix.contains(PROFILE_NAME));
            assert_eq!(prefix.as_bytes(), follow_up_prefix.as_bytes());
            assert_ne!(delivery, follow_up_delivery);
            assert_eq!(
                agent.turn_cache_stats().preheat_reuses,
                prepared.preheat_reuses
            );

            println!(
                "{}",
                json!({
                    "issue": 71,
                    "case": "history-comparison",
                    "history": name,
                    "originals": 4 + 2 * tool_pairs,
                    "tool_pairs": tool_pairs,
                    "preheat": "reused",
                    "prefix_stable": true,
                    "prefix_bytes": prefix.len(),
                    "input_persistence_us": timings.input_persistence_us,
                    "context_projection_us": timings.context_projection_us,
                    "model_preparation_us": timings.model_preparation_us,
                })
            );
        }
    })
    .await
    .expect("short and long foreground requests should finish");
}

async fn history_comparison_turn(
    fixture: &mut Fixture,
    agent: &Agent,
    id: &ConversationId,
    input: &str,
    delivery: Delivery,
    preheat: Preheat,
) -> Value {
    let replies = agent
        .ask(
            SpokenTurn::new(id.clone(), input, vec![delivery], CancellationToken::new())
                .with_preheat(preheat),
        )
        .await
        .unwrap();
    complete(fixture.models.recv().await.unwrap(), replies).await
}

fn seed_history(fixture: &Fixture, id: &ConversationId, tool_pairs: usize) -> DirStore {
    let store = DirStore::open(fixture.data().join("voice-sessions")).unwrap();
    let mut history = Conversation::new();
    history.push(Message::user("Where is the archive?"));
    for pair in 0..tool_pairs {
        let call = format!("archive-reading-{pair}");
        let tool = ToolName::new("archive_reading").unwrap();
        history.push(Message::Assistant(AssistantMessage::new(vec![
            AssistantContent::tool_call(call.clone(), tool.clone(), json!({"reading": pair})),
        ])));
        history.push(Message::tool_result(
            CallId::from_wire(&call),
            tool,
            format!("Reading {pair}"),
        ));
    }
    history.extend([
        Message::assistant("The archive is at the station."),
        Message::user("Does the station have an archive map?"),
        Message::assistant("The map is posted at the entrance."),
    ]);
    rig_memory::save(&store, &format!("conversation-{id}"), &mut history).unwrap();
    store
}

fn write_observation(store: &DirStore, id: &ConversationId, source: EntryRef<'_>, text: &str) {
    let mut digest = blake3::Hasher::new();
    digest.update(&source.id.get().to_le_bytes());
    digest.update(&source.made.to_le_bytes());
    digest.update(blake3::hash(&serde_json::to_vec(source.message).unwrap()).as_bytes());
    let data = json!([{
        "text": text,
        "sources": [{"conversation": id, "message_id": source.id}],
        "reflection": false,
        "source_digest": digest.finalize().to_hex().as_str(),
    }]);
    store
        .write_file(
            &format!("observations/{id}.json"),
            &serde_json::to_vec(&data).unwrap(),
        )
        .unwrap();
}

fn write_profile(fixture: &Fixture, name: &str) {
    let draft = fixture.data().join("profile-draft.json");
    let profile =
        json!({"preferred_name": name, "interests": [], "notes": [], "explicit_revision": 9});
    fs::write(&draft, serde_json::to_vec(&profile).unwrap()).unwrap();
    fs::rename(draft, fixture.data().join("working-memory.json")).unwrap();
}

async fn foreground(
    fixture: &mut Fixture,
    agent: &Agent,
    id: &ConversationId,
    input: &str,
) -> Value {
    let replies = agent
        .ask(SpokenTurn::new(
            id.clone(),
            input.to_owned(),
            vec![],
            CancellationToken::new(),
        ))
        .await
        .unwrap();
    complete(fixture.models.recv().await.unwrap(), replies).await
}

async fn complete(request: Request, mut replies: mpsc::Receiver<Reply>) -> Value {
    let body = request.body.clone();
    request.answer(json!({"content": FOREGROUND_REPLY}));
    assert!(
        matches!(replies.recv().await, Some(Reply::Segment { text, .. }) if text == FOREGROUND_REPLY)
    );
    assert!(matches!(replies.recv().await, Some(Reply::SegmentEnd)));
    assert!(replies.recv().await.is_none());
    body
}

fn messages(body: &Value) -> &[Value] {
    body["messages"].as_array().unwrap()
}

fn message_text(message: &Value) -> &str {
    let content = &message["content"];
    content
        .as_str()
        .unwrap_or_else(|| content[0]["text"].as_str().expect("message text"))
}

fn system_prompt(body: &Value) -> &str {
    let system = messages(body)
        .iter()
        .find(|message| message["role"] == "system")
        .expect("foreground system message");
    message_text(system)
}
