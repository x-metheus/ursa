use std::{fs, io, path::Path, time::Duration};

use rig::{
    completion::Message,
    conversation::{Conversation, EntryRef},
};
use rig_memory::{DirStore, Files, Store};
use serde_json::{Value, json};
use server::agent::{Agent, ConnectionId, ConversationId, Preheat, Reply, SourceRef};
use tokio::{
    sync::mpsc,
    time::{sleep, timeout},
};
use tokio_util::sync::CancellationToken;

#[allow(dead_code)] // The shared fixture also drives device and MCP tests.
#[path = "voice_33/fixture.rs"]
mod fixture;

use fixture::Fixture;

const LIMIT: Duration = Duration::from_secs(20);
const TARGET: &str = "The violet ledger is under the dock.";
const SURVIVOR: &str = "The harbor map is by the entrance.";
const TARGET_OBSERVATION: &str = "The user mentioned the violet ledger under the dock.";
const SURVIVOR_OBSERVATION: &str = "The user mentioned the harbor map by the entrance.";
const FOREGROUND_REPLY: &str = "The entrance is by the harbor.";
const CURRENT_INPUT: &str = "Where is the entrance?";
const FOLLOW_UP: &str = "Which way should I go next?";

#[tokio::test]
async fn a_stale_prewarm_never_reintroduces_a_message_deleted_during_recording() {
    timeout(LIMIT, async {
        let mut fixture = Fixture::start().await;
        let id = ConversationId::default();
        let (store, history) = seed_conversation(fixture.data(), &id);
        let target = history.entries().next().unwrap();
        let survivor = history.entries().nth(2).unwrap();
        write_observation(&store, &id, &[target], TARGET_OBSERVATION);
        write_observation(&store, &id, &[survivor], SURVIVOR_OBSERVATION);
        write_profile(fixture.data());
        let target = SourceRef {
            conversation: id.clone(),
            message_id: target.id,
        };
        let agent_a = fixture.agent().await;
        let agent_b = fixture.agent().await;

        let preheat = agent_a.preheat(id.clone());
        wait_for(|| agent_a.turn_cache_stats().preheat_candidates == 1).await;
        assert!(agent_b.delete_message(&target).await.unwrap());
        assert!(matches!(
            fixture.models.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));

        let replies = submit(&agent_a, &id, preheat).await;
        let body = complete_foreground(&mut fixture, replies).await;
        assert!(system_prompt(&body).contains(SURVIVOR_OBSERVATION));
        assert_target_absent(&body);
        let stats = agent_a.turn_cache_stats();
        assert_eq!(stats.preheat_discards, 1);
        assert_eq!(stats.preheat_reuses, 0);
        assert_sanitized(&store.read_log(&format!("conversation-{id}")).unwrap());
        let observations = store.read_file(&format!("observations/{id}.json")).unwrap();
        assert_sanitized(&observations);
        assert!(
            std::str::from_utf8(&observations)
                .unwrap()
                .contains(SURVIVOR_OBSERVATION)
        );

        let replies = agent_a
            .ask(server::agent::SpokenTurn::new(
                id.clone(),
                FOLLOW_UP,
                vec![],
                CancellationToken::new(),
            ))
            .await
            .unwrap();
        let body = complete_foreground(&mut fixture, replies).await;
        assert_target_absent(&body);
        assert_sanitized(&store.read_log(&format!("conversation-{id}")).unwrap());
    })
    .await
    .expect("deletion and foreground turns should finish");
}

#[tokio::test]
async fn a_prewarm_survives_no_deletion_failure_marker() {
    timeout(LIMIT, async {
        let mut fixture = Fixture::start().await;
        let id = ConversationId::default();
        let log = format!("conversation-{id}");
        let (store, history) = seed_conversation(fixture.data(), &id);
        let target = history.entries().next().unwrap();
        let survivor = history.entries().nth(2).unwrap();
        write_observation(&store, &id, &[target, survivor], TARGET_OBSERVATION);
        write_profile(fixture.data());
        let marker = fixture
            .data()
            .join(format!("voice-sessions/turn-locks/{id}.deleting"));
        let target = SourceRef {
            conversation: id.clone(),
            message_id: target.id,
        };
        let agent_a = fixture.agent().await;
        let agent_b = fixture.agent().await;

        let preheat = agent_a.preheat(id.clone());
        wait_for(|| agent_a.turn_cache_stats().preheat_candidates == 1).await;
        let before = agent_a.turn_cache_stats();
        assert!(
            rebuild_observation(&mut fixture, &agent_b, &target, "")
                .await
                .is_err()
        );
        assert!(marker.is_file());
        let fenced_log = store.read_log(&log).unwrap();

        let mut replies = submit(&agent_a, &id, preheat).await;
        assert!(matches!(replies.recv().await, Some(Reply::Failed)));
        assert!(replies.recv().await.is_none());
        assert!(matches!(
            fixture.models.try_recv(),
            Err(mpsc::error::TryRecvError::Empty)
        ));
        let rejected = agent_a.turn_cache_stats();
        assert_eq!(rejected.preheat_reuses, 0);
        assert_eq!(rejected.history_reads, before.history_reads);
        assert_eq!(store.read_log(&log).unwrap(), fenced_log);

        assert!(
            rebuild_observation(&mut fixture, &agent_b, &target, SURVIVOR_OBSERVATION)
                .await
                .unwrap()
        );
        assert!(!marker.exists());
        let replies = agent_a
            .ask(server::agent::SpokenTurn::new(
                id.clone(),
                FOLLOW_UP,
                vec![],
                CancellationToken::new(),
            ))
            .await
            .unwrap();
        let body = complete_foreground(&mut fixture, replies).await;
        assert!(system_prompt(&body).contains(SURVIVOR_OBSERVATION));
        assert_target_absent(&body);
        assert_sanitized(&store.read_log(&log).unwrap());
    })
    .await
    .expect("deletion retry and foreground turns should finish");
}

fn seed_conversation(data: &Path, id: &ConversationId) -> (DirStore, Conversation) {
    let store = DirStore::open(data.join("voice-sessions")).unwrap();
    let mut history = Conversation::new();
    history.extend([
        Message::user(TARGET),
        Message::assistant("Thanks for the location."),
        Message::user(SURVIVOR),
        Message::assistant("I can refer to the map."),
    ]);
    let log = format!("conversation-{id}");
    rig_memory::save(&store, &log, &mut history).unwrap();
    let history = rig_memory::load(&store, &log).unwrap();
    (store, history)
}

fn write_observation(store: &DirStore, id: &ConversationId, sources: &[EntryRef<'_>], text: &str) {
    let mut digest = blake3::Hasher::new();
    let sources: Vec<_> = sources
        .iter()
        .map(|entry| {
            digest.update(&entry.id.get().to_le_bytes());
            digest.update(&entry.made.to_le_bytes());
            digest.update(blake3::hash(&serde_json::to_vec(entry.message).unwrap()).as_bytes());
            SourceRef {
                conversation: id.clone(),
                message_id: entry.id,
            }
        })
        .collect();
    let name = format!("observations/{id}.json");
    let mut records: Vec<Value> = match store.read_file(&name) {
        Ok(bytes) => serde_json::from_slice(&bytes).unwrap(),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Vec::new(),
        Err(error) => panic!("read observation fixture: {error}"),
    };
    records.push(json!({
        "text": text,
        "sources": sources,
        "reflection": false,
        "source_digest": digest.finalize().to_hex().as_str(),
    }));
    store
        .write_file(&name, &serde_json::to_vec(&records).unwrap())
        .unwrap();
}

fn write_profile(data: &Path) {
    fs::write(
        data.join("working-memory.json"),
        br#"{"preferred_name":"Aster","explicit_revision":9}"#,
    )
    .unwrap();
}

async fn wait_for(cond: impl Fn() -> bool) {
    while !cond() {
        sleep(Duration::from_millis(5)).await;
    }
}

async fn submit(
    agent: &Agent,
    id: &ConversationId,
    preheat: Preheat,
) -> mpsc::UnboundedReceiver<Reply> {
    let results = agent.result_delivery(id.clone(), ConnectionId(uuid::Uuid::new_v4()));
    results.await_input();
    agent
        .ask(
            server::agent::SpokenTurn::delivering(
                results,
                CURRENT_INPUT,
                vec![],
                CancellationToken::new(),
            )
            .with_preheat(preheat),
        )
        .await
        .unwrap()
}

async fn rebuild_observation(
    fixture: &mut Fixture,
    agent: &Agent,
    target: &SourceRef,
    text: &str,
) -> Result<bool, server::agent::AgentError> {
    let (deleted, ()) = tokio::join!(agent.delete_message(target), async {
        let request = fixture.models.recv().await.unwrap();
        assert_ne!(request.body["stream"], true);
        let input = message_text(messages(&request.body).last().unwrap());
        assert!(input.contains(SURVIVOR));
        assert!(!input.contains(TARGET));
        request.answer(json!({"content": text}));
    });
    deleted
}

async fn complete_foreground(
    fixture: &mut Fixture,
    mut replies: mpsc::UnboundedReceiver<Reply>,
) -> Value {
    let request = fixture.models.recv().await.unwrap();
    assert_eq!(request.body["stream"], true);
    let body = request.body.clone();
    request.answer(json!({"content": FOREGROUND_REPLY}));
    assert_eq!(fixture::segment(&mut replies).await, FOREGROUND_REPLY);
    assert!(replies.recv().await.is_none());
    body
}

fn assert_target_absent(body: &Value) {
    assert!(!system_prompt(body).contains(TARGET_OBSERVATION));
    assert!(
        messages(body)
            .iter()
            .all(|message| !message_text(message).contains(TARGET))
    );
}

fn assert_sanitized(bytes: &[u8]) {
    let data = std::str::from_utf8(bytes).unwrap();
    assert!(!data.contains(TARGET));
    assert!(!data.contains(TARGET_OBSERVATION));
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
