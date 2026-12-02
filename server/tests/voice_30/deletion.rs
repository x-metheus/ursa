use std::{
    fs::{self, File},
    io,
    path::{Path, PathBuf},
};

use rig::{
    completion::Message,
    message::{AssistantContent, AssistantMessage, CallId, ToolName},
};
use rig_memory::{Files, LogRecord};
use server::agent::{Original, SourceRef};

use super::*;

const LOG: &str = "conversation-field-notes";
const CONTROL_QUERY: &str = "Where is the fermented dough culture kept?";
const TOOL_OUTPUT: &str = "Station pressure is 1020 hPa.";
const TIMEOUT: Duration = Duration::from_secs(25);

#[tokio::test]
async fn cold_message_history_and_observations_use_only_prepared_visibility_lock() {
    let provider = Provider::start().await;
    let data = tempfile::tempdir().unwrap();
    let root = data.path().join("voice-sessions");
    let agent = provider.agent(data.path());
    let id = ConversationId::default();
    let before = directory_tree(data.path());
    assert!(agent.history(&id).await.unwrap().is_empty());
    assert!(agent.observations(&id).await.unwrap().is_empty());
    assert_eq!(directory_tree(data.path()), before);
    assert!(directory_tree(&root.join("turn-locks")).is_empty());
    assert!(directory_tree(&root.join("observation-locks")).is_empty());
    assert!(root.join("visibility.lock").is_file());

    fs::remove_file(root.join("visibility.lock")).unwrap();
    fs::remove_dir(root.join("observation-locks")).unwrap();
    fs::remove_dir(root.join("turn-locks")).unwrap();
    fs::remove_dir(root).unwrap();
    let before = directory_tree(data.path());
    for error in [
        agent.history(&id).await.unwrap_err(),
        agent.observations(&id).await.unwrap_err(),
    ] {
        assert_eq!(
            error.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::NotFound
        );
    }
    assert_eq!(directory_tree(data.path()), before);
}

fn directory_tree(root: &Path) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(root).unwrap() {
        let entry = entry.unwrap();
        let path = PathBuf::from(entry.file_name());
        if entry.file_type().unwrap().is_dir() {
            paths.extend(
                directory_tree(&entry.path())
                    .iter()
                    .map(|child| path.join(child)),
            );
        }
        paths.push(path);
    }
    paths.sort();
    paths
}

#[tokio::test]
async fn deletes_exact_source_from_history_observations_recall_and_rig_recovery() {
    tokio::time::timeout(TIMEOUT, scenario("ordinary_regression"))
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "formal #31 acceptance run by the maintainer"]
async fn maintainer_acceptance_31() {
    tokio::time::timeout(TIMEOUT, scenario("formal_maintainer_acceptance"))
        .await
        .unwrap();
}

async fn scenario(run: &str) {
    let provider = Provider::start().await;
    let data = tempfile::tempdir().unwrap();
    let root = data.path().join("voice-sessions");
    let store = DirStore::open(&root).unwrap();
    let id: ConversationId = "field-notes".parse().unwrap();
    let agent = provider.agent(data.path());
    ask(&agent, &id, TARGET).await;
    seed_tool_exchange(&store);
    for turn in 1..24 {
        let text = if turn == 5 {
            CONTROL.to_owned()
        } else {
            format!("Field note {turn}: the weather was ordinary.")
        };
        ask(&agent, &id, &text).await;
    }
    // Let Rig create its real recovery sidecar, then leave a second torn tail in the log.
    let tail = format!("{{\"torn\":\"{TARGET}");
    append_tail(&store, &tail);
    ask(&agent, &id, "Continue after the first torn append.").await;
    append_tail(&store, &format!("{tail} (second append)"));
    let recovered = store
        .files()
        .unwrap()
        .into_iter()
        .find(|name| name.starts_with("recovered/"))
        .unwrap();
    assert!(bytes_contain(&store.read_file(&recovered).unwrap(), TARGET));
    let recovery_part = root.join("files").join(format!("{recovered}.rig-part"));
    fs::write(&recovery_part, &tail).unwrap();
    let log_part = root.join(format!("logs/{LOG}.jsonl.rig-part"));
    fs::write(&log_part, &tail).unwrap();
    let other_recovery = format!("recovered/{LOG}-archive-{}.part", "a".repeat(64));
    let other_tail = b"another conversation's recovery";
    store.write_file(&other_recovery, other_tail).unwrap();
    let observation_part = root.join("files/observations/field-notes.json.rig-part");
    fs::write(&observation_part, TARGET).unwrap();
    let numbered_parts = ["logs", "files/observations", "files/recovered"]
        .map(|directory| root.join(directory).join("42.rig-part"));
    for part in &numbered_parts {
        fs::write(part, &tail).unwrap();
    }

    let before = agent.history(&id).await.unwrap();
    let target = find(&before, TARGET);
    let control = find(&before, CONTROL);
    let observations = wait_for_observations(&agent, &id, |notes| {
        notes.iter().any(|item| {
            item.reflection
                && item.sources.contains(&target.source)
                && item.sources.contains(&control.source)
        }) && notes
            .iter()
            .any(|item| !item.sources.contains(&target.source))
    })
    .await;
    let mixed = observations
        .iter()
        .find(|item| {
            item.reflection
                && item.sources.contains(&target.source)
                && item.sources.contains(&control.source)
        })
        .unwrap();
    assert!(
        mixed.text.contains("Falcon observation") && mixed.text.contains("Blue jar observation")
    );
    let independent_notes: Vec<_> = observations
        .iter()
        .filter(|item| !item.sources.contains(&target.source))
        .cloned()
        .collect();
    assert!(!independent_notes.is_empty());
    assert!(!QUERY.contains(TARGET));
    let target_hits = agent.recall(QUERY).await.unwrap();
    let control_hits = agent.recall(CONTROL_QUERY).await.unwrap();
    assert_eq!(target_hits.hits.first(), Some(target));
    assert_eq!(control_hits.hits.first(), Some(control));
    let old_stamps = rig_memory::history(&store, LOG).unwrap();
    let last_stamp = old_stamps.last().unwrap().0.n;
    assert!(audit_contains(&old_stamps, TARGET));
    assert!(
        rig_memory::as_of(&store, LOG, last_stamp + 1)
            .unwrap()
            .messages()
            .iter()
            .any(|message| contains(message, TARGET))
    );
    assert!(bytes_contain(&store.read_log(LOG).unwrap(), TARGET));
    assert!(bytes_contain(
        &fs::read(root.join("files/observations/field-notes.json")).unwrap(),
        "Falcon observation"
    ));
    println!(
        "{}",
        json!({"issue":31, "run":run, "phase":"before", "runtime":"Rig 0.47.1", "store":"rig-memory 0.47.1 DirStore",
            "target":target.source, "control":control.source, "history_entries":before.len(),
            "target_in_history":true, "control_in_history":true,
            "shared_reflection_sources":mixed.sources.len(), "observation_text":mixed.text,
            "target_query":QUERY, "control_query":CONTROL_QUERY,
            "target_recall_hits":sources(&target_hits.hits), "control_recall_hits":sources(&control_hits.hits),
            "target_in_log_bytes":true, "target_in_audit_records":true, "target_recovered_as_of":true,
        "target_in_torn_tail_sidecar":true})
    );

    assert!(agent.delete_message(&target.source).await.unwrap());
    assert!(agent.original(&target.source).await.unwrap().is_none());
    assert!(agent.recall(QUERY).await.unwrap().hits.is_empty());
    drop(agent);

    let restarted = provider.agent(data.path());
    let retained: Vec<_> = before
        .iter()
        .filter(|entry| entry.source != target.source)
        .cloned()
        .collect();
    let after = restarted.history(&id).await.unwrap();
    assert_eq!(after, retained);
    assert_eq!(
        restarted.original(&control.source).await.unwrap().as_ref(),
        Some(control)
    );
    assert!(restarted.original(&target.source).await.unwrap().is_none());
    let observations = restarted.observations(&id).await.unwrap();
    assert!(
        independent_notes
            .iter()
            .all(|item| observations.contains(item))
    );
    assert!(
        observations
            .iter()
            .all(|item| !item.sources.contains(&target.source)
                && !item.text.contains("Falcon observation"))
    );
    let control_observation = observations
        .iter()
        .find(|item| {
            item.sources.contains(&control.source) && item.text.contains("Blue jar observation")
        })
        .unwrap();
    let target_hits = restarted.recall(QUERY).await.unwrap();
    let control_hits = restarted.recall(CONTROL_QUERY).await.unwrap();
    assert!(target_hits.hits.is_empty());
    assert_eq!(control_hits.hits.first(), Some(control));
    let log = store.read_log(LOG).unwrap();
    assert!(!bytes_contain(&log, TARGET));
    assert!(bytes_contain(&log, CONTROL));
    assert!(bytes_contain(&log, TOOL_OUTPUT));
    let audit = rig_memory::history(&store, LOG).unwrap();
    assert_eq!(audit.len(), 1);
    assert!(!audit_contains(&audit, TARGET));
    assert!(audit_contains(&audit, CONTROL));
    for n in 0..=last_stamp + 1 {
        let recovered = rig_memory::as_of(&store, LOG, n).unwrap();
        assert!(
            !recovered
                .messages()
                .iter()
                .any(|message| contains(message, TARGET))
        );
    }
    let folded = rig_memory::load(&store, LOG).unwrap();
    folded.validate().unwrap();
    assert!(
        folded
            .messages()
            .iter()
            .any(|message| contains(message, TOOL_OUTPUT))
    );
    assert!(
        folded
            .messages()
            .iter()
            .any(|message| contains(message, "fixture_call"))
    );
    let recovery_files: Vec<_> = store
        .files()
        .unwrap()
        .into_iter()
        .filter(|name| name.starts_with("recovered/"))
        .collect();
    assert_eq!(recovery_files, [other_recovery.as_str()]);
    assert_eq!(store.read_file(&other_recovery).unwrap(), other_tail);
    for part in [recovery_part, observation_part, log_part]
        .into_iter()
        .chain(numbered_parts)
    {
        assert!(!part.exists(), "deletion left {}", part.display());
    }
    assert!(!bytes_contain(
        &fs::read(root.join("files/observations/field-notes.json")).unwrap(),
        "Falcon observation"
    ));
    assert!(!restarted.delete_message(&target.source).await.unwrap());
    ask(&restarted, &id, FOLLOW_UP).await;
    let appended = restarted.history(&id).await.unwrap();
    assert_eq!(&appended[..after.len()], after);
    assert!(
        find(&appended, FOLLOW_UP).source.message_id > before.last().unwrap().source.message_id
    );
    let request = streamed_request(&provider, FOLLOW_UP).await;
    let context = request["messages"].to_string();
    assert!(context.contains("Blue jar observation"));
    assert!(!context.contains(TARGET) && !context.contains("Falcon observation"));
    println!(
        "{}",
        json!({"issue":31, "run":run, "phase":"after_restart", "target":target.source, "control":control.source,
            "history_entries":after.len(), "control_in_history":true, "target_in_history":false,
            "control_observation_text":control_observation.text, "target_in_observations":false,
            "target_recall_hits":sources(&target_hits.hits), "control_recall_hits":sources(&control_hits.hits),
            "reset_audit_records":audit.len(), "target_in_log_bytes":false, "target_in_audit_records":false,
        "target_recovered_as_of":false, "target_log_torn_tail_sidecars_remaining":0,
        "other_conversation_sidecar_retained":true, "target_log_and_observation_temp_files_removed":true,
        "numbered_temp_files_removed":true, "retained_ids_and_tool_pair":true,
        "append_after_restart":true, "result":"passed"})
    );
}

#[tokio::test]
async fn equal_text_and_unaffected_tool_pair_keep_their_own_ids() {
    let provider = Provider::start().await;
    let data = tempfile::tempdir().unwrap();
    let store = DirStore::open(data.path().join("voice-sessions")).unwrap();
    let id: ConversationId = "field-notes".parse().unwrap();
    seed_tool_exchange(&store);
    let agent = provider.agent(data.path());
    ask(&agent, &id, TARGET).await;
    ask(&agent, &id, TARGET).await;
    let before = agent.history(&id).await.unwrap();
    let mut matches = before
        .iter()
        .filter(|entry| contains(&entry.message, TARGET));
    let removed = matches.next().unwrap();
    let same_text = matches.next().unwrap();
    assert!(agent.delete_message(&removed.source).await.unwrap());
    drop(agent);
    let restarted = provider.agent(data.path());
    assert_eq!(
        restarted.recall(QUERY).await.unwrap().hits,
        vec![same_text.clone()]
    );
    assert!(restarted.original(&removed.source).await.unwrap().is_none());
    let after = restarted.history(&id).await.unwrap();
    let retained: Vec<_> = before
        .iter()
        .filter(|entry| entry.source != removed.source)
        .collect();
    for original in retained {
        assert!(after.contains(original));
    }
    let raw = String::from_utf8(store.read_log(LOG).unwrap()).unwrap();
    assert_eq!(raw.matches(TARGET).count(), 1);
    rig_memory::load(&store, LOG).unwrap().validate().unwrap();
}

#[tokio::test]
async fn deleting_the_only_message_does_not_recycle_its_id_after_restart() {
    let provider = Provider::start().await;
    let data = tempfile::tempdir().unwrap();
    let store = DirStore::open(data.path().join("voice-sessions")).unwrap();
    let id: ConversationId = "field-notes".parse().unwrap();
    let mut history = rig_memory::load(&store, LOG).unwrap();
    history.push(Message::user(TARGET));
    rig_memory::save(&store, LOG, &mut history).unwrap();
    let agent = provider.agent(data.path());
    let target = agent.history(&id).await.unwrap().remove(0).source;
    assert!(agent.delete_message(&target).await.unwrap());
    drop(agent);
    let restarted = provider.agent(data.path());
    assert!(restarted.history(&id).await.unwrap().is_empty());
    ask(&restarted, &id, CONTROL).await;
    let history = restarted.history(&id).await.unwrap();
    assert!(find(&history, CONTROL).source.message_id > target.message_id);
    assert!(restarted.original(&target).await.unwrap().is_none());
}

#[tokio::test]
async fn deleting_one_side_of_a_tool_exchange_preserves_unrelated_call_occurrences() {
    for remove_call in [false, true] {
        let provider = Provider::start().await;
        let data = tempfile::tempdir().unwrap();
        let store = DirStore::open(data.path().join("voice-sessions")).unwrap();
        let id: ConversationId = "field-notes".parse().unwrap();
        seed_tool_exchange(&store);
        let mut history = rig_memory::load(&store, LOG).unwrap();
        history.extend(station_turn("The second station reports 990 hPa."));
        let later_exchange = history.messages()[4..].to_vec();
        rig_memory::save(&store, LOG, &mut history).unwrap();
        let agent = provider.agent(data.path());
        let before = agent.history(&id).await.unwrap();
        let call = &before[1];
        let result = &before[2];
        let target = if remove_call { call } else { result };
        assert!(agent.delete_message(&target.source).await.unwrap());
        assert!(agent.original(&target.source).await.unwrap().is_none());
        assert!(agent.original(&result.source).await.unwrap().is_none());
        assert_eq!(
            agent.original(&call.source).await.unwrap().as_ref(),
            (!remove_call).then_some(call)
        );
        let after = agent.history(&id).await.unwrap();
        assert_eq!(&after[after.len() - 4..], &before[4..]);
        let raw = rig_memory::load(&store, LOG).unwrap();
        raw.validate().unwrap();
        assert!(raw.messages().ends_with(&later_exchange));
        assert!(!bytes_contain(&store.read_log(LOG).unwrap(), TOOL_OUTPUT));
        if !remove_call {
            let replacement = find(&after, "This tool result was deleted.");
            assert!(replacement.source.message_id > before.last().unwrap().source.message_id);
        }
    }
}

#[tokio::test]
async fn deletes_from_history_with_consecutive_assistant_entries_left_by_filtered_recall() {
    let provider = Provider::start().await;
    let data = tempfile::tempdir().unwrap();
    let store = DirStore::open(data.path().join("voice-sessions")).unwrap();
    let id: ConversationId = "field-notes".parse().unwrap();
    // #30 can retain both text messages when it filters the Recall tool exchange between them.
    let mut stored = rig_memory::load(&store, LOG).unwrap();
    stored.extend([
        Message::user(CONTROL),
        Message::assistant("I will look that up."),
        Message::assistant("I found the source."),
        Message::user(TARGET),
        Message::assistant("Field note saved."),
    ]);
    rig_memory::save(&store, LOG, &mut stored).unwrap();
    let agent = provider.agent(data.path());
    let before = agent.history(&id).await.unwrap();
    let target = find(&before, TARGET);
    assert!(agent.delete_message(&target.source).await.unwrap());
    let after = agent.history(&id).await.unwrap();
    for original in before.iter().filter(|entry| entry.source != target.source) {
        assert!(after.contains(original));
    }
    assert!(agent.original(&target.source).await.unwrap().is_none());
    assert!(!bytes_contain(&store.read_log(LOG).unwrap(), TARGET));
    ask(&agent, &id, FOLLOW_UP).await;
}

#[tokio::test]
async fn failed_log_replacement_keeps_old_raw_bytes_fenced_until_retry() {
    let provider = Provider::start().await;
    let data = tempfile::tempdir().unwrap();
    let root = data.path().join("voice-sessions");
    let store = DirStore::open(&root).unwrap();
    let id: ConversationId = "field-notes".parse().unwrap();
    let agent = provider.agent(data.path());
    ask(&agent, &id, TARGET).await;
    ask(&agent, &id, CONTROL).await;
    let target = agent.recall(QUERY).await.unwrap().hits.remove(0).source;
    let old_log = store.read_log(LOG).unwrap();
    // Keep the log readable while making DirStore's writer lock unavailable.
    let write_lock = root.join(".rig-memory.lock");
    let saved_lock = root.join("saved-rig-lock");
    fs::rename(&write_lock, &saved_lock).unwrap();
    fs::create_dir(&write_lock).unwrap();
    assert!(agent.delete_message(&target).await.is_err());
    assert_eq!(store.read_log(LOG).unwrap(), old_log);
    assert!(agent.original(&target).await.is_err());
    assert!(agent.recall(QUERY).await.unwrap().hits.is_empty());
    drop(agent);

    let restarted = provider.agent(data.path());
    assert!(restarted.history(&id).await.is_err());
    assert!(restarted.delete_message(&target).await.is_err());
    assert_eq!(store.read_log(LOG).unwrap(), old_log);
    fs::remove_dir(&write_lock).unwrap();
    fs::rename(saved_lock, write_lock).unwrap();
    assert!(restarted.delete_message(&target).await.unwrap());
    assert!(restarted.original(&target).await.unwrap().is_none());
    assert!(!bytes_contain(&store.read_log(LOG).unwrap(), TARGET));
    assert_eq!(
        restarted.recall(CONTROL_QUERY).await.unwrap().hits[0].message,
        Message::user(CONTROL)
    );
}

#[tokio::test]
async fn failed_cleanup_fences_reads_and_writers_across_restart_until_same_source_retries() {
    tokio::time::timeout(TIMEOUT, async {
        let provider = Provider::start().await;
        let data = tempfile::tempdir().unwrap();
        let root = data.path().join("voice-sessions");
        let store = DirStore::open(&root).unwrap();
        let id: ConversationId = "field-notes".parse().unwrap();
        let other: ConversationId = "harbor".parse().unwrap();
        let agent = provider.agent(data.path());
        ask(&agent, &other, OTHER).await;
        ask(&agent, &id, TARGET).await;
        ask(&agent, &id, CONTROL).await;
        for n in 0..8 {
            ask(&agent, &id, &format!("Unremarkable field note {n}")).await;
        }
        let history = agent.history(&id).await.unwrap();
        let target = &find(&history, TARGET).source;
        let control = &find(&history, CONTROL).source;
        wait_for_observations(&agent, &id, |notes| {
            notes
                .iter()
                .any(|note| note.sources.contains(target) && note.sources.contains(control))
        })
        .await;
        assert_eq!(agent.recall(QUERY).await.unwrap().hits[0].source, *target);
        provider
            .fail_next_observation
            .store(true, Ordering::Relaxed);
        assert!(agent.delete_message(target).await.is_err());
        assert!(!bytes_contain(&store.read_log(LOG).unwrap(), TARGET));
        assert!(bytes_contain(
            &fs::read(root.join("files/observations/field-notes.json")).unwrap(),
            "Falcon observation"
        ));
        assert!(agent.history(&id).await.is_err());
        drop(agent);

        let restarted = provider.agent(data.path());
        assert!(restarted.history(&id).await.is_err());
        assert!(restarted.original(target).await.is_err());
        assert!(restarted.observations(&id).await.is_err());
        assert!(restarted.recall(QUERY).await.unwrap().hits.is_empty());
        assert_eq!(
            restarted
                .recall("Which beacon guides the port navigator?")
                .await
                .unwrap()
                .hits[0]
                .source
                .conversation,
            other
        );
        assert!(restarted.delete_message(control).await.is_err());
        let fenced_log = store.read_log(LOG).unwrap();
        let mut rejected = restarted
            .ask(SpokenTurn::new(
                id.clone(),
                FOLLOW_UP,
                Vec::new(),
                CancellationToken::new(),
            ))
            .await
            .unwrap();
        assert!(matches!(rejected.recv().await, Some(Reply::Failed)));
        assert!(rejected.recv().await.is_none());
        assert!(root.join("turn-locks/field-notes.deleting").is_file());
        assert_eq!(store.read_log(LOG).unwrap(), fenced_log);
        assert!(restarted.delete_message(target).await.unwrap());
        assert!(restarted.original(target).await.unwrap().is_none());
        assert!(restarted.original(control).await.unwrap().is_some());
        assert_eq!(
            restarted.recall(CONTROL_QUERY).await.unwrap().hits[0].source,
            *control
        );
        let observations = restarted.observations(&id).await.unwrap();
        assert!(observations.iter().any(
            |item| item.sources.contains(control) && item.text.contains("Blue jar observation")
        ));
        assert!(observations.iter().all(
            |item| !item.sources.contains(target) && !item.text.contains("Falcon observation")
        ));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn deletion_cannot_overtake_an_async_recall_in_another_agent_handle() {
    tokio::time::timeout(TIMEOUT, async {
        let provider = Provider::start().await;
        let data = tempfile::tempdir().unwrap();
        let id = ConversationId::default();
        let turn_agent = provider.agent(data.path());
        let management = provider.agent(data.path());
        ask(&turn_agent, &id, TARGET).await;
        for turn in 1..8 {
            ask(&turn_agent, &id, &format!("Note {turn}")).await;
        }
        let target = find(&management.history(&id).await.unwrap(), TARGET)
            .source
            .clone();
        wait_for_observations(&management, &id, |notes| {
            notes.iter().any(|note| note.sources.contains(&target))
        })
        .await;

        provider.query_gate.armed.store(true, Ordering::Relaxed);
        let in_flight = tokio::spawn(async move { turn_agent.recall(QUERY).await.unwrap() });
        provider.query_gate.entered.notified().await;
        let error = management.delete_message(&target).await.unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::WouldBlock
        );
        provider.query_gate.release.notify_one();
        assert_eq!(in_flight.await.unwrap().hits[0].source, target);

        provider
            .observation_gate
            .armed
            .store(true, Ordering::Relaxed);
        let deletion = tokio::spawn({
            let management = management.clone();
            let target = target.clone();
            async move { management.delete_message(&target).await.unwrap() }
        });
        provider.observation_gate.entered.notified().await;
        assert!(management.observations(&id).await.is_err());
        assert!(management.recall(QUERY).await.unwrap().hits.is_empty());
        assert!(management.delete_message(&target).await.is_err());
        deletion.abort();
        assert!(deletion.await.unwrap_err().is_cancelled());
        provider.observation_gate.release.notify_one();
        assert!(management.history(&id).await.is_err());
        let restarted = provider.agent(data.path());
        assert!(restarted.observations(&id).await.is_err());
        assert!(restarted.delete_message(&target).await.unwrap());
        assert!(management.recall(QUERY).await.unwrap().hits.is_empty());
        assert!(
            management
                .observations(&id)
                .await
                .unwrap()
                .iter()
                .all(|item| !item.sources.contains(&target))
        );
    })
    .await
    .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn foreground_recall_keeps_deletion_busy_until_reply_history_is_saved() {
    tokio::time::timeout(TIMEOUT, async {
        let provider = Provider::start().await;
        let data = tempfile::tempdir().unwrap();
        let root = data.path().join("voice-sessions");
        let source_id: ConversationId = "field-notes".parse().unwrap();
        let turn_id: ConversationId = "harbor".parse().unwrap();
        let turn_agent = provider.agent(data.path());
        let management = provider.agent(data.path());

        let exclusive = File::options()
            .read(true)
            .write(true)
            .open(root.join("visibility.lock"))
            .unwrap();
        exclusive.try_lock().unwrap();
        let mut blocked = turn_agent
            .ask(SpokenTurn::new(
                turn_id.clone(),
                TOOL_QUERY,
                vec![],
                CancellationToken::new(),
            ))
            .await
            .unwrap();
        assert!(matches!(blocked.recv().await, Some(Reply::Failed)));
        assert!(root.join("turn-locks/harbor.lock").is_file());
        drop(exclusive);
        assert!(management.history(&turn_id).await.unwrap().is_empty());

        ask(&turn_agent, &source_id, TARGET).await;
        let target = find(&management.history(&source_id).await.unwrap(), TARGET)
            .source
            .clone();
        provider.query_gate.armed.store(true, Ordering::Relaxed);
        provider
            .recall_reply_gate
            .armed
            .store(true, Ordering::Relaxed);
        let mut replies = turn_agent
            .ask(SpokenTurn::new(
                turn_id.clone(),
                TOOL_QUERY,
                vec![],
                CancellationToken::new(),
            ))
            .await
            .unwrap();
        provider.query_gate.entered.notified().await;
        assert_deletion_busy(&management, &target).await;
        provider.query_gate.release.notify_one();
        provider.recall_reply_gate.entered.notified().await;
        assert!(provider.requests.lock().await.iter().any(|request| {
            request["messages"]
                .as_array()
                .unwrap()
                .iter()
                .any(|message| message["role"] == "tool" && message.to_string().contains(TARGET))
        }));

        let input = find(&management.history(&turn_id).await.unwrap(), TOOL_QUERY)
            .source
            .clone();
        let writer = File::options()
            .write(true)
            .open(root.join(".rig-memory.lock"))
            .unwrap();
        writer.lock().unwrap();
        provider.recall_reply_gate.release.notify_one();
        assert!(matches!(replies.recv().await, Some(Reply::Segment { .. })));
        assert_deletion_busy(&management, &input).await;
        assert_deletion_busy(&management, &target).await;
        assert!(!root.join("turn-locks/field-notes.deleting").exists());
        assert_eq!(management.history(&turn_id).await.unwrap().len(), 1);
        drop(writer);

        assert!(matches!(replies.recv().await, Some(Reply::SegmentEnd)));
        assert!(replies.recv().await.is_none());
        assert_eq!(management.history(&turn_id).await.unwrap().len(), 2);
        // Turn completion also schedules memory maintenance, which may briefly hold visibility.
        loop {
            match management.delete_message(&target).await {
                Err(error)
                    if error
                        .downcast_ref::<io::Error>()
                        .is_some_and(|error| error.kind() == io::ErrorKind::WouldBlock) =>
                {
                    tokio::task::yield_now().await
                }
                deleted => {
                    assert!(deleted.unwrap());
                    break;
                }
            }
        }
        assert!(management.original(&target).await.unwrap().is_none());
    })
    .await
    .unwrap();
}

async fn assert_deletion_busy(agent: &Agent, target: &SourceRef) {
    let error = agent.delete_message(target).await.unwrap_err();
    assert_eq!(
        error.downcast_ref::<io::Error>().unwrap().kind(),
        io::ErrorKind::WouldBlock
    );
    assert_eq!(error.to_string(), "Agent memory is busy");
}

#[tokio::test(flavor = "current_thread")]
async fn foreground_input_save_allows_the_runtime_to_release_a_contended_store_lock() {
    let provider = Provider::start().await;
    let data = tempfile::tempdir().unwrap();
    let id = ConversationId::default();
    let agent = provider.agent(data.path());
    let root = data.path().join("voice-sessions");
    fs::create_dir_all(&root).unwrap();
    let writer = File::create(root.join(".rig-memory.lock")).unwrap();
    writer.lock().unwrap();
    let (release, wait) = std::sync::mpsc::channel();
    let (done, mut watchdog_result) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        // A stalled Tokio worker cannot release the lock itself. Bound that failure
        // on a separate thread so a regression terminates instead of deadlocking.
        let released_by_runtime = wait.recv_timeout(TIMEOUT).is_ok();
        drop(writer);
        let _ = done.send(released_by_runtime);
    });

    let mut replies = agent
        .ask(SpokenTurn::new(
            id.clone(),
            TARGET,
            vec![],
            CancellationToken::new(),
        ))
        .await
        .unwrap();
    let turn_lock = root.join("turn-locks/default.lock");
    let released_by_runtime = tokio::select! {
        biased;
        result = &mut watchdog_result => result.unwrap(),
        () = async {
            // The attempt creates its turn lock before persisting the input.
            // Observe the file without competing for the lock being tested.
            while !turn_lock.try_exists().unwrap() {
                tokio::task::yield_now().await;
            }
        } => {
            let _ = release.send(());
            watchdog_result.await.unwrap()
        }
    };
    assert!(
        released_by_runtime,
        "foreground input save stalled the Tokio worker"
    );
    assert!(matches!(replies.recv().await, Some(Reply::Segment { .. })));
    assert!(matches!(replies.recv().await, Some(Reply::SegmentEnd)));
    assert!(replies.recv().await.is_none());
    assert_eq!(agent.history(&id).await.unwrap().len(), 2);
}

#[tokio::test]
async fn background_observer_does_not_publish_notes_from_before_deletion() {
    tokio::time::timeout(TIMEOUT, async {
        let provider = Provider::start().await;
        let data = tempfile::tempdir().unwrap();
        let id = ConversationId::default();
        let agent = provider.agent(data.path());
        let management = provider.agent(data.path());
        ask(&agent, &id, TARGET).await;
        ask(&agent, &id, CONTROL).await;
        for turn in 2..7 {
            ask(&agent, &id, &format!("Note {turn}")).await;
        }
        provider.observation_gate.armed.store(true, Ordering::Relaxed);
        ask(&agent, &id, "Trigger a background update.").await;
        provider.observation_gate.entered.notified().await;
        let target = find(&management.history(&id).await.unwrap(), TARGET).source.clone();
        assert!(management.delete_message(&target).await.unwrap());
        assert!(management.original(&target).await.unwrap().is_none());

        // Stop the next snapshot at the provider so it cannot hide an old write.
        provider.observation_gate.armed.store(true, Ordering::Relaxed);
        ask(&agent, &id, FOLLOW_UP).await;
        provider.observation_gate.release.notify_one();
        provider.observation_gate.entered.notified().await;
        let store = DirStore::open(data.path().join("voice-sessions")).unwrap();
        assert!(matches!(store.read_file("observations/default.json"), Err(error) if error.kind() == std::io::ErrorKind::NotFound));
        provider.observation_gate.release.notify_one();
        let notes = wait_for_observations(&management, &id, |notes| !notes.is_empty()).await;
        assert!(notes.iter().all(|note| !note.sources.contains(&target) && !note.text.contains("Falcon observation")));
        assert!(notes.iter().any(|note| note.text.contains("Blue jar observation")));
    }).await.unwrap();
}

fn seed_tool_exchange(store: &DirStore) {
    let mut history = rig_memory::load(store, LOG).unwrap();
    history.extend(station_turn(TOOL_OUTPUT));
    history.validate().unwrap();
    rig_memory::save(store, LOG, &mut history).unwrap();
}

fn station_turn(result: &str) -> [Message; 4] {
    let name = ToolName::new("station").unwrap();
    [
        Message::user("Read the weather station."),
        Message::Assistant(AssistantMessage::new(vec![AssistantContent::tool_call(
            "fixture_call",
            name.clone(),
            json!({}),
        )])),
        Message::tool_result(CallId::from_wire("fixture_call"), name, result),
        Message::assistant("Station reading saved."),
    ]
}

fn append_tail(store: &DirStore, tail: &str) {
    store
        .append_log(
            LOG,
            store.read_log(LOG).unwrap().len() as u64,
            tail.as_bytes(),
        )
        .unwrap();
}

fn find<'a>(history: &'a [Original], text: &str) -> &'a Original {
    history
        .iter()
        .find(|entry| contains(&entry.message, text))
        .unwrap()
}

fn sources(history: &[Original]) -> Vec<&SourceRef> {
    history.iter().map(|entry| &entry.source).collect()
}

fn audit_contains(history: &[(rig_memory::Stamp, LogRecord)], text: &str) -> bool {
    history
        .iter()
        .any(|(_, record)| format!("{record:?}").contains(text))
}

fn bytes_contain(bytes: &[u8], text: &str) -> bool {
    bytes
        .windows(text.len())
        .any(|window| window == text.as_bytes())
}
