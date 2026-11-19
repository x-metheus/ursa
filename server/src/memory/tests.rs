use super::*;
use crate::execution::ExecutionSlots;
use crate::jobs::JobStore;
use std::sync::atomic::AtomicU64;

pub(super) fn clock_at(now: u64) -> Arc<dyn Fn() -> u64 + Send + Sync> {
    let now = Arc::new(AtomicU64::new(now));
    Arc::new(move || now.load(Ordering::SeqCst))
}

fn summarize() -> Summarize {
    crate::Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })
    }))
}

fn open_pair(name: &str) -> (PathBuf, Arc<MemoryStore>, Arc<JobStore>) {
    let dir = std::env::temp_dir().join(format!(
        "ursa-memory-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let memory =
        Arc::new(MemoryStore::open(&dir, summarize(), clock_at(9_000)).expect("memory opens"));
    let jobs =
        Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).expect("jobs open"));
    memory.attach_jobs(Arc::clone(&jobs));
    (dir, memory, jobs)
}

fn set_canonical_profile(memory: &MemoryStore, text: &str, sources: &[String]) {
    let snapshot = memory.store.profile_snapshot().unwrap();
    memory
        .store
        .replace_legacy_profile(snapshot.expected, text, sources, || true)
        .unwrap();
}

/// Heard texts in the selected formal-history snapshot. The current
/// combination reads turns from history, not from a document preview.
pub(super) fn history_texts(view: &PromptView, role: &str) -> Vec<String> {
    let window = view
        .memory()
        .history()
        .selected_snapshot()
        .expect("selected history snapshot")
        .clone();
    window
        .messages
        .iter()
        .filter(|message| message["role"] == role)
        .flat_map(|message| message["parts"].as_array().cloned().unwrap_or_default())
        .filter_map(|part| part["text"].as_str().map(str::to_owned))
        .collect()
}

pub(super) async fn confirm_reply(memory: &Arc<MemoryStore>, id: &str, text: &str) {
    static NEXT_PLAYBACK: AtomicU64 = AtomicU64::new(1);
    memory
        .record_confirmed(&ConfirmedFragment {
            epoch: memory.epoch(),
            source_id: id.to_owned(),
            playback_id: NEXT_PLAYBACK.fetch_add(1, Ordering::SeqCst),
            text: text.to_owned(),
            jobs: Vec::new(),
            failure_notice: false,
        })
        .await
        .unwrap();
}
#[test]
fn a_history_page_does_not_carry_legacy_generated_prefixes() {
    let source = MemorySource {
        id: "source-7".into(),
        at_ms: 1,
        heard: "question".into(),
        reply: "answer".into(),
        revision: 1,
        state: SourceState::Completed,
        segments: vec![MemorySegment {
            playback_id: Some(1),
            text: "answer".into(),
            at_ms: 2,
            jobs: None,
            result_prefixes: vec!["LEGACY_GENERATED_PREFIX".into()],
        }],
        job: None,
        jobs: Vec::new(),
    };
    let message = history::Message::from_source(source, history::Role::Assistant, 1).unwrap();
    let page = history::page_value(&message).unwrap();
    assert!(!page.to_string().contains("result_prefixes"));
    assert!(!page.to_string().contains("LEGACY_GENERATED_PREFIX"));
    // The stored part keeps the field: the coverage fingerprint still reads it.
    assert!(
        serde_json::to_string(&message)
            .unwrap()
            .contains("LEGACY_GENERATED_PREFIX")
    );
}

#[test]
fn startup_refuses_existing_legacy_profile_without_modification() {
    let dir = std::env::temp_dir().join(format!(
        "ursa-startup-profile-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    drop(Store::open(&dir).unwrap());
    let profile = dir.join(TextTarget::Profile.name());
    let original = "旧档案\nUnicode 🐻\n";
    fs::write(&profile, original).unwrap();
    let before = fs::read(dir.join("memory.sqlite3")).unwrap();
    assert!(MemoryStore::open(&dir, summarize(), clock_at(9_000)).is_err());
    assert_eq!(fs::read(&profile).unwrap(), original.as_bytes());
    assert_eq!(fs::read(dir.join("memory.sqlite3")).unwrap(), before);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn startup_preserves_native_working_memory_and_rejects_reappearing_profile() {
    let dir = std::env::temp_dir().join(format!(
        "ursa-startup-native-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let store = Store::open(&dir).unwrap();
    let initial = store.initialize_working_memory().unwrap();
    let expected = working_memory::WorkingMemoryExpectation {
        version: initial.row.version,
        epoch: initial.epoch,
    };
    let saved = store
        .replace_working_memory(expected, "# native\n🐻".into(), &[], || true)
        .unwrap();
    drop(store);
    fs::write(dir.join(TextTarget::Profile.name()), "preexisting legacy").unwrap();
    assert!(MemoryStore::open(&dir, summarize(), clock_at(9000)).is_err());
    assert_eq!(
        fs::read_to_string(dir.join(TextTarget::Profile.name())).unwrap(),
        "preexisting legacy"
    );
    fs::remove_file(dir.join(TextTarget::Profile.name())).unwrap();
    let memory = MemoryStore::open(&dir, summarize(), clock_at(9000)).unwrap();
    assert_eq!(memory.store.read_working_memory().unwrap(), saved);
    assert!(memory.checked_contents(TextTarget::Profile).is_err());
    drop(memory);
    fs::write(dir.join(TextTarget::Profile.name()), "external replacement").unwrap();
    assert!(MemoryStore::open(&dir, summarize(), clock_at(9000)).is_err());
    assert_eq!(
        fs::read_to_string(dir.join(TextTarget::Profile.name())).unwrap(),
        "external replacement"
    );
    fs::remove_file(dir.join(TextTarget::Profile.name())).unwrap();
    let memory = MemoryStore::open(&dir, summarize(), clock_at(9000)).unwrap();
    assert_eq!(memory.store.read_working_memory().unwrap(), saved);
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[test]
fn startup_fresh_working_memory_keeps_exact_template_and_version() {
    let dir = std::env::temp_dir().join(format!(
        "ursa-startup-fresh-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let memory = MemoryStore::open(&dir, summarize(), clock_at(9000)).unwrap();
    let row = memory.store.read_working_memory().unwrap().row;
    assert_eq!(row.markdown, working_memory::DEFAULT_WORKING_MEMORY);
    assert_eq!(row.version, 1);
    assert_eq!(row.legacy_profile(), Ok(""));
    drop(memory);
    let reopened = MemoryStore::open(&dir, summarize(), clock_at(9000)).unwrap();
    assert_eq!(reopened.store.read_working_memory().unwrap().row, row);
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn startup_recovers_current_forget_before_releasing_job_gate() {
    let dir = std::env::temp_dir().join(format!(
        "ursa-startup-forget-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let store = Store::open(&dir).unwrap();
    let initial = store.profile_snapshot().unwrap();
    store
        .replace_legacy_profile(initial.expected, "deleted; retained", &[], || true)
        .unwrap();
    let snapshot = store.profile_snapshot().unwrap();
    let mut original = store.load().unwrap().unwrap();
    let mut pending = original.clone();
    pending.pending_forget = Some(
        serde_json::from_value(
            json!({"source_ids":[],"expected_profile":"deleted; retained","profile":"retained"}),
        )
        .unwrap(),
    );
    let jobs = JobStore::open(&dir, clock_at(9000), ExecutionSlots::new()).unwrap();
    jobs.start_for_test("paired job");
    jobs.invalidate_for_forget(pending.pending_forget.as_ref().unwrap().fingerprint())
        .unwrap();
    assert!(jobs.has_incomplete_forget());
    drop(jobs);
    let (_, graph) = store.derived_source_ids_with_snapshot(&[]).unwrap();
    store
        .commit_forget_intent_scoped(
            &mut original,
            pending,
            graph.unwrap(),
            snapshot.expected,
            &[],
            || true,
        )
        .unwrap();
    drop(store);
    let memory = Arc::new(MemoryStore::open(&dir, summarize(), clock_at(9000)).unwrap());
    assert!(memory.doc.lock().await.forget_recovery_marker);
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let encoded: String = conn
        .query_row(
            "SELECT body FROM texts WHERE name='working_memory'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let row: working_memory::WorkingMemoryRow = serde_json::from_str(&encoded).unwrap();
    assert_eq!(row.legacy_profile(), Ok("retained"));
    drop(conn);
    assert!(memory.checked_contents(TextTarget::Profile).is_err());
    assert!(memory.view("").await.error.is_some());
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(jobs.clone());
    assert!(jobs.has_incomplete_forget());
    let history = memory
        .call(json!({"action":"history"}), None)
        .await
        .unwrap();
    assert!(history["messages"].as_array().unwrap().is_empty());
    assert!(jobs.has_incomplete_forget());
    memory.recover_attached_forget().await.unwrap();
    assert!(!jobs.has_incomplete_forget());
    assert!(!memory.doc.lock().await.forget_recovery_marker);
    assert_eq!(
        memory.checked_contents(TextTarget::Profile).unwrap(),
        "retained"
    );
    assert!(!dir.join(TextTarget::Profile.name()).exists());
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_observation_persists_actual_unspoken_tool_result() {
    let model = Summarize::unmeasured(Arc::new(|envelope, _, _, _| {
        let envelope: Value = serde_json::from_str(&envelope.unwrap()).unwrap();
        let input = envelope["messages"].to_string();
        let text = if input.contains("tool_result") {
            assert!(input.contains("not_spoken"));
            assert!(input.contains("count"));
            "Lookup returned 0; not spoken to the user."
        } else if input.contains("tool_call") {
            "Lookup was requested; not spoken to the user."
        } else {
            "User requested a lookup."
        };
        Box::pin(async move {
            Ok(format!(
                "<observations>\nDate: Jan 1, 1970\n* 🟡 (00:00) {text}\n</observations>"
            ))
        })
    }));
    let (dir, memory) = open_text_budget("text-tool-result", model);
    let source = memory
        .record_input("look it up", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let history = memory.history_for(Some(source.clone()), 0).for_run(1);
    history
        .request("lookup-1", "lookup", json!({"query":"x"}))
        .await
        .unwrap();
    history
        .finish(
            "lookup-1",
            HistoryOutcome::Succeeded {
                result: json!({"count":0}),
            },
        )
        .await
        .unwrap();
    for _ in 0..3 {
        assert!(memory.maintain(true, None).await.unwrap());
    }
    assert!(!memory.maintain(true, None).await.unwrap());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let (raw, saved_source, message): (String, String, String) = conn.query_row(
        "SELECT b.raw,r.source_id,r.message_id FROM observation_text_blocks b JOIN observation_text_ranges r ON r.block_id=b.id WHERE r.message_id LIKE '%:result'", [],
        |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
    ).unwrap();
    assert!(raw.contains("Lookup returned 0; not spoken to the user"));
    assert_eq!(saved_source, source);
    assert!(message.ends_with(":result"));
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_observation_view_reads_active_log_and_continuation_from_store() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A stored fact.\n</observations>\n<current-task>continue the story</current-task>\n<suggested-response>ask what happens next</suggested-response>".into())
        })
    }));
    let (dir, memory) = open_text_budget("text-view-active", model);
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let view = memory.view("next input").await;
    assert!(view.error.is_none(), "{:?}", view.error);
    assert!(view.summary.as_deref().unwrap().contains("A stored fact."));
    let continuation = view.observation_continuation.as_deref().unwrap();
    assert!(continuation.contains("continue the story"));
    assert!(continuation.contains("ask what happens next"));
    assert!(view.history().selected_snapshot().is_some());
    assert!(view.recent.is_empty());
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_observation_rejects_json_without_coverage_or_writes() {
    let (dir, memory) = open_text_budget("text-reject-json", summarize());
    memory
        .record_input("source evidence", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.is_err());
    let state = memory.store.text_observation_state(0).unwrap();
    assert!(state.text.is_empty());
    assert!(state.boundary.is_none());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_blocks", [], |row| {
            row.get::<_, u64>(0)
        })
        .unwrap(),
        0
    );
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_ranges", [], |row| {
            row.get::<_, u64>(0)
        })
        .unwrap(),
        0
    );
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observations", [], |row| row
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_compact_does_not_synchronously_observe_short_pending_history() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("text-compact-threshold", model.clone(), immediate_budget());
    drop(initial);
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), MemoryBudget::default())
            .unwrap(),
    );
    memory
        .record_input("a short fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory
        .compact_with_wait(&serde_json::json!({}), std::time::Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "short history must not cause foreground observation"
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_compact_observes_synchronously_at_block_after_without_repeating_coverage() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("text-compact-block", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory
        .compact_with_wait(&serde_json::json!({}), std::time::Duration::ZERO)
        .await
        .unwrap();
    memory
        .compact_with_wait(&serde_json::json!({}), std::time::Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_some()
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m22_foreground_append_during_observation_keeps_raw_ranges_uncovered() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let model = Summarize::unmeasured(Arc::new({
        let calls = Arc::clone(&calls);
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        move |_, _, _, _| {
            let calls = Arc::clone(&calls);
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                started.notify_one();
                release.notified().await;
                Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) An initial fact.\n</observations>".into())
            })
        }
    }));
    let (dir, initial) =
        open_chunked_budget("m22-append-in-observer", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        observation_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input("initial fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let task = tokio::spawn({
        let memory = Arc::clone(&memory);
        async move {
            memory
                .compact_with_wait(&serde_json::json!({}), std::time::Duration::ZERO)
                .await
        }
    });
    started.notified().await;
    memory
        .record_input("later fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    release.notify_one();
    assert!(
        task.await.unwrap().is_err(),
        "stale model output must not commit"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let state = memory.store.text_observation_state(0).unwrap();
    assert!(state.boundary.is_none());
    let remaining = memory
        .store
        .history_ranges(0, state.boundary, 10_000)
        .unwrap();
    assert!(remaining.input().contains("initial fact"));
    let next = memory
        .store
        .history_ranges(0, remaining.candidate_boundary().cloned(), 10_000)
        .unwrap();
    assert!(next.input().contains("later fact"));
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m22_foreground_does_not_chase_history_appended_during_wait() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok(
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) An initial fact.\n</observations>"
                    .into(),
            )
        })
    }));
    let (dir, initial) = open_chunked_budget(
        "m22-fixed-foreground-range",
        model.clone(),
        immediate_budget(),
    );
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        observation_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input("initial fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let owner = memory.maintenance.lock().await;
    let task = tokio::spawn({
        let memory = Arc::clone(&memory);
        async move {
            memory
                .compact_with_wait(&serde_json::json!({}), std::time::Duration::from_secs(2))
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    for number in 0..5 {
        memory
            .record_input(&format!("later fact {number}"), &gate, 0)
            .await
            .unwrap()
            .unwrap();
    }
    drop(owner);
    let result = task.await.unwrap();
    assert!(
        result.is_err(),
        "the later tail remains over threshold and aborts this turn"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "only the captured input should be observed"
    );
    let state = memory.store.text_observation_state(0).unwrap();
    let mut boundary = state.boundary;
    for number in 0..5 {
        let remaining = memory.store.history_ranges(0, boundary, 10_000).unwrap();
        assert!(remaining.input().contains(&format!("later fact {number}")));
        assert!(!remaining.input().contains("initial fact"));
        boundary = remaining.candidate_boundary().cloned();
    }
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

/// The captured foreground limit is a prefix of the live history. Appending
/// several messages during the owner wait must not let the bounded observer
/// walk past it: every captured message is observed once, the appended tail
/// stays uncovered, and the turn fails closed because that tail is still over
/// the synchronous threshold.
#[tokio::test]
async fn m22_foreground_multi_message_limit_does_not_consume_appended_tail() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("m22-multi-message-limit", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        observation_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    for number in 0..3 {
        memory
            .record_input(&format!("initial fact {number}"), &gate, 0)
            .await
            .unwrap()
            .unwrap();
    }
    let owner = memory.maintenance.lock().await;
    let task = tokio::spawn({
        let memory = Arc::clone(&memory);
        async move {
            memory
                .compact_with_wait(&serde_json::json!({}), std::time::Duration::from_secs(2))
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    for number in 0..2 {
        memory
            .record_input(&format!("later fact {number}"), &gate, 0)
            .await
            .unwrap()
            .unwrap();
    }
    drop(owner);
    let result = task.await.unwrap();
    assert!(
        result.is_err(),
        "the appended tail remains over threshold and aborts this turn"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "one bounded page per captured message, none for the appended tail"
    );
    let state = memory.store.text_observation_state(0).unwrap();
    let mut boundary = state.boundary;
    for number in 0..2 {
        let remaining = memory.store.history_ranges(0, boundary, 10_000).unwrap();
        assert!(remaining.input().contains(&format!("later fact {number}")));
        assert!(!remaining.input().contains("initial fact"));
        boundary = remaining.candidate_boundary().cloned();
    }
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

/// A captured message can span several partial observer pages. The limit still
/// ends at the message boundary, so an append during the owner wait must not be
/// observed even though the captured content needed more than one page.
#[tokio::test]
async fn m22_foreground_partial_limit_does_not_consume_appended_tail() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("m22-partial-limit", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        observation_block_after_tokens: 1,
        observation_batch_tokens: 1_000,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input(&"a much longer fact ".repeat(400), &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let owner = memory.maintenance.lock().await;
    let task = tokio::spawn({
        let memory = Arc::clone(&memory);
        async move {
            memory
                .compact_with_wait(&serde_json::json!({}), std::time::Duration::from_secs(2))
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    memory
        .record_input("later fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    drop(owner);
    let result = task.await.unwrap();
    assert!(
        result.is_err(),
        "the appended tail remains over threshold and aborts this turn"
    );
    assert!(
        calls.load(Ordering::SeqCst) > 1,
        "the captured message spans more than one observer page"
    );
    let state = memory.store.text_observation_state(0).unwrap();
    let remaining = memory
        .store
        .history_ranges(0, state.boundary, 10_000)
        .unwrap();
    assert!(remaining.input().contains("later fact"));
    assert!(!remaining.input().contains("a much longer fact"));
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

/// A late native tool result is appended after the capture. The bounded
/// observer stops at the captured prefix, leaves the result uncovered, and
/// aborts the turn; a later unbounded pass observes it. Nothing outside the
/// captured prefix is consumed.
#[tokio::test]
async fn m22_foreground_late_native_tool_result_is_not_consumed() {
    use super::history::{HistoryOutcome, ToolEvent, ToolScope};

    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("m22-late-native-result", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        observation_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    let source = memory
        .record_input("tool input", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let scope = ToolScope {
        source_id: source.clone(),
        run: 7,
        epoch: memory.epoch(),
    };
    memory
        .record_tool(
            &scope,
            ToolEvent::Request {
                call_id: "call".into(),
                tool: "lookup".into(),
                arguments: serde_json::json!({"q":"x"}),
            },
        )
        .await
        .unwrap();
    let owner = memory.maintenance.lock().await;
    let task = tokio::spawn({
        let memory = Arc::clone(&memory);
        async move {
            memory
                .compact_with_wait(&serde_json::json!({}), std::time::Duration::from_secs(2))
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    memory
        .record_tool(
            &scope,
            ToolEvent::Finish {
                call_id: "call".into(),
                outcome: HistoryOutcome::Succeeded {
                    result: serde_json::json!({"value":42}),
                },
            },
        )
        .await
        .unwrap();
    drop(owner);
    let result = task.await.unwrap();
    assert!(
        result
            .as_ref()
            .is_err_and(|error| error
                .contains("memory observation remains above its synchronous threshold")),
        "the late native pair stays outside the captured prefix and aborts this turn: {result:?}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "only the captured user message is observed; the late pair is rejected"
    );
    let state = memory.store.text_observation_state(0).unwrap();
    let remaining = memory
        .store
        .history_ranges(0, state.boundary, 10_000)
        .unwrap();
    assert!(remaining.input().contains("lookup"));
    assert!(!remaining.input().contains("tool input"));
    let retry = memory
        .compact_with_wait(&serde_json::json!({}), std::time::Duration::ZERO)
        .await;
    assert!(retry.is_ok(), "the retry observes the late pair: {retry:?}");
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    let state = memory.store.text_observation_state(0).unwrap();
    let covered = memory
        .store
        .history_ranges(0, state.boundary, 10_000)
        .unwrap();
    assert!(
        covered.fragments().is_empty(),
        "the retry covers the late tool result"
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

/// A correction during the owner wait changes a captured message revision. The
/// page is rejected before any model call with the explicit retry error, and a
/// later pass observes the corrected content; this is a conservative rejection,
/// not out-of-bounds consumption.
#[tokio::test]
async fn m22_foreground_revision_change_during_wait_is_rejected_explicitly() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("m22-revision-change", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        observation_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    let source = memory
        .record_input("initial fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let owner = memory.maintenance.lock().await;
    let task = tokio::spawn({
        let memory = Arc::clone(&memory);
        async move {
            memory
                .compact_with_wait(&serde_json::json!({}), std::time::Duration::from_secs(2))
                .await
        }
    });
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    memory
        .append_segment(0, &source, "correction")
        .await
        .unwrap();
    drop(owner);
    let result = task.await.unwrap();
    assert!(
        result.as_ref().is_err_and(|error| error
            .contains("history changed beyond the captured foreground observation range")),
        "a revision change is an explicit retry, not silent consumption: {result:?}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "the changed page is rejected before a model call"
    );
    let state = memory.store.text_observation_state(0).unwrap();
    assert!(
        state.boundary.is_none(),
        "nothing outside the capture is committed"
    );
    let retry = memory
        .compact_with_wait(&serde_json::json!({}), std::time::Duration::ZERO)
        .await;
    assert!(
        retry.is_ok(),
        "the retry observes the corrected messages: {retry:?}"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the corrected user and assistant messages are both observed"
    );
    let state = memory.store.text_observation_state(0).unwrap();
    let covered = memory
        .store
        .history_ranges(0, state.boundary, 10_000)
        .unwrap();
    assert!(covered.fragments().is_empty());
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_compact_observes_necessary_pages_until_below_block_after() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) = open_chunked_budget(
        "text-compact-remains-blocked",
        model.clone(),
        immediate_budget(),
    );
    drop(initial);
    let budget = MemoryBudget {
        observation_block_after_tokens: 1,
        observation_batch_tokens: 1_000,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input(
            &"a much longer fact ".repeat(5000),
            &crate::turn::TurnGate::new(),
            0,
        )
        .await
        .unwrap()
        .unwrap();
    let result = memory
        .compact_with_wait(&serde_json::json!({}), std::time::Duration::ZERO)
        .await;
    assert!(
        result.is_ok(),
        "necessary pages must be observed: {result:?}"
    );
    assert!(
        calls.load(Ordering::SeqCst) > 2,
        "the backlog spans more than two pages"
    );
    {
        let doc = memory.doc.lock().await;
        assert!(!memory.text_observation_reaches(&doc, 1).unwrap());
    }
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_view_propagates_synchronous_observation_failure_at_block_after() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err("synthetic observation failure".into()) })
    }));
    let (dir, initial) =
        open_chunked_budget("text-view-block-failure", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let view = memory.view("a fact").await;
    assert!(
        view.error
            .as_deref()
            .is_some_and(|e| e.contains("synthetic observation failure")),
        "view must fail closed at the synchronous threshold"
    );
    assert!(calls.load(Ordering::SeqCst) >= 1);
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_none()
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_view_observes_at_the_threshold_and_preserves_history() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("text-view-block-success", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        observation_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let view = memory.view("a fact").await;
    assert!(view.error.is_none(), "{:?}", view.error);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_some()
    );
    assert_eq!(memory.doc.lock().await.sources[0].heard, "a fact");
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m21_text_reflection_replaces_same_count_with_shorter_log() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        let call = counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let fact = if call == 0 {
                "A considerably longer fact about the user's favourite colour is blue."
            } else {
                "User prefers blue."
            };
            Ok(format!(
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) {fact}\n</observations>"
            ))
        })
    }));
    let (dir, initial) = open_chunked_budget("m21-same-count", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        reflection_precompute_tokens: 1,
        reflection_activation_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("User prefers blue.", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let before = memory.store.text_observation_state(0).unwrap();
    assert!(
        memory.maintain(false, None).await.unwrap(),
        "reflection must run when the active log reaches the threshold"
    );
    let after = memory.store.text_observation_state(0).unwrap();
    assert!(after.text.contains("User prefers blue."));
    assert!(after.text.len() < before.text.len());
    assert_eq!(
        serde_json::to_value(after.boundary).unwrap(),
        serde_json::to_value(before.boundary).unwrap()
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m21_reflection_candidate_survives_restart_and_keeps_tail_and_sources() {
    let counter = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&counter);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        let n = counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            Ok(format!(
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) fact number {n} is a real recorded input.\n</observations>"
            ))
        })
    }));
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let (dir, initial) = open_chunked_budget("m21-tail-restart", model.clone(), immediate_budget());
    drop(initial);
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    let gate = crate::turn::TurnGate::new();
    let first = memory
        .record_input("first fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let snapshot = memory.store.reflection_snapshot(0).unwrap();
    let second = memory
        .record_input("second fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    assert!(
        memory
            .store
            .prepare_text_reflection(
                snapshot,
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) first fact.\n</observations>"
                    .into()
            )
            .unwrap()
    );
    memory
        .record_input("third fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(false).await.unwrap());
    memory.quiesce().await;
    drop(memory);
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    assert!(memory.store.text_reflection_prepared().unwrap());
    assert!(memory.store.activate_text_reflection(0).unwrap());
    let state = memory.store.text_observation_state(0).unwrap();
    assert!(state.text.contains("first fact."));
    assert!(state.text.contains("fact number 1"));
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let refs: i64 = conn.query_row("SELECT count(DISTINCT source_id) FROM observation_text_ranges WHERE source_id IN (?1,?2)", rusqlite::params![first,second], |r| r.get(0)).unwrap();
    assert_eq!(refs, 2);
    let queued: i64 = conn
        .query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(queued, 1, "reflection must preserve the unactivated queue");
    assert!(
        !memory
            .store
            .text_reflection_needed(&memory.store.reflection_snapshot(0).unwrap())
            .unwrap(),
        "the final active snapshot already spent its reflection attempt"
    );
    drop(conn);
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let wm = memory.store.read_working_memory().unwrap();
    memory.forget(&json!({"source_ids":[first], "expected_markdown":wm.row.markdown, "replacement_markdown":wm.row.markdown, "working_memory_version":wm.row.version, "memory_epoch":wm.epoch, "working_memory_resource":wm.resource}), None).await.unwrap();
    let pending = memory.store.history_ranges(1, None, 10_000).unwrap();
    assert!(!pending.input().contains("first fact"));
    assert!(pending.input().contains("second fact"));
    let later = memory
        .store
        .history_ranges(1, pending.candidate_boundary().cloned(), 10_000)
        .unwrap();
    assert!(later.input().contains("third fact"));
    assert!(!later.input().contains("first fact"));
    assert!(
        memory
            .store
            .text_observation_state(1)
            .unwrap()
            .text
            .is_empty()
    );
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m21_collapsed_prefix_keeps_monotonic_block_ids() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) an observed fact.\n</observations>\n<current-task>continue</current-task>".into())
        })
    }));
    let (dir, initial) = open_chunked_budget("m21-block-ids", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    for input in ["first fact", "second fact"] {
        memory.record_input(input, &gate, 0).await.unwrap().unwrap();
        assert!(memory.maintain(true, None).await.unwrap());
    }
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let before: i64 = conn
        .query_row("SELECT MAX(id) FROM observation_text_blocks", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(before, 2);
    let snapshot = memory.store.reflection_snapshot(0).unwrap();
    assert!(
        memory
            .store
            .prepare_text_reflection(
                snapshot,
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) combined facts.\n</observations>\n<current-task>stale continuation</current-task>"
                    .into()
            )
            .unwrap()
    );
    assert!(memory.store.activate_text_reflection(0).unwrap());
    assert_eq!(
        memory.store.text_observation_state(0).unwrap().current_task,
        None
    );
    let after: i64 = conn
        .query_row("SELECT MAX(id) FROM observation_text_blocks", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert_eq!(after, before);
    memory
        .record_input("third fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let appended: i64 = conn
        .query_row("SELECT MAX(id) FROM observation_text_blocks", [], |r| {
            r.get(0)
        })
        .unwrap();
    assert!(appended > before);
    assert_eq!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .current_task
            .as_deref(),
        Some("continue")
    );
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .text
            .contains("combined facts")
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m21_inflight_reflector_keeps_concurrent_appended_observation() {
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let observations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let model = Summarize::unmeasured(Arc::new({
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        let observations = Arc::clone(&observations);
        move |previous, _, _, _| {
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            let observations = Arc::clone(&observations);
            Box::pin(async move {
                let envelope: Value = serde_json::from_str(previous.as_deref().unwrap()).unwrap();
                if envelope["phase"] == "reflection_text" {
                    started.notify_one();
                    release.notified().await;
                    Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) first fact condensed.\n</observations>".into())
                } else {
                    let n = observations.fetch_add(1, Ordering::SeqCst);
                    Ok(format!(
                        "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) observation {n}.\n</observations>"
                    ))
                }
            })
        }
    }));
    let (dir, initial) = open_chunked_budget("m21-inflight", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input("first fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let worker = {
        let memory = Arc::clone(&memory);
        tokio::spawn(async move { reflect::prepare_text(&memory, 0).await })
    };
    started.notified().await;
    memory
        .record_input("second fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    release.notify_one();
    assert!(worker.await.unwrap().unwrap());
    assert!(memory.store.activate_text_reflection(0).unwrap());
    let text = memory.store.text_observation_state(0).unwrap().text;
    assert!(text.contains("first fact condensed"));
    assert!(text.contains("observation 1"));
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m21_oversized_reflection_with_inflight_tail_does_not_repeat_after_restart() {
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let reflections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let observations = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let model = Summarize::unmeasured(Arc::new({
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        let reflections = Arc::clone(&reflections);
        let observations = Arc::clone(&observations);
        move |previous, _, _, _| {
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            let reflections = Arc::clone(&reflections);
            let observations = Arc::clone(&observations);
            Box::pin(async move {
                let envelope: Value = serde_json::from_str(previous.as_deref().unwrap()).unwrap();
                if envelope["phase"] == "reflection_text" {
                    let attempt = reflections.fetch_add(1, Ordering::SeqCst);
                    if attempt == 0 {
                        started.notify_one();
                        release.notified().await;
                    }
                    if attempt < 4 {
                        Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) first fact.\n</observations>".into())
                    } else {
                        Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) first, second, and third facts.\n</observations>".into())
                    }
                } else {
                    let n = observations.fetch_add(1, Ordering::SeqCst);
                    let fact = match n {
                        0 => "first fact has details.",
                        1 => "second fact.",
                        _ => "third fact.",
                    };
                    Ok(format!(
                        "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) {fact}\n</observations>\n<current-task>tail continuation</current-task>"
                    ))
                }
            })
        }
    }));
    let (dir, initial) =
        open_chunked_budget("m21-tail-oversized", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        reflection_precompute_tokens: 1,
        reflection_activation_tokens: 1,
        reflection_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    let gate = crate::turn::TurnGate::new();
    let forgotten = memory
        .record_input("first fact has details.", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let worker = {
        let memory = Arc::clone(&memory);
        tokio::spawn(async move { reflect::prepare_text(&memory, 0).await })
    };
    started.notified().await;
    let tail_source = memory
        .record_input("second fact.", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(true).await.unwrap());
    let tail_boundary = memory.store.text_observation_state(0).unwrap().boundary;
    release.notify_one();
    assert!(worker.await.unwrap().unwrap());
    assert_eq!(
        reflections.load(Ordering::SeqCst),
        4,
        "the oversized result spends exactly one ladder"
    );
    assert!(memory.store.activate_text_reflection(0).unwrap());
    let state = memory.store.text_observation_state(0).unwrap();
    assert!(state.text.contains("first fact."));
    assert!(state.text.contains("second fact."));
    assert_eq!(
        serde_json::to_value(&state.boundary).unwrap(),
        serde_json::to_value(&tail_boundary).unwrap(),
        "reflection must not change the tail coverage boundary"
    );
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let prefix_id: i64 = conn
        .query_row(
            "SELECT block_id FROM observation_text_ranges WHERE source_id=?1",
            [&forgotten],
            |r| r.get(0),
        )
        .unwrap();
    let tail_id: i64 = conn
        .query_row(
            "SELECT block_id FROM observation_text_ranges WHERE source_id=?1",
            [&tail_source],
            |r| r.get(0),
        )
        .unwrap();
    assert!(
        tail_id > prefix_id,
        "the concurrent tail keeps its own source edge"
    );
    drop(conn);
    assert_eq!(
        state.current_task.as_deref(),
        Some("tail continuation"),
        "the concurrent tail's hints survive activation"
    );
    assert!(
        !memory
            .store
            .text_reflection_needed(&memory.store.reflection_snapshot(0).unwrap())
            .unwrap(),
        "the final post-activation snapshot has spent its ladder"
    );
    let error = memory.maintain(true, None).await.unwrap_err();
    assert!(error.contains("reflection") && error.contains("budget"));
    assert_eq!(reflections.load(Ordering::SeqCst), 4);
    let view = memory.view("next input").await;
    assert!(
        view.error
            .as_deref()
            .is_some_and(|error| error.contains("reflection"))
    );
    assert_eq!(
        reflections.load(Ordering::SeqCst),
        4,
        "foreground admission must not rerun the ladder"
    );
    memory.quiesce().await;
    drop(memory);
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    assert!(
        !memory
            .store
            .text_reflection_needed(&memory.store.reflection_snapshot(0).unwrap())
            .unwrap()
    );
    assert_eq!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .current_task
            .as_deref(),
        Some("tail continuation")
    );
    assert!(
        memory
            .maintain(true, None)
            .await
            .unwrap_err()
            .contains("reflection")
    );
    assert_eq!(
        reflections.load(Ordering::SeqCst),
        4,
        "restart must retain the completed snapshot"
    );
    memory
        .record_input("third fact.", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(true).await.unwrap());
    assert!(
        memory
            .store
            .text_reflection_needed(&memory.store.reflection_snapshot(0).unwrap())
            .unwrap(),
        "a new append permits reconsideration"
    );
    assert!(memory.maintain(false, None).await.unwrap());
    assert_eq!(
        reflections.load(Ordering::SeqCst),
        8,
        "a genuinely new snapshot can spend its own ladder"
    );
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let wm = memory.store.read_working_memory().unwrap();
    memory.forget(&json!({"source_ids":[forgotten], "expected_markdown":wm.row.markdown, "replacement_markdown":wm.row.markdown, "working_memory_version":wm.row.version, "memory_epoch":wm.epoch, "working_memory_resource":wm.resource}), None).await.unwrap();
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let stamps: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM observation_text_reflection WHERE id=2",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(stamps, 0, "forget removes the completed-state stamp");
    let remaining = memory
        .store
        .history_observation_ranges(1, None, 10_000)
        .unwrap();
    assert!(!remaining.input().contains("first fact"));
    assert!(remaining.input().contains("second fact"));
    assert!(remaining.input().contains("third fact"));
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m21_ladder_rejects_empty_duplicate_and_keeps_oversized_highest() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        let n = counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move {
            let fact = match n {
                0 | 2 => "The original recorded fact.",
                1 => return Ok("<observations></observations>".into()),
                3 => {
                    let repeated = "* 🔴 (00:00) a repeated substantial detail.\n* 🟡 (00:01) another repeated substantial detail.\n".repeat(30);
                    return Ok(format!(
                        "<observations>\nDate: Jan 1, 1970\n{repeated}</observations>"
                    ));
                }
                _ => "The consolidated fact still exceeds the small threshold.",
            };
            Ok(format!(
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) {fact}\n</observations>"
            ))
        })
    }));
    let (dir, initial) = open_chunked_budget("m21-ladder", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        reflection_precompute_tokens: 1,
        reflection_activation_tokens: 1,
        reflection_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("recorded fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    assert!(memory.maintain(false, None).await.unwrap());
    let state = memory.store.text_observation_state(0).unwrap();
    assert!(state.text.contains("consolidated fact"));
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    assert!(
        memory.text_reflection_available(0).is_err(),
        "still-oversized output must remain visible to admission"
    );
    assert!(!memory.maintain(false, None).await.unwrap());
    assert_eq!(
        calls.load(Ordering::SeqCst),
        5,
        "unchanged oversized snapshot must not spin"
    );
    memory
        .record_input("a new unobserved fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let view = memory.view("a new unobserved fact").await;
    assert!(
        view.error
            .as_deref()
            .is_some_and(|error| error.contains("reflection"))
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        5,
        "an overdue unchanged reflection must not observe new input"
    );
    let after = memory.store.text_observation_state(0).unwrap();
    assert_eq!(after.text, state.text);
    assert_eq!(
        serde_json::to_value(&after.boundary).unwrap(),
        serde_json::to_value(&state.boundary).unwrap()
    );
    let unobserved = memory
        .store
        .history_ranges(0, after.boundary, 10_000)
        .unwrap();
    assert!(unobserved.input().contains("a new unobserved fact"));
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m21_unmarked_reflection_state_is_rejected_without_modifying_database() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) a fact.\n</observations>".into())
        })
    }));
    let (dir, initial) = open_chunked_budget("m21-unmarked", model.clone(), immediate_budget());
    drop(initial);
    let memory = Arc::new(
        MemoryStore::open_with_budget(
            &dir,
            model.clone(),
            clock_at(9_000),
            MemoryBudget::default(),
        )
        .unwrap(),
    );
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let snapshot = memory.store.reflection_snapshot(0).unwrap();
    assert!(
        memory
            .store
            .prepare_text_reflection(
                snapshot,
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) fact.\n</observations>".into()
            )
            .unwrap()
    );
    memory.quiesce().await;
    drop(memory);
    let db = dir.join("memory.sqlite3");
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute_batch("DELETE FROM observation_text_ranges; DELETE FROM observation_text_blocks; DELETE FROM meta WHERE key='text_observation_format';").unwrap();
    drop(conn);
    let before = fs::read(&db).unwrap();
    assert!(
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), MemoryBudget::default())
            .is_err()
    );
    assert_eq!(fs::read(&db).unwrap(), before);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m21_reflection_has_no_legacy_body_cap() {
    let mut long = String::from("<observations>\nDate: Jan 1, 1970\n");
    let mut source = String::from("an initial fact.\n");
    for n in 0..400 {
        let fact = format!("The distinct referenced item number {n} has a recorded detail.");
        long.push_str(&format!("* 🟡 (00:00) {fact}\n"));
        source.push_str(&fact);
        source.push('\n');
    }
    long.push_str("</observations>");
    let initial_log = long.replace(
        "</observations>",
        "* 🔴 (00:00) an initial fact.\n</observations>",
    );
    assert!(estimate_tokens(&long) > 2048);
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let model = Summarize::unmeasured(Arc::new({
        let calls = Arc::clone(&calls);
        move |_, _, _, _| {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            let long = long.clone();
            let initial_log = initial_log.clone();
            Box::pin(async move { if n == 0 { Ok(initial_log) } else { Ok(long) } })
        }
    }));
    let (dir, initial) = open_chunked_budget("m21-no-body-cap", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        reflection_precompute_tokens: 1,
        reflection_activation_tokens: 1,
        reflection_body_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input(&source, &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    assert!(memory.maintain(false, None).await.unwrap());
    let text = memory.store.text_observation_state(0).unwrap().text;
    assert!(estimate_tokens(&text) > 2048);
    assert!(text.contains("item number 399"));
    assert_eq!(calls.load(Ordering::SeqCst), 5);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m21_forget_discards_candidate_and_rejects_stale_snapshot() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok(
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) a recorded fact.\n</observations>"
                    .into(),
            )
        })
    }));
    let (dir, initial) = open_chunked_budget("m21-forget", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let source = memory
        .record_input("recorded fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let snapshot = memory.store.reflection_snapshot(0).unwrap();
    let raw =
        "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) compact fact.\n</observations>".to_owned();
    assert!(
        memory
            .store
            .prepare_text_reflection(snapshot.clone(), raw.clone())
            .unwrap()
    );
    let wm = memory.store.read_working_memory().unwrap();
    memory.forget(&json!({"source_ids":[source], "expected_markdown":wm.row.markdown, "replacement_markdown":wm.row.markdown, "working_memory_version":wm.row.version, "memory_epoch":wm.epoch, "working_memory_resource":wm.resource}), None).await.unwrap();
    assert!(!memory.store.text_reflection_prepared().unwrap());
    assert!(!memory.store.prepare_text_reflection(snapshot, raw).unwrap());
    assert!(!memory.store.activate_text_reflection(1).unwrap());
    assert!(
        memory
            .store
            .text_observation_state(1)
            .unwrap()
            .text
            .is_empty()
    );
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    let reopened = MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap();
    assert!(!reopened.store.text_reflection_prepared().unwrap());
    assert!(
        reopened
            .store
            .text_observation_state(1)
            .unwrap()
            .text
            .is_empty()
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_view_rejects_overdue_reflection_without_discarding_the_log() {
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) = open_chunked_budget(
        "text-view-reflection-block",
        model.clone(),
        immediate_budget(),
    );
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        reflection_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let before = memory.store.text_observation_state(0).unwrap().text;
    let view = memory.view("a fact").await;
    assert!(
        view.error
            .as_deref()
            .is_some_and(|e| e.contains("reflection")),
        "an overdue text reflection must not be ignored"
    );
    assert_eq!(memory.store.text_observation_state(0).unwrap().text, before);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_view_does_not_observe_before_overdue_reflection() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) = open_chunked_budget(
        "text-view-reflection-first",
        model.clone(),
        immediate_budget(),
    );
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        observation_block_after_tokens: 1,
        reflection_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input("first fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    memory
        .record_input("second fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let before = memory.store.text_observation_state(0).unwrap().text;
    let view = memory.view("second fact").await;
    assert!(
        view.error
            .as_deref()
            .is_some_and(|e| e.contains("reflection"))
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        5,
        "four duplicate reflection attempts are bounded"
    );
    assert_eq!(
        memory.store.text_observation_state(0).unwrap().text,
        before,
        "must not grow an already overdue log"
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_observation_does_not_apply_legacy_reflection_body_cap() {
    let mut raw = String::from("<observations>\nDate: Jan 1, 1970\n");
    let mut source = String::new();
    for n in 0..400 {
        let fact = format!("Source fact number {n} has a distinct reference.");
        raw.push_str(&format!("* 🟡 (00:00) {fact}\n"));
        source.push_str(&fact);
        source.push('\n');
    }
    raw.push_str("</observations>");
    assert!(estimate_tokens(&raw) > 2_048);
    let expected = raw.clone();
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        let raw = raw.clone();
        Box::pin(async move { Ok(raw) })
    }));
    let (dir, initial) = open_chunked_budget(
        "text-observer-no-legacy-cap",
        model.clone(),
        immediate_budget(),
    );
    drop(initial);
    let budget = MemoryBudget {
        reflection_body_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input(&source, &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let state = memory.store.text_observation_state(0).unwrap();
    let remaining = memory
        .store
        .history_ranges(0, state.boundary, budget.observation_batch_tokens)
        .unwrap();
    assert!(
        remaining.is_end() && remaining.fragments().is_empty(),
        "the recorded range must cover all synthetic source facts"
    );
    assert_eq!(
        state.text,
        expected
            .trim_start_matches("<observations>\n")
            .trim_end_matches("\n</observations>")
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_view_keeps_complete_formal_history_beyond_recent_preview_budget() {
    let model = summarize();
    let (dir, initial) = open_chunked_budget(
        "text-view-complete-history",
        model.clone(),
        immediate_budget(),
    );
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 30_000,
        retained_raw_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input(
            "a longer synthetic fact that does not fit",
            &crate::turn::TurnGate::new(),
            0,
        )
        .await
        .unwrap()
        .unwrap();
    let view = memory.view("next turn").await;
    assert!(view.error.is_none(), "{:?}", view.error);
    let snapshot = view.history().selected_snapshot().unwrap().clone();
    assert!(
        serde_json::to_string(&snapshot.messages)
            .unwrap()
            .contains("a longer synthetic fact that does not fit")
    );
    assert!(view.recent.is_empty());
    assert!(view.truncated_source_ids.is_empty());
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_background_worker_retires_after_committed_coverage() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("text-worker-coverage", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        raw_activation_tokens: 1,
        observation_interval_tokens: 1000,
        retained_raw_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(false).await.unwrap());
    memory
        .record_input("new unobserved words", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory.spawn_maintenance();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if !memory.folding.lock().unwrap().running {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("background worker must retire");
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_some()
    );
    let doc = memory.doc.lock().await;
    assert!(
        !memory.work_pending(doc.generation),
        "committed text coverage must not remain due"
    );
    drop(doc);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_observation_interval_counts_only_uncovered_history() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) = open_chunked_budget("text-interval", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 10,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input(&"first fact ".repeat(40), &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    memory.record_input("x", &gate, 0).await.unwrap().unwrap();
    assert!(!memory.maintain(false, None).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    memory
        .record_input(&"another fact ".repeat(40), &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn background_text_observation_accepts_continuation_metadata_without_repeating_page() {
    let raw = "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>\n<current-task>continue a former task</current-task>\n<suggested-response>do the old action</suggested-response>";
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async move { Ok(raw.into()) })
    }));
    let (dir, initial) = open_chunked_budget("text-async-hints", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        raw_activation_tokens: 1,
        observation_interval_tokens: 1000,
        retained_raw_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(false).await.unwrap());
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .text
            .is_empty()
    );
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let (text, task, response): (String, String, String) = conn
        .query_row(
            "SELECT text,current_task,suggested_response FROM observation_text_queue",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert!(text.contains("A fact."));
    assert_eq!(task, "continue a former task");
    assert_eq!(response, "do the old action");
    memory
        .record_input("new unobserved words", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    assert!(!memory.maintain(false, None).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let (text, task, response): (String, Option<String>, Option<String>) = conn
        .query_row(
            "SELECT text,current_task,suggested_response FROM observation_text_blocks",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert!(text.contains("A fact."));
    assert_eq!((task, response), (None, None));
    let view = memory.view("new input").await;
    assert!(view.error.is_none(), "{:?}", view.error);
    assert!(view.summary.as_deref().unwrap().contains("A fact."));
    assert!(
        view.observation_continuation.is_none(),
        "asynchronous activation must not expose stale continuation hints"
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_mode_rejects_validated_text_that_differs_from_raw_output() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_text_budget("text-corrupt-body", model.clone());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    memory.quiesce().await;
    drop(memory);
    let path = dir.join("memory.sqlite3");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute("UPDATE observation_text_blocks SET text='forged text'", [])
        .unwrap();
    drop(conn);
    let before = fs::read(&path).unwrap();
    assert!(
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()).is_err()
    );
    assert_eq!(fs::read(&path).unwrap(), before);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_mode_recovers_a_durable_pending_forget_on_restart() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_text_budget("text-forget-recovery", model.clone());
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let source = memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let wm = memory.store.read_working_memory().unwrap();
    memory.pause_after_forget_intent();
    assert!(memory.forget(&json!({"source_ids":[source], "expected_markdown":wm.row.markdown, "replacement_markdown":wm.row.markdown, "working_memory_version":wm.row.version, "memory_epoch":wm.epoch, "working_memory_resource":wm.resource}), None).await.is_err());
    assert!(jobs.has_incomplete_forget());
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    let reopened = Arc::new(
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()).unwrap(),
    );
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    reopened.attach_jobs(Arc::clone(&jobs));
    assert!(reopened.store.text_observation_state(1).is_err());
    reopened.recover_attached_forget().await.unwrap();
    assert!(!jobs.has_incomplete_forget());
    assert!(
        reopened
            .store
            .text_observation_state(1)
            .unwrap()
            .text
            .is_empty()
    );
    reopened.quiesce().await;
    drop(reopened);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_mode_selection_is_durable_before_first_observation() {
    let model = summarize();
    let (dir, memory) = open_text_budget("text-empty-marker", model.clone());
    memory.quiesce().await;
    drop(memory);
    let reopened =
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()).unwrap();
    assert!(
        reopened
            .store
            .text_observation_state(0)
            .unwrap()
            .text
            .is_empty()
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

/// M23 ready gate: a fresh directory establishes the current combination in
/// one open — stable history identity, the nine-field Working Memory, and the
/// thread observation format — before any session is served.
#[tokio::test]
async fn m23_fresh_text_mode_initializes_the_current_combination() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let dir = std::env::temp_dir().join(format!(
        "ursa-m23-fresh-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&dir).unwrap();
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()).unwrap(),
    );
    let working = memory.store.read_working_memory().unwrap();
    assert_eq!(working.row.markdown, working_memory::DEFAULT_WORKING_MEMORY);
    assert_eq!(working.row.version, 1);
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let value = |key: &str| -> i64 {
        conn.query_row("SELECT value FROM meta WHERE key=?1", [key], |row| {
            row.get(0)
        })
        .unwrap()
    };
    assert_eq!(value("history_upgrade"), 1);
    assert_eq!(value("text_observation_format"), 1);
    let identity = |name: &str| -> String {
        conn.query_row("SELECT body FROM texts WHERE name=?1", [name], |row| {
            row.get(0)
        })
        .unwrap()
    };
    assert_eq!(identity("history_thread"), "ursa-thread");
    assert_eq!(identity("history_resource"), "ursa-resource");
    for table in [
        "sources",
        "segments",
        "observation_text_blocks",
        "observation_text_ranges",
        "observation_text_queue",
        "observation_text_reflection",
    ] {
        let exists: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?1",
                [table],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(exists, 1, "missing {table}");
    }
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_mode_rejects_missing_range_rows_without_modifying_database() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_text_budget("text-corrupt-ranges", model.clone());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    memory.quiesce().await;
    drop(memory);
    let path = dir.join("memory.sqlite3");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute("DELETE FROM observation_text_ranges", [])
        .unwrap();
    drop(conn);
    let before = fs::read(&path).unwrap();
    assert!(
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()).is_err()
    );
    assert_eq!(fs::read(&path).unwrap(), before);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_mode_marker_survives_forgetting_every_observation() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_text_budget("text-marker-after-forget", model.clone());
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let source = memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let wm = memory.store.read_working_memory().unwrap();
    memory.forget(&json!({"source_ids":[source], "expected_markdown":wm.row.markdown, "replacement_markdown":wm.row.markdown, "working_memory_version":wm.row.version, "memory_epoch":wm.epoch, "working_memory_resource":wm.resource}), None).await.unwrap();
    assert!(
        memory
            .store
            .text_observation_state(1)
            .unwrap()
            .text
            .is_empty()
    );
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    let reopened =
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()).unwrap();
    assert!(
        reopened
            .store
            .text_observation_state(1)
            .unwrap()
            .text
            .is_empty()
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_observation_uncertain_sync_never_repeats_committed_block() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) User said a fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_text_budget("text-sync-uncertain", model);
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory.store.set_before_sync(Some(Arc::new(|_| {
        Err(std::io::Error::other("injected sync failure"))
    })));
    let result = memory.maintain(true, None).await;
    memory.store.set_before_sync(None);
    assert!(result.is_err());
    assert!(!memory.maintain(true, None).await.unwrap());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_blocks", [], |row| {
            row.get::<_, u64>(0)
        })
        .unwrap(),
        1
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_mode_rejects_old_sqlite_schema_without_modifying_file() {
    let (dir, memory) =
        open_chunked_budget("text-reject-old-schema", summarize(), immediate_budget());
    memory
        .record_input("existing source", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory.quiesce().await;
    drop(memory);
    let path = dir.join("memory.sqlite3");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch("DROP TABLE observation_text_ranges; DROP TABLE observation_text_blocks; DROP TABLE observation_text_queue;")
        .unwrap();
    drop(conn);
    let before = fs::read(&path).unwrap();
    let result =
        MemoryStore::open_with_budget(&dir, summarize(), clock_at(9_000), immediate_budget());
    assert!(result.is_err());
    assert_eq!(fs::read(&path).unwrap(), before);
    let conn = rusqlite::Connection::open(&path).unwrap();
    let sources: i64 = conn
        .query_row("SELECT COUNT(*) FROM sources", [], |row| row.get(0))
        .unwrap();
    assert_eq!(sources, 1, "the refused rows are kept for recovery");
    let queue_exists: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='observation_text_queue')", [], |row| row.get(0)).unwrap();
    assert!(
        !queue_exists,
        "refusing an old schema must not initialize a text queue"
    );
    drop(conn);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_observation_write_failure_keeps_history_pending() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) User said a fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_text_budget("text-write-failure", model);
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory.store.set_before_commit(Some(Arc::new(|_| {
        Err(std::io::Error::other("injected write failure"))
    })));
    let result = memory.maintain(true, None).await;
    memory.store.set_before_commit(None);
    assert!(result.is_err());
    let state = memory.store.text_observation_state(0).unwrap();
    assert!(state.text.is_empty());
    assert!(state.boundary.is_none());
    assert!(memory.maintain(true, None).await.unwrap());
    assert!(!memory.maintain(true, None).await.unwrap());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_blocks", [], |row| {
            row.get::<_, u64>(0)
        })
        .unwrap(),
        1
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_observation_discards_stale_model_result() {
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let model = Summarize::unmeasured(Arc::new({
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        move |_, _, _, _| {
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            Box::pin(async move {
                started.notify_one();
                release.notified().await;
                Ok(
                    "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>"
                        .into(),
                )
            })
        }
    }));
    let (dir, memory) = open_text_budget("text-stale", model);
    memory
        .record_input("first fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let worker = {
        let memory = Arc::clone(&memory);
        tokio::spawn(async move { memory.maintain(true, None).await })
    };
    started.notified().await;
    memory
        .record_input("later fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    release.notify_one();
    assert!(worker.await.unwrap().is_err());
    let state = memory.store.text_observation_state(0).unwrap();
    assert!(state.text.is_empty());
    assert!(state.boundary.is_none());
    let pending = memory.store.history_ranges(0, None, 10_000).unwrap();
    assert!(pending.input().contains("first fact"));
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_mode_rejects_legacy_observations_without_modifying_database() {
    let (dir, memory) = open_chunked_budget("text-reject-legacy", summarize(), immediate_budget());
    let source = memory
        .record_input("legacy source", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory.quiesce().await;
    drop(memory);
    let path = dir.join("memory.sqlite3");
    // A build of the retired document format wrote this row. The current build
    // must refuse the file, not read or convert it.
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute(
        "INSERT INTO observations(id, archived, position, text, kind, at_ms) VALUES (?1, 0, 0, 'legacy observation', 'fact', 9000)",
        [format!("observation-{source}")],
    )
    .unwrap();
    drop(conn);
    let original = fs::read(&path).unwrap();
    let result =
        MemoryStore::open_with_budget(&dir, summarize(), clock_at(9_000), immediate_budget());
    assert!(result.is_err());
    assert_eq!(fs::read(&path).unwrap(), original);
    let conn = rusqlite::Connection::open(&path).unwrap();
    let kept: i64 = conn
        .query_row("SELECT COUNT(*) FROM observations", [], |row| row.get(0))
        .unwrap();
    assert_eq!(kept, 1, "the refused legacy row is kept for recovery");
    drop(conn);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_observation_forget_removes_dependent_tail_and_reopens() {
    let model = Summarize::unmeasured(Arc::new(|envelope, _, _, _| {
        let envelope: Value = serde_json::from_str(&envelope.unwrap()).unwrap();
        let input = envelope["messages"].to_string();
        let text = if input.contains("first evidence") {
            "first evidence"
        } else if input.contains("forgotten evidence") {
            "forgotten evidence"
        } else {
            "third evidence"
        };
        Box::pin(async move {
            Ok(format!(
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) {text}.\n</observations>"
            ))
        })
    }));
    let (dir, memory) = open_text_budget("text-forget", model.clone());
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let mut ids = Vec::new();
    for text in ["first evidence", "forgotten evidence", "third evidence"] {
        ids.push(
            memory
                .record_input(text, &crate::turn::TurnGate::new(), 0)
                .await
                .unwrap()
                .unwrap(),
        );
        assert!(memory.maintain(true, None).await.unwrap());
    }
    let before = memory.store.text_observation_state(0).unwrap();
    assert!(before.text.contains("first evidence"));
    assert!(before.text.contains("forgotten evidence"));
    assert!(before.text.contains("third evidence"));
    let wm = memory.store.read_working_memory().unwrap();
    memory.forget(&json!({"source_ids":[ids[1]], "expected_markdown":wm.row.markdown, "replacement_markdown":wm.row.markdown, "working_memory_version":wm.row.version, "memory_epoch":wm.epoch, "working_memory_resource":wm.resource}), None).await.unwrap();
    let saved = memory.store.text_observation_state(1).unwrap();
    assert!(saved.text.contains("first evidence"));
    assert!(!saved.text.contains("forgotten evidence"));
    assert!(!saved.text.contains("third evidence"));
    let pending = memory
        .store
        .history_ranges(1, saved.boundary, 10_000)
        .unwrap();
    assert!(pending.input().contains("third evidence"));
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_blocks", [], |row| {
            row.get::<_, u64>(0)
        })
        .unwrap(),
        1
    );
    assert_eq!(
        conn.query_row(
            "SELECT COUNT(*) FROM observation_text_ranges WHERE source_id=?1",
            [&ids[1]],
            |row| row.get::<_, u64>(0)
        )
        .unwrap(),
        0
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    let reopened =
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()).unwrap();
    assert!(
        reopened
            .store
            .text_observation_state(1)
            .unwrap()
            .text
            .contains("first evidence")
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

/// M24 cross-layer matrix: one forget removes the raw source, its tool pair,
/// its Working Memory reference, the mixed active observation block, the
/// prepared reflection and the unactivated queue. The surviving source stays
/// readable and is rebuilt from its own history.
#[tokio::test]
async fn m24_forget_removes_all_layers_and_rebuilds_the_survivor() {
    use super::history::{HistoryOutcome, ToolEvent, ToolScope};

    let model = Summarize::unmeasured(Arc::new(|envelope, _, _, _| {
        let envelope: Value = serde_json::from_str(&envelope.unwrap()).unwrap();
        let input = envelope["messages"].to_string();
        let text = if input.contains("keep fact") && input.contains("forget fact") {
            "keep fact and forget fact"
        } else if input.contains("keep fact") {
            "keep fact"
        } else if input.contains("forget fact") {
            "forget fact"
        } else {
            "later fact"
        };
        Box::pin(async move {
            Ok(format!(
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) {text}.\n</observations>"
            ))
        })
    }));
    let (dir, initial) = open_chunked_budget("m24-cross-layer", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_block_after_tokens: 1,
        ..immediate_budget()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let gate = crate::turn::TurnGate::new();
    let keep = memory
        .record_input("keep fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let forget = memory
        .record_input("forget fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let scope = ToolScope {
        source_id: forget.clone(),
        run: 1,
        epoch: memory.epoch(),
    };
    memory
        .record_tool(
            &scope,
            ToolEvent::Request {
                call_id: "call".into(),
                tool: "lookup".into(),
                arguments: serde_json::json!({"q":"x"}),
            },
        )
        .await
        .unwrap();
    memory
        .record_tool(
            &scope,
            ToolEvent::Finish {
                call_id: "call".into(),
                outcome: HistoryOutcome::Succeeded {
                    result: serde_json::json!({"value":42}),
                },
            },
        )
        .await
        .unwrap();
    // One background pass packs both messages into one queued block.
    assert!(memory.maintain(false, None).await.unwrap());
    assert!(memory.activate_text_observations().await.unwrap());
    let active = memory.store.text_observation_state(0).unwrap();
    assert!(active.text.contains("keep fact"));
    assert!(active.text.contains("forget fact"));
    let snapshot = memory.store.reflection_snapshot(0).unwrap();
    assert!(
        memory
            .store
            .prepare_text_reflection(
                snapshot,
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) merged fact.\n</observations>"
                    .into()
            )
            .unwrap()
    );
    // A later source remains queued and unactivated.
    let later = memory
        .record_input("later fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    let queued: i64 = {
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |row| {
            row.get(0)
        })
        .unwrap()
    };
    assert!(queued > 0, "the later source is still queued");
    let initial = memory.store.read_working_memory().unwrap();
    let old = "# User Information\n- **Facts**: forget fact\n- **Interests**: music\n";
    let saved = memory
        .store
        .replace_working_memory(
            working_memory::WorkingMemoryExpectation {
                version: initial.row.version,
                epoch: initial.epoch,
            },
            old.into(),
            std::slice::from_ref(&forget),
            || true,
        )
        .unwrap();
    let replacement = "# User Information\n- **Facts**:\n- **Interests**: music\n";
    memory
        .forget(
            &json!({
                "source_ids":[forget],
                "expected_markdown":old,
                "replacement_markdown":replacement,
                "working_memory_version":saved.row.version,
                "memory_epoch":saved.epoch,
                "working_memory_resource":saved.resource,
            }),
            None,
        )
        .await
        .unwrap();
    let epoch = memory.epoch();
    {
        let doc = memory.doc.lock().await;
        assert!(!doc.sources.iter().any(|source| source.id == forget));
        assert!(doc.sources.iter().any(|source| source.id == keep));
        assert!(doc.sources.iter().any(|source| source.id == later));
    }
    let history = memory
        .call(json!({"action":"history"}), None)
        .await
        .unwrap()
        .to_string();
    assert!(!history.contains("forget fact"));
    assert!(!history.contains("lookup"));
    assert!(history.contains("keep fact"));
    let working = memory.store.read_working_memory().unwrap();
    assert_eq!(working.row.markdown, replacement);
    assert!(working.row.source_ids.is_empty());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    for table in ["observation_text_reflection", "observation_text_queue"] {
        let count: i64 = conn
            .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 0, "{table} must be cleared");
    }
    let forgotten_ranges: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM observation_text_ranges WHERE source_id=?1",
            [&forget],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(forgotten_ranges, 0);
    drop(conn);
    let state = memory.store.text_observation_state(epoch).unwrap();
    assert!(!state.text.contains("forget fact"));
    let pending = memory
        .store
        .history_ranges(epoch, state.boundary, 10_000)
        .unwrap();
    assert!(pending.input().contains("keep fact"));
    assert!(!pending.input().contains("forget fact"));
    assert!(memory.maintain(true, None).await.unwrap());
    let rebuilt = memory.store.text_observation_state(epoch).unwrap();
    assert!(rebuilt.text.contains("keep fact"));
    assert!(!rebuilt.text.contains("forget fact"));
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    let reopened = Arc::new(
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()).unwrap(),
    );
    assert_eq!(
        reopened.store.read_working_memory().unwrap().row.markdown,
        replacement
    );
    let history = reopened
        .call(json!({"action":"history"}), None)
        .await
        .unwrap()
        .to_string();
    assert!(!history.contains("forget fact"));
    assert!(history.contains("keep fact"));
    reopened.quiesce().await;
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

/// A Working Memory replacement that selects no source still drops the active
/// observation block that saw the old snapshot: the observer saw the
/// pre-forget Markdown, so its derived text cannot stay active. An earlier
/// unrelated block of the same source and the unselected raw source stay.
#[tokio::test]
async fn a_working_memory_only_forget_drops_the_observation_block_that_saw_it() {
    use super::history::{HistoryOutcome, ToolEvent, ToolScope};

    const OLD: &str = "# User Information\n- **Facts**: WMSECRETNAME\n- **Interests**: music\n";
    const NEW: &str = "# User Information\n- **Facts**:\n- **Interests**: music\n";
    let model = Summarize::unmeasured(Arc::new(|envelope, _, _, _| {
        let envelope: Value = serde_json::from_str(&envelope.unwrap()).unwrap();
        let input = envelope["messages"].to_string();
        let text = if input.contains("WMSECRETNAME") {
            "WMSECRETNAME observed"
        } else if input.contains("earlier unrelated") {
            "earlier unrelated observation"
        } else {
            "other observation"
        };
        Box::pin(async move {
            Ok(format!(
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) {text}.\n</observations>"
            ))
        })
    }));
    let (dir, initial) =
        open_chunked_budget("wm-only-observation", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_block_after_tokens: 1,
        ..immediate_budget()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    // One source, observed twice: an earlier unrelated block, then a block that
    // covers the native Working Memory read. Only the second is the carrier.
    let source = memory
        .record_input("earlier unrelated evidence", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    assert!(memory.activate_text_observations().await.unwrap());
    let epoch = memory.epoch();
    let scope = ToolScope {
        source_id: source.clone(),
        run: 1,
        epoch,
    };
    let wm = ToolRefs::default().working_memory("resource", 1);
    memory
        .record_tool_with_refs(
            &scope,
            ToolEvent::Request {
                call_id: "wm".into(),
                tool: "memory".into(),
                arguments: json!({"action":"working_memory"}),
            },
            wm.clone(),
        )
        .await
        .unwrap();
    memory
        .record_tool_with_refs(
            &scope,
            ToolEvent::Finish {
                call_id: "wm".into(),
                outcome: HistoryOutcome::Succeeded {
                    result: json!({"markdown": OLD}),
                },
            },
            wm,
        )
        .await
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    assert!(memory.activate_text_observations().await.unwrap());
    let active = memory.store.text_observation_state(epoch).unwrap();
    assert!(active.text.contains("earlier unrelated observation"));
    assert!(active.text.contains("WMSECRETNAME observed"));
    // A complete Markdown replacement that explicitly selects no source.
    let initial = memory.store.read_working_memory().unwrap();
    let saved = memory
        .store
        .replace_working_memory(
            working_memory::WorkingMemoryExpectation {
                version: initial.row.version,
                epoch: initial.epoch,
            },
            OLD.into(),
            std::slice::from_ref(&source),
            || true,
        )
        .unwrap();
    memory
        .forget(
            &json!({
                "source_ids":[],
                "expected_markdown":OLD,
                "replacement_markdown":NEW,
                "working_memory_version":saved.row.version,
                "memory_epoch":saved.epoch,
                "working_memory_resource":saved.resource,
            }),
            None,
        )
        .await
        .unwrap();
    let epoch = memory.epoch();
    let state = memory.store.text_observation_state(epoch).unwrap();
    assert!(
        !state.text.contains("WMSECRETNAME"),
        "the active block that saw the old snapshot is dropped: {}",
        state.text
    );
    assert!(
        state.text.contains("earlier unrelated observation"),
        "the earlier unrelated prefix stays: {}",
        state.text
    );
    {
        let doc = memory.doc.lock().await;
        assert!(
            doc.sources.iter().any(|item| item.id == source),
            "the unselected raw source stays"
        );
    }
    {
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        for table in ["observation_text_reflection", "observation_text_queue"] {
            let count: i64 = conn
                .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(count, 0, "{table} must be cleared");
        }
    }
    // Re-observing cannot revive the removed carrier: its tool row is marked
    // removed and the fresh window excludes it. Nothing new may be observed.
    let _ = memory.maintain(true, None).await.unwrap();
    let rebuilt = memory.store.text_observation_state(epoch).unwrap();
    assert!(
        !rebuilt.text.contains("WMSECRETNAME"),
        "re-observation does not revive the removed carrier: {}",
        rebuilt.text
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

/// M24 late-provider race: an observation model call started before a forget
/// must not write its result into the new generation.
#[tokio::test]
async fn m24_late_observation_after_forget_cannot_revive_the_source() {
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let model = Summarize::unmeasured(Arc::new({
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        move |_, _, _, _| {
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            Box::pin(async move {
                started.notify_one();
                release.notified().await;
                Ok(
                    "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) secret fact.\n</observations>"
                        .into(),
                )
            })
        }
    }));
    let (dir, memory) = open_text_budget("m24-late-provider", model.clone());
    let source = memory
        .record_input("secret fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let task = tokio::spawn({
        let memory = Arc::clone(&memory);
        async move { memory.prepare_text_observations(false).await }
    });
    started.notified().await;
    let wm = memory.store.read_working_memory().unwrap();
    memory
        .forget(
            &json!({
                "source_ids":[source],
                "expected_markdown":wm.row.markdown,
                "replacement_markdown":wm.row.markdown,
                "working_memory_version":wm.row.version,
                "memory_epoch":wm.epoch,
                "working_memory_resource":wm.resource,
            }),
            None,
        )
        .await
        .unwrap();
    release.notify_one();
    assert!(
        task.await.unwrap().is_err(),
        "the late observation must be rejected by the new generation"
    );
    let state = memory.store.text_observation_state(memory.epoch()).unwrap();
    assert!(!state.text.contains("secret"));
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let queued: i64 = conn
        .query_row("SELECT COUNT(*) FROM observation_text_queue", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(queued, 0);
    drop(conn);
    let history = memory
        .call(json!({"action":"history"}), None)
        .await
        .unwrap()
        .to_string();
    assert!(!history.contains("secret"));
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

/// M24 late-tool race: a tool result that arrives after its source was
/// forgotten must not recreate the tool history row or the source.
#[tokio::test]
async fn m24_late_tool_result_after_forget_is_rejected() {
    use super::history::{HistoryOutcome, ToolEvent, ToolScope};

    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_text_budget("m24-late-tool", model);
    let source = memory
        .record_input("tool secret", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let scope = ToolScope {
        source_id: source.clone(),
        run: 1,
        epoch: memory.epoch(),
    };
    memory
        .record_tool(
            &scope,
            ToolEvent::Request {
                call_id: "call".into(),
                tool: "lookup".into(),
                arguments: serde_json::json!({"q":"x"}),
            },
        )
        .await
        .unwrap();
    let wm = memory.store.read_working_memory().unwrap();
    memory
        .forget(
            &json!({
                "source_ids":[source],
                "expected_markdown":wm.row.markdown,
                "replacement_markdown":wm.row.markdown,
                "working_memory_version":wm.row.version,
                "memory_epoch":wm.epoch,
                "working_memory_resource":wm.resource,
            }),
            None,
        )
        .await
        .unwrap();
    let error = memory
        .record_tool(
            &scope,
            ToolEvent::Finish {
                call_id: "call".into(),
                outcome: HistoryOutcome::Succeeded {
                    result: serde_json::json!({"value":42}),
                },
            },
        )
        .await
        .unwrap_err();
    assert!(error.contains("stale"), "{error}");
    let history = memory
        .call(json!({"action":"history"}), None)
        .await
        .unwrap()
        .to_string();
    assert!(!history.contains("lookup"));
    assert!(!history.contains("tool secret"));
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

/// M25 current-text coverage: forgetting a parent removes its Job execution
/// descendant and tool history, and a restart cannot revive them.
#[tokio::test]
async fn m25_text_forget_removes_job_descendants_across_restart() {
    use super::history::{HistoryOutcome, ToolEvent, ToolScope};

    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_text_budget("m25-descendants", model.clone());
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let gate = crate::turn::TurnGate::new();
    let parent = memory
        .record_input("parent job fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let execution = memory
        .execution_history(
            ExecutionOrigin::Job {
                id: "job-1".into(),
                parent_source_id: Some(parent.clone()),
            },
            memory.epoch(),
        )
        .await
        .unwrap();
    let child = execution.source_id().unwrap().to_owned();
    let scope = ToolScope {
        source_id: child.clone(),
        run: 1,
        epoch: memory.epoch(),
    };
    memory
        .record_tool(
            &scope,
            ToolEvent::Request {
                call_id: "call".into(),
                tool: "lookup".into(),
                arguments: serde_json::json!({"q":"x"}),
            },
        )
        .await
        .unwrap();
    memory
        .record_tool(
            &scope,
            ToolEvent::Finish {
                call_id: "call".into(),
                outcome: HistoryOutcome::Succeeded {
                    result: serde_json::json!({"value":42}),
                },
            },
        )
        .await
        .unwrap();
    while memory.maintain(true, None).await.unwrap() {}
    let initial = memory.store.read_working_memory().unwrap();
    let old = "# User Information\n- **Facts**: parent job fact\n- **Interests**: music\n";
    let saved = memory
        .store
        .replace_working_memory(
            working_memory::WorkingMemoryExpectation {
                version: initial.row.version,
                epoch: initial.epoch,
            },
            old.into(),
            &[parent.clone(), child.clone()],
            || true,
        )
        .unwrap();
    let replacement = "# User Information\n- **Facts**:\n- **Interests**: music\n";
    memory
        .forget(
            &json!({
                "source_ids":[parent.clone()],
                "expected_markdown":old,
                "replacement_markdown":replacement,
                "working_memory_version":saved.row.version,
                "memory_epoch":saved.epoch,
                "working_memory_resource":saved.resource,
            }),
            None,
        )
        .await
        .unwrap();
    let assert_removed = |memory: &Arc<MemoryStore>| {
        let doc = memory.doc.try_lock().expect("memory document");
        assert!(!doc.sources.iter().any(|source| source.id == parent));
        assert!(!doc.sources.iter().any(|source| source.id == child));
        drop(doc);
        let working = memory.store.read_working_memory().unwrap();
        assert_eq!(working.row.markdown, replacement);
        assert!(working.row.source_ids.is_empty());
    };
    assert_removed(&memory);
    let history = memory
        .call(json!({"action":"history","limit":50}), None)
        .await
        .unwrap()
        .to_string();
    assert!(!history.contains("parent job fact"));
    assert!(!history.contains("lookup"));
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    let reopened = Arc::new(
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()).unwrap(),
    );
    assert_removed(&reopened);
    let history = reopened
        .call(json!({"action":"history","limit":50}), None)
        .await
        .unwrap()
        .to_string();
    assert!(!history.contains("parent job fact"));
    assert!(!history.contains("lookup"));
    reopened.quiesce().await;
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

/// M25 current-text coverage: a late Job execution result after the parent was
/// forgotten cannot recreate the child source or its tool history.
#[tokio::test]
async fn m25_text_late_job_result_after_forget_is_rejected() {
    use super::history::{HistoryOutcome, ToolEvent, ToolScope};

    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_text_budget("m25-late-job", model);
    let gate = crate::turn::TurnGate::new();
    let parent = memory
        .record_input("late job parent", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let execution = memory
        .execution_history(
            ExecutionOrigin::Job {
                id: "job-late".into(),
                parent_source_id: Some(parent.clone()),
            },
            memory.epoch(),
        )
        .await
        .unwrap();
    let child = execution.source_id().unwrap().to_owned();
    let scope = ToolScope {
        source_id: child.clone(),
        run: 1,
        epoch: memory.epoch(),
    };
    memory
        .record_tool(
            &scope,
            ToolEvent::Request {
                call_id: "late".into(),
                tool: "lookup".into(),
                arguments: serde_json::json!({"q":"x"}),
            },
        )
        .await
        .unwrap();
    let wm = memory.store.read_working_memory().unwrap();
    memory
        .forget(
            &json!({
                "source_ids":[parent],
                "expected_markdown":wm.row.markdown,
                "replacement_markdown":wm.row.markdown,
                "working_memory_version":wm.row.version,
                "memory_epoch":wm.epoch,
                "working_memory_resource":wm.resource,
            }),
            None,
        )
        .await
        .unwrap();
    let error = memory
        .record_tool(
            &scope,
            ToolEvent::Finish {
                call_id: "late".into(),
                outcome: HistoryOutcome::Succeeded {
                    result: serde_json::json!({"value":42}),
                },
            },
        )
        .await
        .unwrap_err();
    assert!(error.contains("stale"), "{error}");
    let history = memory
        .call(json!({"action":"history","limit":50}), None)
        .await
        .unwrap()
        .to_string();
    assert!(!history.contains("late job parent"));
    assert!(!history.contains("lookup"));
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

/// M25 current-text coverage: a forget clears every queued observation block,
/// not only the first two, and a restart cannot resurrect the queue.
#[tokio::test]
async fn m25_text_forget_clears_more_than_two_queue_blocks() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok(
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A queued fact.\n</observations>"
                    .into(),
            )
        })
    }));
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 1,
        observation_batch_tokens: 500,
        ..MemoryBudget::default()
    };
    let (dir, initial) = open_chunked_budget("m25-queue-blocks", model.clone(), immediate_budget());
    drop(initial);
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input(&"a long queue fact ".repeat(600), &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let mut calls = 0usize;
    while memory.maintain(false, None).await.unwrap() {
        calls += 1;
        if calls > 100 {
            panic!("queue preparation did not terminate");
        }
    }
    let queued = |memory: &Arc<MemoryStore>| -> i64 {
        let conn = rusqlite::Connection::open(memory.store.path()).unwrap();
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |row| {
            row.get(0)
        })
        .unwrap()
    };
    assert!(
        queued(&memory) > 2,
        "the test must queue more than two blocks"
    );
    let wm = memory.store.read_working_memory().unwrap();
    memory
        .forget(
            &json!({
                "source_ids":[memory.doc.lock().await.sources[0].id.clone()],
                "expected_markdown":wm.row.markdown,
                "replacement_markdown":wm.row.markdown,
                "working_memory_version":wm.row.version,
                "memory_epoch":wm.epoch,
                "working_memory_resource":wm.resource,
            }),
            None,
        )
        .await
        .unwrap();
    assert_eq!(queued(&memory), 0, "all queued blocks must be cleared");
    let epoch = memory.epoch();
    assert!(
        memory
            .store
            .text_observation_state(epoch)
            .unwrap()
            .text
            .is_empty()
    );
    memory.quiesce().await;
    drop(memory);
    let reopened = Arc::new(
        MemoryStore::open_with_budget(
            &dir,
            Summarize::unmeasured(Arc::new(|_, _, _, _| {
                Box::pin(async { Ok("<observations></observations>".into()) })
            })),
            clock_at(9_000),
            immediate_budget(),
        )
        .unwrap(),
    );
    assert_eq!(queued(&reopened), 0);
    assert!(
        reopened
            .store
            .text_observation_state(reopened.epoch())
            .unwrap()
            .text
            .is_empty()
    );
    reopened.quiesce().await;
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

/// M25 current-text coverage: a failed forget keeps Job dispatch closed across
/// restart until the paired recovery completes.
#[tokio::test]
async fn m25_text_failed_forget_keeps_job_dispatch_closed() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_text_budget("m25-failed-forget", model.clone());
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let source = memory
        .record_input("failed forget fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    conn.execute_batch(
        "CREATE TRIGGER block_forget_delete BEFORE DELETE ON sources BEGIN SELECT RAISE(ABORT, 'deletion blocked'); END;",
    )
    .unwrap();
    drop(conn);
    let wm = memory.store.read_working_memory().unwrap();
    let error = memory
        .forget(
            &json!({
                "source_ids":[source],
                "expected_markdown":wm.row.markdown,
                "replacement_markdown":wm.row.markdown,
                "working_memory_version":wm.row.version,
                "memory_epoch":wm.epoch,
                "working_memory_resource":wm.resource,
            }),
            None,
        )
        .await
        .unwrap_err();
    assert!(
        error.contains("deletion blocked") || error.contains("pending"),
        "{error}"
    );
    assert!(jobs.has_incomplete_forget());
    assert!(!memory.direct.accepts_tool_facts());
    let blocked = memory
        .execution_history(
            ExecutionOrigin::Job {
                id: "new-job".into(),
                parent_source_id: None,
            },
            memory.epoch(),
        )
        .await;
    assert!(blocked.is_err(), "a new Job source must not be admitted");
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    conn.execute_batch("DROP TRIGGER block_forget_delete;")
        .unwrap();
    drop(conn);
    let reopened = Arc::new(
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()).unwrap(),
    );
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    reopened.attach_jobs(Arc::clone(&jobs));
    assert!(jobs.has_incomplete_forget());
    assert!(!reopened.direct.accepts_tool_facts());
    reopened.recover_attached_forget().await.unwrap();
    assert!(!jobs.has_incomplete_forget());
    assert!(reopened.direct.accepts_tool_facts());
    let history = reopened
        .call(json!({"action":"history","limit":50}), None)
        .await
        .unwrap()
        .to_string();
    assert!(!history.contains("failed forget fact"));
    reopened.quiesce().await;
    drop(reopened);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_observation_commits_raw_text_and_exact_ranges_and_reopens() {
    let raw = "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) User did not buy 3 apples.\n</observations>";
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        Box::pin(async move { Ok(raw.into()) })
    }));
    let (dir, memory) = open_text_budget("text-durable", model.clone());
    let source = memory
        .record_input("I did not buy 3 apples", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let page = memory
        .store
        .history_ranges(0, None, memory.budget.observation_batch_tokens)
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let (saved_raw, saved_text): (String, String) = conn
        .query_row("SELECT raw,text FROM observation_text_blocks", [], |row| {
            Ok((row.get(0)?, row.get(1)?))
        })
        .unwrap();
    assert_eq!(saved_raw, raw);
    assert!(saved_text.contains("did not buy 3 apples"));
    let (saved_source, message, revision, part_index, start, end): (String, String, u64, usize, usize, usize) = conn
        .query_row(
            "SELECT source_id,message_id,revision,part_index,char_start,char_end FROM observation_text_ranges",
            [],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                    row.get(5)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(saved_source, source);
    assert_eq!(message, page.fragments()[0].message_id);
    assert_eq!(revision, page.fragments()[0].revision);
    assert_eq!(part_index, page.fragments()[0].part_index);
    assert_eq!(
        (start, end),
        (page.fragments()[0].char_start, page.fragments()[0].char_end)
    );
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observations", [], |row| row
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
    drop(conn);
    assert!(!memory.maintain(true, None).await.unwrap());
    memory.quiesce().await;
    drop(memory);
    let reopened =
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()).unwrap();
    let saved = reopened.store.text_observation_state(0).unwrap();
    assert!(saved.text.contains("did not buy 3 apples"));
    assert!(saved.boundary.is_some());
    assert!(!reopened.maintain(true, None).await.unwrap());
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn text_observer_uses_formal_history_and_keeps_provider_output() {
    let (dir, memory, jobs) = open_pair("text-observer-page");
    let id = memory
        .record_input("I did not buy 3 apples", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let history = memory.history_for(Some(id.clone()), 0).for_run(1);
    history
        .request("call-1", "lookup", json!({"query":"apples"}))
        .await
        .unwrap();
    history
        .finish(
            "call-1",
            HistoryOutcome::Succeeded {
                result: json!({"count":0}),
            },
        )
        .await
        .unwrap();
    let page = memory.store.history_ranges(0, None, 10_000).unwrap();
    assert!(!page.fragments().is_empty());
    let call_page = memory
        .store
        .history_ranges(0, page.candidate_boundary().cloned(), 10_000)
        .unwrap();
    let result_page = memory
        .store
        .history_ranges(0, call_page.candidate_boundary().cloned(), 10_000)
        .unwrap();
    assert!(
        result_page
            .fragments()
            .iter()
            .any(|f| f.part.to_string().contains("not_spoken"))
    );
    let expected = "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) User did not buy 3 apples.\n</observations>";
    let seen = Arc::new(StdMutex::new(String::new()));
    let captured = Arc::clone(&seen);
    let summarize = Summarize::unmeasured(Arc::new(move |previous, _, persona, profile| {
        assert!(persona.is_empty());
        assert!(profile.is_empty());
        *captured.lock().unwrap() = previous.unwrap();
        Box::pin(async move { Ok(expected.into()) })
    }));
    let output = log::observe(&summarize, &page, "").await.unwrap();
    assert_eq!(output.raw, expected);
    assert!(output.log.text.contains("did not buy 3 apples"));
    assert_eq!(output.log.ranges[0].source_id, id);
    assert_eq!(
        output.log.ranges[0].message_id,
        page.fragments()[0].message_id
    );
    assert_eq!(output.log.ranges[0].revision, page.fragments()[0].revision);
    let request: Value = serde_json::from_str(&seen.lock().unwrap()).unwrap();
    assert_eq!(request["phase"], "observation_text");
    let source_time = &request["source_times"][0];
    assert_eq!(source_time["message_id"], page.fragments()[0].message_id);
    assert_eq!(source_time["at_ms"], 9_000);
    assert_eq!(
        chrono::DateTime::parse_from_rfc3339(source_time["local_time"].as_str().unwrap())
            .unwrap()
            .timestamp_millis(),
        9_000
    );
    assert!(request.to_string().contains("did not buy 3 apples"));
    let tool_output = "<observations>\nDate: Jan 1, 1970\n* 🟡 (00:00) Lookup returned 0; not spoken to the user.\n</observations>";
    let seen_tool = Arc::clone(&seen);
    let tool_summarize = Summarize::unmeasured(Arc::new(move |previous, _, _, _| {
        *seen_tool.lock().unwrap() = previous.unwrap();
        Box::pin(async move { Ok(tool_output.into()) })
    }));
    let result = log::observe(&tool_summarize, &result_page, "")
        .await
        .unwrap();
    assert!(seen.lock().unwrap().contains("not_spoken"));
    assert!(result.log.text.contains("not spoken to the user"));
    assert_eq!(
        result.log.ranges[0].message_id,
        result_page.fragments()[0].message_id
    );
    assert_eq!(result.log.ranges[0].source_id, id);
    assert!(page.candidate_boundary().is_some());
    let invalid = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async { Ok("{\"observations\":[]}".into()) })
    }));
    assert!(log::observe(&invalid, &page, "").await.is_err());
    let blocked = Summarize::measured(
        Arc::new(|_, _, _, _| Box::pin(async { panic!("budget refusal must not call provider") })),
        Arc::new(|_, _| false),
    );
    assert!(
        log::observe(&blocked, &page, "")
            .await
            .unwrap_err()
            .contains("budget")
    );
    let reread = memory.store.history_ranges(0, None, 10_000).unwrap();
    assert_eq!(
        reread.fragments()[0].message_id,
        page.fragments()[0].message_id
    );
    assert_eq!(
        reread.fragments()[0].char_start,
        page.fragments()[0].char_start
    );
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn migrated_forget_recovery_preserves_job_hold_until_release() {
    let (dir, memory, jobs) = open_pair("migrated-forget-recovery");
    let source = memory
        .record_input("forgotten source", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    set_canonical_profile(&memory, "forgotten", std::slice::from_ref(&source));
    let version = memory.store.read_working_memory().unwrap().row.version;
    jobs.start_for_test("background goal");
    memory.pause_after_forget_intent();
    let result = memory.tools(None).call(json!({"action":"forget","source_ids":[source],"expected_profile":"forgotten","profile":"retained"})).await;
    assert!(result.is_err());
    assert!(jobs.has_incomplete_forget());
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    let jobs = Arc::new(JobStore::open(&dir, clock_at(10000), ExecutionSlots::new()).unwrap());
    let memory = Arc::new(MemoryStore::open(&dir, summarize(), clock_at(10000)).unwrap());
    memory.attach_jobs(jobs.clone());
    assert!(memory.doc.lock().await.forget_recovery_marker);
    assert!(jobs.has_incomplete_forget());
    assert!(memory.store.read_working_memory().is_err());
    let _ = memory
        .forget(
            &json!({"source_ids":["unknown"],"expected_profile":"","profile":""}),
            None,
        )
        .await;
    assert!(!jobs.has_incomplete_forget());
    let row = memory.store.read_working_memory().unwrap().row;
    assert_eq!(row.legacy_profile(), Ok("retained"));
    assert!(row.source_ids.is_empty());
    assert_eq!(row.version, version + 1);
    assert!(!dir.join(TextTarget::Profile.name()).exists());
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn migrated_forget_uses_canonical_refs_and_rejects_stale_capability() {
    let (dir, memory, jobs) = open_pair("migrated-forget-scope");
    let linked = memory
        .record_input("linked", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let unrelated = memory
        .record_input("unrelated", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    set_canonical_profile(&memory, "fact A", std::slice::from_ref(&linked));
    let resource_cap = memory.tools(None);
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let resource: String = conn
        .query_row(
            "SELECT body FROM texts WHERE name='history_resource'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    conn.execute(
        "UPDATE texts SET body='other-resource' WHERE name='history_resource'",
        [],
    )
    .unwrap();
    assert!(
        resource_cap
            .call(json!({"action":"forget","source_ids":[unrelated.clone()],"expected_profile":"","profile":""}))
            .await
            .is_err()
    );
    conn.execute(
        "UPDATE texts SET body=?1 WHERE name='history_resource'",
        [&resource],
    )
    .unwrap();
    let epoch_cap = memory.tools(None);
    conn.execute("INSERT INTO meta(key,value) VALUES ('generation',1) ON CONFLICT(key) DO UPDATE SET value=1", []).unwrap();
    assert!(
        epoch_cap
            .call(json!({"action":"forget","source_ids":[unrelated.clone()],"expected_profile":"","profile":""}))
            .await
            .is_err()
    );
    conn.execute("UPDATE meta SET value=0 WHERE key='generation'", [])
        .unwrap();
    drop(conn);
    let cap = memory.tools(None);
    let a = memory.store.profile_snapshot().unwrap();
    let b = memory
        .store
        .replace_legacy_profile(a.expected, "B", &[], || true)
        .unwrap();
    memory
        .store
        .replace_legacy_profile(b.expected, "fact A", &[], || true)
        .unwrap();
    assert!(
        cap.call(json!({"action":"forget","source_ids":[unrelated.clone()],"expected_profile":"","profile":""}))
            .await
            .is_err()
    );
    let cap = memory.tools(None);
    assert!(
        cap.call(json!({"action":"forget","source_ids":[linked.clone()],"expected_profile":"","profile":""}))
            .await
            .is_err()
    );
    assert!(
        cap.call(json!({"action":"forget","source_ids":[unrelated.clone()],"expected_profile":"fact A","profile":"fact A"}))
            .await
            .is_ok()
    );
    let row = memory.store.read_working_memory().unwrap().row;
    assert_eq!(row.legacy_profile(), Ok("fact A"));
    assert_eq!(row.source_ids, vec![linked]);
    assert!(
        !memory
            .doc
            .lock()
            .await
            .sources
            .iter()
            .any(|source| source.id == unrelated)
    );
    assert!(!dir.join(TextTarget::Profile.name()).exists());
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn migrated_forget_replaces_facts_and_preserves_unrelated_source() {
    let (dir, memory, jobs) = open_pair("migrated-forget-facts");
    let first = memory
        .record_input("forget me", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let other = memory
        .record_input("keep me", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    set_canonical_profile(&memory, "old fact", std::slice::from_ref(&first));
    let result = memory.tools(None).call(json!({"action":"forget","source_ids":[first],"expected_profile":"old fact","profile":"new fact"})).await;
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(memory.store.profile_snapshot().unwrap().text, "new fact");
    assert!(
        memory
            .doc
            .lock()
            .await
            .sources
            .iter()
            .any(|source| source.id == other)
    );
    assert!(!dir.join(TextTarget::Profile.name()).exists());
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn migrated_profile_refresh_captures_only_matching_snapshot() {
    let (dir, memory, jobs) = open_pair("migrated-refresh");
    set_canonical_profile(&memory, "old", &[]);
    let tasks = Arc::new(
        crate::tasks::TaskStore::open(&dir, clock_at(9000), ExecutionSlots::new()).unwrap(),
    );
    let turns = Arc::new(crate::TurnSlot::new());
    let view = turns.prepare(1, memory.view("").await, memory.clone(), tasks.clone());
    let old = memory.store.profile_snapshot().unwrap();
    memory
        .store
        .replace_legacy_profile(old.expected, "refreshed", &[], || true)
        .unwrap();
    assert!(view.writer().refresh_profile("old", "invented").is_err());
    view.writer().refresh_profile("old", "refreshed").unwrap();
    assert_eq!(
        view.write(TextTarget::Profile, "after refresh"),
        crate::WriteOutcome::Staged
    );
    assert!(
        view.writer()
            .refresh_profile("refreshed", "refreshed")
            .is_err()
    );
    turns
        .take(1)
        .unwrap()
        .commit_background(&memory, &tasks)
        .unwrap();
    assert_eq!(
        memory.store.profile_snapshot().unwrap().text,
        "after refresh"
    );
    assert!(!dir.join(TextTarget::Profile.name()).exists());
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    drop(tasks);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn migrated_background_rejects_missing_source_resource_and_cancelled_owner() {
    let (dir, memory, jobs) = open_pair("migrated-background-guards");
    set_canonical_profile(&memory, "old", &[]);
    let unscoped = Arc::new(crate::TurnSlot::new());
    unscoped.begin(
        0,
        String::new(),
        "old".into(),
        Default::default(),
        memory.epoch(),
    );
    unscoped.stage_text(0, TextTarget::Profile, "unscoped".into());
    let mut old_pending = unscoped.take(0).unwrap();
    assert!(
        memory
            .commit_playback_at(old_pending.memory_epoch, None, &mut old_pending.texts, None)
            .await
            .is_err()
    );
    assert_eq!(memory.store.profile_snapshot().unwrap().text, "old");
    let tasks = Arc::new(
        crate::tasks::TaskStore::open(&dir, clock_at(9000), ExecutionSlots::new()).unwrap(),
    );
    let turns = Arc::new(crate::TurnSlot::new());
    let view = turns.prepare(1, memory.view("").await, memory.clone(), tasks.clone());
    turns.set_source(1, "source-missing".into());
    assert_eq!(
        view.write(TextTarget::Profile, "bad source"),
        crate::WriteOutcome::Staged
    );
    assert!(
        turns
            .take(1)
            .unwrap()
            .commit_background(&memory, &tasks)
            .is_err()
    );
    assert_eq!(memory.store.profile_snapshot().unwrap().text, "old");
    let turns = Arc::new(crate::TurnSlot::new());
    let view = turns.prepare(2, memory.view("").await, memory.clone(), tasks.clone());
    assert_eq!(
        view.write(TextTarget::Profile, "wrong resource"),
        crate::WriteOutcome::Staged
    );
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    conn.execute(
        "UPDATE texts SET body='other-resource' WHERE name='history_resource'",
        [],
    )
    .unwrap();
    assert!(
        turns
            .take(2)
            .unwrap()
            .commit_background(&memory, &tasks)
            .is_err()
    );
    assert_eq!(memory.store.profile_snapshot().unwrap().text, "old");
    let turns = Arc::new(crate::TurnSlot::new());
    let view = turns.prepare(3, memory.view("").await, memory.clone(), tasks.clone());
    assert_eq!(
        view.write(TextTarget::Profile, "cancelled"),
        crate::WriteOutcome::Staged
    );
    turns.cancel_older_than(4);
    assert!(turns.take(3).is_none());
    assert_eq!(
        view.write(TextTarget::Profile, "late"),
        crate::WriteOutcome::Stale
    );
    assert_eq!(memory.store.profile_snapshot().unwrap().text, "old");
    let turns = Arc::new(crate::TurnSlot::new());
    let view = turns.prepare(4, memory.view("").await, memory.clone(), tasks.clone());
    assert_eq!(
        view.write(TextTarget::Profile, "stale epoch"),
        crate::WriteOutcome::Staged
    );
    conn.execute("INSERT INTO meta(key,value) VALUES ('generation',1) ON CONFLICT(key) DO UPDATE SET value=1", []).unwrap();
    assert!(
        turns
            .take(4)
            .unwrap()
            .commit_background(&memory, &tasks)
            .is_err()
    );
    conn.execute("UPDATE meta SET value=0 WHERE key='generation'", [])
        .unwrap();
    assert_eq!(memory.store.profile_snapshot().unwrap().text, "old");
    let gate = Arc::new(crate::turn::TurnGate::new());
    let turns = Arc::new(crate::TurnSlot::foreground(gate.clone()));
    let view = turns.prepare(0, memory.view("").await, memory.clone(), tasks.clone());
    assert_eq!(
        view.write(TextTarget::Profile, "retired"),
        crate::WriteOutcome::Staged
    );
    let mut pending = turns.take(0).unwrap();
    gate.retire();
    memory
        .commit_playback_at(
            pending.memory_epoch,
            None,
            &mut pending.texts,
            Some((&gate, 0)),
        )
        .await
        .unwrap();
    assert_eq!(memory.store.profile_snapshot().unwrap().text, "old");
    assert!(!dir.join(TextTarget::Profile.name()).exists());
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    drop(tasks);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn migrated_profile_stale_aba_preserves_confirmed_source_and_native_replacement() {
    let (dir, memory, jobs) = open_pair("migrated-aba");
    set_canonical_profile(&memory, "old", &[]);
    let tasks = Arc::new(
        crate::tasks::TaskStore::open(&dir, clock_at(9000), ExecutionSlots::new()).unwrap(),
    );
    let source = memory
        .record_input("input", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let turns = Arc::new(crate::TurnSlot::new());
    let view = turns.prepare(1, memory.view("").await, memory.clone(), tasks.clone());
    turns.set_source(1, source.clone());
    assert_eq!(
        view.write(TextTarget::Profile, "stale"),
        crate::WriteOutcome::Staged
    );
    let a = memory.store.profile_snapshot().unwrap();
    let b = memory
        .store
        .replace_legacy_profile(a.expected, "B", &[], || true)
        .unwrap();
    memory
        .store
        .replace_legacy_profile(b.expected, "old", &[], || true)
        .unwrap();
    let mut pending = turns.take(1).unwrap();
    assert!(
        memory
            .commit_playback_at(
                pending.memory_epoch,
                Some(&source),
                &mut pending.texts,
                None
            )
            .await
            .is_err()
    );
    assert_eq!(memory.store.profile_snapshot().unwrap().text, "old");
    let doc = memory.doc.lock().await;
    assert_eq!(
        doc.sources.iter().find(|s| s.id == source).unwrap().state,
        SourceState::Completed
    );
    assert!(doc.profile_commit.is_none());
    drop(doc);
    assert_eq!(
        view.write(TextTarget::Profile, "late"),
        crate::WriteOutcome::Stale
    );
    let turns = Arc::new(crate::TurnSlot::new());
    let view = turns.prepare(2, memory.view("").await, memory.clone(), tasks.clone());
    assert_eq!(
        view.write(TextTarget::Profile, "stale native"),
        crate::WriteOutcome::Staged
    );
    let wm = memory.store.read_working_memory().unwrap();
    memory
        .store
        .replace_working_memory(
            working_memory::WorkingMemoryExpectation {
                version: wm.row.version,
                epoch: wm.epoch,
            },
            "new complete WM".into(),
            &[],
            || true,
        )
        .unwrap();
    assert_eq!(
        view.write(TextTarget::Profile, &"x".repeat(crate::TEXT_CHAR_LIMIT + 1)),
        crate::WriteOutcome::Stale
    );
    let mut pending = turns.take(2).unwrap();
    assert!(
        memory
            .commit_playback_at(pending.memory_epoch, None, &mut pending.texts, None)
            .await
            .is_err()
    );
    assert_eq!(
        memory.store.read_working_memory().unwrap().row.markdown,
        "new complete WM"
    );
    assert!(!dir.join(TextTarget::Profile.name()).exists());
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    drop(tasks);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn migrated_profile_staging_ack_and_background_save_facts() {
    let (dir, memory, jobs) = open_pair("migrated-staging");
    set_canonical_profile(&memory, "old", &[]);
    let tasks = Arc::new(
        crate::tasks::TaskStore::open(&dir, clock_at(9000), ExecutionSlots::new()).unwrap(),
    );
    let source = memory
        .record_input("input", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let turns = Arc::new(crate::TurnSlot::new());
    let view = turns.prepare(1, memory.view("").await, memory.clone(), tasks.clone());
    turns.set_source(1, source.clone());
    assert_eq!(
        view.write(TextTarget::Profile, "foreground"),
        crate::WriteOutcome::Staged
    );
    assert_eq!(memory.store.profile_snapshot().unwrap().text, "old");
    let mut pending = turns.take(1).unwrap();
    memory
        .commit_playback_at(
            pending.memory_epoch,
            pending.source_id.as_deref(),
            &mut pending.texts,
            None,
        )
        .await
        .unwrap();
    assert_eq!(memory.store.profile_snapshot().unwrap().text, "foreground");
    assert!(!dir.join(TextTarget::Profile.name()).exists());
    let parent = memory
        .record_input("background parent", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let execution = memory
        .execution_history(
            ExecutionOrigin::Job {
                id: "job-real".into(),
                parent_source_id: Some(parent.clone()),
            },
            memory.epoch(),
        )
        .await
        .unwrap();
    let execution_source = execution.source_id().unwrap().to_owned();
    let turns = Arc::new(crate::TurnSlot::new());
    let view = turns.prepare(2, memory.view("").await, memory.clone(), tasks.clone());
    turns.set_source(2, execution_source.clone());
    assert_eq!(
        view.write(TextTarget::Profile, "background"),
        crate::WriteOutcome::Staged
    );
    turns
        .take(2)
        .unwrap()
        .commit_background(&memory, &tasks)
        .unwrap();
    let snapshot = memory.store.read_working_memory().unwrap();
    assert_eq!(snapshot.row.legacy_profile().unwrap(), "background");
    assert!(snapshot.row.source_ids.contains(&execution_source));
    let cap = memory.tools(None);
    assert!(
        cap.call(json!({"action":"forget","source_ids":[parent.clone()],"expected_profile":"","profile":""}))
            .await
            .is_err()
    );
    cap.call(json!({"action":"forget","source_ids":[parent.clone()],"expected_profile":"background","profile":"foreground"})).await.unwrap();
    let row = memory.store.read_working_memory().unwrap().row;
    assert_eq!(row.legacy_profile(), Ok("foreground"));
    assert!(!row.source_ids.contains(&execution_source));
    assert!(row.source_ids.contains(&source));
    let doc = memory.doc.lock().await;
    assert!(
        !doc.sources
            .iter()
            .any(|item| item.id == parent || item.id == execution_source)
    );
    assert!(doc.sources.iter().any(|item| item.id == source));
    drop(doc);
    assert!(!dir.join(TextTarget::Profile.name()).exists());
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    drop(tasks);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn profile_view_reads_facts_and_keeps_unmapped_native_memory_available() {
    let (dir, memory, jobs) = open_pair("migrated-profile-view");
    set_canonical_profile(&memory, "raw facts\n", &[]);
    let view = memory.view("").await;
    assert_eq!(view.profile, "raw facts\n");
    assert!(view.error.is_none());
    assert!(!dir.join(TextTarget::Profile.name()).exists());
    let snapshot = memory.store.read_working_memory().unwrap();
    memory
        .store
        .replace_working_memory(
            working_memory::WorkingMemoryExpectation {
                version: snapshot.row.version,
                epoch: snapshot.epoch,
            },
            "native".into(),
            &[],
            || true,
        )
        .unwrap();
    assert!(memory.checked_contents(TextTarget::Profile).is_err());
    let view = memory.view("").await;
    assert!(view.error.is_none());
    assert!(view.profile.is_empty());
    assert_eq!(
        memory.store.read_working_memory().unwrap().row.markdown,
        "native"
    );
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

/// The formal message reader must share the same selected-source deletion,
/// epoch fence and cross-store recovery as 原话 recall.
#[tokio::test]
async fn history_forget_removes_only_selected_sources_and_rejects_late_confirmations() {
    let (dir, memory, jobs) = open_pair("history-forget-scope");
    let first = memory
        .record_input("给植物起名小绿", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let second = memory
        .record_input("明天继续讲小狐狸", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let old_epoch = memory.epoch();
    memory
        .record_confirmed(&ConfirmedFragment {
            epoch: old_epoch,
            source_id: first.clone(),
            playback_id: 1,
            text: "这是小绿。".into(),
            jobs: Vec::new(),
            failure_notice: false,
        })
        .await
        .unwrap();
    let before = memory
        .call(json!({"action":"history","limit":1}), None)
        .await
        .unwrap();
    let removed = memory
        .call(
            json!({"action":"forget","source_ids":[first],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .unwrap();
    assert!(removed["memory_epoch"].as_u64().unwrap() > old_epoch);
    let stale = memory
        .call(
            json!({"action":"history","after":before["next_after"]}),
            None,
        )
        .await;
    assert!(stale.unwrap_err().contains("changed"));
    memory
        .record_confirmed(&ConfirmedFragment {
            epoch: old_epoch,
            source_id: first.clone(),
            playback_id: 2,
            text: "旧确认不能带回小绿。".into(),
            jobs: Vec::new(),
            failure_notice: false,
        })
        .await
        .unwrap();
    let saved = memory
        .call(json!({"action":"history"}), None)
        .await
        .unwrap();
    assert_eq!(saved["messages"].as_array().unwrap().len(), 1);
    assert_eq!(saved["messages"][0]["source_id"], second);
    assert!(!saved.to_string().contains("小绿"));
    let recalled = memory
        .call(json!({"action":"recall","query":"小狐狸"}), None)
        .await
        .unwrap();
    assert_eq!(recalled["total_matches"], 1);
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn history_pending_deletion_is_unreadable_until_restart_recovers_the_intent() {
    let (dir, memory, jobs) = open_pair("history-pending-delete");
    let deleted = memory
        .record_input("需要删除的代号是松果", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let survivor = memory
        .record_input("无关的故事要保留", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let connection = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER reject_history_deletion BEFORE DELETE ON sources
             BEGIN SELECT RAISE(ABORT, 'deletion temporarily unavailable'); END;",
        )
        .unwrap();
    let failed = memory
        .call(
            json!({"action":"forget","source_ids":[deleted],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .unwrap_err();
    assert!(failed.contains("pending"), "{failed}");
    assert!(jobs.has_incomplete_forget());
    let hidden = memory.call(json!({"action":"history"}), None).await;
    assert!(
        hidden
            .unwrap_err()
            .contains("deletion temporarily unavailable")
    );
    assert!(
        jobs.has_incomplete_forget(),
        "a reader must not release Job dispatch"
    );
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    connection
        .execute_batch("DROP TRIGGER reject_history_deletion")
        .unwrap();
    drop(connection);
    let recovered = Arc::new(MemoryStore::open(&dir, summarize(), clock_at(9_000)).unwrap());
    let reopened_jobs =
        Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    recovered.attach_jobs(Arc::clone(&reopened_jobs));
    let history = recovered
        .call(json!({"action":"history"}), None)
        .await
        .unwrap();
    assert_eq!(history["messages"].as_array().unwrap().len(), 1);
    assert_eq!(history["messages"][0]["source_id"], survivor);
    assert!(!history.to_string().contains("松果"));
    assert!(
        reopened_jobs.has_incomplete_forget(),
        "history recovery does not qualify paired release"
    );
    recovered.quiesce().await;
    drop(recovered);
    drop(reopened_jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn forget_replaces_full_working_memory_and_preserves_unrelated_columns() {
    let (dir, memory, _jobs) = open_pair("forget-full-markdown");
    let source = memory
        .record_input("private source", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let initial = memory.store.read_working_memory().unwrap();
    let old = "# User Information\n- **Goals**: private goal\n- **Events**: private event\n- **Facts**: private fact\n- **Projects**: private project\n- **Interests**: music\n";
    let saved = memory
        .store
        .replace_working_memory(
            working_memory::WorkingMemoryExpectation {
                version: initial.row.version,
                epoch: initial.epoch,
            },
            old.into(),
            std::slice::from_ref(&source),
            || true,
        )
        .unwrap();
    let tools = memory.tools(None);
    let visible = tools
        .call(json!({"action":"working_memory"}))
        .await
        .unwrap();
    assert_eq!(visible["markdown"], old);
    assert_eq!(visible["working_memory_version"], saved.row.version);
    assert_eq!(visible["memory_epoch"], saved.epoch);
    assert_eq!(visible["working_memory_resource"], saved.resource);
    let replacement = "# User Information\n- **Goals**:\n- **Events**:\n- **Facts**:\n- **Projects**:\n- **Interests**: music\n";
    tools.call(json!({"action":"forget", "source_ids":[source], "expected_markdown":old, "replacement_markdown":replacement, "working_memory_version":saved.row.version, "memory_epoch":saved.epoch, "working_memory_resource":saved.resource})).await.unwrap();
    let after = memory.store.read_working_memory().unwrap();
    assert_eq!(after.row.markdown, replacement);
    assert_eq!(after.row.version, saved.row.version + 1);
    assert!(after.row.source_ids.is_empty());
    drop(memory);
    let reopened = MemoryStore::open(&dir, summarize(), clock_at(9000)).unwrap();
    assert_eq!(
        reopened.store.read_working_memory().unwrap().row.markdown,
        replacement
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn forget_full_markdown_rejects_stale_snapshot_without_invalidating_jobs() {
    let (dir, memory, jobs) = open_pair("forget-full-stale");
    let source = memory
        .record_input("stale source", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let initial = memory.store.read_working_memory().unwrap();
    let updated = memory
        .store
        .replace_working_memory(
            working_memory::WorkingMemoryExpectation {
                version: initial.row.version,
                epoch: initial.epoch,
            },
            "new native document".into(),
            std::slice::from_ref(&source),
            || true,
        )
        .unwrap();
    let result = memory.forget(&json!({"source_ids":[source], "expected_markdown":initial.row.markdown, "replacement_markdown":"", "working_memory_version":initial.row.version, "memory_epoch":initial.epoch, "working_memory_resource":initial.resource}), None).await;
    assert!(result.is_err());
    assert!(!jobs.has_incomplete_forget());
    assert_eq!(memory.store.read_working_memory().unwrap(), updated);
    let wrong_resource = memory.forget(&json!({"source_ids":[source], "expected_markdown":updated.row.markdown, "replacement_markdown":"", "working_memory_version":updated.row.version, "memory_epoch":updated.epoch, "working_memory_resource":"different-resource"}), None).await;
    assert!(wrong_resource.is_err());
    assert!(!jobs.has_incomplete_forget());
    assert_eq!(memory.store.read_working_memory().unwrap(), updated);
    assert_eq!(
        memory
            .call(json!({"action":"recall","query":"stale source"}), None)
            .await
            .unwrap()["total_matches"],
        1
    );
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn forget_full_markdown_rejects_retired_tool_snapshot() {
    let (dir, memory, jobs) = open_pair("forget-full-old-handle");
    let source = memory
        .record_input("old handle source", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let old_handle = memory.tools(None);
    let initial = memory.store.read_working_memory().unwrap();
    let updated = memory
        .store
        .replace_working_memory(
            working_memory::WorkingMemoryExpectation {
                version: initial.row.version,
                epoch: initial.epoch,
            },
            "new native content".into(),
            std::slice::from_ref(&source),
            || true,
        )
        .unwrap();
    let result = old_handle.call(json!({"action":"forget", "source_ids":[source], "expected_markdown":updated.row.markdown, "replacement_markdown":"", "working_memory_version":updated.row.version, "memory_epoch":updated.epoch, "working_memory_resource":updated.resource})).await;
    assert!(
        result.is_err(),
        "the old tool scope cannot use a newer snapshot"
    );
    assert!(!jobs.has_incomplete_forget());
    assert_eq!(memory.store.read_working_memory().unwrap(), updated);
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forget_full_markdown_rejects_native_update_after_job_invalidation() {
    let (dir, memory, jobs) = open_pair("forget-full-race");
    let source = memory
        .record_input("race source", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let initial = memory.store.read_working_memory().unwrap();
    let (entered, resume) = memory.pause_after_job_invalidation();
    let args = json!({"source_ids":[source], "expected_markdown":initial.row.markdown, "replacement_markdown":"replacement", "working_memory_version":initial.row.version, "memory_epoch":initial.epoch, "working_memory_resource":initial.resource});
    let task = {
        let memory = memory.clone();
        tokio::spawn(async move { memory.forget(&args, None).await })
    };
    entered
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    let other = Store::open(&dir).unwrap();
    let updated = other
        .replace_working_memory(
            working_memory::WorkingMemoryExpectation {
                version: initial.row.version,
                epoch: initial.epoch,
            },
            "concurrent native update".into(),
            &[],
            || true,
        )
        .unwrap();
    resume.send(()).unwrap();
    let failure = task.await.unwrap().unwrap_err();
    assert!(failure.contains("old text was not deleted"), "{failure}");
    assert!(jobs.has_incomplete_forget());
    assert_eq!(other.read_working_memory().unwrap(), updated);
    assert!(
        memory
            .doc
            .lock()
            .await
            .sources
            .iter()
            .any(|s| s.id == source)
    );
    memory.quiesce().await;
    drop(other);
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn forget_full_markdown_recovers_after_intent_before_releasing_jobs() {
    let (dir, memory, jobs) = open_pair("forget-full-restart");
    let source = memory
        .record_input("private restart source", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let initial = memory.store.read_working_memory().unwrap();
    let saved = memory
        .store
        .replace_working_memory(
            working_memory::WorkingMemoryExpectation {
                version: initial.row.version,
                epoch: initial.epoch,
            },
            "Goals: private\nProjects: keep".into(),
            std::slice::from_ref(&source),
            || true,
        )
        .unwrap();
    memory.pause_after_forget_intent.store(1, Ordering::SeqCst);
    let result = memory.forget(&json!({"source_ids":[source], "expected_markdown":saved.row.markdown, "replacement_markdown":"Goals:\nProjects: keep", "working_memory_version":saved.row.version, "memory_epoch":saved.epoch, "working_memory_resource":saved.resource}), None).await;
    assert!(result.is_err());
    assert!(jobs.has_incomplete_forget());
    assert!(memory.store.read_working_memory().is_err());
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    let memory = Arc::new(MemoryStore::open(&dir, summarize(), clock_at(9000)).unwrap());
    assert!(memory.doc.lock().await.forget_recovery_marker);
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(jobs.clone());
    assert!(jobs.has_incomplete_forget());
    assert!(memory.store.read_working_memory().is_err());
    let tools = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 1,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();
    assert!(
        tools
            .call(json!({"action":"start", "goal":"new job"}))
            .await
            .is_err()
    );
    memory.recover_attached_forget().await.unwrap();
    assert!(!jobs.has_incomplete_forget());
    assert!(
        tools
            .call(json!({"action":"start", "goal":"new job"}))
            .await
            .is_ok()
    );
    let after = memory.store.read_working_memory().unwrap();
    assert_eq!(after.row.markdown, "Goals:\nProjects: keep");
    assert!(after.row.source_ids.is_empty());
    assert_eq!(after.row.version, saved.row.version + 1);
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn forget_profile_refuses_other_columns_that_might_contain_the_fact() {
    let (dir, memory, jobs) = open_pair("forget-profile-ambiguous-columns");
    let source = memory
        .record_input("private fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    set_canonical_profile(&memory, "private fact", std::slice::from_ref(&source));
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let encoded: String = conn
        .query_row(
            "SELECT body FROM texts WHERE name='working_memory'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let mut wm: working_memory::WorkingMemoryRow = serde_json::from_str(&encoded).unwrap();
    wm.markdown = wm
        .markdown
        .replace("- **Projects**:", "- **Projects**: private fact");
    wm.legacy_facts.as_mut().unwrap().hash =
        blake3::hash(wm.markdown.as_bytes()).to_hex().to_string();
    conn.execute(
        "UPDATE texts SET body=?1 WHERE name='working_memory'",
        [serde_json::to_string(&wm).unwrap()],
    )
    .unwrap();
    drop(conn);
    let result = memory
        .forget(
            &json!({"source_ids":[source], "expected_profile":"private fact", "profile":""}),
            None,
        )
        .await;
    assert!(result.is_err());
    assert!(!jobs.has_incomplete_forget());
    assert_eq!(
        memory.store.read_working_memory().unwrap().row.markdown,
        wm.markdown
    );
    assert_eq!(
        memory
            .call(json!({"action":"recall","query":"private fact"}), None)
            .await
            .unwrap()["total_matches"],
        1
    );
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn forget_refuses_missing_or_incomplete_replacement_before_invalidation() {
    let (dir, memory, jobs) = open_pair("forget-missing-replacement");
    let source = memory
        .record_input("still present", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    for request in [
        json!({"source_ids":[source]}),
        json!({"source_ids":[source],"expected_markdown":"x","replacement_markdown":""}),
        json!({"source_ids":[source],"expected_profile":"","profile":"","expected_markdown":"x"}),
    ] {
        assert!(memory.forget(&request, None).await.is_err());
        assert!(!jobs.has_incomplete_forget());
    }
    assert_eq!(
        memory
            .call(json!({"action":"recall","query":"still present"}), None)
            .await
            .unwrap()["total_matches"],
        1
    );
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn forget_rejects_malformed_profile_fields_before_deleting_source() {
    let (dir, memory, jobs) = open_pair("forget-malformed-profile");
    let source = memory
        .record_input("retain source", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    for fields in [
        json!({"source_ids":[source], "expected_profile": 42, "profile": null}),
        json!({"source_ids":[source], "expected_profile": null, "profile": null}),
        json!({"source_ids":[source], "expected_profile": ""}),
        json!({"source_ids":[source], "profile": ""}),
    ] {
        let result = memory.forget(&fields, None).await;
        assert!(
            result.is_err(),
            "malformed compatibility fields must be rejected"
        );
    }
    let recalled = memory
        .call(json!({"action":"recall", "query":"retain source"}), None)
        .await
        .unwrap();
    assert_eq!(recalled["total_matches"], 1);
    assert!(!jobs.has_incomplete_forget());
    memory.quiesce().await;
    fs::remove_dir_all(dir).unwrap();
}

/// The deletion rename is visible, but neither its directory sync nor the
/// profile replacement has completed. A paired Job must not be admitted.
#[tokio::test]
async fn uncertain_forget_deletion_keeps_dispatch_closed_until_profile_recovery() {
    let (dir, memory, jobs) = open_pair("forget-deletion-unsynced");
    let source = memory
        .record_input("需要遗忘的原话", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    set_canonical_profile(&memory, "旧信息；无关信息", std::slice::from_ref(&source));
    let tools = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 1,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();
    tools
        .call(json!({"action":"start","goal":"旧目标"}))
        .await
        .unwrap();
    let syncs = Arc::new(AtomicU64::new(0));
    let attempts = Arc::clone(&syncs);
    memory.store.set_before_sync(Some(Arc::new(move |_| {
        // The checked WM snapshot syncs before the authorized intent; fail
        // only after both that check and the intent have synced.
        if attempts.fetch_add(1, Ordering::SeqCst) >= 2 {
            Err(std::io::Error::other("deletion directory sync unavailable"))
        } else {
            Ok(())
        }
    })));
    let failed = memory
        .forget(&json!({"source_ids":[source],"expected_profile":"旧信息；无关信息","profile":"无关信息"}), None)
        .await
        .expect_err("uncertain deletion is not success");
    assert!(failed.contains("memory persistence failed"), "{failed}");
    assert!(memory.checked_contents(TextTarget::Profile).is_err());
    let admission = tools.call(json!({"action":"start","goal":"新目标"})).await;
    let history = memory.call(json!({"action":"history"}), None).await;
    // Remove the fault before assertions/cleanup, including on the RED run.
    memory.store.set_before_sync(None);
    assert!(
        history.is_err(),
        "unsynced deletion must not expose a message snapshot"
    );
    assert!(
        admission.is_err(),
        "uncertain deletion reopened dispatch: {admission:?}"
    );

    // Retry finishes this deletion, never reinterprets the now-stale source.
    let retry = memory
        .forget(
            &json!({"source_ids":[source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .unwrap_err();
    assert!(
        retry.contains("previous memory forget was recovered"),
        "{retry}"
    );
    let retry = memory
        .forget(
            &json!({"source_ids":[source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .unwrap_err();
    assert!(retry.contains("unknown source ID"), "{retry}");
    assert_eq!(
        memory.checked_contents(TextTarget::Profile).unwrap(),
        "无关信息"
    );
    assert!(!dir.join("档案").exists());
    let recalled = memory
        .call(json!({"action":"recall","query":"需要遗忘的原话"}), None)
        .await
        .unwrap();
    assert_eq!(recalled["total_matches"], 0);
    tools
        .call(json!({"action":"start","goal":"恢复后的新目标"}))
        .await
        .unwrap();
    memory.quiesce().await;
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn proof_repeated_finish_must_not_report_unsynced_memory_as_saved() {
    let (dir, memory, jobs) = open_pair("proof-repeated-finish");
    let source = memory
        .record_input("请保留这句话", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let attempts = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&attempts);
    memory.store.set_before_sync(Some(Arc::new(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        Err(std::io::Error::other("directory sync is still unavailable"))
    })));
    let first = memory
        .finish_source(&source, SourceState::Interrupted)
        .await;
    assert!(
        first.is_err(),
        "the first finish must expose its failed sync"
    );
    let second = memory
        .finish_source(&source, SourceState::Interrupted)
        .await;
    let sync_attempts = attempts.load(Ordering::SeqCst);
    let still_pending = memory.store.has_pending();
    memory.store.set_before_sync(None);
    let recovered = memory
        .finish_source(&source, SourceState::Interrupted)
        .await;
    let pending_after_recovery = memory.store.has_pending();
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
    assert!(
        second.is_err(),
        "finish_source reported {second:?} while directory sync still fails; attempts={sync_attempts}, pending={still_pending}"
    );
    assert!(
        recovered.is_ok(),
        "the same finish succeeds after sync recovers"
    );
    assert!(
        !pending_after_recovery,
        "success means the earlier write is now durable"
    );
}

#[tokio::test]
async fn confirmed_identity_retry_requires_sync_and_preserves_identical_distinct_sentences() {
    let (dir, memory, _jobs) = open_pair("confirmed-visible-sync");
    let source = memory
        .record_input("保留两句相同原话", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let mut fact = ConfirmedFragment {
        epoch: memory.epoch(),
        source_id: source.clone(),
        playback_id: 1,
        text: "好的。".into(),
        jobs: Vec::new(),
        failure_notice: false,
    };
    memory.store.set_before_sync(Some(Arc::new(|_| {
        Err(std::io::Error::other("heard directory sync unavailable"))
    })));
    for _ in 0..3 {
        assert!(
            memory.record_confirmed(&fact).await.is_err(),
            "a visible identical fact is not yet durable"
        );
    }
    memory.store.set_before_sync(None);
    memory.record_confirmed(&fact).await.unwrap();
    memory.record_confirmed(&fact).await.unwrap();
    fact.playback_id = 2;
    memory.record_confirmed(&fact).await.unwrap();
    memory.record_confirmed(&fact).await.unwrap();
    let doc = memory.doc.lock().await;
    assert_eq!(doc.sources[0].reply, "好的。好的。");
    assert_eq!(doc.sources[0].segments.len(), 2);
    drop(doc);
    memory.quiesce().await;
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn final_completion_retries_visible_sync_failure_before_committing_staged_texts() {
    let (dir, memory, _jobs) = open_pair("final-visible-sync");
    let gate = crate::turn::TurnGate::new();
    let source = memory
        .record_input("正常完成后修改", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let turns = Arc::new(crate::TurnSlot::new());
    let tasks = Arc::new(
        crate::tasks::TaskStore::open(&dir, clock_at(9000), ExecutionSlots::new()).unwrap(),
    );
    let view = turns.prepare(0, memory.view("").await, memory.clone(), tasks);
    assert_eq!(
        view.write(TextTarget::Persona, "确认后的人格"),
        crate::WriteOutcome::Staged
    );
    assert_eq!(
        view.write(TextTarget::Profile, "确认后的档案"),
        crate::WriteOutcome::Staged
    );
    let mut pending = turns.take(0).unwrap();
    memory.store.set_before_sync(Some(Arc::new(|_| {
        Err(std::io::Error::other(
            "completion directory sync unavailable",
        ))
    })));
    for _ in 0..3 {
        assert!(
            memory
                .commit_playback_at(memory.epoch(), Some(&source), &mut pending.texts, None)
                .await
                .is_err()
        );
        assert!(memory.store.has_pending());
        assert!(!dir.join("人格").exists());
        assert!(!dir.join("档案").exists());
    }
    let visible = stored_document(&dir);
    assert_eq!(visible["sources"][0]["state"], "completed");
    memory.store.set_before_sync(None);
    memory
        .commit_playback_at(memory.epoch(), Some(&source), &mut pending.texts, None)
        .await
        .unwrap();
    assert!(!memory.store.has_pending());
    assert_eq!(
        fs::read_to_string(dir.join("人格")).unwrap(),
        "确认后的人格"
    );
    assert_eq!(
        memory.checked_contents(TextTarget::Profile).unwrap(),
        "确认后的档案"
    );
    assert!(!dir.join("档案").exists());
    fs::write(dir.join("人格"), "后来人工修改").unwrap();
    memory
        .commit_playback_at(memory.epoch(), Some(&source), &mut pending.texts, None)
        .await
        .unwrap();
    assert_eq!(
        fs::read_to_string(dir.join("人格")).unwrap(),
        "后来人工修改"
    );
    memory.quiesce().await;
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn a_visible_input_survives_sync_failure_and_the_next_input() {
    let (dir, memory, _jobs) = open_pair("visible-input");
    memory.store.set_before_sync(Some(Arc::new(|_| {
        Err(std::io::Error::other("directory sync unavailable"))
    })));
    let gate = crate::turn::TurnGate::new();
    assert!(memory.record_input("第一句原话", &gate, 0).await.is_err());
    assert!(memory.view("原话").await.error.is_some());
    memory.store.set_before_sync(None);
    memory.record_input("第二句原话", &gate, 0).await.unwrap();
    let view = memory.view("原话").await;
    assert!(view.error.is_none());
    assert_eq!(history_texts(&view, "user"), ["第一句原话", "第二句原话"]);
    memory.quiesce().await;
    drop(memory);
    let reopened = Arc::new(MemoryStore::open(&dir, summarize(), clock_at(9_000)).unwrap());
    let view = reopened.view("原话").await;
    assert_eq!(history_texts(&view, "user"), ["第一句原话", "第二句原话"]);
    reopened.quiesce().await;
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn forget_and_finish_serialize_without_memory_jobs_lock_inversion() {
    const HEARD: &str = "帮我查明天上海到北京的航班";
    const GOAL: &str = "查询明天上海到北京的航班";
    let (dir, memory, jobs) = open_pair("forget-finish-lock-order");
    let source = memory
        .record_input(HEARD, &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .expect("source");
    jobs.start_running_for_test(GOAL);
    let tasks =
        crate::tasks::TaskStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap();
    let turns = crate::TurnSlot::new();
    turns.begin(
        1,
        String::new(),
        String::new(),
        Default::default(),
        memory.epoch(),
    );
    turns.stage_text(1, crate::TextTarget::Profile, "仅由旧任务暂存".into());
    let pending = turns.take(1);

    let (reached_invalidation, resume_forget) = memory.pause_after_job_invalidation();
    let forgetting = {
        let memory = Arc::clone(&memory);
        tokio::spawn(async move {
            memory
                .forget(
                    &json!({"source_ids":[source],"expected_profile":"","profile":""}),
                    None,
                )
                .await
        })
    };
    reached_invalidation
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("forget is paused after invalidation while holding its commit gate");

    // Poll finish until it waits at the same gate. Resuming forget then
    // proves it can release memory locks without a jobs.state cycle.
    let finish = jobs.finish("job-1", Ok(("旧结果".into(), pending)), &memory, &tasks);
    tokio::pin!(finish);
    tokio::select! {
        biased;
        _ = &mut finish => panic!("finish must wait behind the forget commit gate"),
        _ = tokio::task::yield_now() => {},
    }
    resume_forget.send(()).unwrap();
    forgetting
        .await
        .unwrap()
        .expect("the memory forget completes");
    finish.await;

    let listed = jobs.list_for_test();
    assert_eq!(listed[0]["forgotten"], true, "{listed}");
    assert_eq!(listed[0]["status"], "cancelled", "{listed}");
    assert!(
        !dir.join("档案").exists(),
        "finish must not commit a local change after forget invalidates the job"
    );
    let _ = fs::remove_dir_all(&dir);
}

/// Jobs already invalidated, memory text not yet deleted: the crash window
/// between the two files. Opening again must not hand the old 听写, 应答 or
/// job goal back through recall, the next prompt, or a job query.
#[tokio::test]
async fn restart_after_persisted_job_invalidation_does_not_recall_undeleted_text() {
    const HEARD: &str = "帮我查明天上海到北京的航班";
    const REPLY: &str = "记下了，明天上午十点有一班 CA1234。";
    const GOAL: &str = "查询明天上海到北京的航班";
    const RESULT: &str = "明天上午十点有一班 CA1234。";

    let (dir, memory, jobs) = open_pair("forget-crash");
    let source = memory
        .record_input(HEARD, &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .expect("the source is recorded");
    memory
        .append_segment(memory.epoch(), &source, REPLY)
        .await
        .unwrap();
    jobs.start_for_test(GOAL);
    jobs.finish_for_test("job-1", RESULT);

    // Jobs invalidate, then the deletion intent lands, then the process
    // stops before the sources are removed. The tool itself fails.
    memory.pause_after_forget_intent();
    let failed = memory
        .call(
            json!({"action":"forget","source_ids":[source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .expect_err("the crash is not a successful forget");
    assert!(
        failed.contains("did not succeed"),
        "the user must hear that the forget failed: {failed}"
    );
    drop(memory);
    drop(jobs);

    let jobs = Arc::new(JobStore::open(&dir, clock_at(10_000), ExecutionSlots::new()).unwrap());
    let memory =
        Arc::new(MemoryStore::open(&dir, summarize(), clock_at(10_000)).expect("restart opens"));
    memory.attach_jobs(Arc::clone(&jobs));

    let recalled = memory
        .call(json!({"action":"recall","query":"上海北京"}), None)
        .await
        .unwrap_or_else(|error| json!({"error":error}))
        .to_string();
    assert!(
        !recalled.contains(HEARD) && !recalled.contains("CA1234") && !recalled.contains(REPLY),
        "recall must not return text whose deletion was already authorized: {recalled}"
    );

    let view = memory.view("还记得上海到北京吗").await;
    let context = format!(
        "{:?} {} {}",
        view.recent,
        view.retrieved.join(" "),
        view.summary.unwrap_or_default()
    );
    assert!(
        !context.contains(HEARD) && !context.contains("CA1234") && !context.contains("上海到北京"),
        "the next prompt must not carry the undeleted text: {context}"
    );

    let listed = jobs.list_for_test().to_string();
    assert!(
        !listed.contains(GOAL) && !listed.contains(RESULT) && !listed.contains("CA1234"),
        "a job query must not restore the forgotten goal or result: {listed}"
    );
    assert!(
        jobs.claim_delivery().is_none(),
        "the owed answer must not be said"
    );

    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn semantic_recall_cannot_enumerate_sources_for_forgetting() {
    let (dir, memory, _jobs) = open_pair("semantic-recall-exact-ids");
    let id = memory
        .record_input(
            "我家养了一只猫，名字叫豆包。",
            &crate::turn::TurnGate::new(),
            0,
        )
        .await
        .unwrap()
        .unwrap();
    let error = memory
        .call(
            json!({"action":"recall","semantic":true,"query":"宠物","include_all_ids":true}),
            None,
        )
        .await
        .unwrap_err();
    assert!(error.contains("cannot enumerate exact source IDs"));
    let exact = memory
        .call(
            json!({"action":"recall","query":"豆包","include_all_ids":true}),
            None,
        )
        .await
        .unwrap();
    assert_eq!(exact["matching_source_ids"], json!([id]));
    memory.quiesce().await;
    drop((memory, _jobs));
    fs::remove_dir_all(dir).unwrap();
}

#[cfg(feature = "semantic-recall")]
#[tokio::test]
async fn semantic_candidates_resolve_only_current_source_revisions() {
    use ursa_memory::semantic_recall::Candidate;

    let (dir, memory, jobs) = open_pair("semantic-recall-current-sources");
    let id = memory
        .record_input(
            "我家养了一只猫，名字叫豆包。",
            &crate::turn::TurnGate::new(),
            0,
        )
        .await
        .unwrap()
        .unwrap();
    let candidate = {
        let doc = memory.doc.lock().await;
        let live = &doc.sources[0];
        let candidates = [
            Candidate {
                id: "missing-source".into(),
                revision: live.revision,
            },
            Candidate {
                id: id.clone(),
                revision: live.revision + 1,
            },
            Candidate {
                id: id.clone(),
                revision: live.revision,
            },
        ];
        assert_eq!(resolve_semantic_candidates(&doc, &candidates), vec![live]);
        Candidate {
            id: id.clone(),
            revision: live.revision,
        }
    };
    let wm = memory.store.read_working_memory().unwrap();
    memory.forget(&json!({"source_ids":[id], "expected_markdown":wm.row.markdown, "replacement_markdown":wm.row.markdown, "working_memory_version":wm.row.version, "memory_epoch":wm.epoch, "working_memory_resource":wm.resource}), None).await.unwrap();
    let doc = memory.doc.lock().await;
    assert!(resolve_semantic_candidates(&doc, &[candidate]).is_empty());
    drop(doc);
    memory.quiesce().await;
    drop((memory, jobs));
    fs::remove_dir_all(dir).unwrap();
}

/// Retrieval is highest relevance first. Fitting the prompt trims the weakest
/// entry, and the source text stays recallable because the store is untouched.
#[tokio::test]
async fn fitting_recalled_context_keeps_the_strongest_match_recallable() {
    const STRONGEST: &str = "上海到北京的航班是 CA1234";
    let (dir, memory, _jobs) = open_pair("recall-prune-order");
    for heard in [STRONGEST, "上海到北京怎么走", "北京天气"] {
        memory
            .record_input(heard, &crate::turn::TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
    }
    let retrieved = {
        let doc = memory.doc.lock().await;
        search_sources(
            &doc,
            "上海到北京的航班 CA1234",
            &HashSet::new(),
            MAX_RECALLED,
        )
        .into_iter()
        .map(|source| source_value(source, 0, 1000).to_string())
        .collect::<Vec<_>>()
    };
    assert_eq!(
        retrieved.len(),
        3,
        "every stored match is a recall candidate"
    );
    assert!(
        retrieved[0].contains("CA1234"),
        "retrieval must be highest relevance first: {retrieved:?}"
    );
    let view = PromptView {
        retrieved,
        ..Default::default()
    };
    let (kept, view) = view
        .fit(100, |view| {
            Ok((view.retrieved.clone(), view.retrieved.len() <= 2))
        })
        .await
        .unwrap();
    assert_eq!(kept.len(), 2);
    assert!(
        kept[0].contains("CA1234"),
        "fitting drops the weakest recall first: {kept:?}"
    );
    assert_eq!(view.retrieved, kept);
    let recalled = memory
        .call(json!({"action":"recall","query":"CA1234"}), None)
        .await
        .unwrap()
        .to_string();
    assert!(
        recalled.contains("CA1234"),
        "pruning the prompt must not remove stored text: {recalled}"
    );
    assert_eq!(
        memory.doc.lock().await.sources.len(),
        3,
        "pruning the prompt must not delete stored sources"
    );
    memory.quiesce().await;
    let _ = fs::remove_dir_all(&dir);
}

/// The job invalidation is durable before the memory intent is written. If
/// that second write fails, this process must not treat the old dispatch as
/// released while its source text remains.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_memory_intent_does_not_release_a_dispatch_in_the_same_turn() {
    const HEARD: &str = "帮我查明天上海到北京的航班";
    const GOAL: &str = "查询明天上海到北京的航班";
    let (dir, memory, jobs) = open_pair("forget-memory-intent-write");
    let source = memory
        .record_input(HEARD, &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .expect("source");
    let previous_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 0,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();
    let accepted = previous_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .unwrap();
    assert_eq!(accepted["id"], "job-1");
    let job_tools = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 1,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();

    // Only the memory intent write fails. Job invalidation can still commit.
    memory.store.set_before_commit(Some(Arc::new(|_| {
        Err(std::io::Error::other("injected intent failure"))
    })));
    let (reached_invalidation, resume_forget) = memory.pause_after_job_invalidation();
    let forgetting = {
        let memory = Arc::clone(&memory);
        let source = source.clone();
        tokio::spawn(async move {
            memory
                .forget(
                    &json!({"source_ids":[source],"expected_profile":"","profile":""}),
                    None,
                )
                .await
        })
    };
    reached_invalidation
        .recv_timeout(std::time::Duration::from_secs(2))
        .expect("forget reaches the interval after job invalidation");
    let during_forget = job_tools
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .expect_err("a new completion cannot dispatch during the forget hold");
    assert!(during_forget.contains("completing"), "{during_forget}");
    let old_completion_repeat = previous_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .unwrap();
    assert_eq!(
        old_completion_repeat["id"], "job-1",
        "{old_completion_repeat}"
    );
    resume_forget.send(()).unwrap();
    let failed = forgetting
        .await
        .unwrap()
        .expect_err("a blocked memory intent is not a successful forget");
    assert!(failed.contains("old text was not deleted"), "{failed}");
    assert!(
        memory
            .doc
            .lock()
            .await
            .sources
            .iter()
            .any(|s| s.heard == HEARD)
    );

    let blocked_repeat = job_tools
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .expect_err("an incomplete forget remains fail-closed for a new completion");
    assert!(
        blocked_repeat.contains("did not complete"),
        "{blocked_repeat}"
    );
    let blocked_replace = job_tools
        .call(json!({"action":"replace","id":"job-1","goal":"新目标"}))
        .await
        .expect_err("replace cannot bypass the failed-forget dispatch hold");
    assert!(
        blocked_replace.contains("did not complete"),
        "{blocked_replace}"
    );
    let repeated = previous_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .unwrap();
    assert_eq!(repeated["id"], "job-1", "{repeated}");
    assert_eq!(repeated["forgotten"], true, "{repeated}");

    memory.store.set_before_commit(None);
    memory
        .forget(
            &json!({"source_ids":[source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .expect("a complete memory forget releases the repeated dispatch");
    let released = job_tools
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .unwrap();
    assert_eq!(released["id"], "job-2", "{released}");
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_memory_intent_keeps_dispatch_closed_after_restart_until_retry() {
    const HEARD: &str = "帮我查明天上海到北京的航班";
    const GOAL: &str = "查询明天上海到北京的航班";
    let (dir, memory, jobs) = open_pair("forget-intent-restart-latch");
    let source = memory
        .record_input(HEARD, &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .expect("source");
    let other_source = memory
        .record_input("帮我查广州天气", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .expect("unrelated source");
    let previous_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 0,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();
    assert_eq!(
        previous_completion
            .call(json!({"action":"start","goal":GOAL}))
            .await
            .unwrap()["id"],
        "job-1"
    );

    memory.store.set_before_commit(Some(Arc::new(|_| {
        Err(std::io::Error::other("injected intent failure"))
    })));
    let failure = memory
        .forget(
            &json!({"source_ids":[source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .expect_err("the blocked intent save must not report a completed forget");
    assert!(failure.contains("old text was not deleted"), "{failure}");
    let persisted_jobs = fs::read_to_string(dir.join("jobs.json")).unwrap();
    let job_document: Value = serde_json::from_str(&persisted_jobs).unwrap();
    assert!(
        job_document["forget_incomplete"].is_array(),
        "{job_document}"
    );
    assert!(
        !persisted_jobs.contains(GOAL),
        "no goal is retained in the marker: {persisted_jobs}"
    );
    let persisted_memory = serde_json::to_string(&memory.store.load().unwrap().unwrap()).unwrap();
    assert!(
        persisted_memory.contains(HEARD),
        "the old source remains: {persisted_memory}"
    );
    assert!(
        !persisted_memory.contains("pending_forget"),
        "intent transaction failed: {persisted_memory}"
    );
    memory.store.set_before_commit(None);
    drop(previous_completion);
    drop(memory);
    drop(jobs);

    // Match production startup order: recover/open memory before opening jobs.
    let memory = Arc::new(MemoryStore::open(&dir, summarize(), clock_at(10_000)).unwrap());
    let jobs = Arc::new(JobStore::open(&dir, clock_at(10_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let next_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 1,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();
    for goal in [GOAL, "查询其他城市天气"] {
        let blocked_start = next_completion
            .call(json!({"action":"start","goal":goal}))
            .await
            .expect_err("the persistent forget marker blocks all new goals after reopen");
        assert!(
            blocked_start.contains("did not complete"),
            "{blocked_start}"
        );
    }
    let recalled = memory
        .call(json!({"action":"recall","query":"上海北京"}), None)
        .await
        .unwrap()
        .to_string();
    assert!(
        recalled.contains(HEARD),
        "intent failure leaves old source intact: {recalled}"
    );
    assert_eq!(jobs.list_for_test().as_array().unwrap().len(), 1);
    assert!(!jobs.list_for_test().to_string().contains(GOAL));

    let different_forget = memory
        .forget(
            &json!({"source_ids":[other_source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .expect_err("a different source selection cannot clear the paired forget marker");
    assert!(
        different_forget.contains("same recalled sources"),
        "{different_forget}"
    );
    let still_blocked = next_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .expect_err("a mismatched forget retry leaves dispatch closed");
    assert!(
        still_blocked.contains("did not complete"),
        "{still_blocked}"
    );

    memory
        .forget(
            &json!({"source_ids":[source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .expect("explicit retry completes the same authorized deletion");
    let accepted = next_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .unwrap();
    assert_eq!(accepted["id"], "job-2", "{accepted}");
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn failed_job_release_marker_clear_remains_closed_after_restart() {
    let _memory_hook_guard = MEMORY_SAVE_HOOK_TEST.lock().await;
    const HEARD: &str = "帮我查明天上海到北京的航班";
    const GOAL: &str = "查询明天上海到北京的航班";
    let (dir, memory, jobs) = open_pair("forget-job-marker-clear-restart");
    let source = memory
        .record_input(HEARD, &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .expect("source");
    let previous_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 0,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();
    assert_eq!(
        previous_completion
            .call(json!({"action":"start","goal":GOAL}))
            .await
            .unwrap()["id"],
        "job-1"
    );
    let next_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 1,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();

    // The intent save is followed by a successful memory deletion. Create a
    // Job temp-file obstruction only after invalidation has durably landed.
    let job_tmp = dir.join("jobs.json.tmp");
    let job_tmp_for_hook = job_tmp.clone();
    let memory_path = dir.join("memory.sqlite3");
    let block_release = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let block = Arc::clone(&block_release);
    set_after_memory_save(Some(Arc::new(move |path| {
        if path == memory_path && block.swap(false, Ordering::SeqCst) {
            fs::create_dir(&job_tmp_for_hook).unwrap();
        }
    })));
    struct ResetHook;
    impl Drop for ResetHook {
        fn drop(&mut self) {
            set_after_memory_save(None);
        }
    }
    let _reset = ResetHook;
    let failed = memory
        .forget(
            &json!({"source_ids":[source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .expect_err("a failed Job marker clear keeps dispatch closed");
    assert!(failed.contains("dispatch remains paused"), "{failed}");
    let jobs_file = fs::read_to_string(dir.join("jobs.json")).unwrap();
    let job_document: Value = serde_json::from_str(&jobs_file).unwrap();
    assert!(
        job_document["forget_incomplete"].is_array(),
        "{job_document}"
    );
    let memory_file = serde_json::to_string(&memory.store.load().unwrap().unwrap()).unwrap();
    assert!(
        memory_file.contains("forget_recovery_marker"),
        "{memory_file}"
    );
    assert!(
        !memory
            .doc
            .lock()
            .await
            .sources
            .iter()
            .any(|saved| saved.heard == HEARD),
        "the deletion is durable even though the paired Job marker clear failed"
    );
    let blocked_start = next_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .expect_err("the in-process latch remains closed after the marker write failure");
    assert!(
        blocked_start.contains("did not complete"),
        "{blocked_start}"
    );
    set_after_memory_save(None);
    fs::remove_dir(&job_tmp).unwrap();
    drop(previous_completion);
    drop(next_completion);
    drop(memory);
    drop(jobs);

    // The persisted Job marker also blocks a fresh process. The memory
    // recovery marker then authorizes an explicit retry to clear it.
    let memory = Arc::new(MemoryStore::open(&dir, summarize(), clock_at(10_000)).unwrap());
    let jobs = Arc::new(JobStore::open(&dir, clock_at(10_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let reopened_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 2,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();
    for goal in [GOAL, "查询其他城市天气"] {
        let blocked_start = reopened_completion
            .call(json!({"action":"start","goal":goal}))
            .await
            .expect_err("the durable marker blocks all goals after restart");
        assert!(
            blocked_start.contains("did not complete"),
            "{blocked_start}"
        );
    }
    let recovered = memory
        .forget(
            &json!({"source_ids":[source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .expect_err("recovery clears the completed forget before rejecting the stale source");
    assert!(recovered.contains("unknown source ID"), "{recovered}");
    let accepted = reopened_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .unwrap();
    assert_eq!(accepted["id"], "job-2", "{accepted}");
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn unrelated_profile_recovery_cannot_release_a_failed_forget_hold() {
    let _hook_guard = MEMORY_SAVE_HOOK_TEST.lock().await;
    const HEARD: &str = "帮我查明天上海到北京的航班";
    const GOAL: &str = "查询明天上海到北京的航班";
    let (dir, memory, jobs) = open_pair("forget-unrelated-profile-recovery");
    let source = memory
        .record_input(HEARD, &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .expect("source");
    let previous_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 0,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();
    previous_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .unwrap();
    let next_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 1,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();

    memory.store.set_before_commit(Some(Arc::new(|_| {
        Err(std::io::Error::other("injected intent failure"))
    })));
    let failed = memory
        .forget(
            &json!({"source_ids":[source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .expect_err("intent save failure must leave the source and dispatch hold");
    assert!(failed.contains("old text was not deleted"), "{failed}");
    memory.store.set_before_commit(None);

    // A normal foreground profile write can leave its own unrelated marker
    // if recovery conflicts. Resolving it must not count as forget recovery.
    let turns = crate::TurnSlot::new();
    turns.begin(
        2,
        String::new(),
        String::new(),
        Default::default(),
        memory.epoch(),
    );
    turns.stage_text(2, crate::TextTarget::Profile, "前台档案更新".into());
    let mut pending = turns.take(2).expect("foreground staged profile");
    pending.texts.profile_token = memory.profile_token_for("").unwrap();
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    conn.execute_batch("CREATE TRIGGER reject_profile_update BEFORE UPDATE ON texts WHEN NEW.name='working_memory' BEGIN SELECT RAISE(ABORT, 'injected profile failure'); END;").unwrap();
    let failed_profile_commit = memory
        .commit_playback_at(memory.epoch(), None, &mut pending.texts, None)
        .await
        .expect_err("the ordinary foreground profile marker conflicts on recovery");
    assert!(!failed_profile_commit.to_string().is_empty());
    let pending_profile = memory
        .store
        .load()
        .unwrap()
        .unwrap()
        .profile_commit
        .unwrap();
    assert_eq!(pending_profile.body, "前台档案更新");
    conn.execute_batch("DROP TRIGGER reject_profile_update;")
        .unwrap();
    drop(conn);

    let failed_retry = memory
        .forget(
            &json!({
                "source_ids":[source],
                "expected_profile":"not the foreground profile",
                "profile":"replacement"
            }),
            None,
        )
        .await
        .expect_err("the unrelated recovery is followed by a parameter-validation failure");
    assert!(
        failed_retry.contains("forget requires profile"),
        "{failed_retry}"
    );
    assert!(
        memory
            .doc
            .lock()
            .await
            .sources
            .iter()
            .any(|saved| saved.heard == HEARD),
        "the failed forget did not remove the source"
    );
    let blocked_start = next_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .expect_err("unrelated profile recovery must not release the old goal");
    assert!(
        blocked_start.contains("did not complete"),
        "{blocked_start}"
    );
    assert_eq!(jobs.list_for_test().as_array().unwrap().len(), 1);
    let different_profile = memory
        .forget(
            &json!({
                "source_ids":[source],
                "expected_profile":"前台档案更新",
                "profile":"保留一部分旧资料"
            }),
            None,
        )
        .await
        .expect_err("the same sources with a different profile edit are not the same forget");
    assert!(
        different_profile.contains("same recalled sources"),
        "{different_profile}"
    );
    let still_blocked = next_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .expect_err("a changed profile target cannot release the original forget latch");
    assert!(
        still_blocked.contains("did not complete"),
        "{still_blocked}"
    );
    memory
        .forget(
            &json!({
                "source_ids":[source],
                "expected_profile":"前台档案更新",
                "profile":"前台档案更新"
            }),
            None,
        )
        .await
        .expect("a no-op profile retry completes the same source deletion");
    assert_eq!(
        memory.checked_contents(TextTarget::Profile).unwrap(),
        "前台档案更新"
    );
    assert!(
        !memory
            .doc
            .lock()
            .await
            .sources
            .iter()
            .any(|saved| saved.heard == HEARD),
        "source A was deleted while preserving the unrelated profile"
    );
    let accepted = next_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .unwrap();
    assert_eq!(accepted["id"], "job-2", "{accepted}");
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn failed_pending_deletion_keeps_cross_completion_dispatch_closed() {
    let _hook_guard = MEMORY_SAVE_HOOK_TEST.lock().await;
    const HEARD: &str = "帮我查明天上海到北京的航班";
    const GOAL: &str = "查询明天上海到北京的航班";
    let (dir, memory, jobs) = open_pair("forget-pending-delete-failure");
    let source = memory
        .record_input(HEARD, &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .expect("source");
    let previous_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 0,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();
    assert_eq!(
        previous_completion
            .call(json!({"action":"start","goal":GOAL}))
            .await
            .unwrap()["id"],
        "job-1"
    );
    let next_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 1,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();

    // The deletion intent commits, while the actual source deletion fails.
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    conn.execute_batch("CREATE TRIGGER reject_deletion BEFORE DELETE ON sources BEGIN SELECT RAISE(ABORT, 'injected deletion failure'); END;").unwrap();
    let failed = memory
        .forget(
            &json!({"source_ids":[source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .expect_err("a deletion that cannot finish must not count as forgotten");
    assert!(failed.contains("retry also failed"), "{failed}");
    let blocked = next_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .expect_err("a pending deletion closes dispatch in a later completion");
    assert!(blocked.contains("did not complete"), "{blocked}");
    let jobs_file = fs::read_to_string(dir.join("jobs.json")).unwrap();
    assert!(
        !jobs_file.contains(GOAL),
        "invalidated goal must not remain: {jobs_file}"
    );
    let memory_file = serde_json::to_string(&memory.store.load().unwrap().unwrap()).unwrap();
    assert!(memory_file.contains("pending_forget"), "{memory_file}");
    let view = memory.view("上海到北京").await;
    let prompt = format!("{:?} {:?} {:?}", view.recent, view.retrieved, view.summary);
    assert!(
        !prompt.contains(HEARD) && !prompt.contains(GOAL),
        "a pending deletion hides the old memory text from prompts: {prompt}"
    );
    assert!(
        !jobs_file.contains("job-2"),
        "no replacement was accepted: {jobs_file}"
    );

    conn.execute_batch("DROP TRIGGER reject_deletion;").unwrap();
    drop(conn);
    drop(previous_completion);
    drop(next_completion);
    drop(memory);
    drop(jobs);

    // Memory open finishes the durable pending deletion before JobStore opens.
    let memory = Arc::new(MemoryStore::open(&dir, summarize(), clock_at(10_000)).unwrap());
    let jobs = Arc::new(JobStore::open(&dir, clock_at(10_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let reopened_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 2,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();
    for goal in [GOAL, "查询其他城市天气"] {
        let blocked_start = reopened_completion
            .call(json!({"action":"start","goal":goal}))
            .await
            .expect_err("pending-deletion recovery still blocks all goals after restart");
        assert!(
            blocked_start.contains("did not complete"),
            "{blocked_start}"
        );
    }
    let recovered = memory
        .call(json!({"action":"recall","query":"上海北京"}), None)
        .await
        .unwrap()
        .to_string();
    assert!(
        !recovered.contains(HEARD),
        "the pending deletion completed on open: {recovered}"
    );
    let retry = memory
        .forget(
            &json!({"source_ids":[source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .expect_err("recovery publishes the release before rejecting the stale source ID");
    assert!(retry.contains("unknown source ID"), "{retry}");
    let accepted = reopened_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .unwrap();
    assert_eq!(accepted["id"], "job-2", "{accepted}");
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn failed_profile_recovery_keeps_cross_completion_dispatch_closed_without_goal_staging() {
    let _hook_guard = MEMORY_SAVE_HOOK_TEST.lock().await;
    const HEARD: &str = "帮我查明天上海到北京的航班";
    const GOAL: &str = "查询明天上海到北京的航班";
    let (dir, memory, jobs) = open_pair("forget-profile-recovery-failure");
    set_canonical_profile(&memory, "原档案", &[]);
    let source = memory
        .record_input(HEARD, &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .expect("source");
    let previous_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 0,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();
    previous_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .unwrap();
    let next_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 1,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();

    // Preserve the authorized intent and reject only its WM profile update.
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    conn.execute_batch("CREATE TRIGGER reject_profile_update BEFORE UPDATE ON texts WHEN NEW.name='working_memory' BEGIN SELECT RAISE(ABORT, 'injected profile failure'); END;").unwrap();
    let outcome = memory
        .forget(
            &json!({
                "source_ids":[source],
                "expected_profile":"原档案",
                "profile":"已移除旧资料"
            }),
            None,
        )
        .await;
    let failed = outcome.expect_err("failed profile recovery must not count as a completed forget");
    assert!(
        failed.contains("profile") || failed.contains("档案") || failed.contains("retry"),
        "{failed}"
    );
    let encoded: String = conn
        .query_row(
            "SELECT body FROM texts WHERE name='working_memory'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let row: working_memory::WorkingMemoryRow = serde_json::from_str(&encoded).unwrap();
    assert_eq!(row.legacy_profile(), Ok("原档案"));
    let blocked = next_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .expect_err("failed profile recovery must close new dispatch");
    assert!(blocked.contains("did not complete"), "{blocked}");
    let jobs_file = fs::read_to_string(dir.join("jobs.json")).unwrap();
    let memory_file = serde_json::to_string(&memory.store.load().unwrap().unwrap()).unwrap();
    assert!(!jobs_file.contains(GOAL), "{jobs_file}");
    assert!(
        !memory_file.contains(GOAL),
        "no goal is staged in memory: {memory_file}"
    );
    assert!(!jobs_file.contains("job-2"), "{jobs_file}");

    conn.execute_batch("DROP TRIGGER reject_profile_update;")
        .unwrap();
    drop(conn);
    drop(previous_completion);
    drop(next_completion);
    drop(memory);
    drop(jobs);

    // MemoryStore::open recovers the forget-generated profile commit before
    // JobStore opens; the durable Job marker must still fence dispatch.
    let memory = Arc::new(MemoryStore::open(&dir, summarize(), clock_at(10_000)).unwrap());
    let jobs = Arc::new(JobStore::open(&dir, clock_at(10_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let encoded: String = conn
        .query_row(
            "SELECT body FROM texts WHERE name='working_memory'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let row: working_memory::WorkingMemoryRow = serde_json::from_str(&encoded).unwrap();
    assert_eq!(row.legacy_profile(), Ok("已移除旧资料"));
    drop(conn);
    let reopened_completion = jobs
        .attach(
            crate::PromptView::default(),
            crate::jobs::TurnClaim {
                generation: 2,
                turns: Arc::new(crate::TurnSlot::new()),
            },
        )
        .jobs();
    for goal in [GOAL, "查询其他城市天气"] {
        let blocked_start = reopened_completion
            .call(json!({"action":"start","goal":goal}))
            .await
            .expect_err("forget profile recovery keeps all goals closed after restart");
        assert!(
            blocked_start.contains("did not complete"),
            "{blocked_start}"
        );
    }
    let recovery = memory
        .forget(
            &json!({
                "source_ids":[source],
                "expected_profile":"原档案",
                "profile":"已移除旧资料"
            }),
            None,
        )
        .await
        .expect_err("profile recovery completes the prior forget but this stale source is gone");
    assert!(recovery.contains("unknown source ID"), "{recovery}");
    let accepted_after_recovery = reopened_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .unwrap();
    assert_eq!(
        accepted_after_recovery["id"], "job-2",
        "{accepted_after_recovery}"
    );
    let _ = fs::remove_dir_all(&dir);
}

/// The job invalidation is the first write. If it cannot land, the 记忆 text
/// stays and the tool says the forget failed.
#[tokio::test]
async fn a_failed_job_write_leaves_memory_unchanged_and_reports_failure() {
    const HEARD: &str = "帮我查明天上海到北京的航班";
    let (dir, memory, jobs) = open_pair("forget-job-write");
    let source = memory
        .record_input(HEARD, &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .expect("source");
    jobs.start_for_test("查询明天上海到北京的航班");
    let blocked = dir.join("jobs.json.tmp");
    fs::create_dir(&blocked).unwrap();
    let failed = memory
        .call(
            json!({"action":"forget","source_ids":[source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .expect_err("a blocked job write is not a successful forget");
    assert!(
        failed.contains("nothing was forgotten") || failed.contains("unchanged"),
        "the user must hear the failure: {failed}"
    );
    fs::remove_dir(&blocked).unwrap();

    let recalled = memory
        .call(json!({"action":"recall","query":"上海北京"}), None)
        .await
        .unwrap()
        .to_string();
    assert!(recalled.contains(HEARD), "the text stays: {recalled}");
    let listed = jobs.list_for_test().to_string();
    assert!(
        listed.contains("查询明天上海到北京的航班"),
        "the job stays when its write failed: {listed}"
    );
    let _ = fs::remove_dir_all(&dir);
}

pub(super) fn open_text_budget(name: &str, summarize: Summarize) -> (PathBuf, Arc<MemoryStore>) {
    let (dir, initial) = open_chunked_budget(name, summarize.clone(), immediate_budget());
    drop(initial);
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, summarize, clock_at(9_000), immediate_budget())
            .unwrap(),
    );
    (dir, memory)
}

pub(super) fn open_chunked_budget(
    name: &str,
    summarize: Summarize,
    budget: MemoryBudget,
) -> (PathBuf, Arc<MemoryStore>) {
    let dir = std::env::temp_dir().join(format!(
        "ursa-memory-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, summarize, clock_at(9_000), budget)
            .expect("memory opens"),
    );
    (dir, memory)
}

/// A 记忆 budget whose thresholds one short source reaches, so the batch
/// protocol is exercised without building tens of thousands of tokens.
pub(super) fn immediate_budget() -> MemoryBudget {
    MemoryBudget {
        raw_activation_tokens: 1,
        observation_interval_tokens: 1,
        ..MemoryBudget::default()
    }
}

/// What the directory's own store holds, whichever backend it uses. Tests that
/// inject a crafted `memory.json` still read that file directly.
fn stored_document(dir: &Path) -> Value {
    super::stored_document(dir).expect("stored memory")
}

#[tokio::test]
async fn working_memory_tool_capability_commits_and_fences_stale_runs() {
    let (dir, memory, jobs) = open_pair("working-memory-tool");
    let gate = Arc::new(crate::turn::TurnGate::new());
    let source = memory
        .record_input("heard facts", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let history = memory.history_for(Some(source.clone()), memory.epoch());
    let current = memory
        .tools(Some((gate.clone(), 0)))
        .with_history(history.clone());
    let stale = memory.tools(Some((gate.clone(), 0))).with_history(history);
    let long = format!(
        "# User Information\n- **Interests**: {}",
        "music ".repeat(220)
    );
    assert!(long.chars().count() > 1000);
    assert_eq!(
        current.update_working_memory(long.clone()).await.unwrap()["ok"],
        true
    );
    let saved = memory.read_working_memory().await.unwrap();
    assert_eq!(saved.row.markdown, long);
    assert_eq!(saved.row.source_ids, [source]);
    assert!(stale.update_working_memory("stale".into()).await.is_err());
    assert_eq!(
        current
            .update_working_memory("# next".into())
            .await
            .unwrap()["ok"],
        true
    );
    assert_eq!(
        memory.read_working_memory().await.unwrap().row.markdown,
        "# next"
    );
    gate.retire();
    assert!(
        current
            .update_working_memory("retired".into())
            .await
            .is_err()
    );
    assert_eq!(
        memory.read_working_memory().await.unwrap().row.markdown,
        "# next"
    );
    drop(current);
    drop(stale);
    drop(memory);
    drop(jobs);
    let reopened = MemoryStore::open(&dir, summarize(), clock_at(9_000)).unwrap();
    assert_eq!(
        reopened.store.read_working_memory().unwrap().row.markdown,
        "# next"
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn working_memory_prompt_snapshot_fences_later_capability_binding() {
    let (dir, memory, jobs) = open_pair("working-memory-prompt-snapshot");
    let gate = Arc::new(crate::turn::TurnGate::new());
    let source = memory
        .record_input("heard facts", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let view = memory.view_for("heard facts", Some(&source)).await;
    let history = memory.history_for(Some(source), memory.epoch());
    let concurrent = memory
        .tools(Some((gate.clone(), 0)))
        .with_history(history.clone());
    concurrent
        .update_working_memory("new reliable value".into())
        .await
        .unwrap();
    let bound = memory
        .tools_with_snapshot(Some((gate, 0)), view.working_memory_scope)
        .with_history(history);
    assert!(
        bound
            .update_working_memory("stale prompt overwrite".into())
            .await
            .is_err()
    );
    assert_eq!(
        memory.read_working_memory().await.unwrap().row.markdown,
        "new reliable value"
    );
    drop(bound);
    drop(concurrent);
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn working_memory_tool_capability_rejects_unconfirmed_persistence() {
    let (dir, memory, jobs) = open_pair("working-memory-unconfirmed");
    let gate = Arc::new(crate::turn::TurnGate::new());
    let source = memory
        .record_input("heard facts", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let tools = memory
        .tools(Some((gate, 0)))
        .with_history(memory.history_for(Some(source), memory.epoch()));
    let count = Arc::new(AtomicU64::new(0));
    let counter = count.clone();
    memory.store.set_before_sync(Some(Arc::new(move |_| {
        if counter.fetch_add(1, Ordering::SeqCst) == 0 {
            Ok(())
        } else {
            Err(std::io::Error::other("injected"))
        }
    })));
    assert!(
        tools
            .update_working_memory("unconfirmed".into())
            .await
            .is_err()
    );
    memory.store.set_before_sync(None);
    assert!(
        tools
            .update_working_memory("must be stale".into())
            .await
            .is_err()
    );
    assert_eq!(
        memory.read_working_memory().await.unwrap().row.markdown,
        "unconfirmed"
    );
    drop(tools);
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn working_memory_tool_capability_rejects_changed_resource_and_epoch() {
    let (dir, memory, jobs) = open_pair("working-memory-fences");
    let gate = Arc::new(crate::turn::TurnGate::new());
    let source = memory
        .record_input("heard", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let history = memory.history_for(Some(source), memory.epoch());
    let resource_cap = memory
        .tools(Some((gate.clone(), 0)))
        .with_history(history.clone());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    conn.execute(
        "UPDATE texts SET body='different-resource' WHERE name='history_resource'",
        [],
    )
    .unwrap();
    assert!(
        resource_cap
            .update_working_memory("must fail".into())
            .await
            .is_err()
    );
    let epoch_cap = memory.tools(Some((gate, 0))).with_history(history);
    conn.execute("INSERT INTO meta(key,value) VALUES ('generation',1) ON CONFLICT(key) DO UPDATE SET value=1", []).unwrap();
    assert!(
        epoch_cap
            .update_working_memory("must fail".into())
            .await
            .is_err()
    );
    assert_ne!(
        memory.store.read_working_memory().unwrap().row.markdown,
        "must fail"
    );
    drop(conn);
    drop(resource_cap);
    drop(epoch_cap);
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn working_memory_tool_capability_rejects_overlapping_same_run_updates() {
    let (dir, memory, jobs) = open_pair("working-memory-overlap");
    let gate = Arc::new(crate::turn::TurnGate::new());
    let source = memory
        .record_input("heard", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let tools = memory
        .tools(Some((gate, 0)))
        .with_history(memory.history_for(Some(source), memory.epoch()));
    let doc = memory.doc.lock().await;
    let first = tools.clone();
    let task = tokio::spawn(async move { first.update_working_memory("first".into()).await });
    tokio::task::yield_now().await;
    assert!(
        tools
            .update_working_memory("overlapping".into())
            .await
            .is_err()
    );
    drop(doc);
    assert_eq!(task.await.unwrap().unwrap()["ok"], true);
    assert_eq!(
        tools
            .update_working_memory("sequential".into())
            .await
            .unwrap()["ok"],
        true
    );
    assert_eq!(
        memory.read_working_memory().await.unwrap().row.markdown,
        "sequential"
    );
    drop(tools);
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn profile_view_confirms_unmapped_working_memory_from_another_store() {
    let (dir, memory, jobs) = open_pair("working-memory-view-confirmation");
    let external = Store::open(&dir).unwrap();
    let initial = external.read_working_memory().unwrap();
    let count = Arc::new(AtomicU64::new(0));
    let counter = count.clone();
    external.set_before_sync(Some(Arc::new(move |_| {
        if counter.fetch_add(1, Ordering::SeqCst) == 0 {
            Ok(())
        } else {
            Err(std::io::Error::other("injected external sync failure"))
        }
    })));
    assert!(
        external
            .replace_working_memory(
                working_memory::WorkingMemoryExpectation {
                    version: initial.row.version,
                    epoch: initial.epoch
                },
                "native unconfirmed".into(),
                &[],
                || true,
            )
            .is_err()
    );
    memory.store.set_before_sync(Some(Arc::new(|_| {
        Err(std::io::Error::other("injected reader sync failure"))
    })));
    assert!(memory.view("").await.error.is_some());
    memory.store.set_before_sync(None);
    external.set_before_sync(None);
    assert!(memory.view("").await.error.is_none());
    assert_eq!(
        memory.store.read_working_memory().unwrap().row.markdown,
        "native unconfirmed"
    );
    memory.quiesce().await;
    drop(external);
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn working_memory_tool_update_advances_same_run_forget_scope() {
    let (dir, memory, jobs) = open_pair("working-memory-update-forget");
    let gate = Arc::new(crate::turn::TurnGate::new());
    let source = memory
        .record_input("private fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let tools = memory
        .tools(Some((gate, 0)))
        .with_history(memory.history_for(Some(source.clone()), memory.epoch()));
    tools
        .update_working_memory("# private fact".into())
        .await
        .unwrap();
    let snapshot = memory.store.read_working_memory().unwrap();
    tools.call(json!({"action":"forget", "source_ids":[source], "expected_markdown":"# private fact", "replacement_markdown":"# retained", "working_memory_version":snapshot.row.version, "memory_epoch":snapshot.epoch, "working_memory_resource":snapshot.resource})).await.unwrap();
    assert_eq!(
        memory.store.read_working_memory().unwrap().row.markdown,
        "# retained"
    );
    drop(tools);
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m22_late_background_result_cannot_duplicate_foreground_range() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let model = Summarize::unmeasured(Arc::new({
        let calls = Arc::clone(&calls);
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        move |_, _, _, _| {
            let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            Box::pin(async move {
                if first {
                    started.notify_one();
                    release.notified().await;
                }
                Ok(
                    "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>"
                        .into(),
                )
            })
        }
    }));
    let (dir, initial) =
        open_chunked_budget("m22-late-background", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        observation_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let background = tokio::spawn({
        let memory = Arc::clone(&memory);
        async move { memory.maintain(false, None).await }
    });
    started.notified().await;
    memory
        .compact_with_wait(&serde_json::json!({}), std::time::Duration::from_millis(10))
        .await
        .unwrap();
    let foreground = memory.store.text_observation_state(0).unwrap();
    release.notify_one();
    assert!(
        background.await.unwrap().is_err(),
        "stale background output must be rejected"
    );
    let final_state = memory.store.text_observation_state(0).unwrap();
    assert_eq!(final_state.text, foreground.text);
    assert_eq!(final_state.text.matches("A fact.").count(), 1);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m22_reflection_owner_in_model_prevents_second_ladder() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let model = Summarize::unmeasured(Arc::new({
        let calls = Arc::clone(&calls);
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        move |previous, _, _, _| {
            let calls = Arc::clone(&calls);
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            Box::pin(async move {
                if previous.unwrap_or_default().contains("reflection_text") {
                    let n = calls.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        started.notify_one();
                        release.notified().await;
                    }
                    Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) Concise fact.\n</observations>".into())
                } else {
                    let details = (0..100)
                        .map(|n| format!("* 🔴 (00:00) Distinct detail number {n}.\n"))
                        .collect::<String>();
                    Ok(format!(
                        "<observations>\nDate: Jan 1, 1970\n{details}</observations>"
                    ))
                }
            })
        }
    }));
    let (dir, initial) =
        open_chunked_budget("m22-owned-reflection", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        reflection_precompute_tokens: 20,
        reflection_activation_tokens: 30,
        reflection_block_after_tokens: 100,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(true).await.unwrap());
    let background = tokio::spawn({
        let memory = Arc::clone(&memory);
        async move { memory.maintain(false, None).await }
    });
    started.notified().await;
    let result = memory
        .ensure_text_reflection_with_wait(None, std::time::Duration::from_millis(10))
        .await;
    assert!(
        result.is_err(),
        "stalled reflection must not run a second ladder"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    release.notify_one();
    assert!(background.await.unwrap().unwrap());
    assert!(memory.text_reflection_available(0).is_ok());
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m22_foreground_reflection_failure_aborts_and_preserves_log() {
    let reflections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let model = Summarize::unmeasured(Arc::new({
        let reflections = Arc::clone(&reflections);
        move |previous, _, _, _| {
            let reflections = Arc::clone(&reflections);
            Box::pin(async move {
                if previous.unwrap_or_default().contains("reflection_text") {
                    reflections.fetch_add(1, Ordering::SeqCst);
                    Err("synthetic transient reflection failure".into())
                } else {
                    let details = (0..100)
                        .map(|n| format!("* 🔴 (00:00) Distinct detail number {n}.\n"))
                        .collect::<String>();
                    Ok(format!(
                        "<observations>\nDate: Jan 1, 1970\n{details}</observations>"
                    ))
                }
            })
        }
    }));
    let (dir, initial) =
        open_chunked_budget("m22-reflection-failure", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        reflection_precompute_tokens: 20,
        reflection_activation_tokens: 30,
        reflection_block_after_tokens: 100,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(true).await.unwrap());
    let before = memory.store.text_observation_state(0).unwrap();
    let view = memory.view("a fact").await;
    assert!(
        view.error
            .as_deref()
            .is_some_and(|error| error.contains("synthetic transient reflection failure"))
    );
    assert_eq!(reflections.load(Ordering::SeqCst), 1);
    let after = memory.store.text_observation_state(0).unwrap();
    assert_eq!(before.text, after.text);
    assert_eq!(
        serde_json::to_value(before.boundary).unwrap(),
        serde_json::to_value(after.boundary).unwrap()
    );
    // The default failure policy aborts this turn without suppressing the
    // snapshot: the next turn retries the same finite ladder.
    let second = memory.view("a fact").await;
    assert!(
        second
            .error
            .as_deref()
            .is_some_and(|error| error.contains("synthetic transient reflection failure")),
        "the unchanged snapshot is retried on the next turn"
    );
    assert_eq!(reflections.load(Ordering::SeqCst), 2);
    memory.quiesce().await;
    drop(memory);
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let restarted = memory.view("a fact").await;
    assert!(
        restarted
            .error
            .as_deref()
            .is_some_and(|error| error.contains("synthetic transient reflection failure")),
        "a restart retries the unchanged snapshot"
    );
    assert_eq!(reflections.load(Ordering::SeqCst), 3);
    memory
        .record_input("another fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(true).await.unwrap());
    assert!(memory.view("another fact").await.error.is_some());
    assert_eq!(
        reflections.load(Ordering::SeqCst),
        4,
        "a changed snapshot may be reflected"
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

/// A provider failure aborts the current turn but leaves no durable failure
/// stamp. Once the provider recovers, the next view of the same unchanged
/// snapshot retries the ladder and succeeds without new history.
#[tokio::test]
async fn m22_transient_reflection_failure_recovers_on_next_view() {
    let reflections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let model = Summarize::unmeasured(Arc::new({
        let reflections = Arc::clone(&reflections);
        move |previous, _, _, _| {
            let reflections = Arc::clone(&reflections);
            Box::pin(async move {
                if previous.unwrap_or_default().contains("reflection_text") {
                    let attempt = reflections.fetch_add(1, Ordering::SeqCst);
                    if attempt == 0 {
                        return Err("synthetic transient provider failure".into());
                    }
                    Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) Condensed fact.\n</observations>".into())
                } else {
                    let details = (0..100)
                        .map(|n| format!("* 🔴 (00:00) Distinct detail number {n}.\n"))
                        .collect::<String>();
                    Ok(format!(
                        "<observations>\nDate: Jan 1, 1970\n{details}</observations>"
                    ))
                }
            })
        }
    }));
    let (dir, initial) =
        open_chunked_budget("m22-reflection-recovery", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        reflection_precompute_tokens: 20,
        reflection_activation_tokens: 30,
        reflection_block_after_tokens: 100,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(true).await.unwrap());
    let first = memory.view("a fact").await;
    assert!(
        first
            .error
            .as_deref()
            .is_some_and(|error| error.contains("synthetic transient provider failure"))
    );
    assert_eq!(reflections.load(Ordering::SeqCst), 1);
    let before = memory.store.text_observation_state(0).unwrap();
    let second = memory.view("a fact").await;
    assert!(
        second.error.is_none(),
        "the same snapshot is retried and recovers: {:?}",
        second.error
    );
    assert_eq!(reflections.load(Ordering::SeqCst), 2);
    let after = memory.store.text_observation_state(0).unwrap();
    assert!(after.text.contains("Condensed fact"));
    assert_ne!(before.text, after.text);
    let raw = memory.store.history_ranges(0, None, 10_000).unwrap();
    assert!(
        raw.input().contains("a fact"),
        "the original raw history is preserved"
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

/// The same recovery must survive a restart: a failed ladder leaves no durable
/// suppression, so reopening the store retries the unchanged snapshot.
#[tokio::test]
async fn m22_transient_reflection_failure_recovers_after_restart() {
    let reflections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let model = Summarize::unmeasured(Arc::new({
        let reflections = Arc::clone(&reflections);
        move |previous, _, _, _| {
            let reflections = Arc::clone(&reflections);
            Box::pin(async move {
                if previous.unwrap_or_default().contains("reflection_text") {
                    let attempt = reflections.fetch_add(1, Ordering::SeqCst);
                    if attempt == 0 {
                        return Err("synthetic transient provider failure".into());
                    }
                    Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) Condensed fact.\n</observations>".into())
                } else {
                    let details = (0..100)
                        .map(|n| format!("* 🔴 (00:00) Distinct detail number {n}.\n"))
                        .collect::<String>();
                    Ok(format!(
                        "<observations>\nDate: Jan 1, 1970\n{details}</observations>"
                    ))
                }
            })
        }
    }));
    let (dir, initial) =
        open_chunked_budget("m22-reflection-restart", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        reflection_precompute_tokens: 20,
        reflection_activation_tokens: 30,
        reflection_block_after_tokens: 100,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(true).await.unwrap());
    assert!(memory.view("a fact").await.error.is_some());
    assert_eq!(reflections.load(Ordering::SeqCst), 1);
    memory.quiesce().await;
    drop(memory);
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let second = memory.view("a fact").await;
    assert!(
        second.error.is_none(),
        "the restart retries and recovers the same snapshot: {:?}",
        second.error
    );
    assert_eq!(reflections.load(Ordering::SeqCst), 2);
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .text
            .contains("Condensed fact")
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

/// M23 gate: the current text format writes `observed` for execution sources
/// through the shared history commit. `check_format` must not classify its own
/// rows as legacy, or every text read and reopen fails after the first job.
#[tokio::test]
async fn m23_text_mode_accepts_its_own_execution_source_and_reopens() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_text_budget("m23-execution-source", model.clone());
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input("a fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    memory
        .execution_history(
            ExecutionOrigin::Job {
                id: "job-1".into(),
                parent_source_id: None,
            },
            memory.epoch(),
        )
        .await
        .unwrap();
    // RED today: Err("unsupported legacy observations; existing database was preserved").
    assert!(
        memory.store.text_observation_state(0).is_ok(),
        "current-format execution source must not look legacy: {:?}",
        memory.store.text_observation_state(0).err()
    );
    memory.quiesce().await;
    drop(memory);
    // RED today: preflight rejects the store on reopen.
    assert!(
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()).is_ok()
    );
    fs::remove_dir_all(dir).unwrap();
}

/// A true legacy observation payload must still be rejected without rewriting
/// the file. The current-format `observed`/`coverage` rows are not legacy; the
/// old observation rows are.
#[tokio::test]
async fn m23_legacy_observation_payload_is_rejected_byte_preserving() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_text_budget("m23-legacy-observation", model.clone());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    memory.quiesce().await;
    drop(memory);
    let db = dir.join("memory.sqlite3");
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute(
        "INSERT INTO observations(id,archived,position,text,kind,at_ms) VALUES('legacy',0,0,'old observation','fact',1)",
        [],
    )
    .unwrap();
    drop(conn);
    let before = fs::read(&db).unwrap();
    let error =
        match MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()) {
            Ok(_) => panic!("a legacy observation store must be rejected"),
            Err(error) => error,
        };
    assert!(
        error
            .to_string()
            .contains("unsupported legacy observations"),
        "{error}"
    );
    assert_eq!(fs::read(&db).unwrap(), before);
    fs::remove_dir_all(dir).unwrap();
}

/// The old prepared/reflection payload rows are also legacy markers even when
/// no observation row exists.
#[tokio::test]
async fn m23_legacy_prepared_payload_is_rejected_byte_preserving() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_text_budget("m23-legacy-prepared", model.clone());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    memory.quiesce().await;
    drop(memory);
    let db = dir.join("memory.sqlite3");
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.execute(
        "INSERT INTO texts(name,body) VALUES('prepared','legacy candidate')",
        [],
    )
    .unwrap();
    drop(conn);
    let before = fs::read(&db).unwrap();
    let error =
        match MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()) {
            Ok(_) => panic!("a legacy prepared payload must be rejected"),
            Err(error) => error,
        };
    assert!(
        error
            .to_string()
            .contains("unsupported legacy observations"),
        "{error}"
    );
    assert_eq!(fs::read(&db).unwrap(), before);
    fs::remove_dir_all(dir).unwrap();
}

/// M23 gate: after a restart the maintenance owner can be free while the
/// backlog is still over blockAfter. The bounded foreground wait must not take
/// the owner lock twice when it acquires it immediately.
#[tokio::test]
async fn m23_bounded_wait_with_free_owner_does_not_deadlock() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async { Err("synthetic observation failure".into()) })
    }));
    let (dir, initial) = open_chunked_budget("m23-free-owner", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    // The background pass fails and releases the owner; the input stays pending.
    memory.quiesce().await;
    assert!(
        memory
            .capture_text_observation_limit()
            .await
            .unwrap()
            .is_some(),
        "the test must exercise a captured pending range"
    );
    let result = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        memory.compact_with_wait(&serde_json::json!({}), std::time::Duration::from_millis(50)),
    )
    .await;
    assert!(
        result.is_ok(),
        "bounded foreground wait must not deadlock when the owner is free"
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m22_late_reflection_does_not_replace_prepared_candidate() {
    let reflection_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let model = Summarize::unmeasured(Arc::new({
        let calls = Arc::clone(&reflection_calls);
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        move |previous, _, _, _| {
            let calls = Arc::clone(&calls);
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            Box::pin(async move {
                if previous.unwrap_or_default().contains("reflection_text") {
                    let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
                    if first {
                        started.notify_one();
                        release.notified().await;
                    }
                    let fact = if first {
                        "late candidate"
                    } else {
                        "first candidate"
                    };
                    Ok(format!(
                        "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) {fact}.\n</observations>"
                    ))
                } else {
                    Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) Original fact.\n</observations>".into())
                }
            })
        }
    }));
    let (dir, initial) =
        open_chunked_budget("m22-reflection-race", model.clone(), immediate_budget());
    drop(initial);
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), MemoryBudget::default())
            .unwrap(),
    );
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(true).await.unwrap());
    let late = tokio::spawn({
        let memory = Arc::clone(&memory);
        async move { reflect::prepare_text(&memory, 0).await }
    });
    started.notified().await;
    let snapshot = memory.store.reflection_snapshot(0).unwrap();
    assert!(
        memory
            .store
            .prepare_text_reflection(
                snapshot,
                "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) first candidate.\n</observations>"
                    .into()
            )
            .unwrap()
    );
    release.notify_one();
    assert!(
        !late.await.unwrap().unwrap(),
        "late result must not replace an existing candidate"
    );
    assert!(memory.activate_text_reflection(0).await.unwrap());
    let state = memory.store.text_observation_state(0).unwrap();
    assert!(state.text.contains("first candidate"));
    assert!(!state.text.contains("late candidate"));
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m22_reflection_runs_after_bounded_owner_wait() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let model = Summarize::unmeasured(Arc::new({
        let calls = Arc::clone(&calls);
        move |previous, _, _, _| {
            let calls = Arc::clone(&calls);
            Box::pin(async move {
                calls.fetch_add(1, Ordering::SeqCst);
                if previous.unwrap_or_default().contains("reflection_text") {
                    Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) Concise fact.\n</observations>".into())
                } else {
                    let details = (0..100)
                        .map(|n| format!("* 🔴 (00:00) Distinct detail number {n}.\n"))
                        .collect::<String>();
                    Ok(format!(
                        "<observations>\nDate: Jan 1, 1970\n{details}</observations>"
                    ))
                }
            })
        }
    }));
    let (dir, initial) =
        open_chunked_budget("m22-reflection-wait", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        reflection_precompute_tokens: 20,
        reflection_activation_tokens: 30,
        reflection_block_after_tokens: 100,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(true).await.unwrap());
    let owner = memory.maintenance.lock().await;
    let result = memory
        .ensure_text_reflection_with_wait(None, std::time::Duration::from_millis(10))
        .await;
    drop(owner);
    assert!(
        result.is_ok(),
        "foreground must run a reflection after bounded wait: {result:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .text
            .contains("Concise fact")
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m22_prepared_reflection_activates_before_waiting_for_owner() {
    let model = Summarize::unmeasured(Arc::new(move |previous, _, _, _| {
        Box::pin(async move {
            let input = previous.unwrap_or_default();
            if input.contains("reflection_text") {
                Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) Concise fact.\n</observations>".into())
            } else {
                let details = (0..100)
                    .map(|n| format!("* 🔴 (00:00) Distinct detail number {n}.\n"))
                    .collect::<String>();
                Ok(format!(
                    "<observations>\nDate: Jan 1, 1970\n{details}</observations>"
                ))
            }
        })
    }));
    let (dir, initial) =
        open_chunked_budget("m22-reflection-activate", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        reflection_precompute_tokens: 20,
        reflection_activation_tokens: 30,
        reflection_block_after_tokens: 100,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(true).await.unwrap());
    assert!(reflect::prepare_text(&memory, 0).await.unwrap());
    let owner = memory.maintenance.lock().await;
    let result = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        memory.ensure_text_reflection(None),
    )
    .await;
    drop(owner);
    assert!(
        result
            .expect("prepared reflection should not wait for owner")
            .is_ok()
    );
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .text
            .contains("Concise fact")
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m22_text_background_failure_preserves_raw_history_and_next_view() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err("synthetic background failure".into()) })
    }));
    let (dir, initial) =
        open_chunked_budget("m22-background-failure", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        observation_block_after_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let state = memory.store.text_observation_state(0).unwrap();
    assert!(state.boundary.is_none());
    assert!(state.text.is_empty());
    let page = memory.store.history_ranges(0, None, 1000).unwrap();
    assert!(
        page.fragments()
            .iter()
            .any(|fragment| fragment.payload.contains("a fact"))
    );
    let view = memory.view("a fact").await;
    assert!(
        view.error.is_none(),
        "background failure must not fail a below-blockAfter turn: {:?}",
        view.error
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m22_late_foreground_does_not_duplicate_queued_background_range() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let model = Summarize::unmeasured(Arc::new({
        let calls = Arc::clone(&calls);
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        move |_, _, _, _| {
            let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            Box::pin(async move {
                if first {
                    started.notify_one();
                    release.notified().await;
                }
                Ok(
                    "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>"
                        .into(),
                )
            })
        }
    }));
    let (dir, initial) =
        open_chunked_budget("m22-late-foreground", model.clone(), immediate_budget());
    drop(initial);
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), MemoryBudget::default())
            .unwrap(),
    );
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let foreground = tokio::spawn({
        let memory = Arc::clone(&memory);
        async move { memory.prepare_text_observations(true).await }
    });
    started.notified().await;
    assert!(memory.prepare_text_observations(false).await.unwrap());
    release.notify_one();
    assert!(
        foreground.await.unwrap().is_err(),
        "stale foreground must be rejected after queue commit"
    );
    let state = memory.store.text_observation_state(0).unwrap();
    assert!(state.text.is_empty());
    assert_eq!(
        memory
            .store
            .text_queue_boundaries(0, state.boundary)
            .unwrap()
            .len(),
        1
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m22_stalled_background_does_not_prevent_foreground_observation() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("m22-stalled-owner", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let owner = memory.maintenance.lock().await;
    let result = memory
        .compact_with_wait(&serde_json::json!({}), std::time::Duration::from_millis(10))
        .await;
    drop(owner);
    assert!(
        result.is_ok(),
        "foreground must process its own range: {result:?}"
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_some()
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m22_block_after_activates_available_queue_before_new_observation() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("m22-activate-first", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_block_after_tokens: 1,
        raw_activation_tokens: 1,
        retained_raw_tokens: 6_000,
        observation_interval_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.prepare_text_observations(false).await.unwrap());
    let maintenance = memory.maintenance.lock().await;
    let view = tokio::time::timeout(std::time::Duration::from_secs(1), memory.view("a fact"))
        .await
        .expect("available chunks activate without waiting for the maintenance owner");
    drop(maintenance);
    assert!(view.error.is_none(), "{:?}", view.error);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_some()
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}
