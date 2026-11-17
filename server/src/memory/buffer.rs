use super::tests::{clock_at, confirm_reply, immediate_budget, open_chunked_budget};
use super::*;
use crate::execution::ExecutionSlots;
use crate::jobs::JobStore;

#[tokio::test]
async fn m18_prepares_multiple_chunks_without_activating_and_reopens() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) = open_chunked_budget("m18-queue", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 10,
        raw_activation_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input(&"first fact 🐻 ".repeat(40), &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_none(),
        "preparation must not activate coverage"
    );
    memory
        .record_input(&"second fact 🙂 ".repeat(40), &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    memory.quiesce().await;
    drop(memory);
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    assert!(!memory.maintain(false, None).await.unwrap());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let count: i64 = conn
        .query_row("SELECT COUNT(*) FROM observation_text_queue", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(count, 2);
    let stored: String = conn.query_row(
        "SELECT group_concat(raw || text || start_boundary || boundary || ranges) FROM observation_text_queue",
        [], |row| row.get(0),
    ).unwrap();
    assert!(!stored.contains("first fact"));
    assert!(!stored.contains("second fact"));
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_none()
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m18_stale_background_output_is_not_queued() {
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
    let (dir, initial) = open_chunked_budget("m18-stale", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input("first", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let worker = {
        let memory = Arc::clone(&memory);
        tokio::spawn(async move { memory.maintain(false, None).await })
    };
    started.notified().await;
    memory
        .record_input("later", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    release.notify_one();
    assert!(worker.await.unwrap().is_err());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_none()
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m18_forget_drops_prepared_chunks_and_retains_unforgotten_history() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) = open_chunked_budget("m18-forget", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let gate = crate::turn::TurnGate::new();
    let forgotten = memory
        .record_input("forgotten fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    memory
        .record_input("retained fact", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    let wm = memory.store.read_working_memory().unwrap();
    memory.forget(&json!({"source_ids":[forgotten], "expected_markdown":wm.row.markdown, "replacement_markdown":wm.row.markdown, "working_memory_version":wm.row.version, "memory_epoch":wm.epoch, "working_memory_resource":wm.resource}), None).await.unwrap();
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
    let pending = memory.store.history_ranges(1, None, 10_000).unwrap();
    assert!(pending.input().contains("retained fact"));
    assert!(!pending.input().contains("forgotten fact"));
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    let memory = MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap();
    assert!(
        memory
            .store
            .history_ranges(1, None, 10_000)
            .unwrap()
            .input()
            .contains("retained fact")
    );
    assert!(memory.maintain(false, None).await.unwrap());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row(
            "SELECT COUNT(*) FROM observation_text_queue WHERE epoch=1",
            [],
            |r| r.get::<_, u64>(0)
        )
        .unwrap(),
        1
    );
    drop(conn);
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m18_queue_resumes_partial_unicode_and_late_old_source_tool_pair() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) = open_chunked_budget("m18-late-pair", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30_000,
        observation_batch_tokens: 300,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let input = "旧🙂文".repeat(350);
    let source = memory
        .record_input(&input, &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    confirm_reply(&memory, &source, "后来确认🐻").await;
    let history = memory.history_for(Some(source.clone()), 0).for_run(1);
    history
        .request("late-1", "lookup", json!({"query":"x"}))
        .await
        .unwrap();
    history
        .finish(
            "late-1",
            HistoryOutcome::Succeeded {
                result: json!({"count":0}),
            },
        )
        .await
        .unwrap();
    for _ in 0..100 {
        if !memory.maintain(false, None).await.unwrap() {
            break;
        }
    }
    assert!(!memory.maintain(false, None).await.unwrap());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let mut statement = conn
        .prepare("SELECT ranges FROM observation_text_queue ORDER BY id")
        .unwrap();
    let ranges: Vec<log::ObservationRange> = statement
        .query_map([], |r| r.get::<_, String>(0))
        .unwrap()
        .flat_map(|r| serde_json::from_str::<Vec<log::ObservationRange>>(&r.unwrap()).unwrap())
        .collect();
    let user: Vec<_> = ranges
        .iter()
        .filter(|r| r.message_id.ends_with(":user"))
        .collect();
    assert!(user.len() > 1);
    assert_eq!(user[0].char_start, 0);
    assert_eq!(user.last().unwrap().char_end, input.chars().count());
    assert!(
        user.windows(2)
            .all(|pair| pair[0].char_end == pair[1].char_start)
    );
    assert!(
        ranges
            .iter()
            .any(|r| r.source_id == source && r.message_id.ends_with(":assistant"))
    );
    assert!(
        ranges
            .iter()
            .any(|r| r.source_id == source && r.message_id.ends_with(":call"))
    );
    assert!(
        ranges
            .iter()
            .any(|r| r.source_id == source && r.message_id.ends_with(":result"))
    );
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_none()
    );
    drop(statement);
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn late_output_is_rejected_after_range_becomes_active() {
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let raw = "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>";
    let model = Summarize::unmeasured(Arc::new({
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        move |_, _, _, _| {
            let started = Arc::clone(&started);
            let release = Arc::clone(&release);
            Box::pin(async move {
                started.notify_one();
                release.notified().await;
                Ok(raw.into())
            })
        }
    }));
    let (dir, initial) = open_chunked_budget("m18-late-covered", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("first", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let worker = {
        let memory = Arc::clone(&memory);
        tokio::spawn(async move { memory.maintain(false, None).await })
    };
    started.notified().await;
    let state = memory.store.text_observation_state(0).unwrap();
    let page = memory
        .store
        .history_ranges(0, state.boundary, 10_000)
        .unwrap();
    let output = log::ObservationOutput {
        raw: raw.into(),
        log: log::parse(raw, page.fragments()).unwrap(),
    };
    memory
        .store
        .append_text_observation(0, state.snapshot, &page, &output)
        .unwrap();
    release.notify_one();
    assert!(worker.await.unwrap().is_err());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_some()
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn model_failure_retries_uncovered_range() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let model = Summarize::unmeasured(Arc::new({
        let calls = Arc::clone(&calls);
        move |_, _, _, _| {
            let attempt = calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async move {
                if attempt == 0 {
                    Err("temporary failure".into())
                } else {
                    Ok(
                        "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>"
                            .into(),
                    )
                }
            })
        }
    }));
    let (dir, initial) = open_chunked_budget("m18-retry", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("retry fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.is_err());
    assert!(memory.maintain(false, None).await.unwrap());
    assert!(!memory.maintain(false, None).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        1
    );
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_none()
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn preparation_combines_small_messages_into_one_chunk() {
    let requests = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let model = Summarize::unmeasured(Arc::new({
        let requests = Arc::clone(&requests);
        move |input, _, _, _| {
            requests.lock().unwrap().push(input.unwrap());
            Box::pin(async {
                Ok(
                    "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>"
                        .into(),
                )
            })
        }
    }));
    let (dir, initial) = open_chunked_budget("m18-batching", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30_000,
        observation_batch_tokens: 2_000,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input("first small message", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    memory
        .record_input("second small message", &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    {
        let requests = requests.lock().unwrap();
        assert_eq!(requests.len(), 1);
        assert!(requests[0].contains("first small message"));
        assert!(
            requests[0].contains("second small message"),
            "one chunk should use the remaining batch budget"
        );
    }
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn default_interval_prepares_two_chunks_before_activation() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("m18-default-interval", model.clone(), immediate_budget());
    drop(initial);
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), MemoryBudget::default())
            .unwrap(),
    );
    let text = "reliable fact ".repeat(3200);
    let tokens = estimate_tokens(&text);
    assert!(
        (6_000..10_000).contains(&tokens),
        "fixture has {tokens} tokens"
    );
    let gate = crate::turn::TurnGate::new();
    memory.record_input(&text, &gate, 0).await.unwrap().unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    memory.record_input(&text, &gate, 0).await.unwrap().unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        2
    );
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_none()
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn forgotten_in_flight_output_never_enters_queue() {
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
    let (dir, initial) =
        open_chunked_budget("m18-forget-flight", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let source = memory
        .record_input("forgotten fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let worker = {
        let memory = Arc::clone(&memory);
        tokio::spawn(async move { memory.maintain(false, None).await })
    };
    started.notified().await;
    let wm = memory.store.read_working_memory().unwrap();
    memory.forget(&json!({"source_ids":[source], "expected_markdown":wm.row.markdown, "replacement_markdown":wm.row.markdown, "working_memory_version":wm.row.version, "memory_epoch":wm.epoch, "working_memory_resource":wm.resource}), None).await.unwrap();
    release.notify_one();
    assert!(worker.await.unwrap().is_err());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
    assert!(
        memory
            .store
            .history_ranges(1, None, 10_000)
            .unwrap()
            .fragments()
            .is_empty()
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn current_text_database_initializes_queue_without_changing_active_history() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = super::tests::open_text_budget("m18-existing-current", model.clone());
    memory
        .record_input("original fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(true, None).await.unwrap());
    let before = memory.store.text_observation_state(0).unwrap().text;
    memory.quiesce().await;
    drop(memory);
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    conn.execute("DROP TABLE observation_text_queue", [])
        .unwrap();
    drop(conn);
    let memory =
        MemoryStore::open_with_budget(&dir, model, clock_at(9_000), immediate_budget()).unwrap();
    assert_eq!(memory.store.text_observation_state(0).unwrap().text, before);
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
    drop(conn);
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn uncertain_queue_sync_recovers_without_repeating_model_call() {
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let model = Summarize::unmeasured(Arc::new({
        let calls = Arc::clone(&calls);
        move |_, _, _, _| {
            calls.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {
                Ok(
                    "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>"
                        .into(),
                )
            })
        }
    }));
    let (dir, initial) = open_chunked_budget("m18-uncertain", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("first fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory.store.set_before_sync(Some(Arc::new(|_| {
        Err(std::io::Error::other("injected sync failure"))
    })));
    assert!(memory.maintain(false, None).await.is_err());
    memory.store.set_before_sync(None);
    assert!(!memory.maintain(false, None).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        1
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn background_generation_above_activation_still_only_prepares() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = super::tests::open_text_budget("m18-above-activation", model);
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_none()
    );
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        1
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn corrupt_queue_is_rejected_on_reopen_without_resetting_file() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("m18-corrupt-queue", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    memory
        .record_input("fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    memory.quiesce().await;
    drop(memory);
    let path = dir.join("memory.sqlite3");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute("UPDATE observation_text_queue SET ranges='[]'", [])
        .unwrap();
    drop(conn);
    let before = fs::read(&path).unwrap();
    assert!(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).is_err());
    assert_eq!(fs::read(&path).unwrap(), before);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn concurrent_maintenance_has_one_model_owner() {
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let model = Summarize::unmeasured(Arc::new({
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        let calls = Arc::clone(&calls);
        move |_, _, _, _| {
            calls.fetch_add(1, Ordering::SeqCst);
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
    let (dir, initial) = open_chunked_budget("m18-owner", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    memory
        .record_input("fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let first = {
        let memory = Arc::clone(&memory);
        tokio::spawn(async move { memory.maintain(false, None).await })
    };
    started.notified().await;
    let attempted = Arc::new(tokio::sync::Notify::new());
    let second = {
        let memory = Arc::clone(&memory);
        let attempted = Arc::clone(&attempted);
        tokio::spawn(async move {
            attempted.notify_one();
            memory.maintain(false, None).await
        })
    };
    attempted.notified().await;
    tokio::task::yield_now().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    release.notify_one();
    assert!(first.await.unwrap().unwrap());
    assert!(!second.await.unwrap().unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn queue_without_format_marker_is_rejected_without_file_changes() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) = open_chunked_budget("m18-marker", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    memory
        .record_input("fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    memory.quiesce().await;
    drop(memory);
    let path = dir.join("memory.sqlite3");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute("DELETE FROM meta WHERE key='text_observation_format'", [])
        .unwrap();
    drop(conn);
    let before = fs::read(&path).unwrap();
    assert!(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).is_err());
    assert_eq!(fs::read(&path).unwrap(), before);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn queue_rejects_stale_start_even_with_fresh_commit_snapshot() {
    let raw = "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>";
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        Box::pin(async move { Ok(raw.into()) })
    }));
    let (dir, initial) = open_chunked_budget("m18-cursor-cas", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    memory
        .record_input("first fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let before = memory.store.text_observation_state(0).unwrap();
    let page = memory
        .store
        .history_ranges(0, before.boundary.clone(), 10_000)
        .unwrap();
    let output = log::ObservationOutput {
        raw: raw.into(),
        log: log::parse(raw, page.fragments()).unwrap(),
    };
    memory
        .store
        .queue_text_observation(0, before.snapshot, &before.boundary, &page, &output)
        .unwrap();
    let after = memory.store.text_observation_state(0).unwrap();
    assert!(
        after.snapshot > before.snapshot,
        "queue insert must advance commit sequence"
    );
    assert!(
        memory
            .store
            .queue_text_observation(0, after.snapshot, &before.boundary, &page, &output)
            .is_err(),
        "stale generation start must be rejected even with a fresh snapshot"
    );
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        1
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    let reopened = MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap();
    assert!(
        reopened
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_none()
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn foreground_compact_and_background_worker_share_one_maintenance_owner() {
    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let model = Summarize::unmeasured(Arc::new({
        let started = Arc::clone(&started);
        let release = Arc::clone(&release);
        let calls = Arc::clone(&calls);
        move |_, _, _, _| {
            calls.fetch_add(1, Ordering::SeqCst);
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
    let (dir, initial) =
        open_chunked_budget("m18-foreground-owner", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        observation_block_after_tokens: 1,
        raw_activation_tokens: 1,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    memory
        .record_input("first fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let foreground = {
        let memory = Arc::clone(&memory);
        tokio::spawn(async move {
            memory
                .compact_with_wait(&json!({}), std::time::Duration::ZERO)
                .await
        })
    };
    started.notified().await;
    assert!(
        memory.maintenance.try_lock().is_err(),
        "foreground must hold the maintenance lock during the provider await"
    );
    memory.spawn_maintenance();
    tokio::task::yield_now().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    release.notify_one();
    foreground.await.unwrap().unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        loop {
            if !memory.folding.lock().unwrap().running {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_blocks", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    let reopened = MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap();
    assert!(
        reopened
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_some()
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn queue_rejects_start_behind_active_boundary_with_fresh_snapshot() {
    let raw = "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>";
    let model = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        Box::pin(async move { Ok(raw.into()) })
    }));
    let (dir, initial) = open_chunked_budget("m18-active-cas", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30_000,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    memory
        .record_input("first fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let before = memory.store.text_observation_state(0).unwrap();
    let page = memory
        .store
        .history_ranges(0, before.boundary.clone(), 10_000)
        .unwrap();
    let output = log::ObservationOutput {
        raw: raw.into(),
        log: log::parse(raw, page.fragments()).unwrap(),
    };
    memory
        .store
        .append_text_observation(0, before.snapshot, &page, &output)
        .unwrap();
    let after = memory.store.text_observation_state(0).unwrap();
    assert!(after.snapshot > before.snapshot);
    assert!(
        memory
            .store
            .queue_text_observation(0, after.snapshot, &before.boundary, &page, &output)
            .is_err()
    );
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_blocks", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        1
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    let reopened = MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap();
    assert!(
        reopened
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_some()
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m19_activates_queued_prefix_after_threshold_and_reopens() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) = open_chunked_budget("m19-activation", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 30,
        retained_raw_tokens: 10,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input(&"a".repeat(40), &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    memory
        .record_input(&"b".repeat(100), &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_some(),
        "threshold crossing must activate available chunks"
    );
    memory.quiesce().await;
    drop(memory);
    let memory = MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap();
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_some()
    );
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m19_activation_rolls_back_on_commit_failure_then_clears_hints() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>\n<current-task>Old task</current-task>\n<suggested-response>Old response</suggested-response>".into())
        })
    }));
    let (dir, initial) = open_chunked_budget("m19-failure", model.clone(), immediate_budget());
    drop(initial);
    let chunk = "one two three four five six seven eight nine ten ".repeat(10);
    let count = estimate_tokens(&chunk);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: count * 2,
        retained_raw_tokens: count - 1,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input(&chunk, &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    memory
        .record_input(&chunk, &gate, 0)
        .await
        .unwrap()
        .unwrap();
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    conn.execute_batch("CREATE TRIGGER fail_activation BEFORE INSERT ON observation_text_ranges BEGIN SELECT RAISE(ABORT, 'injected activation failure'); END;").unwrap();
    assert!(memory.maintain(false, None).await.is_err());
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_blocks", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    conn.execute_batch("DROP TRIGGER fail_activation").unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    let (task, response): (Option<String>, Option<String>) = conn
        .query_row(
            "SELECT current_task,suggested_response FROM observation_text_blocks",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    assert_eq!((task, response), (None, None));
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    let memory = MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap();
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_some()
    );
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m19_window_sequence_activates_only_contiguous_prefix() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) = open_chunked_budget("m19-window", model.clone(), immediate_budget());
    drop(initial);
    let chunk = "one two three four five six seven eight nine ten ".repeat(10);
    let count = estimate_tokens(&chunk);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: count * 4,
        retained_raw_tokens: count * 2 - 1,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    let gate = crate::turn::TurnGate::new();
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(
            memory
                .record_input(&chunk, &gate, 0)
                .await
                .unwrap()
                .unwrap(),
        );
        assert!(memory.maintain(false, None).await.unwrap());
    }
    ids.push(
        memory
            .record_input(&chunk, &gate, 0)
            .await
            .unwrap()
            .unwrap(),
    );
    assert!(memory.maintain(false, None).await.unwrap());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_blocks", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    let active: Vec<String> = conn
        .prepare("SELECT source_id FROM observation_text_ranges ORDER BY block_id,position")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(active, ids[..2]);
    let pending = memory
        .store
        .history_observation_ranges(
            0,
            memory.store.text_observation_state(0).unwrap().boundary,
            10_000,
        )
        .unwrap();
    let pending_ids: Vec<_> = pending
        .fragments()
        .iter()
        .map(|f| f.message.get("source_id").and_then(Value::as_str).unwrap())
        .collect();
    assert_eq!(pending_ids, vec![ids[2].as_str(), ids[3].as_str()]);
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    let memory = MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap();
    assert_eq!(
        memory
            .store
            .text_queue_boundaries(0, memory.store.text_observation_state(0).unwrap().boundary)
            .unwrap()
            .len(),
        1
    );
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m19_late_result_includes_covered_call_in_request_budget_without_covering_it_again() {
    let requests = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
    let captured = Arc::clone(&requests);
    let model = Summarize::unmeasured(Arc::new(move |input, _, _, _| {
        captured.lock().unwrap().push(input.unwrap());
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = open_chunked_budget("m19-pair-budget", model.clone(), immediate_budget());
    let source = memory
        .record_input("input", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let history = memory.history_for(Some(source), 0).for_run(1);
    history
        .request(
            "pair-id",
            "lookup",
            json!({"query":"distinctive call payload"}),
        )
        .await
        .unwrap();
    history
        .finish(
            "pair-id",
            HistoryOutcome::Succeeded {
                result: json!({"answer":"ok"}),
            },
        )
        .await
        .unwrap();
    let mut boundary = None;
    loop {
        let page = memory
            .store
            .history_observer_range(0, boundary, 10_000)
            .unwrap();
        let is_call = page
            .fragments()
            .iter()
            .any(|f| f.message_id.ends_with(":call"));
        boundary = page.candidate_boundary().cloned();
        if is_call {
            break;
        }
        assert!(!page.is_end());
    }
    assert!(
        memory
            .store
            .history_observer_range(0, boundary.clone(), 20)
            .is_err(),
        "the complete dependency must fit the request budget"
    );
    let page = memory
        .store
        .history_observer_range(0, boundary.clone(), 10_000)
        .unwrap();
    let result_tokens: usize = page
        .fragments()
        .iter()
        .map(|fragment| estimate_tokens(&fragment.payload))
        .sum();
    {
        let doc = memory.doc.lock().await;
        assert!(
            !memory
                .text_reaches_from(doc.generation, result_tokens + 1, boundary.clone())
                .unwrap()
        );
    }
    let before = serde_json::to_value(boundary.as_ref().unwrap()).unwrap();
    let after = serde_json::to_value(page.candidate_boundary().unwrap()).unwrap();
    let call_id = before["covered"]
        .as_object()
        .unwrap()
        .keys()
        .find(|id| id.ends_with(":call"))
        .unwrap();
    assert_eq!(before["covered"][call_id], after["covered"][call_id]);
    assert_eq!(page.input_tokens(), estimate_tokens(page.input()));
    assert!(
        page.fragments()
            .iter()
            .any(|f| f.message_id.ends_with(":result"))
    );
    assert!(
        page.input().contains("distinctive call payload"),
        "the request must carry the covered call dependency"
    );
    assert!(
        page.fragments()
            .iter()
            .all(|f| !f.message_id.ends_with(":call")),
        "dependency is not new coverage"
    );
    let observed = log::observe(&model, &page, "").await.unwrap();
    assert!(requests.lock().unwrap()[0].contains("distinctive call payload"));
    assert!(
        observed
            .log
            .ranges
            .iter()
            .all(|range| !range.message_id.ends_with(":call"))
    );
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m19_forget_removes_activated_ranges_and_queued_tail() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("m19-forget-activation", model.clone(), immediate_budget());
    drop(initial);
    let chunk = "one two three four five six seven eight nine ten ".repeat(10);
    let count = estimate_tokens(&chunk);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: count * 4,
        retained_raw_tokens: count * 2,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let gate = crate::turn::TurnGate::new();
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(
            memory
                .record_input(&chunk, &gate, 0)
                .await
                .unwrap()
                .unwrap(),
        );
        assert!(memory.maintain(false, None).await.unwrap());
    }
    ids.push(
        memory
            .record_input(&chunk, &gate, 0)
            .await
            .unwrap()
            .unwrap(),
    );
    assert!(memory.maintain(false, None).await.unwrap());
    let wm = memory.store.read_working_memory().unwrap();
    memory.forget(&json!({"source_ids":[ids[0]], "expected_markdown":wm.row.markdown, "replacement_markdown":wm.row.markdown, "working_memory_version":wm.row.version, "memory_epoch":wm.epoch, "working_memory_resource":wm.resource}), None).await.unwrap();
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    for table in [
        "observation_text_blocks",
        "observation_text_ranges",
        "observation_text_queue",
    ] {
        let sql = format!("SELECT COUNT(*) FROM {table}");
        assert_eq!(conn.query_row(&sql, [], |r| r.get::<_, i64>(0)).unwrap(), 0);
    }
    let pending = memory
        .store
        .history_observation_ranges(1, None, 10_000)
        .unwrap();
    let actual: Vec<_> = pending
        .fragments()
        .iter()
        .map(|f| f.message.get("source_id").and_then(Value::as_str).unwrap())
        .collect();
    assert_eq!(
        actual,
        ids[1..].iter().map(String::as_str).collect::<Vec<_>>()
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    drop(jobs);
    let reopened = MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap();
    assert!(
        reopened
            .store
            .text_observation_state(1)
            .unwrap()
            .boundary
            .is_none()
    );
    drop(reopened);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m19_uncertain_activation_sync_reopens_without_repeating_prefix() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("m19-activation-sync", model.clone(), immediate_budget());
    drop(initial);
    let chunk = "one two three four five six seven eight nine ten ".repeat(10);
    let count = estimate_tokens(&chunk);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: count * 2,
        retained_raw_tokens: count - 1,
        ..MemoryBudget::default()
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, model.clone(), clock_at(9_000), budget).unwrap(),
    );
    let gate = crate::turn::TurnGate::new();
    memory
        .record_input(&chunk, &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    memory
        .record_input(&chunk, &gate, 0)
        .await
        .unwrap()
        .unwrap();
    memory.store.set_before_sync(Some(Arc::new(|_| {
        Err(std::io::Error::other("injected sync failure"))
    })));
    assert!(memory.maintain(false, None).await.is_err());
    memory.store.set_before_sync(None);
    memory.quiesce().await;
    drop(memory);
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_blocks", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_ranges", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_some()
    );
    assert!(memory.maintain(false, None).await.unwrap());
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_blocks", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m19_default_window_activates_available_chunks_toward_twenty_percent() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("m19-default-window", model.clone(), immediate_budget());
    drop(initial);
    let budget = MemoryBudget::default();
    assert_eq!(
        (
            budget.raw_activation_tokens,
            budget.observation_interval_tokens,
            budget.retained_raw_tokens
        ),
        (30_000, 6_000, 6_000)
    );
    let chunk = "word ".repeat(6_000);
    let count = estimate_tokens(&chunk);
    assert!(
        (6_000..6_100).contains(&count),
        "unexpected fixture token count: {count}"
    );
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    for _ in 0..4 {
        memory
            .record_input(&chunk, &gate, 0)
            .await
            .unwrap()
            .unwrap();
        assert!(memory.maintain(false, None).await.unwrap());
        assert!(
            memory
                .store
                .text_observation_state(0)
                .unwrap()
                .boundary
                .is_none()
        );
    }
    memory
        .record_input(&chunk, &gate, 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_blocks", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        4
    );
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        0
    );
    let state = memory.store.text_observation_state(0).unwrap();
    let pending = memory
        .store
        .history_ranges(0, state.boundary, 10_000)
        .unwrap();
    assert_eq!(
        pending
            .fragments()
            .iter()
            .map(|f| estimate_tokens(&f.payload))
            .sum::<usize>(),
        count
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m19_retains_last_prepared_chunk_at_target() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, initial) =
        open_chunked_budget("m19-retain-prepared", model.clone(), immediate_budget());
    drop(initial);
    let chunk = "one two three four five six seven eight nine ten ".repeat(10);
    let count = estimate_tokens(&chunk);
    let budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: count * 4,
        retained_raw_tokens: count,
        ..MemoryBudget::default()
    };
    let memory =
        Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
    let gate = crate::turn::TurnGate::new();
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(
            memory
                .record_input(&chunk, &gate, 0)
                .await
                .unwrap()
                .unwrap(),
        );
        assert!(memory.maintain(false, None).await.unwrap());
    }
    ids.push(
        memory
            .record_input(&chunk, &gate, 0)
            .await
            .unwrap()
            .unwrap(),
    );
    assert!(memory.maintain(false, None).await.unwrap());
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    let active: Vec<String> = conn
        .prepare("SELECT source_id FROM observation_text_ranges ORDER BY block_id,position")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    assert_eq!(
        active,
        ids[..2],
        "the chunk whose boundary reaches the retention target must remain queued"
    );
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM observation_text_queue", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
    drop(conn);
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn m19_worker_waits_when_no_prepared_chunk_preserves_retention() {
    let model = Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async {
            Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) A fact.\n</observations>".into())
        })
    }));
    let (dir, memory) = super::tests::open_text_budget("m19-retention-wait", model);
    memory
        .record_input("a fact", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.maintain(false, None).await.unwrap());
    let doc = memory.doc.lock().await;
    assert!(
        !memory.work_pending(doc.generation),
        "an ineligible prepared chunk cannot keep the worker pending"
    );
    drop(doc);
    assert!(
        memory
            .store
            .text_observation_state(0)
            .unwrap()
            .boundary
            .is_none()
    );
    assert!(!memory.maintain(false, None).await.unwrap());
    memory.quiesce().await;
    drop(memory);
    fs::remove_dir_all(dir).unwrap();
}
