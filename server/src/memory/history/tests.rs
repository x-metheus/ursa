use crate::memory::*;
use crate::turn::TurnGate;

fn directory(name: &str) -> PathBuf {
    let path = std::env::temp_dir().join(format!(
        "ursa-history-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir_all(&path).unwrap();
    path
}

fn open(path: &Path) -> Arc<MemoryStore> {
    Arc::new(
        MemoryStore::open(
            path,
            Summarize::unmeasured(Arc::new(|_, _, _, _| {
                Box::pin(async {
                    Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
                })
            })),
            Arc::new(|| 9_000),
        )
        .unwrap(),
    )
}

async fn messages(memory: &MemoryStore) -> Value {
    memory
        .call(json!({"action":"history"}), None)
        .await
        .unwrap()
}

mod handles;

#[tokio::test]
async fn confirmed_messages_roundtrip_without_unheard_text_or_duplicate_playback() {
    let path = directory("roundtrip");
    let memory = open(&path);
    let samples: Value =
        serde_json::from_str(include_str!("../../../tests/fixtures/mastra-memory.json")).unwrap();
    let case = samples["cases"]
        .as_array()
        .unwrap()
        .iter()
        .find(|case| case["id"] == "interrupted-confirmed-prefix")
        .unwrap();
    let heard = case["events"][0]["text"].as_str().unwrap();
    let source = memory
        .record_input(heard, &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let initial = messages(&memory).await;
    assert_eq!(initial["messages"].as_array().unwrap().len(), 1);
    let fact = ConfirmedFragment {
        epoch: memory.epoch(),
        source_id: source.clone(),
        playback_id: 11,
        text: case["expected"]["heard_reply_text"]
            .as_str()
            .unwrap()
            .into(),
        jobs: Vec::new(),
        failure_notice: false,
    };
    memory.record_confirmed(&fact).await.unwrap();
    memory.record_confirmed(&fact).await.unwrap();
    memory
        .finish_source(&source, SourceState::Interrupted)
        .await
        .unwrap();
    let saved = messages(&memory).await;
    assert_eq!(saved["messages"].as_array().unwrap().len(), 2);
    assert_eq!(saved["messages"][0]["id"], format!("{source}:user"));
    assert_eq!(saved["messages"][0]["parts"][0]["text"], heard);
    assert_eq!(saved["messages"][1]["id"], format!("{source}:assistant"));
    assert_eq!(saved["messages"][1]["role"], "assistant");
    assert_eq!(saved["messages"][1]["parts"].as_array().unwrap().len(), 1);
    assert_eq!(saved["messages"][1]["parts"][0]["playback_id"], 11);
    assert_eq!(saved["messages"][1]["parts"][0]["text"], fact.text);
    assert_eq!(saved["messages"][1]["source_state"], "interrupted");
    assert_eq!(saved["messages"][1]["source_id"], source);
    assert!(saved["messages"][1]["revision"].as_u64().unwrap() > 1);
    assert!(
        !saved
            .to_string()
            .contains(case["expected"]["unheard_reply_text"].as_str().unwrap())
    );
    memory.quiesce().await;
    drop(memory);
    let reopened = open(&path);
    assert_eq!(messages(&reopened).await, saved);
    drop(reopened);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn equal_words_are_distinct_sources_and_pages_use_stable_positions() {
    let path = directory("positions");
    let memory = open(&path);
    let first = memory
        .record_input("相同原话", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let second = memory
        .record_input("相同原话", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    {
        let mut doc = memory.doc.lock().await;
        let same = doc.clone();
        memory.store.commit(&mut doc, same).unwrap();
    }
    let page = memory
        .call(json!({"action":"history","limit":1}), None)
        .await
        .unwrap();
    assert_eq!(page["messages"].as_array().unwrap().len(), 1);
    assert_eq!(page["messages"][0]["id"], format!("{first}:user"));
    assert!(!page["next_after"].is_null());
    let next = memory
        .call(
            json!({"action":"history","after":page["next_after"],"limit":1}),
            None,
        )
        .await
        .unwrap();
    assert_eq!(next["messages"][0]["id"], format!("{second}:user"));
    assert!(next["next_after"].is_null());
    let second_position = next["messages"][0]["position"].clone();
    // A projection does not renumber survivors when an earlier source leaves.
    // The cross-store authorization/recovery of deletion is covered in M03.
    {
        let mut doc = memory.doc.lock().await;
        let mut next = doc.clone();
        next.sources.retain(|source| source.id != first);
        memory.store.commit(&mut doc, next).unwrap();
    }
    let remaining = messages(&memory).await;
    assert_eq!(remaining["messages"][0]["position"], second_position);
    let third = memory
        .record_input("新的原话", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(third, first);
    assert_ne!(third, second);
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn failed_source_commit_does_not_publish_a_message() {
    let path = directory("failed-write");
    let memory = open(&path);
    let connection = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    connection
        .execute_batch(
            "CREATE TRIGGER reject_source BEFORE INSERT ON sources
             BEGIN SELECT RAISE(ABORT, 'history transaction unavailable'); END;",
        )
        .unwrap();
    let failed = memory
        .record_input("不能提交的原话", &TurnGate::new(), 0)
        .await;
    connection
        .execute_batch("DROP TRIGGER reject_source")
        .unwrap();
    assert!(
        failed
            .unwrap_err()
            .to_string()
            .contains("history transaction unavailable")
    );
    assert!(
        messages(&memory).await["messages"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    drop(memory);
    let reopened = open(&path);
    assert!(
        messages(&reopened).await["messages"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    drop(reopened);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn no_input_delivery_is_only_an_assistant_message() {
    let path = directory("delivery");
    let memory = open(&path);
    let source = memory.record_delivery("job-7").await.unwrap();
    assert!(
        messages(&memory).await["messages"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    memory
        .append_result_segment(memory.epoch(), &source, "工作已经完成。", &["job-7".into()])
        .await
        .unwrap();
    let saved = messages(&memory).await;
    assert_eq!(saved["messages"].as_array().unwrap().len(), 1);
    assert_eq!(saved["messages"][0]["role"], "assistant");
    assert_eq!(saved["messages"][0]["jobs"], json!(["job-7"]));
    assert_eq!(saved["messages"][0]["parts"][0]["jobs"], json!(["job-7"]));
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn legacy_json_history_read_is_explicitly_unsupported() {
    let path = directory("json");
    seed_json_store(&path).unwrap();
    let before = fs::read(path.join("memory.json")).unwrap();
    assert!(crate::memory::store::Store::open(&path).is_err());
    assert_eq!(fs::read(path.join("memory.json")).unwrap(), before);
    assert!(!path.join("memory.sqlite3").exists());
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn pagination_rejects_snapshot_changed_by_a_late_confirmation() {
    let path = directory("late-confirmation");
    let memory = open(&path);
    let mut sources = Vec::new();
    for heard in ["第一句", "第二句", "第三句"] {
        sources.push(
            memory
                .record_input(heard, &TurnGate::new(), 0)
                .await
                .unwrap()
                .unwrap(),
        );
    }
    let page = memory
        .call(json!({"action":"history","limit":2}), None)
        .await
        .unwrap();
    assert!(!page["next_after"].is_null());
    memory
        .append_segment(memory.epoch(), &sources[0], "迟到的播完确认。")
        .await
        .unwrap();
    let stale = memory
        .call(json!({"action":"history","after":page["next_after"]}), None)
        .await;
    assert!(
        stale.is_err(),
        "continuing the old page would silently skip the late message: {stale:?}"
    );
    assert!(stale.unwrap_err().contains("changed"));
    let refreshed = messages(&memory).await;
    assert_eq!(refreshed["messages"].as_array().unwrap().len(), 4);
    assert_eq!(
        refreshed["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|message| message["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec![
            format!("{}:user", sources[0]),
            format!("{}:user", sources[1]),
            format!("{}:user", sources[2]),
            format!("{}:assistant", sources[0]),
        ],
        "message creation order follows the actual first confirmation"
    );
    assert_eq!(
        refreshed["messages"][3]["parts"][0]["text"],
        "迟到的播完确认。"
    );
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn a_new_snapshot_after_the_last_page_includes_late_messages_in_creation_order() {
    let path = directory("tail-refresh");
    let memory = open(&path);
    let first = memory
        .record_input("先前的一句", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let second = memory
        .record_input("后来的一句", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let before = messages(&memory).await;
    assert!(
        before["next_after"].is_null(),
        "pagination is not a change subscription"
    );
    memory
        .append_segment(memory.epoch(), &first, "已经确认的迟到片段。")
        .await
        .unwrap();
    let current = messages(&memory).await;
    assert_eq!(current["messages"].as_array().unwrap().len(), 3);
    assert_eq!(current["messages"][0]["id"], format!("{first}:user"));
    assert_eq!(current["messages"][1]["id"], format!("{second}:user"));
    assert_eq!(current["messages"][2]["id"], format!("{first}:assistant"));
    assert_eq!(
        current["messages"][0]["position"],
        before["messages"][0]["position"]
    );
    assert_eq!(
        current["messages"][1]["position"],
        before["messages"][1]["position"]
    );
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn invalid_cursor_or_limit_is_rejected() {
    let path = directory("bounds");
    let memory = open(&path);
    for args in [
        json!({"action":"history","limit":0}),
        json!({"action":"history","after":{"position":{"sequence":1,"source":1,"message":4},"snapshot":1}}),
        json!({"action":"history","after":{"position":{"sequence":1,"source":0,"message":0},"snapshot":1}}),
        json!({"action":"history","after":{"position":{"sequence":1,"source":1,"message":0},"snapshot":0}}),
        json!({"action":"history","after":"not-a-position"}),
    ] {
        assert!(memory.call(args, None).await.is_err());
    }
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn tool_history_records_only_complete_pairs_and_rejects_conflicts() {
    use super::{HistoryOutcome, ToolEvent, ToolScope};
    let path = directory("tool-pair");
    let memory = open(&path);
    let source = memory
        .record_input("tool input", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let scope = ToolScope {
        source_id: source.clone(),
        run: 7,
        epoch: memory.epoch(),
    };
    let request = ToolEvent::Request {
        call_id: "call".into(),
        tool: "lookup".into(),
        arguments: json!({"q":"x"}),
    };
    assert_eq!(
        memory.record_tool(&scope, request.clone()).await.unwrap()["created"],
        true
    );
    assert_eq!(
        memory.record_tool(&scope, request.clone()).await.unwrap()["created"],
        false
    );
    assert_eq!(
        messages(&memory).await["messages"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let conflict = ToolEvent::Request {
        call_id: "call".into(),
        tool: "other".into(),
        arguments: json!({"q":"x"}),
    };
    assert!(memory.record_tool(&scope, conflict).await.is_err());
    let finish = ToolEvent::Finish {
        call_id: "call".into(),
        outcome: HistoryOutcome::Succeeded {
            result: json!({"value":42}),
        },
    };
    assert_eq!(
        memory.record_tool(&scope, finish.clone()).await.unwrap()["created"],
        true
    );
    assert_eq!(
        memory.record_tool(&scope, finish).await.unwrap()["created"],
        false
    );
    memory
        .finish_source(&source, SourceState::Interrupted)
        .await
        .unwrap();
    let saved = messages(&memory).await;
    assert_eq!(saved["messages"].as_array().unwrap().len(), 3);
    assert_eq!(saved["messages"][1]["role"], "assistant");
    assert_eq!(saved["messages"][2]["role"], "tool");
    drop(memory);
    let reopened = open(&path);
    assert_eq!(messages(&reopened).await, saved);
    drop(reopened);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn tool_history_rejects_stale_conflicting_and_missing_facts_and_forgets_rows() {
    use super::{HistoryOutcome, ToolEvent, ToolScope};
    let path = directory("tool-forget");
    let memory = open(&path);
    let source = memory
        .record_input("one", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let scope = ToolScope {
        source_id: source.clone(),
        run: 1,
        epoch: memory.epoch(),
    };
    let request = ToolEvent::Request {
        call_id: "id".into(),
        tool: "test".into(),
        arguments: json!({}),
    };
    let finish = ToolEvent::Finish {
        call_id: "id".into(),
        outcome: HistoryOutcome::Failed {
            error: json!("failure"),
        },
    };
    assert!(memory.record_tool(&scope, finish.clone()).await.is_err());
    let mut invalid = scope.clone();
    invalid.source_id = "source-999".into();
    assert!(memory.record_tool(&invalid, request.clone()).await.is_err());
    invalid = scope.clone();
    invalid.epoch += 1;
    assert!(memory.record_tool(&invalid, request.clone()).await.is_err());
    invalid = scope.clone();
    invalid.run = 0;
    assert!(memory.record_tool(&invalid, request.clone()).await.is_err());
    memory.record_tool(&scope, request).await.unwrap();
    memory.record_tool(&scope, finish).await.unwrap();
    let conflict = ToolEvent::Finish {
        call_id: "id".into(),
        outcome: HistoryOutcome::Cancelled {
            external_effects: "unknown".into(),
        },
    };
    assert!(memory.record_tool(&scope, conflict.clone()).await.is_err());
    memory
        .call(
            json!({"action":"forget","source_ids":[source],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .unwrap();
    assert!(memory.record_tool(&scope, conflict).await.is_err());
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    let count: i64 = conn
        .query_row("SELECT count(*) FROM history_tools", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 0);
    drop(conn);
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn tool_history_transaction_failure_and_long_result_preserve_truth() {
    use super::{HistoryOutcome, ToolEvent, ToolScope};
    let path = directory("tool-failure");
    let memory = open(&path);
    let source = memory
        .record_input("one", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let scope = ToolScope {
        source_id: source,
        run: 1,
        epoch: memory.epoch(),
    };
    let request = ToolEvent::Request {
        call_id: "id".into(),
        tool: "test".into(),
        arguments: json!({}),
    };
    memory.record_tool(&scope, request).await.unwrap();
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    conn.execute_batch("CREATE TRIGGER reject_tool BEFORE UPDATE ON history_tools BEGIN SELECT RAISE(ABORT, 'tool write failed'); END;").unwrap();
    let long = "large result ".repeat(20000);
    let finish = ToolEvent::Finish {
        call_id: "id".into(),
        outcome: HistoryOutcome::Succeeded {
            result: json!(long),
        },
    };
    assert!(
        memory
            .record_tool(&scope, finish.clone())
            .await
            .unwrap_err()
            .contains("external effects")
    );
    assert_eq!(
        messages(&memory).await["messages"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    conn.execute_batch("DROP TRIGGER reject_tool").unwrap();
    memory.record_tool(&scope, finish).await.unwrap();
    let stored: String = conn
        .query_row("SELECT outcome FROM history_tools", [], |r| r.get(0))
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&stored).unwrap()["result"],
        long
    );
    assert!(
        memory
            .call(json!({"action":"history"}), None)
            .await
            .unwrap_err()
            .contains("budget")
    );
    drop(conn);
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn tool_history_cursor_and_current_restart_remain_safe() {
    use super::{ToolEvent, ToolScope};
    let path = directory("tool-legacy");
    let memory = open(&path);
    let source = memory
        .record_input("first", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory
        .record_input("second", &TurnGate::new(), 0)
        .await
        .unwrap();
    let scope = ToolScope {
        source_id: source,
        run: 1,
        epoch: memory.epoch(),
    };
    let request = ToolEvent::Request {
        call_id: "a".into(),
        tool: "t".into(),
        arguments: json!(null),
    };
    let page = memory
        .call(json!({"action":"history","limit":1}), None)
        .await
        .unwrap();
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    let tables: i64 = conn
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE name='history_tools'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(tables, 0, "reading must not create the tools table");
    memory.record_tool(&scope, request.clone()).await.unwrap();
    assert!(
        memory
            .call(
                json!({"action":"history","limit":1,"after":page["next_after"]}),
                None
            )
            .await
            .unwrap_err()
            .contains("changed")
    );
    drop(memory);
    let reopened = open(&path);
    let restored = messages(&reopened).await;
    assert_eq!(restored["messages"].as_array().unwrap().len(), 2);
    assert_eq!(restored["messages"][0]["id"], "source-1:user");
    assert_eq!(restored["messages"][1]["id"], "source-2:user");
    assert_eq!(
        reopened.record_tool(&scope, request).await.unwrap()["created"],
        false
    );
    drop(reopened);
    drop(conn);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn tool_history_sync_failure_requires_durable_retry() {
    use super::{ToolEvent, ToolScope};
    let path = directory("tool-sync");
    let memory = open(&path);
    let source = memory
        .record_input("sync", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let scope = ToolScope {
        source_id: source,
        run: 2,
        epoch: memory.epoch(),
    };
    let request = ToolEvent::Request {
        call_id: "id".into(),
        tool: "test".into(),
        arguments: json!({}),
    };
    memory.store.set_before_sync(Some(Arc::new(|_| {
        Err(std::io::Error::other("sync unavailable"))
    })));
    assert!(memory.record_tool(&scope, request.clone()).await.is_err());
    assert!(memory.record_tool(&scope, request.clone()).await.is_err());
    memory.store.set_before_sync(None);
    let retried = memory.record_tool(&scope, request).await.unwrap();
    assert_eq!(retried["created"], false);
    assert_eq!(retried["status"], "requested");
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn tool_messages_follow_creation_order_across_sources_and_runs() {
    use super::{HistoryOutcome, ToolEvent, ToolScope};
    let path = directory("tool-order");
    let memory = open(&path);
    let source = memory
        .record_input("first", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let scope = ToolScope {
        source_id: source.clone(),
        run: 1,
        epoch: memory.epoch(),
    };
    let request = ToolEvent::Request {
        call_id: "same".into(),
        tool: "lookup".into(),
        arguments: json!({"term":"one"}),
    };
    memory.record_tool(&scope, request.clone()).await.unwrap();
    let second = memory
        .record_input("second", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let mut next_run = scope.clone();
    next_run.run = 2;
    memory.record_tool(&next_run, request).await.unwrap();
    let finish = ToolEvent::Finish {
        call_id: "same".into(),
        outcome: HistoryOutcome::Failed {
            error: json!({"reason":"synthetic"}),
        },
    };
    assert_eq!(
        memory.record_tool(&next_run, finish.clone()).await.unwrap()["status"],
        "failed"
    );
    assert_eq!(
        memory.record_tool(&scope, finish).await.unwrap()["status"],
        "failed"
    );
    // Empty-heard result sources use the same durable ordering. Confirmation
    // and each tool event have their own transaction, even for the same source.
    let empty = memory
        .record_input("", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let empty_scope = ToolScope {
        source_id: empty.clone(),
        run: 1,
        epoch: memory.epoch(),
    };
    for run in [1, 2] {
        let scope = ToolScope {
            run,
            ..empty_scope.clone()
        };
        memory
            .record_tool(
                &scope,
                ToolEvent::Request {
                    call_id: "same".into(),
                    tool: "lookup".into(),
                    arguments: json!({}),
                },
            )
            .await
            .unwrap();
        if run == 1 {
            memory
                .record_confirmed(&ConfirmedFragment {
                    epoch: memory.epoch(),
                    source_id: empty.clone(),
                    playback_id: 77,
                    text: "确认的结果说明".into(),
                    jobs: Vec::new(),
                    failure_notice: false,
                })
                .await
                .unwrap();
        }
        memory
            .record_tool(
                &scope,
                ToolEvent::Finish {
                    call_id: "same".into(),
                    outcome: HistoryOutcome::Succeeded { result: json!(run) },
                },
            )
            .await
            .unwrap();
    }
    let page = memory
        .call(json!({"action":"history","limit":20}), None)
        .await
        .unwrap();
    let rows = page["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 11);
    assert_eq!(rows[0]["id"], format!("{source}:user"));
    assert_eq!(rows[1]["parts"][0]["arguments"]["term"], "one");
    assert_eq!(rows[2]["id"], format!("{second}:user"));
    assert_eq!(rows[3]["role"], "assistant");
    assert_eq!(rows[4]["role"], "tool");
    assert_eq!(rows[5]["role"], "tool");
    assert_eq!(
        rows[1]["parts"][0]["pair_id"],
        rows[5]["parts"][0]["pair_id"]
    );
    assert_eq!(
        rows[3]["parts"][0]["pair_id"],
        rows[4]["parts"][0]["pair_id"]
    );
    assert_ne!(
        rows[1]["parts"][0]["pair_id"],
        rows[3]["parts"][0]["pair_id"]
    );
    let expected: Vec<_> = rows.iter().map(|message| message["id"].clone()).collect();
    let mut actual = Vec::new();
    let mut after = Value::Null;
    for _ in 0..=expected.len() {
        let page = memory
            .call(json!({"action":"history", "limit":1, "after":after}), None)
            .await
            .unwrap();
        let one = page["messages"].as_array().unwrap();
        assert_eq!(one.len(), 1);
        actual.push(one[0]["id"].clone());
        after = page["next_after"].clone();
        if after.is_null() {
            break;
        }
    }
    assert!(after.is_null());
    assert_eq!(
        actual, expected,
        "limit-1 pagination cannot omit calls sharing source and call ID"
    );
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn history_support_probe_distinguishes_legacy_unsequenced_and_broken_schema() {
    let path = directory("support-probe");
    let memory = open(&path);
    let source = memory
        .record_input("probe", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    assert!(memory.store.supports_history().unwrap());
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    conn.execute_batch("CREATE TABLE history_tools (source_id TEXT)")
        .unwrap();
    assert!(memory.store.supports_history().is_err());
    conn.execute_batch("DROP TABLE history_tools").unwrap();
    conn.execute("UPDATE sources SET user_sequence=0 WHERE id=?1", [&source])
        .unwrap();
    assert!(!memory.store.supports_history().unwrap());
    conn.execute("UPDATE sources SET user_sequence=1 WHERE id=?1", [&source])
        .unwrap();
    conn.execute_batch("ALTER TABLE sources DROP COLUMN user_sequence;")
        .unwrap();
    assert!(memory.store.supports_history().is_err());
    conn.execute_batch("ALTER TABLE sources DROP COLUMN assistant_sequence;")
        .unwrap();
    assert!(!memory.store.supports_history().unwrap());
    drop(conn);
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

/// The deletion dependency is the host-recorded read, not a scan of the stored
/// payload: a genuine read of the forgotten source goes with it whatever shape
/// its output took, and an unrelated external result that merely quotes the same
/// id stays.
#[tokio::test]
async fn a_forgotten_source_removes_host_recorded_reads_and_keeps_look_alike_results() {
    let path = directory("refs-edge");
    let memory = open(&path);
    let source = memory
        .record_input("forget fact", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory
        .finish_source(&source, SourceState::Completed)
        .await
        .unwrap();
    // The look-alike lives on a surviving turn, so only the recorded edge can
    // decide whether it goes.
    let survivor = memory
        .record_input("keep fact", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory
        .finish_source(&survivor, SourceState::Completed)
        .await
        .unwrap();
    let epoch = memory.epoch();
    let history = memory.history_for(Some(source.clone()), epoch).for_run(1);
    let survivor_history = memory.history_for(Some(survivor.clone()), epoch).for_run(2);

    history
        .request_with_refs(
            "genuine",
            "memory",
            json!({"action":"recall"}),
            ToolRefs::default().source(&source),
        )
        .await
        .unwrap();
    history
        .finish_with_refs(
            "genuine",
            HistoryOutcome::Succeeded {
                result: json!({"sources":[{"id":source}]}),
            },
            ToolRefs::default().source(&source),
        )
        .await
        .unwrap();

    survivor_history
        .request("lookalike", "mcp_lookup", json!({}))
        .await
        .unwrap();
    survivor_history
        .finish(
            "lookalike",
            HistoryOutcome::Succeeded {
                result: json!({"text": format!("{{\"id\":\"{source}\"}}")}),
            },
        )
        .await
        .unwrap();

    memory
        .forget(
            &json!({"source_ids":[source], "expected_profile":"", "profile":""}),
            None,
        )
        .await
        .unwrap();

    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    let remaining: Vec<String> = conn
        .prepare("SELECT call_id FROM history_tools ORDER BY call_id")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .map(|row| row.unwrap())
        .collect();
    assert_eq!(
        remaining,
        vec!["lookalike".to_owned()],
        "a genuine read goes with its source; a look-alike payload stays"
    );
}

/// A forget must leave no recoverable copy of the pre-forget Markdown in the
/// stored tool columns, not merely hide it from the model page. Completion
/// metadata may stay; the body may not.
#[tokio::test]
async fn a_forget_clears_the_stored_working_memory_body_from_completed_carriers() {
    let path = directory("wm-body");
    let memory = open(&path);
    let source = memory
        .record_input("forget fact", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory
        .finish_source(&source, SourceState::Completed)
        .await
        .unwrap();
    // The read happens on a surviving turn, which is the real carrier case.
    let reader = memory
        .record_input("read the profile", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory
        .finish_source(&reader, SourceState::Completed)
        .await
        .unwrap();
    let epoch = memory.epoch();
    let history = memory.history_for(Some(reader.clone()), epoch).for_run(1);

    // A completed Working Memory read carries the whole Markdown in its outcome.
    let wm = ToolRefs::default().working_memory("resource", 1);
    history
        .request_with_refs(
            "read",
            "memory",
            json!({"action":"working_memory"}),
            wm.clone(),
        )
        .await
        .unwrap();
    history
        .finish_with_refs(
            "read",
            HistoryOutcome::Succeeded {
                result: json!({"markdown":"# User Information\n- **First Name**: 张三\n"}),
            },
            wm,
        )
        .await
        .unwrap();

    memory
        .forget(
            &json!({"source_ids":[source], "expected_profile":"", "profile":""}),
            None,
        )
        .await
        .unwrap();

    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    let (arguments, outcome, removed): (String, Option<String>, i64) = conn
        .query_row(
            "SELECT arguments, outcome, removed FROM history_tools WHERE call_id='read'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .unwrap();
    assert_eq!(removed, 1, "the carrier is marked removed");
    assert!(
        !arguments.contains("张三") && !outcome.as_deref().unwrap_or("").contains("张三"),
        "the stored columns must not keep the pre-forget body: {arguments} / {outcome:?}"
    );
    assert!(
        outcome
            .as_deref()
            .unwrap_or("")
            .contains("\"status\":\"succeeded\""),
        "the real terminal status stays as non-sensitive metadata: {outcome:?}"
    );
}

/// Clearing a carrier's body must never rewrite its real terminal status, and a
/// late finish on a removed carrier must stay idempotent and body-free.
#[tokio::test]
async fn a_forget_strips_carrier_bodies_and_keeps_each_real_terminal_status() {
    let path = directory("wm-status");
    let memory = open(&path);
    let forgotten = memory
        .record_input("forget fact", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory
        .finish_source(&forgotten, SourceState::Completed)
        .await
        .unwrap();
    let reader = memory
        .record_input("read the profile", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    memory
        .finish_source(&reader, SourceState::Completed)
        .await
        .unwrap();
    let epoch = memory.epoch();
    let history = memory.history_for(Some(reader.clone()), epoch).for_run(1);
    let wm = ToolRefs::default().working_memory("resource", 1);
    let body = "# User Information\n- **First Name**: 张三\n";

    for (call, outcome) in [
        (
            "ok",
            HistoryOutcome::Succeeded {
                result: json!({"markdown": body}),
            },
        ),
        (
            "bad",
            HistoryOutcome::Failed {
                error: json!({"markdown": body}),
            },
        ),
        (
            "stopped",
            HistoryOutcome::Cancelled {
                external_effects: format!("may have written {body}"),
            },
        ),
    ] {
        history
            .request_with_refs(
                call,
                "memory",
                json!({"action":"working_memory"}),
                wm.clone(),
            )
            .await
            .unwrap();
        history
            .finish_with_refs(call, outcome, wm.clone())
            .await
            .unwrap();
    }
    // A carrier still waiting for its outcome.
    history
        .request_with_refs(
            "pending",
            "memory",
            json!({"action":"working_memory"}),
            wm.clone(),
        )
        .await
        .unwrap();

    // A repeated finish of the same real outcome writes nothing new. Checked
    // before the forget, because the forget advances the epoch and any old scope
    // is then correctly stale.
    {
        let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
        let before: Option<i64> = conn
            .query_row(
                "SELECT finish_sequence FROM history_tools WHERE call_id='bad'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        history
            .finish_with_refs(
                "bad",
                HistoryOutcome::Failed {
                    error: json!({"markdown": body}),
                },
                wm.clone(),
            )
            .await
            .unwrap();
        let after: Option<i64> = conn
            .query_row(
                "SELECT finish_sequence FROM history_tools WHERE call_id='bad'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(after, before, "a repeated finish must not write again");
    }

    memory
        .forget(
            &json!({"source_ids":[forgotten], "expected_profile":"", "profile":""}),
            None,
        )
        .await
        .unwrap();

    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    let read = |call: &str| -> (String, Option<String>, i64, Option<i64>) {
        conn.query_row(
            "SELECT arguments, outcome, removed, finish_sequence FROM history_tools WHERE call_id=?1",
            [call],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .unwrap()
    };
    for (call, status) in [
        ("ok", "succeeded"),
        ("bad", "failed"),
        ("stopped", "cancelled"),
    ] {
        let (arguments, outcome, removed, _) = read(call);
        let outcome = outcome.expect("a completed carrier keeps its outcome");
        assert_eq!(removed, 1, "{call} is marked removed");
        assert!(
            !arguments.contains("张三") && !outcome.contains("张三"),
            "{call} keeps no body: {arguments} / {outcome}"
        );
        assert!(
            outcome.contains(&format!("\"status\":\"{status}\"")),
            "{call} keeps its real terminal status: {outcome}"
        );
        assert!(
            outcome.contains("payload_removed") || outcome.contains("details removed"),
            "{call} states that the payload was removed: {outcome}"
        );
    }
    assert!(
        !read("stopped").1.unwrap().contains("no external"),
        "cancellation must not imply that no external effect happened"
    );

    // A pending carrier on the old epoch is refused after the forget, so a late
    // body cannot be written into the new epoch. The forget's own pair completes
    // through the continuation epoch, covered by
    // `real_rig::text_voice_builtin_history_survives_forget_epoch`.
    assert!(
        history
            .finish_with_refs(
                "pending",
                HistoryOutcome::Succeeded {
                    result: json!({"markdown": body}),
                },
                wm,
            )
            .await
            .is_err(),
        "a stale late finish must be refused"
    );
    let (arguments, outcome, removed, _) = read("pending");
    assert_eq!(removed, 1);
    assert!(
        !arguments.contains("张三") && !outcome.as_deref().unwrap_or("").contains("张三"),
        "a refused late finish stores no old body: {arguments} / {outcome:?}"
    );
}
