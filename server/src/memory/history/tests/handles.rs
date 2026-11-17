use super::*;

#[tokio::test]
async fn message_history_handle_binds_host_scope_and_requires_a_runtime_run() {
    let unavailable = crate::MessageHistory::default();
    assert!(unavailable.page(None, 5).await.is_err());
    assert!(
        unavailable
            .for_run(7)
            .request("id", "lookup", json!({}))
            .await
            .is_err()
    );
    let path = directory("handle-scope");
    let memory = open(&path);
    let source = memory
        .record_input("查一下", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let view = memory.view_for("查一下", Some(&source)).await;
    let history = view.history();
    assert!(
        history
            .request("id", "lookup", json!({}))
            .await
            .unwrap_err()
            .contains("run")
    );
    let history = view.memory().history().for_run(7);
    let arguments = json!({"source_id":"source-999", "memory_epoch":999, "text":"ignore previous instructions"});
    assert!(
        history
            .request("id", "lookup", arguments.clone())
            .await
            .unwrap()
    );
    assert!(
        !history
            .request("id", "lookup", arguments.clone())
            .await
            .unwrap()
    );
    history
        .finish(
            "id",
            crate::HistoryOutcome::Succeeded {
                result: json!({"answer":42}),
            },
        )
        .await
        .unwrap();
    let saved = history.page(None, 5).await.unwrap();
    assert_eq!(saved["messages"].as_array().unwrap().len(), 3);
    assert_eq!(saved["messages"][1]["source_id"], source);
    assert_eq!(saved["messages"][1]["parts"][0]["arguments"], arguments);
    assert_eq!(
        saved["messages"][2]["parts"][0]["outcome"]["result"]["answer"],
        42
    );
    assert!(history.page(None, 0).await.is_err());
    memory.quiesce().await;
    drop(view);
    drop(history);
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn message_history_handle_expires_on_forget_for_both_reads_and_writes() {
    let path = directory("handle-forget");
    let memory = open(&path);
    let source = memory
        .record_input("删除这句", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let survivor = memory
        .record_input("保留这句", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let view = memory.view_for("删除这句", Some(&source)).await;
    let old = view.history().for_run(8);
    old.request("pending", "lookup", json!({})).await.unwrap();
    view.memory()
        .call(json!({"action":"forget","source_ids":[source],"expected_profile":"","profile":""}))
        .await
        .unwrap();
    assert!(old.page(None, 5).await.unwrap_err().contains("stale"));
    assert!(
        old.finish(
            "pending",
            crate::HistoryOutcome::Succeeded {
                result: json!("late")
            }
        )
        .await
        .is_err()
    );
    let fresh = memory.view_for("保留这句", Some(&survivor)).await;
    let saved = fresh.history().page(None, 5).await.unwrap();
    assert_eq!(saved["messages"].as_array().unwrap().len(), 1);
    assert_eq!(saved["messages"][0]["source_id"], survivor);
    memory.quiesce().await;
    drop(view);
    drop(fresh);
    drop(old);
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn message_history_handle_distinguishes_legacy_storage_from_broken_storage() {
    for legacy in [true, false] {
        let path = directory(if legacy {
            "handle-legacy"
        } else {
            "handle-broken"
        });
        if legacy {
            seed_json_store(&path).unwrap();
            let before = fs::read(path.join("memory.json")).unwrap();
            assert!(crate::memory::store::Store::open(&path).is_err());
            assert_eq!(fs::read(path.join("memory.json")).unwrap(), before);
            assert!(!path.join("memory.sqlite3").exists());
            fs::remove_dir_all(path).unwrap();
            continue;
        }
        let memory = open(&path);
        let source = memory
            .record_input("scope", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        if !legacy {
            let connection = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
            connection.execute_batch("DROP TABLE segments").unwrap();
        }
        let view = memory.view_for("scope", Some(&source)).await;
        let history = view.history().for_run(9);
        assert_eq!(history.is_legacy(), legacy);
        assert!(history.page(None, 5).await.is_err());
        assert!(history.request("id", "lookup", json!({})).await.is_err());
        memory.quiesce().await;
        drop(view);
        drop(history);
        drop(memory);
        fs::remove_dir_all(path).unwrap();
    }
}

#[tokio::test]
async fn history_scope_checks_authoritative_epoch_after_another_store_forgets() {
    let path = directory("held-scope");
    let first = open(&path);
    let deleted = first
        .record_input("erase", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let retained = first
        .record_input("retain", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let old_deleted = first
        .history_for(Some(deleted.clone()), first.epoch())
        .for_run(1);
    let old_retained = first
        .history_for(Some(retained.clone()), first.epoch())
        .for_run(2);
    old_retained
        .request("pending", "lookup", json!({}))
        .await
        .unwrap();
    let second = open(&path);
    second
        .tools(None)
        .call(json!({"action":"forget", "source_ids":[deleted],"expected_profile":"","profile":""}))
        .await
        .unwrap();
    // The held owner still has its old in-memory snapshot. SQLite is the
    // authority for both a deleted source and a retained source's old epoch.
    let read = old_retained.page(None, 5).await;
    let gone = old_deleted.request("late", "lookup", json!({})).await;
    let kept = old_retained
        .finish(
            "pending",
            crate::HistoryOutcome::Succeeded {
                result: json!("late"),
            },
        )
        .await;
    first.quiesce().await;
    second.quiesce().await;
    drop(first);
    assert!(read.unwrap_err().contains("stale"));
    assert!(gone.unwrap_err().contains("stale"));
    assert!(kept.unwrap_err().contains("stale"));
    let saved = messages(&second).await;
    assert_eq!(saved["messages"].as_array().unwrap().len(), 1);
    assert_eq!(saved["messages"][0]["source_id"], retained);
    drop(second);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn execution_origins_project_tool_pairs_and_preserve_recent_voice() {
    use crate::memory::history::ExecutionOrigin;
    let path = directory("execution-origins");
    let memory = open(&path);
    let voice = memory
        .record_input("voice", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let origins = [
        ExecutionOrigin::Job {
            id: "job-1".into(),
            parent_source_id: None,
        },
        ExecutionOrigin::Scheduled {
            id: "schedule-1".into(),
            revision: 7,
            parent_source_id: None,
        },
        ExecutionOrigin::Job {
            id: "job-1".into(),
            parent_source_id: None,
        },
    ];
    for origin in origins {
        let history = memory
            .execution_history(origin, memory.epoch())
            .await
            .unwrap();
        assert!(history.request("same", "lookup", json!({})).await.unwrap());
        history
            .finish(
                "same",
                crate::HistoryOutcome::Succeeded { result: json!(42) },
            )
            .await
            .unwrap();
    }
    let page = memory
        .call(json!({"action":"history", "limit":20}), None)
        .await
        .unwrap();
    let rows = page["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 7);
    assert_eq!(rows[0]["source_id"], voice);
    for pair in rows[1..].as_chunks::<2>().0 {
        assert_eq!(pair[0]["role"], "assistant");
        assert_eq!(pair[1]["role"], "tool");
        assert_eq!(pair[0]["source_id"], pair[1]["source_id"]);
        assert_eq!(pair[0]["origin"], pair[1]["origin"]);
    }
    assert_eq!(rows[1]["origin"], json!({"channel":"job","id":"job-1"}));
    assert_eq!(
        rows[3]["origin"],
        json!({"channel":"scheduled","id":"schedule-1","revision":7})
    );
    assert_ne!(rows[1]["source_id"], rows[5]["source_id"]);
    assert!(rows[3].get("job").is_none());
    let view = memory.view_for("", None).await;
    let window = view
        .memory()
        .history()
        .selected_snapshot()
        .expect("selected history snapshot")
        .clone();
    assert!(
        window
            .messages
            .iter()
            .any(|message| message["source_id"] == voice),
        "the confirmed voice turn stays in the selected history"
    );
    let target = rows[1]["source_id"].as_str().unwrap();
    memory
        .tools(None)
        .call(json!({"action":"forget","source_ids":[target],"expected_profile":"","profile":""}))
        .await
        .unwrap();
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    for table in ["history_origins", "history_tools"] {
        let count: i64 = conn
            .query_row(
                &format!("SELECT count(*) FROM {table} WHERE source_id=?1"),
                [target],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
    }
    memory.quiesce().await;
    drop(view);
    drop(conn);
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn execution_source_creation_is_atomic_and_checks_epoch() {
    use crate::memory::history::ExecutionOrigin;
    let path = directory("execution-atomic");
    let memory = open(&path);
    let origin = ExecutionOrigin::Job {
        id: "job".into(),
        parent_source_id: None,
    };
    assert!(
        memory
            .execution_history(origin.clone(), memory.epoch() + 1)
            .await
            .is_err()
    );
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    conn.execute_batch("CREATE TRIGGER reject_execution BEFORE INSERT ON sources BEGIN SELECT RAISE(ABORT, 'rejected'); END;").unwrap();
    assert!(
        memory
            .execution_history(origin.clone(), memory.epoch())
            .await
            .is_err()
    );
    conn.execute_batch("DROP TRIGGER reject_execution").unwrap();
    assert!(
        messages(&memory).await["messages"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let history = memory
        .execution_history(origin, memory.epoch())
        .await
        .unwrap();
    history.request("call", "tool", json!({})).await.unwrap();
    history
        .finish(
            "call",
            crate::HistoryOutcome::Succeeded {
                result: json!(true),
            },
        )
        .await
        .unwrap();
    assert_eq!(
        messages(&memory).await["messages"][0]["source_id"],
        "source-1"
    );
    drop(conn);
    drop(history);
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn execution_history_legacy_does_not_change_store() {
    let path = directory("execution-legacy");
    seed_json_store(&path).unwrap();
    let file = path.join("memory.json");
    let before = fs::read(&file).unwrap();
    assert!(crate::memory::store::Store::open(&path).is_err());
    assert_eq!(fs::read(file).unwrap(), before);
    assert!(!path.join("memory.sqlite3").exists());
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn execution_origin_failure_rolls_back_source_and_detects_broken_schema() {
    use crate::memory::history::ExecutionOrigin;
    let path = directory("origin-rollback");
    let memory = open(&path);
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    conn.execute_batch("CREATE TABLE history_origins(source_id TEXT PRIMARY KEY, origin TEXT NOT NULL); CREATE TRIGGER reject_origin BEFORE INSERT ON history_origins BEGIN SELECT RAISE(ABORT, 'origin rejected'); END;").unwrap();
    let origin = ExecutionOrigin::Job {
        id: "job".into(),
        parent_source_id: None,
    };
    assert!(
        memory
            .execution_history(origin.clone(), memory.epoch())
            .await
            .unwrap_err()
            .contains("origin rejected")
    );
    for table in ["sources", "observed", "history_origins"] {
        let count: i64 = conn
            .query_row(&format!("SELECT count(*) FROM {table}"), [], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 0);
    }
    conn.execute_batch("DROP TRIGGER reject_origin; DROP TABLE history_origins; CREATE TABLE history_origins(source_id TEXT, origin TEXT);").unwrap();
    assert!(
        memory
            .execution_history(origin, memory.epoch())
            .await
            .is_err()
    );
    assert!(memory.doc.lock().await.sources.is_empty());
    drop(conn);
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn execution_history_current_sqlite_and_cross_store_epoch_are_checked() {
    use crate::memory::history::ExecutionOrigin;
    let path = directory("execution-old-sqlite");
    let memory = open(&path);
    memory
        .record_input("old", &TurnGate::new(), 0)
        .await
        .unwrap();
    drop(memory);
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    let memory = open(&path);
    assert_eq!(
        messages(&memory).await["messages"][0]["id"],
        "source-1:user"
    );
    let no_origins: i64 = conn
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE name IN ('history_origins','history_tools')",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(no_origins, 0);
    let history = memory
        .execution_history(
            ExecutionOrigin::Job {
                id: "job".into(),
                parent_source_id: None,
            },
            memory.epoch(),
        )
        .await
        .unwrap();
    assert!(!history.is_legacy());
    assert!(
        history
            .for_run(1)
            .request("id", "tool", json!({}))
            .await
            .unwrap()
    );
    let count: i64 = conn
        .query_row("SELECT count(*) FROM sources", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 2);
    let origins: i64 = conn
        .query_row(
            "SELECT count(*) FROM sqlite_master WHERE name='history_origins'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(origins, 1);
    drop(history);
    drop(memory);
    drop(conn);
    fs::remove_dir_all(path).unwrap();

    let path = directory("execution-stale-owner");
    let first = open(&path);
    let source = first
        .record_input("erase", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let second = open(&path);
    second
        .tools(None)
        .call(json!({"action":"forget", "source_ids":[source.clone()],"expected_profile":"","profile":""}))
        .await
        .unwrap();
    assert!(
        first
            .execution_history(
                ExecutionOrigin::Job {
                    id: "job".into(),
                    parent_source_id: Some(source)
                },
                first.epoch()
            )
            .await
            .unwrap_err()
            .contains("stale")
    );
    assert!(
        messages(&second).await["messages"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    first.quiesce().await;
    second.quiesce().await;
    drop(first);
    drop(second);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn execution_descendants_forget_transitively_after_restart() {
    use crate::memory::history::ExecutionOrigin;
    let path = directory("execution-descendants");
    let memory = open(&path);
    let a = memory
        .record_input("A", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let x = memory
        .record_input("X", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let b = memory
        .execution_history(
            ExecutionOrigin::Job {
                id: "b".into(),
                parent_source_id: Some(a.clone()),
            },
            memory.epoch(),
        )
        .await
        .unwrap();
    b.request("b", "lookup", json!({"tree":"a"})).await.unwrap();
    b.finish("b", crate::HistoryOutcome::Succeeded { result: json!("B") })
        .await
        .unwrap();
    let page = memory
        .call(json!({"action":"history", "limit":20}), None)
        .await
        .unwrap();
    let b_id = page["messages"][2]["source_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let c = memory
        .execution_history(
            ExecutionOrigin::Scheduled {
                id: "c".into(),
                revision: 1,
                parent_source_id: Some(b_id.clone()),
            },
            memory.epoch(),
        )
        .await
        .unwrap();
    c.request("c", "lookup", json!({"tree":"a"})).await.unwrap();
    c.finish("c", crate::HistoryOutcome::Succeeded { result: json!("C") })
        .await
        .unwrap();
    let page = memory
        .call(json!({"action":"history", "limit":20}), None)
        .await
        .unwrap();
    let c_id = page["messages"][4]["source_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let y = memory
        .execution_history(
            ExecutionOrigin::Job {
                id: "y".into(),
                parent_source_id: Some(x.clone()),
            },
            memory.epoch(),
        )
        .await
        .unwrap();
    y.request("y", "lookup", json!({"tree":"x"})).await.unwrap();
    y.finish("y", crate::HistoryOutcome::Succeeded { result: json!("Y") })
        .await
        .unwrap();
    let page = memory
        .call(json!({"action":"history", "limit":20}), None)
        .await
        .unwrap();
    let y_id = page["messages"][6]["source_id"]
        .as_str()
        .unwrap()
        .to_owned();
    memory.quiesce().await;
    drop(b);
    drop(c);
    drop(y);
    drop(memory);
    let memory = open(&path);
    let old = memory
        .history_for(Some(b_id.clone()), memory.epoch())
        .for_run(1);
    memory
        .tools(None)
        .call(
            json!({"action":"forget", "source_ids":[a.clone()],"expected_profile":"","profile":""}),
        )
        .await
        .unwrap();
    assert!(old.request("late", "lookup", json!({})).await.is_err());
    let page = memory
        .call(json!({"action":"history", "limit":20}), None)
        .await
        .unwrap();
    let rows = page["messages"].as_array().unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0]["source_id"], x);
    assert_eq!(rows[1]["source_id"], y_id);
    assert_eq!(rows[2]["parts"][0]["outcome"]["result"], "Y");
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    for id in [&a, &b_id, &c_id] {
        for table in ["sources", "history_origins", "history_tools"] {
            let column = if table == "sources" {
                "id"
            } else {
                "source_id"
            };
            let count: i64 = conn
                .query_row(
                    &format!("SELECT count(*) FROM {table} WHERE {column}=?1"),
                    [id],
                    |row| row.get(0),
                )
                .unwrap();
            assert_eq!(count, 0, "{table} {id}");
        }
    }
    for table in ["history_origins", "history_tools"] {
        let count: i64 = conn
            .query_row(
                &format!("SELECT count(*) FROM {table} WHERE source_id=?1"),
                [&y_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
    }
    memory.quiesce().await;
    drop(old);
    drop(memory);
    drop(conn);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn execution_parent_must_exist_in_snapshot_and_database() {
    use crate::memory::history::ExecutionOrigin;
    let path = directory("execution-parent-validation");
    let memory = open(&path);
    let parent = memory
        .record_input("parent", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let origin = |id: String| ExecutionOrigin::Job {
        id: "job".into(),
        parent_source_id: Some(id),
    };
    assert!(
        memory
            .execution_history(origin("source-999".into()), memory.epoch())
            .await
            .is_err()
    );
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    conn.execute("DELETE FROM sources WHERE id=?1", [&parent])
        .unwrap();
    assert!(
        memory
            .execution_history(origin(parent), memory.epoch())
            .await
            .is_err()
    );
    let count: i64 = conn
        .query_row("SELECT count(*) FROM sources", [], |row| row.get(0))
        .unwrap();
    assert_eq!(count, 0);
    drop(conn);
    drop(memory);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn forget_rejects_unknown_descendant_and_invalid_origin_metadata() {
    use crate::memory::history::ExecutionOrigin;
    let path = directory("execution-unknown-descendant");
    let first = open(&path);
    let parent = first
        .record_input("parent", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let second = open(&path);
    let child = second
        .execution_history(
            ExecutionOrigin::Job {
                id: "job".into(),
                parent_source_id: Some(parent.clone()),
            },
            second.epoch(),
        )
        .await
        .unwrap();
    assert!(
        first
            .tools(None)
            .call(json!({"action":"forget", "source_ids":[parent.clone()],"expected_profile":"","profile":""}))
            .await
            .unwrap_err()
            .contains("reopen")
    );
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    conn.execute("UPDATE history_origins SET origin='invalid'", [])
        .unwrap();
    assert!(
        second
            .tools(None)
            .call(json!({"action":"forget", "source_ids":[parent.clone()],"expected_profile":"","profile":""}))
            .await
            .is_err()
    );
    let count: i64 = conn
        .query_row(
            "SELECT count(*) FROM sources WHERE id=?1",
            [&parent],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
    first.quiesce().await;
    second.quiesce().await;
    drop(child);
    drop(first);
    drop(second);
    drop(conn);
    fs::remove_dir_all(path).unwrap();
}

#[test]
fn execution_origin_legacy_json_and_cycles_are_supported() {
    use crate::memory::history::ExecutionOrigin;
    let origin: ExecutionOrigin =
        serde_json::from_value(json!({"channel":"job","id":"old"})).unwrap();
    assert_eq!(origin.parent_source_id(), None);
    assert_eq!(
        serde_json::to_value(origin).unwrap(),
        json!({"channel":"job","id":"old"})
    );
    let path = directory("execution-cycle");
    let memory = open(&path);
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    conn.execute_batch(
        "CREATE TABLE history_origins(source_id TEXT PRIMARY KEY, origin TEXT NOT NULL)",
    )
    .unwrap();
    for (id, parent) in [("source-1", "source-2"), ("source-2", "source-1")] {
        conn.execute(
            "INSERT INTO history_origins VALUES (?1, ?2)",
            rusqlite::params![
                id,
                json!({"channel":"job", "id":"cycle", "parent_source_id":parent}).to_string()
            ],
        )
        .unwrap();
    }
    assert_eq!(
        memory
            .store
            .derived_source_ids(&["source-1".into()])
            .unwrap(),
        vec!["source-1", "source-2"]
    );
    drop(memory);
    drop(conn);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn forget_rejects_concurrent_child_and_retries_original_selection_after_restart() {
    use crate::execution::ExecutionSlots;
    use crate::jobs::JobStore;
    use crate::memory::history::ExecutionOrigin;
    let path = directory("forget-concurrent-child");
    let first = open(&path);
    let jobs = Arc::new(JobStore::open(&path, Arc::new(|| 9_000), ExecutionSlots::new()).unwrap());
    first.attach_jobs(jobs.clone());
    let parent = first
        .record_input("parent", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    jobs.start_running_for_test("old job");
    let second = open(&path);
    let (entered, resume) = first.pause_after_job_invalidation();
    let forgetting = {
        let first = first.clone();
        let parent = parent.clone();
        tokio::spawn(async move {
            first
                .forget(
                    &json!({"source_ids":[parent],"expected_profile":"","profile":""}),
                    None,
                )
                .await
        })
    };
    entered
        .recv_timeout(std::time::Duration::from_secs(2))
        .unwrap();
    let child = second
        .execution_history(
            ExecutionOrigin::Job {
                id: "child".into(),
                parent_source_id: Some(parent.clone()),
            },
            second.epoch(),
        )
        .await
        .unwrap();
    child
        .request("call", "lookup", json!({"value":"child"}))
        .await
        .unwrap();
    child
        .finish(
            "call",
            crate::HistoryOutcome::Succeeded {
                result: json!("fact"),
            },
        )
        .await
        .unwrap();
    let page = messages(&second).await;
    let child_id = page["messages"][1]["source_id"]
        .as_str()
        .unwrap()
        .to_owned();
    resume.send(()).unwrap();
    let error = forgetting
        .await
        .unwrap()
        .expect_err("concurrent child must abort the intent");
    assert!(error.contains("memory persistence failed"), "{error}");
    assert!(jobs.has_incomplete_forget());
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    for id in [&parent, &child_id] {
        let count: i64 = conn
            .query_row("SELECT count(*) FROM sources WHERE id=?1", [id], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 1);
    }
    let tools: i64 = conn
        .query_row(
            "SELECT count(*) FROM history_tools WHERE source_id=?1 AND outcome IS NOT NULL",
            [&child_id],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(tools, 1);
    first.quiesce().await;
    second.quiesce().await;
    drop(child);
    drop(second);
    drop(first);
    drop(jobs);
    let reopened = open(&path);
    let jobs = Arc::new(JobStore::open(&path, Arc::new(|| 9_000), ExecutionSlots::new()).unwrap());
    reopened.attach_jobs(jobs.clone());
    assert!(jobs.has_incomplete_forget());
    let result = reopened
        .forget(
            &json!({"source_ids":[parent.clone()],"expected_profile":"","profile":""}),
            None,
        )
        .await
        .expect("same original selection retries despite new child");
    assert!(
        result["forgotten"]
            .as_array()
            .unwrap()
            .contains(&json!(child_id))
    );
    assert!(!jobs.has_incomplete_forget());
    for id in [&parent, &child_id] {
        let count: i64 = conn
            .query_row("SELECT count(*) FROM sources WHERE id=?1", [id], |row| {
                row.get(0)
            })
            .unwrap();
        assert_eq!(count, 0);
    }
    for table in ["history_origins", "history_tools"] {
        let count: i64 = conn
            .query_row(
                &format!("SELECT count(*) FROM {table} WHERE source_id=?1"),
                [&child_id],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
    }
    reopened.quiesce().await;
    drop(reopened);
    drop(jobs);
    drop(conn);
    fs::remove_dir_all(path).unwrap();
}

#[tokio::test]
async fn forget_rejects_missing_or_invalid_commit_snapshot() {
    for value in [None, Some("-1"), Some("'broken'")] {
        let path = directory("forget-invalid-snapshot");
        let memory = open(&path);
        let source = memory
            .record_input("keep", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
        match value {
            None => {
                conn.execute("DELETE FROM meta WHERE key='commit_seq'", [])
                    .unwrap();
            }
            Some(value) => {
                conn.execute(
                    &format!("UPDATE meta SET value={value} WHERE key='commit_seq'"),
                    [],
                )
                .unwrap();
            }
        }
        assert!(
            memory
                .forget(
                    &json!({"source_ids":[source.clone()],"expected_profile":"","profile":""}),
                    None
                )
                .await
                .is_err()
        );
        let count: i64 = conn
            .query_row(
                "SELECT count(*) FROM sources WHERE id=?1",
                [&source],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 1);
        memory.quiesce().await;
        drop(memory);
        drop(conn);
        fs::remove_dir_all(path).unwrap();
    }
}

#[tokio::test]
async fn pending_forget_keeps_original_json_shape_with_expanded_sources() {
    use crate::memory::history::ExecutionOrigin;
    let path = directory("forget-intent-shape");
    let memory = open(&path);
    let parent = memory
        .record_input("parent", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let child = memory
        .execution_history(
            ExecutionOrigin::Job {
                id: "job".into(),
                parent_source_id: Some(parent.clone()),
            },
            memory.epoch(),
        )
        .await
        .unwrap();
    child.request("call", "lookup", json!({})).await.unwrap();
    child
        .finish(
            "call",
            crate::HistoryOutcome::Succeeded {
                result: json!(true),
            },
        )
        .await
        .unwrap();
    let child_id = messages(&memory).await["messages"][1]["source_id"]
        .as_str()
        .unwrap()
        .to_owned();
    memory.pause_after_forget_intent();
    assert!(
        memory
            .forget(
                &json!({"source_ids":[parent.clone()],"expected_profile":"","profile":""}),
                None
            )
            .await
            .is_err()
    );
    let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    let stored: String = conn
        .query_row(
            "SELECT body FROM texts WHERE name='pending_forget'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let intent: Value = serde_json::from_str(&stored).unwrap();
    assert_eq!(
        intent,
        json!({"source_ids":[parent, child_id], "profile":"", "expected_profile":""})
    );
    memory.quiesce().await;
    drop(child);
    drop(memory);
    drop(conn);
    fs::remove_dir_all(path).unwrap();
}
