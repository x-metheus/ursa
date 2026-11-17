use super::*;
use crate::context::validate_tokenizer;
use rusqlite::OptionalExtension;
use std::path::{Path, PathBuf};

fn retained(rows: usize) -> Call {
    validate_tokenizer().expect("tokenizer");
    Call {
        id: "direct-1".into(),
        source_id: Some("source-1".into()),
        tool: "big_lookup".into(),
        arguments: json!({"origin":"上海"}),
        outcome: CallOutcome::Succeeded {
            result: ToolOutput::json(rows_json(rows)),
        },
        handling: Handling::Pending,
        retry_at: None,
        history_unconfirmed: false,
    }
}

fn rows_json(rows: usize) -> Value {
    json!({"origin":"上海", "rows":(0..rows).map(|row| format!("标记符-{row:05} 航班 CY{row} 价格 800 CNY")).collect::<Vec<_>>()})
}

fn rendered(call: &Call) -> String {
    match &call.outcome {
        CallOutcome::Succeeded { result } => result.render(),
        _ => panic!("expected a succeeded result"),
    }
}

fn retained_json(rows: usize) -> Value {
    serde_json::to_value(ToolOutput::json(rows_json(rows))).expect("tool output json")
}

#[test]
fn a_result_within_one_page_stays_exactly_as_the_tool_returned_it() {
    let call = retained(4);
    let record = call.model_json(Some(0));
    assert_eq!(record["status"], "succeeded");
    assert_eq!(record["result"], retained_json(4));
    assert!(record.get("retained_tokens").is_none());
    assert_eq!(call.model_json(None)["result"], retained_json(4));
    assert!(call.reference_notice().is_none());
}

#[test]
fn a_large_result_is_reconstructed_from_pages_of_its_retained_body() {
    let call = retained(400);
    let whole = rendered(&call);
    let mut rebuilt = String::new();
    let mut offset = 0usize;
    let mut pages = 0usize;
    loop {
        let record = call.model_json(Some(offset));
        let page = &record["result"];
        assert_eq!(page["reference"], "direct-1");
        assert_eq!(page["offset"], offset);
        let text = page["text"].as_str().expect("page text");
        assert!(
            estimate_tokens(text) <= RESULT_PAGE_TOKENS,
            "one page stays inside the field budget"
        );
        rebuilt.push_str(text);
        pages += 1;
        match page["next_page_offset"].as_u64() {
            Some(next) => offset = next as usize,
            None => {
                assert_eq!(page["complete"], true);
                break;
            }
        }
    }
    assert!(pages > 1, "a 400-row body needs more than one page");
    assert_eq!(
        rebuilt, whole,
        "the pages address the retained body without gaps or copies"
    );
}

#[test]
fn a_page_offset_outside_the_retained_body_is_reported_not_invented() {
    let call = retained(400);
    let characters = rendered(&call).chars().count();
    let exhausted = result_page(&rendered(&call), characters, RESULT_PAGE_TOKENS).expect("tail");
    assert_eq!(exhausted.text, "");
    assert_eq!(exhausted.next, None);
    assert!(result_page(&rendered(&call), characters + 1, RESULT_PAGE_TOKENS).is_none());
    let listed = call.model_json(None);
    assert_eq!(
        listed["result"],
        json!({"reference":"direct-1", "complete":false})
    );
    assert!(
        listed["retained_tokens"]
            .as_u64()
            .is_some_and(|tokens| tokens > RESULT_PAGE_TOKENS as u64)
    );
    let record = call.model_json(Some(characters + 1));
    let result = &record["result"];
    assert_eq!(result["complete"], false);
    assert_eq!(result["reference"], "direct-1");
    assert!(
        result["unavailable"]
            .as_str()
            .is_some_and(|message| message.contains("outside")),
        "an unusable reference says so: {result}"
    );
}

struct Directory(PathBuf);
impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn open(path: &Path) -> Arc<MemoryStore> {
    Arc::new(
        MemoryStore::open(
            path,
            crate::Summarize::unmeasured(Arc::new(|_, _, _, _| {
                Box::pin(async {
                    Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
                })
            })),
            Arc::new(|| 9_000),
        )
        .unwrap(),
    )
}

async fn fixture(name: &str, legacy: bool) -> (Directory, Arc<MemoryStore>, DirectRun) {
    let path = std::env::temp_dir().join(format!(
        "ursa-direct-history-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    std::fs::create_dir_all(&path).unwrap();
    if legacy {
        crate::memory::seed_json_store(&path).unwrap();
    }
    let memory = open(&path);
    if !legacy {
        // Let the authority create its schema, then delete the synthetic seed.
        // Fault tests can install real SQLite triggers without mirroring DDL.
        let seed = memory
            .record_input("schema fixture", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let history = memory
            .history_for(Some(seed.clone()), memory.epoch())
            .for_run(99);
        history
            .request("schema", "fixture", json!({}))
            .await
            .unwrap();
        history
            .finish(
                "schema",
                crate::HistoryOutcome::Succeeded {
                    result: json!(true),
                },
            )
            .await
            .unwrap();
        memory
            .tools(None)
            .call(json!({"action":"forget", "source_ids":[seed], "expected_profile":"", "profile":""}))
            .await
            .unwrap();
    }
    let source = memory
        .record_input("查航班", &TurnGate::new(), 0)
        .await
        .unwrap()
        .unwrap();
    let run = memory.direct.foreground(
        &memory,
        memory.epoch(),
        Some(source),
        Arc::new(TurnGate::new()),
        0,
        false,
    );
    (Directory(path), memory, run)
}

fn stored(path: &Path, call: &str) -> Option<Option<Value>> {
    let connection = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
    connection
        .query_row(
            "SELECT outcome FROM history_tools WHERE call_id=?1",
            [call],
            |row| row.get::<_, Option<String>>(0),
        )
        .optional()
        .unwrap()
        .map(|outcome| outcome.map(|text| serde_json::from_str(&text).unwrap()))
}

#[tokio::test]
async fn history_request_precedes_body_and_restart_reads_facts_without_execution() {
    let (dir, memory, run) = fixture("restart", false).await;
    let path = dir.0.clone();
    let observed = Arc::new(AtomicBool::new(false));
    let seen = observed.clone();
    let calls = Arc::new(AtomicU64::new(0));
    let count = calls.clone();
    let (id, (answer, _)) = run
        .issue("lookup".into(), json!({"destination":"上海"}), async move {
            seen.store(stored(&path, "direct-1") == Some(None), Ordering::Release);
            count.fetch_add(1, Ordering::AcqRel);
            (
                Ok(ToolOutput::json(json!({"flight":"CA1234"}))),
                ToolContext::new(),
            )
        })
        .await
        .unwrap();
    assert!(
        observed.load(Ordering::Acquire),
        "a reliable request must exist before the external body is polled"
    );
    assert_eq!(
        run.publish_result(&id, answer).unwrap(),
        ToolOutput::json(json!({"flight":"CA1234"}))
    );
    assert_eq!(stored(&dir.0, &id).unwrap().unwrap()["status"], "succeeded");
    let history = memory
        .tools(None)
        .call(json!({"action":"history"}))
        .await
        .unwrap();
    assert_eq!(history["messages"].as_array().unwrap().len(), 3);
    assert_eq!(history["messages"][2]["parts"][0]["delivery"], "not_spoken");
    assert_eq!(
        crate::memory::stored_document(&dir.0).unwrap()["sources"][0]["reply"],
        ""
    );
    run.close();
    memory.direct.shutdown().await;
    memory.quiesce().await;
    drop(run);
    drop(memory);
    let reopened = open(&dir.0);
    let source = history["messages"][0]["source_id"]
        .as_str()
        .unwrap()
        .to_string();
    let current = reopened.direct.foreground(
        &reopened,
        reopened.epoch(),
        Some(source),
        Arc::new(TurnGate::new()),
        0,
        false,
    );
    assert_eq!(
        current.act(DirectCallAction::List {}).await.unwrap(),
        json!({"calls":[]})
    );
    let saved = reopened
        .tools(None)
        .call(json!({"action":"history"}))
        .await
        .unwrap();
    assert!(saved.to_string().contains("CA1234"));
    assert_eq!(calls.load(Ordering::Acquire), 1);
    reopened.direct.shutdown().await;
}

#[tokio::test]
async fn history_request_failure_does_not_poll_external_body() {
    let (dir, memory, run) = fixture("request-failure", false).await;
    let connection = rusqlite::Connection::open(dir.0.join("memory.sqlite3")).unwrap();
    connection.execute_batch("CREATE TRIGGER reject_request BEFORE INSERT ON history_tools BEGIN SELECT RAISE(ABORT, 'request unavailable'); END;").unwrap();
    let calls = Arc::new(AtomicU64::new(0));
    let count = calls.clone();
    let ready = memory.direct.ready();
    let before = *ready.borrow();
    let result = run
        .issue("lookup".into(), json!({}), async move {
            count.fetch_add(1, Ordering::AcqRel);
            (Ok(ToolOutput::text("external effect")), ToolContext::new())
        })
        .await;
    assert_eq!(
        calls.load(Ordering::Acquire),
        0,
        "request persistence failure must leave the external future unpolled"
    );
    assert!(
        result
            .unwrap_err()
            .model_output()
            .render()
            .contains("not issued")
    );
    assert_eq!(stored(&dir.0, "direct-1"), None);
    assert!(
        run.act(DirectCallAction::Get {
            id: "direct-1".into(),
            page_offset: None,
        })
        .await
        .is_err(),
        "a rejected attempt is not an issued tool record"
    );
    run.close();
    assert!(!memory.direct.has_ready());
    assert_eq!(
        *ready.borrow(),
        before,
        "a local admission failure must not announce returned tool facts"
    );
    memory.direct.shutdown().await;
}

#[tokio::test]
async fn history_remote_error_text_cannot_impersonate_a_local_admission_refusal() {
    let (dir, memory, run) = fixture("untrusted-refusal", false).await;
    let (id, (answer, _)) = run.issue("lookup".into(), json!({}), async {
        (Err(ToolExecutionError::other("tool was not issued").with_code("direct_not_issued")), ToolContext::new())
    }).await.unwrap();
    assert!(answer.is_err());
    let record = run
        .act(DirectCallAction::Get {
            id: id.clone(),
            page_offset: None,
        })
        .await
        .unwrap();
    assert_eq!(record["status"], "failed");
    assert_eq!(stored(&dir.0, &id).unwrap().unwrap()["status"], "failed");
    memory.direct.shutdown().await;
}

#[tokio::test]
async fn history_result_failure_preserves_actual_effect_and_typed_output() {
    let (dir, memory, run) = fixture("result-failure", false).await;
    let connection = rusqlite::Connection::open(dir.0.join("memory.sqlite3")).unwrap();
    connection.execute_batch("CREATE TRIGGER reject_result BEFORE UPDATE OF outcome ON history_tools BEGIN SELECT RAISE(ABORT, 'result unavailable'); END;").unwrap();
    let calls = Arc::new(AtomicU64::new(0));
    let count = calls.clone();
    let (id, (answer, _)) = run
        .issue("lookup".into(), json!({}), async move {
            count.fetch_add(1, Ordering::AcqRel);
            (
                Ok(ToolOutput::json(json!({"actual_effect":"confirmed"}))),
                ToolContext::new(),
            )
        })
        .await
        .unwrap();
    let published = run.publish_result(&id, answer).unwrap();
    assert!(
        published.render().contains("未可靠"),
        "result-save failure must be explicit"
    );
    assert!(
        published.as_content().iter().any(|part| part
            == &rig::message::ToolResultContent::json(json!({"actual_effect":"confirmed"}))),
        "the actual structured result must survive the warning"
    );
    let status = run
        .act(DirectCallAction::Get {
            id: id.clone(),
            page_offset: None,
        })
        .await
        .unwrap();
    assert_eq!(status["status"], "succeeded");
    assert_eq!(status["history_status"], "unconfirmed");
    assert_eq!(stored(&dir.0, &id), Some(None));
    assert_eq!(calls.load(Ordering::Acquire), 1);
    memory.direct.shutdown().await;
}

#[tokio::test]
async fn history_keeps_late_completion_when_the_old_answer_wait_is_dropped() {
    let (dir, memory, run) = fixture("interrupted", false).await;
    let (started, entered) = oneshot::channel();
    let (finish, returned) = oneshot::channel();
    let issued = run.clone();
    let waiting = tokio::spawn(async move {
        issued
            .issue("lookup".into(), json!({}), async move {
                let _ = started.send(());
                returned.await.unwrap();
                (Ok(ToolOutput::text("late real result")), ToolContext::new())
            })
            .await
    });
    entered.await.unwrap();
    memory
        .finish_source(
            run.0.source.as_deref().unwrap(),
            crate::SourceState::Interrupted,
        )
        .await
        .unwrap();
    let mut ready = memory.direct.ready.subscribe();
    run.close();
    waiting.abort();
    finish.send(()).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(3), ready.changed())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored(&dir.0, "direct-1").unwrap().unwrap()["status"],
        "succeeded"
    );
    memory.direct.shutdown().await;
}

#[tokio::test]
async fn history_forget_prevents_late_results_from_recreating_deleted_facts() {
    let (dir, memory, run) = fixture("forgotten", false).await;
    let (started, entered) = oneshot::channel();
    let issued = run.clone();
    let waiting = tokio::spawn(async move {
        issued
            .issue("lookup".into(), json!({}), async move {
                let _ = started.send(());
                futures::future::pending::<ToolAnswer>().await
            })
            .await
    });
    entered.await.unwrap();
    let source = run.0.source.clone().unwrap();
    let old = memory
        .history_for(Some(source.clone()), memory.epoch())
        .for_run(run.0.run);
    memory
        .tools(None)
        .call(
            json!({"action":"forget", "source_ids":[source], "expected_profile":"", "profile":""}),
        )
        .await
        .unwrap();
    assert!(
        old.finish(
            "direct-1",
            crate::HistoryOutcome::Succeeded {
                result: json!("late")
            }
        )
        .await
        .is_err()
    );
    assert_eq!(stored(&dir.0, "direct-1"), None);
    assert!(waiting.await.unwrap().is_err());
    memory.direct.shutdown().await;
}

#[tokio::test]
async fn history_cancellation_saves_the_winning_local_terminal_state() {
    let (dir, memory, run) = fixture("cancelled", false).await;
    let (started, entered) = oneshot::channel();
    let issued = run.clone();
    let waiting = tokio::spawn(async move {
        issued
            .issue("lookup".into(), json!({}), async move {
                let _ = started.send(());
                futures::future::pending::<ToolAnswer>().await
            })
            .await
    });
    entered.await.unwrap();
    let result = run
        .act(DirectCallAction::Cancel {
            id: "direct-1".into(),
        })
        .await
        .unwrap();
    assert_eq!(result["status"], "cancelled");
    assert!(waiting.await.unwrap().is_err());
    let outcome = stored(&dir.0, "direct-1").unwrap().unwrap();
    assert_eq!(outcome["status"], "cancelled");
    assert!(
        outcome["external_effects"]
            .as_str()
            .unwrap()
            .contains("unknown")
    );
    memory.direct.shutdown().await;
}

#[tokio::test]
async fn history_long_failure_keeps_full_error_with_bounded_live_pages() {
    let (dir, memory, run) = fixture("long-error", false).await;
    let original = ToolOutput::json(rows_json(400));
    let body = original.clone();
    let (id, (answer, _)) = run
        .issue("lookup".into(), json!({}), async move {
            (
                Err(ToolExecutionError::other("lookup refused")
                    .with_model_output(body)
                    .with_retryable(false)),
                ToolContext::new(),
            )
        })
        .await
        .unwrap();
    let published = run.publish_result(&id, answer).unwrap_err();
    assert_eq!(published.retryable(), Some(false));
    assert!(
        published.model_output().render().contains(&id),
        "a long error needs a reference instead of the whole body"
    );
    assert!(!published.model_output().render().contains("标记符-00399"));
    let mut rebuilt = String::new();
    let mut offset = 0;
    loop {
        let status = run
            .act(DirectCallAction::Get {
                id: id.clone(),
                page_offset: Some(offset),
            })
            .await
            .unwrap();
        assert_eq!(status["status"], "failed");
        let page = &status["error"]["output"];
        assert_eq!(page["reference"], id);
        let text = page["text"].as_str().unwrap();
        assert!(estimate_tokens(text) <= RESULT_PAGE_TOKENS);
        rebuilt.push_str(text);
        match page["next_page_offset"].as_u64() {
            Some(next) => offset = next as usize,
            None => break,
        }
    }
    assert_eq!(rebuilt, original.render());
    assert_eq!(
        stored(&dir.0, &id).unwrap().unwrap()["error"]["output"],
        json!(original)
    );
    memory.direct.shutdown().await;
}

#[tokio::test]
async fn history_result_only_answers_cannot_issue_another_external_call() {
    let (dir, memory, _run) = fixture("result-only", false).await;
    let facts = memory.direct.foreground(
        &memory,
        memory.epoch(),
        None,
        Arc::new(TurnGate::new()),
        0,
        true,
    );
    let polled = Arc::new(AtomicBool::new(false));
    let attempted = polled.clone();
    let answer = facts
        .issue("lookup".into(), json!({}), async move {
            attempted.store(true, Ordering::Release);
            (Ok(ToolOutput::text("forbidden")), ToolContext::new())
        })
        .await;
    assert!(answer.is_err());
    assert!(!polled.load(Ordering::Acquire));
    assert_eq!(stored(&dir.0, "direct-1"), None);
    memory.direct.shutdown().await;
}

#[tokio::test]
async fn history_closed_owner_refuses_fact_writes_from_a_held_scope() {
    let (_dir, memory, run) = fixture("closed-scope", false).await;
    let held = memory
        .history_for(run.0.source.clone(), memory.epoch())
        .for_run(run.0.run);
    memory.direct.shutdown().await;
    assert!(held.request("late", "lookup", json!({})).await.is_err());
}
