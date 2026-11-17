use super::*;
use crate::memory::MemoryStore;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};

/// The file is visible after rename even if directory sync fails. The
/// current process and a reopened process must agree about the accepted job.
#[tokio::test]
async fn start_after_rename_sync_failure_keeps_the_visible_job() {
    let (dir, store) = open_dir("start-dir-sync");
    let target = dir.join("jobs.json");
    let fail = Arc::new(AtomicBool::new(true));
    store.set_test_before_dir_sync(Some(Arc::new(move |path| {
        if path == target && fail.swap(false, Ordering::SeqCst) {
            return Err(std::io::Error::other("injected directory sync failure"));
        }
        Ok(())
    })));
    let mut started = HashMap::new();
    let answer = store
        .call(
            &mut started,
            None,
            json!({"action":"start", "goal":"查航班"}),
        )
        .await
        .unwrap();
    assert_eq!(answer["durability"], "uncertain", "{answer}");
    assert_eq!(answer["id"], "job-1");
    let repeated = store
        .call(
            &mut started,
            None,
            json!({"action":"start", "goal":"查航班"}),
        )
        .await
        .unwrap();
    assert_eq!(repeated["id"], "job-1", "{repeated}");
    assert_eq!(store.status("job-1").unwrap()["status"], "queued");
    assert_eq!(
        serde_json::from_slice::<Value>(&fs::read(dir.join("jobs.json")).unwrap()).unwrap()["jobs"]
            [0]["id"],
        "job-1"
    );
    let memory = Arc::new(
        MemoryStore::open(
            &dir,
            crate::Summarize::unmeasured(Arc::new(|_, _, _, _| {
                Box::pin(async { Ok(String::new()) })
            })),
            clock_at(5_000),
        )
        .unwrap(),
    );
    let tasks = Arc::new(TaskStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap());
    let (mut doubles, _) = refusing_complete("unused");
    let effects = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&effects);
    doubles.complete = Arc::new(move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        Box::pin(futures::stream::iter(std::iter::empty())) as crate::CompletionStream
    });
    let cancel = CancellationToken::new();
    let runner = tokio::spawn(run(
        Arc::clone(&store),
        tasks,
        memory,
        doubles,
        cancel.clone(),
    ));
    let settled = wait_for_terminal(&store, "job-1").await;
    assert!(settled.contains("succeeded"), "{settled}");
    cancel.cancel();
    runner.await.unwrap();
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    let reopened = JobStore::open(&dir, clock_at(6_000), ExecutionSlots::new()).unwrap();
    assert_eq!(reopened.status("job-1").unwrap()["status"], "succeeded");
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn replacement_after_rename_sync_failure_fences_old_completion() {
    let (dir, store) = open_dir("replace-dir-sync");
    store.start("旧航班").unwrap();
    let (_job, token) = store.queued_for_start().unwrap().unwrap();
    let target = dir.join("jobs.json");
    let fail = Arc::new(AtomicBool::new(true));
    store.set_test_before_dir_sync(Some(Arc::new(move |path| {
        if path == target && fail.swap(false, Ordering::SeqCst) {
            return Err(std::io::Error::other("injected directory sync failure"));
        }
        Ok(())
    })));
    let replacement = store.replace("job-1", "新航班").unwrap();
    assert_eq!(replacement["durability"], "uncertain", "{replacement}");
    assert_eq!(replacement["id"], "job-2");
    assert!(token.is_cancelled());
    assert_eq!(store.status("job-1").unwrap()["status"], "cancelled");
    assert_eq!(store.status("job-2").unwrap()["status"], "queued");
    let memory = Arc::new(
        MemoryStore::open(
            &dir,
            crate::Summarize::unmeasured(Arc::new(|_, _, _, _| {
                Box::pin(async { Ok(String::new()) })
            })),
            clock_at(5_000),
        )
        .unwrap(),
    );
    let tasks = Arc::new(TaskStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap());
    store
        .finish("job-1", Ok(("旧结果".into(), None)), &memory, &tasks)
        .await;
    let (mut doubles, _) = refusing_complete("unused");
    let effects = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&effects);
    doubles.complete = Arc::new(move |_, _| {
        count.fetch_add(1, Ordering::SeqCst);
        Box::pin(futures::stream::iter(std::iter::empty())) as crate::CompletionStream
    });
    let cancel = CancellationToken::new();
    let runner = tokio::spawn(run(
        Arc::clone(&store),
        tasks,
        memory,
        doubles,
        cancel.clone(),
    ));
    let settled = wait_for_terminal(&store, "job-2").await;
    assert!(settled.contains("succeeded"), "{settled}");
    cancel.cancel();
    runner.await.unwrap();
    assert_eq!(effects.load(Ordering::SeqCst), 1);
    let reopened = JobStore::open(&dir, clock_at(6_000), ExecutionSlots::new()).unwrap();
    assert_eq!(reopened.status("job-1").unwrap()["status"], "cancelled");
    assert_eq!(reopened.status("job-2").unwrap()["status"], "succeeded");
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn uncertain_cancel_does_not_release_the_goal_in_the_same_completion() {
    let (dir, store) = open_dir("cancel-unsynced-repeat");
    let goal = "查航班";
    let mut previous_completion = HashMap::new();
    store
        .call(
            &mut previous_completion,
            None,
            json!({"action":"start", "goal":goal}),
        )
        .await
        .unwrap();
    let mut started = HashMap::new();
    let target = dir.join("jobs.json");
    let fail = Arc::new(AtomicBool::new(true));
    store.set_test_before_dir_sync(Some(Arc::new(move |path| {
        if path == target && fail.swap(false, Ordering::SeqCst) {
            return Err(std::io::Error::other("injected directory sync failure"));
        }
        Ok(())
    })));
    let error = store
        .call(&mut started, None, json!({"action":"cancel", "id":"job-1"}))
        .await
        .unwrap_err();
    assert!(error.contains("uncertain"), "{error}");
    assert_eq!(store.status("job-1").unwrap()["status"], "cancelled");
    let repeated_cancel = store
        .call(&mut started, None, json!({"action":"cancel", "id":"job-1"}))
        .await
        .unwrap();
    assert_eq!(repeated_cancel["status"], "cancelled", "{repeated_cancel}");
    assert_eq!(
        repeated_cancel["durability"], "uncertain",
        "{repeated_cancel}"
    );
    let repeated = store
        .call(&mut started, None, json!({"action":"start", "goal":goal}))
        .await
        .unwrap();
    assert_eq!(repeated["id"], "job-1", "{repeated}");
    assert_eq!(repeated["status"], "cancelled", "{repeated}");
    assert_eq!(repeated["durability"], "uncertain", "{repeated}");
    let later_completion = store
        .call(
            &mut HashMap::new(),
            None,
            json!({"action":"start", "goal":goal}),
        )
        .await
        .unwrap();
    assert_eq!(later_completion["id"], "job-1", "{later_completion}");
    assert_eq!(
        later_completion["durability"], "uncertain",
        "{later_completion}"
    );
    assert_eq!(store.state.lock().unwrap().doc.jobs.len(), 1);

    drop(previous_completion);
    drop(store);
    let reopened = JobStore::open(&dir, clock_at(6_000), ExecutionSlots::new()).unwrap();
    let accepted_after_reopen = reopened.start(goal).unwrap();
    assert_eq!(
        accepted_after_reopen["id"], "job-2",
        "{accepted_after_reopen}"
    );
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn uncertain_replace_keeps_the_previous_goal_in_the_new_completion() {
    let (dir, store) = open_dir("replace-unsynced-cross-completion");
    let old_goal = "查航班";
    let new_goal = "查周五航班";
    let mut previous_completion = HashMap::new();
    store
        .call(
            &mut previous_completion,
            None,
            json!({"action":"start", "goal":old_goal}),
        )
        .await
        .unwrap();
    let mut started = HashMap::new();
    let target = dir.join("jobs.json");
    let fail = Arc::new(AtomicBool::new(true));
    store.set_test_before_dir_sync(Some(Arc::new(move |path| {
        if path == target && fail.swap(false, Ordering::SeqCst) {
            return Err(std::io::Error::other("injected directory sync failure"));
        }
        Ok(())
    })));
    let replacement = store
        .call(
            &mut started,
            None,
            json!({"action":"replace", "id":"job-1", "goal":new_goal}),
        )
        .await
        .unwrap();
    assert_eq!(replacement["id"], "job-2", "{replacement}");
    assert_eq!(replacement["durability"], "uncertain", "{replacement}");
    let repeated_replace = store
        .call(
            &mut started,
            None,
            json!({"action":"replace", "id":"job-1", "goal":new_goal}),
        )
        .await
        .unwrap();
    assert_eq!(repeated_replace["id"], "job-2", "{repeated_replace}");
    assert_eq!(
        repeated_replace["durability"], "uncertain",
        "{repeated_replace}"
    );

    let repeated_old = store
        .call(
            &mut started,
            None,
            json!({"action":"start", "goal":old_goal}),
        )
        .await
        .unwrap();
    assert_eq!(repeated_old["id"], "job-1", "{repeated_old}");
    assert_eq!(repeated_old["status"], "cancelled", "{repeated_old}");
    assert_eq!(repeated_old["replaced_by"], "job-2", "{repeated_old}");
    assert_eq!(repeated_old["durability"], "uncertain", "{repeated_old}");
    let later_completion = store
        .call(
            &mut HashMap::new(),
            None,
            json!({"action":"start", "goal":old_goal}),
        )
        .await
        .unwrap();
    assert_eq!(later_completion["id"], "job-1", "{later_completion}");
    assert_eq!(
        later_completion["durability"], "uncertain",
        "{later_completion}"
    );
    assert_eq!(store.state.lock().unwrap().doc.jobs.len(), 2);

    let repeated_successor = store
        .call(
            &mut started,
            None,
            json!({"action":"start", "goal":new_goal}),
        )
        .await
        .unwrap();
    assert_eq!(repeated_successor["id"], "job-2", "{repeated_successor}");
    assert_eq!(
        repeated_successor["status"], "queued",
        "{repeated_successor}"
    );
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn successful_replace_releases_the_old_goal_for_an_explicit_new_start() {
    let (dir, store) = open_dir("replace-repeat-success-cross-completion");
    let old_goal = "查航班";
    let mut previous_completion = HashMap::new();
    store
        .call(
            &mut previous_completion,
            None,
            json!({"action":"start", "goal":old_goal}),
        )
        .await
        .unwrap();
    let mut started = HashMap::new();
    let replacement = store
        .call(
            &mut started,
            None,
            json!({"action":"replace", "id":"job-1", "goal":"查周五航班"}),
        )
        .await
        .unwrap();
    assert_eq!(replacement["id"], "job-2", "{replacement}");
    assert!(replacement["durability"].is_null(), "{replacement}");
    let accepted = store
        .call(
            &mut started,
            None,
            json!({"action":"start", "goal":old_goal}),
        )
        .await
        .unwrap();
    assert_eq!(accepted["id"], "job-3", "{accepted}");
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn uncertain_forget_does_not_release_the_goal_in_the_same_completion() {
    let (dir, store) = open_dir("forget-unsynced-repeat");
    let goal = "查航班";
    let mut previous_completion = HashMap::new();
    store
        .call(
            &mut previous_completion,
            None,
            json!({"action":"start", "goal":goal}),
        )
        .await
        .unwrap();
    let mut started = HashMap::new();
    let target = dir.join("jobs.json");
    let fail = Arc::new(AtomicBool::new(true));
    store.set_test_before_dir_sync(Some(Arc::new(move |path| {
        if path == target && fail.swap(false, Ordering::SeqCst) {
            return Err(std::io::Error::other("injected directory sync failure"));
        }
        Ok(())
    })));
    let previous = store.begin_forget_release_hold().unwrap();
    let error = store.invalidate_for_forget(Vec::new()).unwrap_err();
    assert!(error.contains("uncertain"), "{error}");
    store.rollback_forget_release_hold(previous);
    let forgotten = store.status("job-1").unwrap();
    assert_eq!(forgotten["forgotten"], true, "{forgotten}");
    let blocked = store
        .call(&mut started, None, json!({"action":"start", "goal":goal}))
        .await
        .unwrap_err();
    assert!(blocked.contains("did not complete"), "{blocked}");
    assert_eq!(store.state.lock().unwrap().doc.jobs.len(), 1);
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn successful_cancel_releases_the_goal_in_the_same_completion() {
    let (dir, store) = open_dir("cancel-repeat-success");
    let goal = "查航班";
    let mut previous_completion = HashMap::new();
    store
        .call(
            &mut previous_completion,
            None,
            json!({"action":"start", "goal":goal}),
        )
        .await
        .unwrap();
    let mut started = HashMap::new();
    let cancelled = store
        .call(&mut started, None, json!({"action":"cancel", "id":"job-1"}))
        .await
        .unwrap();
    assert_eq!(cancelled["status"], "cancelled");
    let repeated = store
        .call(&mut started, None, json!({"action":"start", "goal":goal}))
        .await
        .unwrap();
    assert_eq!(repeated["id"], "job-2", "{repeated}");
    let _ = fs::remove_dir_all(dir);
}

async fn staged_job_profile(
    memory: &Arc<MemoryStore>,
    tasks: &Arc<TaskStore>,
) -> Arc<crate::TurnSlot> {
    let history = memory
        .execution_history(
            crate::memory::ExecutionOrigin::Job {
                id: "job-1".into(),
                parent_source_id: None,
            },
            memory.epoch(),
        )
        .await
        .unwrap();
    let source = history.source_id().expect("execution source").to_owned();
    let turns = Arc::new(crate::TurnSlot::new());
    let view = turns.prepare(1, memory.view("").await, memory.clone(), tasks.clone());
    turns.set_source(1, source);
    assert_eq!(
        view.write(crate::TextTarget::Profile, "靠窗座位"),
        crate::WriteOutcome::Staged
    );
    turns
}

#[tokio::test]
async fn terminal_dir_sync_failure_blocks_result_until_reopen() {
    let (dir, store) = open_dir("terminal-unsynced");
    store.start("查航班并记录座位偏好").unwrap();
    store.queued_for_start().unwrap().unwrap();
    let memory = Arc::new(
        MemoryStore::open(
            &dir,
            crate::Summarize::unmeasured(Arc::new(|_, _, _, _| {
                Box::pin(async { Ok(String::new()) })
            })),
            clock_at(5_000),
        )
        .unwrap(),
    );
    let tasks = Arc::new(TaskStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap());
    let turns = staged_job_profile(&memory, &tasks).await;
    let target = dir.join("jobs.json");
    store.set_test_before_dir_sync(Some(Arc::new(move |path| {
        if path == target {
            let file: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
            if file["jobs"][0]["status"] == "succeeded" {
                return Err(std::io::Error::other(
                    "injected terminal directory sync failure",
                ));
            }
        }
        Ok(())
    })));
    store
        .finish(
            "job-1",
            Ok(("查到了航班".into(), turns.take(1))),
            &memory,
            &tasks,
        )
        .await;
    let error = store.status("job-1").unwrap_err();
    assert!(
        error.contains("job-1") && error.contains("档案") && error.contains("uncertain"),
        "{error}"
    );
    assert!(store.claim_delivery().is_none());
    assert!(store.start("再查航班").is_err());
    let reopened = Arc::new(JobStore::open(&dir, clock_at(6_000), ExecutionSlots::new()).unwrap());
    assert_eq!(reopened.status("job-1").unwrap()["status"], "succeeded");
    let delivery = reopened.claim_delivery().unwrap();
    assert_eq!(delivery.text, "查到了航班");
    assert!(
        reopened.claim_delivery().is_none(),
        "the reserved result is offered once"
    );
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn unverified_rename_stops_all_job_writes_and_old_worker() {
    let (dir, store) = open_dir("unverified-dir-sync");
    store.start("旧航班").unwrap();
    let (_job, token) = store.queued_for_start().unwrap().unwrap();
    let target = dir.join("jobs.json");
    store.set_test_before_dir_sync(Some(Arc::new(move |path| {
        if path == target {
            fs::write(path, b"{unverifiable").unwrap();
            return Err(std::io::Error::other("injected failure after rename"));
        }
        Ok(())
    })));
    let error = store.replace("job-1", "新航班").unwrap_err();
    assert!(error.contains("uncertain"), "{error}");
    assert!(!error.contains("unchanged"), "{error}");
    assert!(token.is_cancelled());
    let memory = MemoryStore::open(
        &dir,
        crate::Summarize::unmeasured(Arc::new(|_, _, _, _| Box::pin(async { Ok(String::new()) }))),
        clock_at(5_000),
    )
    .unwrap();
    let tasks = TaskStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap();
    store
        .finish("job-1", Ok(("旧结果".into(), None)), &memory, &tasks)
        .await;
    assert_eq!(fs::read(dir.join("jobs.json")).unwrap(), b"{unverifiable");
    assert!(
        store
            .start("第三个航班")
            .unwrap_err()
            .contains("storage error")
    );
    assert!(!store.is_executing());
    let _ = fs::remove_dir_all(dir);
}

/// A finished external query staged a 档案 change. The marker save succeeds,
/// then the terminal write fails before rename. Recovery ties the visible
/// 档案 to this job without claiming the final answer was saved.
#[tokio::test]
async fn restart_after_local_commit_and_failed_terminal_save_names_the_local_change() {
    let (dir, store) = open_dir("local-commit-terminal-failure");
    store.start("查航班并记录座位偏好").unwrap();
    let (_job, _) = store.queued_for_start().unwrap().unwrap();
    let memory = Arc::new(
        MemoryStore::open(
            &dir,
            crate::Summarize::unmeasured(Arc::new(|_, _, _, _| {
                Box::pin(async { Ok(String::new()) })
            })),
            clock_at(5_000),
        )
        .unwrap(),
    );
    let tasks = Arc::new(TaskStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap());
    let turns = staged_job_profile(&memory, &tasks).await;
    let pending = turns.take(1).expect("staged change");
    let target = dir.join("jobs.json");
    store.set_test_after_save(Some(Arc::new(move |path| {
        if path == target {
            let file: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
            if file["jobs"][0]["local_commit"].is_array() {
                fs::create_dir(path.with_extension("json.tmp")).unwrap();
            }
        }
    })));
    store
        .finish(
            "job-1",
            Ok(("查到了航班".into(), Some(pending))),
            &memory,
            &tasks,
        )
        .await;
    assert_eq!(
        memory.checked_contents(crate::TextTarget::Profile).unwrap(),
        "靠窗座位"
    );
    assert!(!dir.join("档案").exists());
    for action in [
        json!({"action":"get", "id":"job-1"}),
        json!({"action":"list"}),
    ] {
        let error = store
            .call(&mut HashMap::new(), None, action)
            .await
            .unwrap_err();
        assert!(error.contains("job-1"), "{error}");
        assert!(error.contains("档案"), "{error}");
        assert!(error.contains("当前") && error.contains("可能"), "{error}");
    }
    fs::remove_dir(dir.join("jobs.json.tmp")).unwrap();
    let reopened = JobStore::open(&dir, clock_at(6_000), ExecutionSlots::new()).unwrap();
    let job = reopened.status("job-1").unwrap();
    assert_eq!(job["status"], "interrupted");
    assert!(job["error"].as_str().unwrap().contains("档案"), "{job}");
    assert!(job["error"].as_str().unwrap().contains("当前"), "{job}");
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn failed_local_commit_marker_never_applies_the_profile() {
    let (dir, store) = open_dir("local-marker-failure");
    store.start("查航班并记录偏好").unwrap();
    store.queued_for_start().unwrap().unwrap();
    let memory = MemoryStore::open(
        &dir,
        crate::Summarize::unmeasured(Arc::new(|_, _, _, _| Box::pin(async { Ok(String::new()) }))),
        clock_at(5_000),
    )
    .unwrap();
    let tasks = TaskStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap();
    let turns = crate::TurnSlot::new();
    turns.begin(
        1,
        String::new(),
        String::new(),
        Default::default(),
        memory.epoch(),
    );
    turns.stage_text(1, crate::TextTarget::Profile, "靠窗座位".into());
    fs::create_dir(dir.join("jobs.json.tmp")).unwrap();
    store
        .finish(
            "job-1",
            Ok(("找到航班".into(), turns.take(1))),
            &memory,
            &tasks,
        )
        .await;
    assert!(
        !dir.join("档案").exists(),
        "an unsaved marker forbids the local commit"
    );
    fs::remove_dir(dir.join("jobs.json.tmp")).unwrap();
    let reopened = JobStore::open(&dir, clock_at(6_000), ExecutionSlots::new()).unwrap();
    let job = reopened.status("job-1").unwrap();
    assert_eq!(job["status"], "interrupted");
    assert!(!job["error"].as_str().unwrap().contains("本机"));
    let _ = fs::remove_dir_all(dir);
}

fn clock_at(now: u64) -> Clock {
    let now = Arc::new(AtomicU64::new(now));
    Arc::new(move || now.load(Ordering::SeqCst))
}

fn open_dir(name: &str) -> (std::path::PathBuf, Arc<JobStore>) {
    let dir = std::env::temp_dir().join(format!(
        "ursa-job-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let store = Arc::new(JobStore::open(&dir, clock_at(5_000), ExecutionSlots::new()).unwrap());
    (dir, store)
}

fn list_text(store: &JobStore) -> String {
    store.list_for_test().to_string()
}

/// Record a finished failure the way an execution would, without running one.
fn fail(store: &JobStore, id: &str, reason: &str) {
    let mut state = store.state.lock().expect("jobs");
    let mut doc = state.doc.clone();
    let job = doc.jobs.iter_mut().find(|job| job.id == id).unwrap();
    job.status = Status::Failed;
    job.finished_at = Some((store.clock)());
    job.error = Some(reason.to_string());
    store.persist(&mut state, &doc).unwrap();
    state.doc = doc;
}

#[tokio::test]
async fn a_repeated_start_does_not_report_a_result_another_turn_claimed() {
    let (dir, store) = open_dir("repeat-other-claim");
    let goal = "查明天上海到北京的航班";
    let mut started = HashMap::new();
    store
        .call(&mut started, None, json!({"action":"start","goal":goal}))
        .await
        .unwrap();
    {
        let mut state = store.state.lock().expect("jobs");
        let mut doc = state.doc.clone();
        doc.jobs[0].status = Status::Succeeded;
        doc.jobs[0].result = Some("查到了 CA1234。".into());
        doc.jobs[0].presentation = Some(Presentation::NeverOffered);
        store.save(&doc).unwrap();
        state.doc = doc;
    }
    let other = Arc::new(TurnSlot::new());
    other.begin_delivery(1, 0);
    let other_turn = TurnClaim {
        generation: 1,
        turns: other,
    };
    let claimed = store.read("job-1", Some(&other_turn)).await.unwrap();
    assert_eq!(claimed["status"], "succeeded");
    let same_turn = store
        .call(
            &mut started,
            Some(&other_turn),
            json!({"action":"start","goal":goal}),
        )
        .await
        .unwrap();
    assert_eq!(same_turn["result"], "查到了 CA1234。");
    let current = Arc::new(TurnSlot::new());
    current.begin_delivery(2, 0);
    let current_turn = TurnClaim {
        generation: 2,
        turns: current,
    };
    let reused = store
        .call(
            &mut started,
            Some(&current_turn),
            json!({"action":"start","goal":goal}),
        )
        .await
        .unwrap();
    assert_eq!(reused["id"], "job-1");
    assert_eq!(reused["status"], "succeeded");
    assert!(
        reused["result"].is_null(),
        "another turn owns the result: {reused}"
    );
    assert_eq!(store.status("job-1").unwrap()["result"], "查到了 CA1234。");
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_failed_dispatch_is_reused_until_explicit_forget_releases_its_goal() {
    let (dir, store) = open_dir("failed-repeat-forget");
    let goal = "查明天上海到北京的航班";
    let mut started = HashMap::new();
    let first = store
        .call(&mut started, None, json!({"action":"start","goal":goal}))
        .await
        .unwrap();
    assert_eq!(first["id"], "job-1");
    fail(&store, "job-1", "航班查询失败");
    let repeated = store
        .call(&mut started, None, json!({"action":"start","goal":goal}))
        .await
        .unwrap();
    assert_eq!(repeated["id"], "job-1");
    assert_eq!(repeated["status"], "failed");
    assert_eq!(repeated["error"], "航班查询失败");
    assert_eq!(store.state.lock().unwrap().doc.jobs.len(), 1);

    store.begin_forget_release_hold().unwrap();
    store.invalidate_for_forget(Vec::new()).unwrap();
    store.commit_forget_release_hold().unwrap();
    let accepted = store
        .call(&mut started, None, json!({"action":"start","goal":goal}))
        .await
        .unwrap();
    assert_eq!(accepted["id"], "job-2");
    assert_eq!(accepted["status"], "queued");
    let jobs = store.state.lock().unwrap();
    assert!(jobs.doc.jobs[0].invalid_at.is_some());
    assert_eq!(jobs.doc.jobs[1].goal, goal);
    drop(jobs);
    let _ = fs::remove_dir_all(&dir);
}

/// A finished job's failure reason is part of its text. After an explicit
/// 遗忘 it must not be readable, while a job accepted afterwards keeps the
/// reason of a later failure.
#[test]
fn forget_clears_a_finished_jobs_error_and_a_later_job_keeps_its_own() {
    let (dir, store) = open_dir("forget-error");
    store.start("查明天上海到北京的航班").unwrap();
    fail(&store, "job-1", "查询失败：航班接口超时");
    store.begin_forget_release_hold().unwrap();
    store.invalidate_for_forget(Vec::new()).unwrap();
    store.commit_forget_release_hold().unwrap();
    let forgotten = list_text(&store);
    assert!(
        !forgotten.contains("查询失败") && !forgotten.contains("航班接口超时"),
        "a forgotten failure reason must not stay readable: {forgotten}"
    );
    assert!(!forgotten.contains("上海到北京"), "{forgotten}");

    store.start("查下周一深圳到杭州的航班").unwrap();
    fail(&store, "job-2", "新查询失败：目的地不存在");
    let later = list_text(&store);
    assert!(
        later.contains("新查询失败：目的地不存在"),
        "a job accepted after the forget keeps its own error: {later}"
    );
    assert!(!later.contains("航班接口超时"), "{later}");

    let reopened = JobStore::open(&dir, clock_at(7_000), ExecutionSlots::new()).unwrap();
    let listed = list_text(&reopened);
    assert!(!listed.contains("航班接口超时"), "{listed}");
    assert!(listed.contains("新查询失败：目的地不存在"), "{listed}");
    let _ = fs::remove_dir_all(&dir);
}

/// The deletion intent is durable and the memory save landed, but profile
/// recovery failed. Restarted dispatch must remain paused until that forget recovers.
#[tokio::test]
async fn job_dispatch_after_failed_profile_replacement_stays_paused_and_hides_old_profile() {
    const OLD_FACT: &str = "旧档案事实-护照号E39281047";
    const REPLACEMENT: &str = "已移除护照号。";
    let (dir, memory) = profile_failure_memory("job-profile-read", OLD_FACT);
    let failed = forget_profile(&dir, &memory, OLD_FACT, REPLACEMENT).await;
    assert!(
        !failed.contains("forgotten"),
        "the forget must report failure, not success: {failed}"
    );
    let stored = crate::memory::stored_document(&dir).unwrap();
    assert!(
        stored["pending_forget"].is_null() && stored["profile_commit"].is_object(),
        "the deletion save landed and the profile replacement is still pending: {stored}"
    );
    assert_eq!(
        stored_profile_facts(&dir),
        OLD_FACT,
        "the failed replacement preserves the old WM facts"
    );
    assert!(!dir.join("档案").exists());
    assert!(memory.checked_contents(crate::TextTarget::Profile).is_err());

    let slots = ExecutionSlots::new();
    let jobs = Arc::new(JobStore::open(&dir, clock_at(11_000), Arc::clone(&slots)).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    let blocked = jobs.start("查明天上海到北京的航班").unwrap_err();
    assert!(blocked.contains("forget did not complete"), "{blocked}");
    let blocked_other = jobs.start("查询其他城市天气").unwrap_err();
    assert!(
        blocked_other.contains("forget did not complete"),
        "{blocked_other}"
    );
    assert!(jobs.list_for_test().as_array().unwrap().is_empty());
    let prompt = memory.view("还记得护照号吗").await;
    assert!(
        prompt.error.is_some(),
        "the prompt keeps the recovery error"
    );
    assert!(
        !prompt.profile.contains(OLD_FACT),
        "the prompt profile must hide the old fact: {}",
        prompt.profile
    );
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    conn.execute_batch("DROP TRIGGER reject_profile_update;")
        .unwrap();
    drop(conn);
    memory.recover_attached_forget().await.unwrap();
    assert_eq!(
        memory.checked_contents(crate::TextTarget::Profile).unwrap(),
        REPLACEMENT
    );
    assert!(!dir.join("档案").exists());
    assert!(jobs.start("恢复后的查询").is_ok());
    let _ = fs::remove_dir_all(&dir);
}

fn stored_profile_facts(dir: &std::path::Path) -> String {
    let conn = rusqlite::Connection::open_with_flags(
        dir.join("memory.sqlite3"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let body: String = conn
        .query_row(
            "SELECT body FROM texts WHERE name='working_memory'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    let row: Value = serde_json::from_str(&body).unwrap();
    let markdown = row["markdown"].as_str().unwrap();
    let start = row["legacy_facts"]["body_start"].as_u64().unwrap() as usize;
    let end = row["legacy_facts"]["body_end"].as_u64().unwrap() as usize;
    markdown[start..end].to_owned()
}

fn profile_failure_memory(name: &str, fact: &str) -> (PathBuf, Arc<MemoryStore>) {
    let dir = std::env::temp_dir().join(format!(
        "ursa-profile-fail-{name}-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let memory = Arc::new(
        MemoryStore::open(
            &dir,
            crate::Summarize::unmeasured(Arc::new(|_, _, _, _| {
                Box::pin(async {
                    Ok(r#"{"observations":[],"profile":null,"reflection":""}"#.into())
                })
            })),
            clock_at(9_000),
        )
        .unwrap(),
    );
    memory.set_profile_for_test(fact);
    let jobs = Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(jobs);
    (dir, memory)
}

async fn forget_profile(
    dir: &std::path::Path,
    memory: &Arc<MemoryStore>,
    fact: &str,
    replacement: &str,
) -> String {
    let source = memory
        .record_input("帮我记下护照号", &crate::turn::TurnGate::new(), 0)
        .await
        .unwrap()
        .expect("source");
    let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
    conn.execute_batch("CREATE TRIGGER reject_profile_update BEFORE UPDATE ON texts WHEN OLD.name='working_memory' BEGIN SELECT RAISE(ABORT, 'profile update blocked'); END;").unwrap();
    drop(conn);
    memory
        .view("")
        .await
        .memory
        .call(json!({
            "action": "forget",
            "source_ids": [source],
            "expected_profile": fact,
            "profile": replacement
        }))
        .await
        .expect_err("the blocked profile replacement is not a successful forget")
}

fn refusing_complete(old_fact: &'static str) -> (crate::SessionDoubles, Arc<AtomicBool>) {
    let completed = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&completed);
    let complete = Arc::new(move |goal: String, view: PromptView| {
        flag.store(true, Ordering::SeqCst);
        let leaked = view.profile.contains(old_fact);
        let _ = (goal, leaked);
        Box::pin(futures::stream::iter(std::iter::empty())) as crate::CompletionStream
    });
    let idle = Arc::new(|_: Arc<[i16]>| crate::ready(Ok(String::new())));
    let speak = Arc::new(|_: String, _: String, _: u64| crate::ready(Ok(Vec::new())));
    let summarize = crate::Summarize::unmeasured(Arc::new(
        |_: Option<String>, _: Vec<crate::FinishedTurn>, _: String, _: String| {
            crate::ready(Ok(String::new()))
        },
    ));
    (
        crate::SessionDoubles {
            transcribe: idle,
            complete,
            synthesize: speak,
            summarize,
        },
        completed,
    )
}

async fn wait_for_terminal(jobs: &JobStore, id: &str) -> String {
    for _ in 0..50 {
        let listed = jobs.list_for_test().to_string();
        if listed.contains(id) && !listed.contains("\"running\"") && !listed.contains("\"queued\"")
        {
            return listed;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
    jobs.list_for_test().to_string()
}

#[tokio::test]
async fn a_jobs_read_owns_only_the_sources_of_the_jobs_it_returns() {
    let (dir, store) = open_dir("read-owned-sources");
    let turns = Arc::new(TurnSlot::new());
    let mut started = HashMap::new();
    for (generation, source, goal) in [(1, "source-first", "first"), (2, "source-second", "second")]
    {
        turns.begin_delivery(generation, 0);
        turns.set_source(generation, source.into());
        let claim = TurnClaim {
            generation,
            turns: Arc::clone(&turns),
        };
        store
            .call(
                &mut started,
                Some(&claim),
                json!({"action":"start","goal":goal}),
            )
            .await
            .unwrap();
    }
    // `get` names exactly the requested job; `list` follows the visible set.
    // Neither has run, so only the accepting sources are in scope.
    let one = store.read_scope(&JobAction::Get { id: "job-1".into() });
    assert_eq!(one.parents, vec!["source-first".to_owned()]);
    assert!(one.executed.is_empty());
    let all = store.read_scope(&JobAction::List {});
    assert_eq!(
        all.parents,
        vec!["source-first".to_owned(), "source-second".to_owned()]
    );
    assert!(all.executed.is_empty());
    let missing = store.read_scope(&JobAction::Get {
        id: "missing".into(),
    });
    assert!(missing.parents.is_empty() && missing.executed.is_empty());
    // A job already invalidated by 遗忘 shows no old text, so it adds no edge.
    store.invalidate_for_forget(vec![1]).unwrap();
    let forgotten = store.read_scope(&JobAction::List {});
    assert!(forgotten.parents.is_empty() && forgotten.executed.is_empty());
    let forgotten = store.read_scope(&JobAction::Get { id: "job-1".into() });
    assert!(forgotten.parents.is_empty() && forgotten.executed.is_empty());
    let _ = fs::remove_dir_all(dir);
}

#[tokio::test]
async fn accepted_goals_persist_the_current_turn_source() {
    let (dir, store) = open_dir("goal-source");
    let turns = Arc::new(TurnSlot::new());
    turns.begin_delivery(1, 0);
    turns.set_source(1, "source-first".into());
    let mut started = HashMap::new();
    let claim = TurnClaim {
        generation: 1,
        turns: Arc::clone(&turns),
    };
    assert!(
        store
            .call(
                &mut started,
                Some(&claim),
                json!({"action":"start","goal":"first","source_id":"forged"})
            )
            .await
            .is_err()
    );
    store
        .call(
            &mut started,
            Some(&claim),
            json!({"action":"start","goal":"first"}),
        )
        .await
        .unwrap();
    turns.begin_delivery(2, 0);
    turns.set_source(2, "source-second".into());
    let claim = TurnClaim {
        generation: 2,
        turns,
    };
    store
        .call(
            &mut started,
            Some(&claim),
            json!({"action":"replace","id":"job-1","goal":"second"}),
        )
        .await
        .unwrap();
    let saved: Value = serde_json::from_slice(&fs::read(dir.join("jobs.json")).unwrap()).unwrap();
    assert_eq!(saved["jobs"][0]["source_id"], "source-first");
    assert_eq!(saved["jobs"][1]["source_id"], "source-second");
    assert!(store.status("job-1").unwrap().get("source_id").is_none());
    let reopened = JobStore::open(&dir, clock_at(7_000), ExecutionSlots::new()).unwrap();
    {
        let state = reopened.state.lock().unwrap();
        assert_eq!(state.doc.jobs[0].source_id.as_deref(), Some("source-first"));
        assert_eq!(
            state.doc.jobs[1].source_id.as_deref(),
            Some("source-second")
        );
        assert_eq!(
            state.doc.jobs[1].clone().source_id.as_deref(),
            Some("source-second")
        );
    }
    drop(reopened);
    let mut legacy = saved;
    for job in legacy["jobs"].as_array_mut().unwrap() {
        job.as_object_mut().unwrap().remove("source_id");
    }
    fs::write(dir.join("jobs.json"), serde_json::to_vec(&legacy).unwrap()).unwrap();
    let reopened = JobStore::open(&dir, clock_at(7_000), ExecutionSlots::new()).unwrap();
    assert!(
        reopened
            .state
            .lock()
            .unwrap()
            .doc
            .jobs
            .iter()
            .all(|job| job.source_id.is_none())
    );
    let _ = fs::remove_dir_all(dir);
}
