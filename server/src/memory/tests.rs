use super::*;
use crate::execution::ExecutionSlots;
use crate::jobs::JobStore;
use std::sync::atomic::AtomicU64;

fn clock_at(now: u64) -> Arc<dyn Fn() -> u64 + Send + Sync> {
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
    open_pair_in(name, false)
}

/// These tests block `memory.tmp`, rewrite `memory.json` between stores or key
/// their save hooks on its path, so they seed the JSON backend explicitly.
fn open_pair_json(name: &str) -> (PathBuf, Arc<MemoryStore>, Arc<JobStore>) {
    open_pair_in(name, true)
}

fn open_pair_in(name: &str, json: bool) -> (PathBuf, Arc<MemoryStore>, Arc<JobStore>) {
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
    if json {
        seed_json(&dir);
    }
    let memory =
        Arc::new(MemoryStore::open(&dir, summarize(), clock_at(9_000)).expect("memory opens"));
    let jobs =
        Arc::new(JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).expect("jobs open"));
    memory.attach_jobs(Arc::clone(&jobs));
    (dir, memory, jobs)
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
    fs::write(dir.join("档案"), "旧信息；无关信息").unwrap();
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
        // The first sync makes the authorized intent durable. Only the
        // subsequent deletion and all attempts to qualify it fail.
        if attempts.fetch_add(1, Ordering::SeqCst) >= 1 {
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
    assert_eq!(memory.contents(TextTarget::Profile), "旧信息；无关信息");
    let admission = tools.call(json!({"action":"start","goal":"新目标"})).await;
    // Remove the fault before assertions/cleanup, including on the RED run.
    memory.store.set_before_sync(None);
    assert!(
        admission.is_err(),
        "uncertain deletion reopened dispatch: {admission:?}"
    );

    // Retry finishes this deletion, never reinterprets the now-stale source.
    let retry = memory
        .forget(&json!({"source_ids":[source]}), None)
        .await
        .unwrap_err();
    assert!(retry.contains("unknown source ID"), "{retry}");
    assert_eq!(memory.contents(TextTarget::Profile), "无关信息");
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
    let turns = crate::TurnSlot::new();
    turns.begin(
        0,
        String::new(),
        String::new(),
        crate::tasks::StagedTasks::default(),
        memory.epoch(),
    );
    turns.stage_text(0, TextTarget::Persona, "确认后的人格".into());
    turns.stage_text(0, TextTarget::Profile, "确认后的档案".into());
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
        fs::read_to_string(dir.join("档案")).unwrap(),
        "确认后的档案"
    );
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
    assert_eq!(
        view.recent
            .iter()
            .map(|turn| turn.heard.as_str())
            .collect::<Vec<_>>(),
        ["第一句原话", "第二句原话"]
    );
    memory.quiesce().await;
    drop(memory);
    let reopened = Arc::new(MemoryStore::open(&dir, summarize(), clock_at(9_000)).unwrap());
    let view = reopened.view("原话").await;
    assert_eq!(
        view.recent
            .iter()
            .map(|turn| turn.heard.as_str())
            .collect::<Vec<_>>(),
        ["第一句原话", "第二句原话"]
    );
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
        tokio::spawn(async move { memory.forget(&json!({"source_ids":[source]}), None).await })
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
        .call(json!({"action":"forget","source_ids":[source]}), None)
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
    let (dir, memory, jobs) = open_pair_json("forget-memory-intent-write");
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
    let blocked = dir.join("memory.tmp");
    fs::create_dir(&blocked).unwrap();
    let (reached_invalidation, resume_forget) = memory.pause_after_job_invalidation();
    let forgetting = {
        let memory = Arc::clone(&memory);
        let source = source.clone();
        tokio::spawn(async move { memory.forget(&json!({"source_ids":[source]}), None).await })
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

    fs::remove_dir(&blocked).unwrap();
    memory
        .forget(&json!({"source_ids":[source]}), None)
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
    let (dir, memory, jobs) = open_pair_json("forget-intent-restart-latch");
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

    let blocked = dir.join("memory.tmp");
    fs::create_dir(&blocked).unwrap();
    let failure = memory
        .forget(&json!({"source_ids":[source]}), None)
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
    let persisted_memory = fs::read_to_string(dir.join("memory.json")).unwrap();
    assert!(
        persisted_memory.contains(HEARD),
        "the old source remains: {persisted_memory}"
    );
    assert!(
        !persisted_memory.contains("pending_forget"),
        "intent rename failed: {persisted_memory}"
    );
    fs::remove_dir(&blocked).unwrap();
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
        .forget(&json!({"source_ids":[other_source]}), None)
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
        .forget(&json!({"source_ids":[source]}), None)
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
    let (dir, memory, jobs) = open_pair_json("forget-job-marker-clear-restart");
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
    let memory_path = dir.join("memory.json");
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
        .forget(&json!({"source_ids":[source]}), None)
        .await
        .expect_err("a failed Job marker clear keeps dispatch closed");
    assert!(failed.contains("dispatch remains paused"), "{failed}");
    let jobs_file = fs::read_to_string(dir.join("jobs.json")).unwrap();
    let job_document: Value = serde_json::from_str(&jobs_file).unwrap();
    assert!(
        job_document["forget_incomplete"].is_array(),
        "{job_document}"
    );
    let memory_file = fs::read_to_string(dir.join("memory.json")).unwrap();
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
        .forget(&json!({"source_ids":[source]}), None)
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
    let (dir, memory, jobs) = open_pair_json("forget-unrelated-profile-recovery");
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

    let blocked = dir.join("memory.tmp");
    fs::create_dir(&blocked).unwrap();
    let failed = memory
        .forget(&json!({"source_ids":[source]}), None)
        .await
        .expect_err("intent save failure must leave the source and dispatch hold");
    assert!(failed.contains("old text was not deleted"), "{failed}");
    fs::remove_dir(&blocked).unwrap();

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
    let profile = dir.join("档案");
    let profile_for_hook = profile.clone();
    let memory_path = dir.join("memory.json");
    set_after_memory_save(Some(Arc::new(move |path| {
        if path == memory_path {
            fs::write(&profile_for_hook, "冲突的外部档案").unwrap();
        }
    })));
    struct ResetHook;
    impl Drop for ResetHook {
        fn drop(&mut self) {
            set_after_memory_save(None);
        }
    }
    let _reset = ResetHook;
    let failed_profile_commit = memory
        .commit_playback_at(memory.epoch(), None, &mut pending.texts, None)
        .await
        .expect_err("the ordinary foreground profile marker conflicts on recovery");
    assert!(
        failed_profile_commit
            .to_string()
            .contains("pending memory profile update conflicts"),
        "{failed_profile_commit}"
    );
    set_after_memory_save(None);
    fs::remove_file(&profile).unwrap();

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
    assert_eq!(fs::read_to_string(&profile).unwrap(), "前台档案更新");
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
    let (dir, memory, jobs) = open_pair_json("forget-pending-delete-failure");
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

    // Let the deletion intent save, then block both its final save and the
    // recovery retry. This is the reachable pending-deletion failure branch.
    let memory_tmp = dir.join("memory.tmp");
    let memory_tmp_for_hook = memory_tmp.clone();
    let memory_path = dir.join("memory.json");
    let fail_after_intent = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let fail = Arc::clone(&fail_after_intent);
    set_after_memory_save(Some(Arc::new(move |path| {
        if path == memory_path && fail.swap(false, Ordering::SeqCst) {
            fs::create_dir(&memory_tmp_for_hook).unwrap();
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
        .forget(&json!({"source_ids":[source]}), None)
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
    let memory_file = fs::read_to_string(dir.join("memory.json")).unwrap();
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

    fs::remove_dir(&memory_tmp).unwrap();
    set_after_memory_save(None);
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
        .forget(&json!({"source_ids":[source]}), None)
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
    let (dir, memory, jobs) = open_pair_json("forget-profile-recovery-failure");
    fs::write(dir.join("档案"), "原档案").unwrap();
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

    // The first save is the intent; after the second (final deletion) save,
    // simulate a concurrent profile edit that makes recover_profile fail.
    let profile = dir.join("档案");
    let profile_for_hook = profile.clone();
    let memory_path = dir.join("memory.json");
    let saves = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let count = Arc::clone(&saves);
    set_after_memory_save(Some(Arc::new(move |path| {
        if path == memory_path && count.fetch_add(1, Ordering::SeqCst) == 1 {
            fs::write(&profile_for_hook, "并发档案编辑").unwrap();
        }
    })));
    struct ResetHook;
    impl Drop for ResetHook {
        fn drop(&mut self) {
            set_after_memory_save(None);
        }
    }
    let _reset = ResetHook;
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
    assert_eq!(saves.load(Ordering::SeqCst), 2);
    assert_eq!(fs::read_to_string(&profile).unwrap(), "并发档案编辑");
    let failed =
        outcome.expect_err("conflicting profile recovery must not count as a completed forget");
    assert!(
        failed.contains("pending memory profile update conflicts"),
        "{failed}"
    );
    assert_eq!(fs::read_to_string(&profile).unwrap(), "并发档案编辑");
    let blocked = next_completion
        .call(json!({"action":"start","goal":GOAL}))
        .await
        .expect_err("failed profile recovery must close new dispatch");
    assert!(blocked.contains("did not complete"), "{blocked}");
    let jobs_file = fs::read_to_string(dir.join("jobs.json")).unwrap();
    let memory_file = fs::read_to_string(dir.join("memory.json")).unwrap();
    assert!(!jobs_file.contains(GOAL), "{jobs_file}");
    assert!(
        !memory_file.contains(GOAL),
        "no goal is staged in memory: {memory_file}"
    );
    assert!(!jobs_file.contains("job-2"), "{jobs_file}");

    set_after_memory_save(None);
    fs::write(&profile, "原档案").unwrap();
    drop(previous_completion);
    drop(next_completion);
    drop(memory);
    drop(jobs);

    // MemoryStore::open recovers the forget-generated profile commit before
    // JobStore opens; the durable Job marker must still fence dispatch.
    let memory = Arc::new(MemoryStore::open(&dir, summarize(), clock_at(10_000)).unwrap());
    let jobs = Arc::new(JobStore::open(&dir, clock_at(10_000), ExecutionSlots::new()).unwrap());
    memory.attach_jobs(Arc::clone(&jobs));
    assert_eq!(fs::read_to_string(&profile).unwrap(), "已移除旧资料");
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
        .call(json!({"action":"forget","source_ids":[source]}), None)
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

fn open_chunked(name: &str, summarize: Summarize) -> (PathBuf, Arc<MemoryStore>) {
    open_chunked_in(name, summarize, MemoryBudget::default(), false)
}

/// The 观察/反思 fault tests block `memory.tmp`, which only the JSON backend
/// has; the SQLite equivalents inject failures through the store contract.
fn open_chunked_json(name: &str, summarize: Summarize) -> (PathBuf, Arc<MemoryStore>) {
    open_chunked_in(name, summarize, MemoryBudget::default(), true)
}

fn open_chunked_budget(
    name: &str,
    summarize: Summarize,
    budget: MemoryBudget,
) -> (PathBuf, Arc<MemoryStore>) {
    open_chunked_in(name, summarize, budget, false)
}

fn open_chunked_budget_json(
    name: &str,
    summarize: Summarize,
    budget: MemoryBudget,
) -> (PathBuf, Arc<MemoryStore>) {
    open_chunked_in(name, summarize, budget, true)
}

fn open_chunked_in(
    name: &str,
    summarize: Summarize,
    budget: MemoryBudget,
    json: bool,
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
    if json {
        seed_json(&dir);
    }
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, summarize, clock_at(9_000), budget)
            .expect("memory opens"),
    );
    (dir, memory)
}

/// A 记忆 budget whose thresholds one short source reaches, so the batch
/// protocol is exercised without building tens of thousands of tokens.
fn immediate_budget() -> MemoryBudget {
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

/// A fresh directory now selects SQLite. These tests reconstruct a stored
/// `memory.json` between writes, so they seed the JSON backend explicitly.
fn seed_json(dir: &Path) {
    super::seed_json_store(dir).unwrap();
}

fn observation_sources(previous: &Value) -> Vec<Value> {
    previous["sources"].as_array().cloned().unwrap_or_default()
}

/// The maintenance double records every request and extracts nothing, so the
/// test observes coverage, not observation quality.
fn chunk_summarize() -> (Summarize, Arc<std::sync::Mutex<Vec<Value>>>) {
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = Arc::clone(&requests);
    let summarize: Summarize = Summarize::unmeasured(Arc::new(move |previous, _, _, _| {
        let previous: Value = serde_json::from_str(previous.as_deref().unwrap_or("{}"))
            .expect("observation envelope");
        captured.lock().unwrap().push(previous);
        Box::pin(async {
            Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })
    }));
    (summarize, requests)
}

fn observed(saved: &Value, id: &str) -> bool {
    saved["observed"]
        .as_array()
        .unwrap()
        .iter()
        .any(|value| value == &json!(id))
}

#[tokio::test]
async fn oversized_source_is_observed_in_bounded_chunks() {
    let (summarize, requests) = chunk_summarize();
    let (dir, memory) = open_chunked("chunked-oversized", summarize);
    let gate = crate::turn::TurnGate::new();
    let heard = "中文".repeat(memory.budget.app_input_tokens);
    let total = heard.chars().count();
    let id = memory
        .record_input(&heard, &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();

    memory.maintain(true, None).await.expect("first chunk");

    let saved = stored_document(&dir);
    assert_eq!(
        saved["sources"][0]["heard"].as_str(),
        Some(heard.as_str()),
        "the acknowledged raw text stays authoritative"
    );
    let covered = saved["coverage"][&id]["heard"]
        .as_u64()
        .expect("the first chunk records its coverage") as usize;
    assert!(
        covered > 0 && covered < total,
        "the first request covers only part of the source: {covered}/{total}"
    );
    assert!(
        !observed(&saved, &id),
        "a partial chunk must not claim the whole source was observed"
    );
    {
        let requests = requests.lock().unwrap();
        let source = &observation_sources(&requests[0])[0];
        assert_eq!(source["complete"], json!(false));
        assert_eq!(source["truncated"], json!(true));
        assert!(
            source["heard"].as_str().unwrap().chars().count() < total,
            "the observation request carries only a bounded fragment"
        );
    }

    let mut batches = 1;
    while !observed(&stored_document(&dir), &id) {
        memory.maintain(true, None).await.expect("next chunk");
        batches += 1;
        assert!(batches < 64, "chunked observation must terminate");
    }
    let requests = requests.lock().unwrap();
    assert_eq!(
        requests.len(),
        batches,
        "each batch is one bounded observation request"
    );
    let carried: usize = requests
        .iter()
        .flat_map(observation_sources)
        .map(|source| source["heard"].as_str().unwrap_or("").chars().count())
        .sum();
    assert_eq!(
        carried, total,
        "chunks partition the text instead of repeating it"
    );
    assert_eq!(
        observation_sources(requests.last().unwrap())[0]["complete"],
        json!(true),
        "the final chunk says it completes the source"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_later_append_is_not_covered_by_an_earlier_heard_chunk() {
    let (summarize, requests) = chunk_summarize();
    let (dir, memory) = open_chunked("chunked-append", summarize);
    let gate = crate::turn::TurnGate::new();
    let heard = "中文".repeat(memory.budget.app_input_tokens);
    let id = memory
        .record_input(&heard, &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory.maintain(true, None).await.expect("first chunk");
    let covered = stored_document(&dir)["coverage"][&id]["reply"]
        .as_u64()
        .expect("partial coverage is stored");
    assert_eq!(covered, 0, "no reply had been confirmed yet");

    memory
        .append_segment(memory.epoch(), &id, "后来确认的应答")
        .await
        .unwrap();
    // One 观察 batch holds about 10k tokens of 原话, so the appended reply
    // arrives with a later fragment of the same source.
    let mut batches = 1;
    let source = loop {
        memory.maintain(true, None).await.expect("next chunk");
        batches += 1;
        assert!(batches < 32, "chunked observation must terminate");
        let carried = observation_sources(requests.lock().unwrap().last().unwrap())[0].clone();
        if !carried["reply"].as_str().unwrap_or_default().is_empty() {
            break carried;
        }
    };

    assert_eq!(
        source["reply_offset"],
        json!(0),
        "the appended reply was never covered by the heard chunk"
    );
    assert!(
        source["reply"].as_str().unwrap().contains("后来确认的应答"),
        "a later confirmed reply still reaches observation: {source}"
    );
    assert!(
        source["heard_offset"].as_u64().unwrap() > 0,
        "the heard tail continues where the first chunk stopped"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn restart_keeps_chunk_progress_and_retries_only_the_tail() {
    let (summarize, _) = chunk_summarize();
    let (dir, memory) = open_chunked("chunked-restart", summarize);
    let gate = crate::turn::TurnGate::new();
    let heard = "中文".repeat(memory.budget.app_input_tokens);
    let total = heard.chars().count();
    let id = memory
        .record_input(&heard, &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory.maintain(true, None).await.expect("first chunk");
    let covered = stored_document(&dir)["coverage"][&id]["heard"]
        .as_u64()
        .unwrap() as usize;
    assert!(covered > 0 && covered < total);
    drop(memory);

    let (summarize, restarted_requests) = chunk_summarize();
    let reopened = Arc::new(MemoryStore::open(&dir, summarize, clock_at(9_000)).expect("reopen"));
    let saved = stored_document(&dir);
    assert_eq!(
        saved["coverage"][&id]["heard"].as_u64(),
        Some(covered as u64),
        "restart keeps the coverage the last batch committed"
    );
    assert!(
        !observed(&saved, &id),
        "a restart does not make a partially observed source look observed"
    );

    reopened
        .maintain(false, None)
        .await
        .expect("next chunk after restart");
    let requests = restarted_requests.lock().unwrap();
    let source = &observation_sources(&requests[0])[0];
    assert_eq!(
        source["heard_offset"].as_u64(),
        Some(covered as u64),
        "only the uncovered tail is retried, not the whole source"
    );
    assert!(
        source["heard"].as_str().unwrap().chars().count() <= total - covered,
        "the retried fragment is the remaining tail"
    );
    let _ = fs::remove_dir_all(&dir);
}

/// An open 原话 the foreground already observed keeps that mark across a
/// restart. Rebuilding 覆盖 from the current text at open instead would move
/// the request cursor outside the batch commit that carried the text and drop
/// the 观察 mark the source still holds.
#[tokio::test]
async fn a_restart_keeps_an_observed_open_source_covered_and_unsent() {
    let (summarize, _) = chunk_summarize();
    let (dir, memory) = open_chunked("observed-open-restart", summarize);
    let gate = crate::turn::TurnGate::new();
    let id = memory
        .record_input("今天天气不错", &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    // Out-of-room foreground maintenance observes a turn that is still open.
    memory
        .maintain(true, None)
        .await
        .expect("forced observation");
    let saved = stored_document(&dir);
    assert!(
        observed(&saved, &id),
        "the open source was observed: {saved}"
    );
    assert!(
        saved["coverage"].get(&id).is_none(),
        "a fully observed source stores no partial coverage: {saved}"
    );
    drop(memory);

    let (summarize, restarted_requests) = chunk_summarize();
    let reopened = Arc::new(MemoryStore::open(&dir, summarize, clock_at(9_000)).expect("reopen"));
    let saved = stored_document(&dir);
    assert!(
        observed(&saved, &id),
        "the observation survives the restart: {saved}"
    );
    assert!(
        saved["coverage"].get(&id).is_none(),
        "restart records no coverage the last batch did not commit: {saved}"
    );

    reopened
        .maintain(true, None)
        .await
        .expect("maintenance after restart");
    assert!(
        restarted_requests.lock().unwrap().is_empty(),
        "an observed source with no uncovered text is not sent again"
    );
    let _ = fs::remove_dir_all(&dir);
}

/// A confirmed 应答 that arrived after a source was observed is uncovered text:
/// a restart asks for that tail again instead of treating the source as done.
#[tokio::test]
async fn a_restart_sends_the_confirmed_append_an_observation_predates() {
    let heard = "今天天气不错";
    let appended = "后来确认的应答";
    let (summarize, _) = chunk_summarize();
    let (dir, memory) = open_chunked("observed-append-restart", summarize);
    let gate = crate::turn::TurnGate::new();
    let id = memory
        .record_input(heard, &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory
        .maintain(true, None)
        .await
        .expect("forced observation");
    memory
        .append_segment(memory.epoch(), &id, appended)
        .await
        .unwrap();
    let saved = stored_document(&dir);
    assert!(
        !observed(&saved, &id),
        "the appended reply is not covered by the earlier observation: {saved}"
    );
    assert_eq!(
        saved["coverage"][&id],
        json!({"heard": heard.chars().count(), "reply": 0}),
        "the append records the prefix it leaves uncovered: {saved}"
    );
    drop(memory);

    let (summarize, restarted_requests) = chunk_summarize();
    let reopened = Arc::new(MemoryStore::open(&dir, summarize, clock_at(9_000)).expect("reopen"));
    let saved = stored_document(&dir);
    assert!(
        !observed(&saved, &id),
        "a restart does not cover the append: {saved}"
    );
    assert_eq!(
        saved["coverage"][&id],
        json!({"heard": heard.chars().count(), "reply": 0}),
        "restart keeps the committed prefix: {saved}"
    );

    reopened
        .maintain(true, None)
        .await
        .expect("observation after restart");
    let requests = restarted_requests.lock().unwrap();
    let source = &observation_sources(&requests[0])[0];
    assert_eq!(source["heard_offset"], json!(heard.chars().count()));
    assert_eq!(
        source["reply_offset"],
        json!(0),
        "the append starts where the earlier observation stopped"
    );
    assert_eq!(
        source["reply"].as_str(),
        Some(appended),
        "the appended confirmed reply is observed after the restart: {source}"
    );
    assert_eq!(source["complete"], json!(true));
    let _ = fs::remove_dir_all(&dir);
}

/// One source cannot be both fully observed and partially covered: the file
/// would no longer say which text the observation carried. Such a file is
/// refused and kept, not applied as if the whole source were covered.
#[tokio::test]
async fn a_stored_prefix_beside_an_observed_mark_is_refused_on_open() {
    let dir = std::env::temp_dir().join(format!(
        "ursa-memory-observed-prefix-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let mut doc = Document::default();
    doc.next_id = 2;
    let mut source = reflection_source("source-1", "还没说完的原话");
    source.state = SourceState::InProgress;
    doc.sources.push(source);
    doc.observed.insert("source-1".into());
    doc.coverage
        .insert("source-1".into(), Coverage { heard: 2, reply: 0 });
    let path = dir.join("memory.json");
    fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
    let stored = fs::read(&path).unwrap();

    let error = match MemoryStore::open(&dir, summarize(), clock_at(9_000)) {
        Ok(_) => panic!("a source that is observed and partially covered must be refused"),
        Err(error) => error,
    };
    assert_eq!(error.kind(), std::io::ErrorKind::InvalidData, "{error}");
    assert!(
        error.to_string().contains("restore a valid memory.json"),
        "the operator is told to restore the file: {error}"
    );
    assert_eq!(
        fs::read(&path).unwrap(),
        stored,
        "the refused file is left for recovery"
    );
    let _ = fs::remove_dir_all(&dir);
}

/// The maintenance double that records every request and answers with one
/// observation citing exactly the sources it read.
fn citing_summarize() -> (Summarize, Arc<std::sync::Mutex<Vec<Value>>>) {
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = Arc::clone(&requests);
    let summarize = Summarize::unmeasured(Arc::new(move |previous, _, _, _| {
        let previous: Value =
            serde_json::from_str(previous.as_deref().unwrap_or("{}")).expect("envelope");
        captured.lock().unwrap().push(previous.clone());
        let ids: Vec<String> = previous["sources"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|source| source["id"].as_str().map(str::to_owned))
            .collect();
        Box::pin(async move {
            let observations = if ids.is_empty() {
                Vec::new()
            } else {
                vec![json!({"text":"合并观察","kind":"fact","source_ids":ids})]
            };
            Ok(json!({"observations":observations,"profile":null,"reflection":""}).to_string())
        })
    }));
    (summarize, requests)
}

#[tokio::test]
async fn forget_after_partial_coverage_clears_progress_and_reextracts_the_survivor() {
    let (dir, memory) = open_chunked("chunked-forget", citing_summarize().0);
    let gate = crate::turn::TurnGate::new();
    // The short source comes first and completes inside the same bounded batch
    // as the giant's first fragment, so the two share one observation.
    let second = memory
        .record_input("短的原话", &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    // Larger than one 观察 batch.
    let giant = "中文".repeat(40_000);
    let first = memory
        .record_input(&giant, &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory.maintain(true, None).await.expect("shared batch");

    let saved = stored_document(&dir);
    assert!(
        saved["coverage"].get(&first).is_some(),
        "the giant source is only partially covered"
    );
    assert!(
        observed(&saved, &second),
        "the short source was observed with the giant fragment"
    );
    assert!(
        saved["observations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|observation| observation["source_ids"]
                .as_array()
                .unwrap()
                .iter()
                .any(|id| id == &second)),
        "the short source shares an observation with the giant fragment"
    );

    memory
        .forget(&json!({"source_ids":[first]}), None)
        .await
        .expect("explicit forget");
    let saved = stored_document(&dir);
    assert!(
        saved["coverage"]
            .as_object()
            .is_none_or(|map| map.is_empty()),
        "deleted and co-referenced sources keep no impossible progress: {}",
        saved["coverage"]
    );
    assert!(
        !observed(&saved, &second),
        "the surviving source is extractable again instead of silently complete"
    );

    let (summarize, requests) = chunk_summarize();
    let reopened = Arc::new(MemoryStore::open(&dir, summarize, clock_at(9_000)).expect("reopen"));
    // The survivor is short and the default interval is not reached; the
    // foreground re-extracts it now so this pass observes it without waiting.
    reopened.maintain(true, None).await.expect("reextract");
    let requests = requests.lock().unwrap();
    let source = &observation_sources(&requests[0])[0];
    assert_eq!(source["id"], json!(second));
    assert_eq!(source["heard"], json!("短的原话"));
    let _ = fs::remove_dir_all(&dir);
}

#[test]
fn the_pending_index_never_grows_past_the_recent_budget() {
    let mut doc = Document::default();
    for index in 0..60u64 {
        doc.sources.push(MemorySource {
            id: format!("source-{}", index + 1),
            at_ms: index,
            heard: "中文".repeat(500),
            reply: String::new(),
            revision: 1,
            state: SourceState::Interrupted,
            segments: Vec::new(),
            job: None,
            jobs: Vec::new(),
        });
    }
    doc.next_id = 61;
    let budget = 1_000;
    let view = chunk::select_recent(&doc, budget);
    let used: usize = view.sources.iter().map(MemorySource::tokens).sum();
    assert!(
        used <= budget,
        "a bounded pending index stays inside the recent budget: {used} > {budget}"
    );
    assert!(
        !view.truncated_source_ids.is_empty(),
        "a pending source that does not fit is still named"
    );
}

#[tokio::test]
async fn a_pending_oversized_source_is_a_bounded_index_with_a_clear_notice() {
    let (summarize, _) = chunk_summarize();
    let (dir, memory) = open_chunked("pending-index", summarize);
    let gate = crate::turn::TurnGate::new();
    let heard = "中文".repeat(memory.budget.app_input_tokens);
    let total = heard.chars().count();
    let id = memory
        .record_input(&heard, &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();

    let view = memory.view_for("你好", None).await;
    assert_eq!(view.recent_sources[0].id, id);
    assert!(
        view.recent_sources[0].heard.chars().count() <= chunk::PENDING_PREVIEW_CHARS,
        "an ordinary request carries a bounded index, not the whole pending source"
    );
    assert_eq!(view.unobserved_source_ids, [id.as_str()]);
    assert_eq!(view.truncated_source_ids, [id.as_str()]);
    let notice = view
        .pending_notice()
        .expect("the model is told it is partial");
    assert!(notice.contains(&id), "{notice}");
    let available = memory.budget.app_input_tokens;
    let fitted = view
        .fit(available, |view| {
            let used = view
                .recent
                .iter()
                .map(|turn| {
                    estimate_tokens(&turn.heard).saturating_add(estimate_tokens(&turn.reply))
                })
                .sum::<usize>()
                .saturating_add(estimate_tokens(&view.retrieved.join("")))
                .saturating_add(estimate_tokens(&view.profile))
                .saturating_add(estimate_tokens("你好"));
            Ok(((), used <= available))
        })
        .await
        .expect("a bounded pending index fits");
    drop(fitted);

    // The whole original stays readable one bounded page at a time.
    let mut pages = String::new();
    for offset in (0..total).step_by(4_000) {
        let page = memory
            .recall(&json!({
                "query": "中文",
                "offset": offset,
                "max_chars": 4_000,
            }))
            .await
            .expect("recall page");
        assert_eq!(
            page["next_page_offset"],
            json!(null),
            "one long source is paged by character offset"
        );
        pages.push_str(page["sources"][0]["heard"].as_str().unwrap());
    }
    assert_eq!(pages, heard, "paginated recall returns the full original");
    memory.abort_maintenance();
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_failed_observation_keeps_chunk_progress_and_raw_text() {
    let calls = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&calls);
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let captured = Arc::clone(&requests);
    let summarize: Summarize = Summarize::unmeasured(Arc::new(move |previous, _, _, _| {
        let attempt = counted.fetch_add(1, Ordering::SeqCst);
        if let Some(previous) = previous {
            captured
                .lock()
                .unwrap()
                .push(serde_json::from_str::<Value>(&previous).expect("envelope"));
        }
        Box::pin(async move {
            if attempt == 1 {
                Err("maintenance model unavailable".into())
            } else {
                Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
            }
        })
    }));
    let (dir, memory) = open_chunked("chunked-failed", summarize);
    let gate = crate::turn::TurnGate::new();
    let heard = "中文".repeat(memory.budget.app_input_tokens);
    let total = heard.chars().count();
    let id = memory
        .record_input(&heard, &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();

    memory.maintain(true, None).await.expect("first chunk");
    let committed = stored_document(&dir)["coverage"][&id]["heard"]
        .as_u64()
        .expect("progress") as usize;
    assert!(committed > 0 && committed < total);

    let failed = memory.maintain(true, None).await;
    assert!(
        failed
            .expect_err("the model failure is reported")
            .contains("unavailable"),
        "the failure reaches its caller instead of being faked as observed"
    );
    let saved = stored_document(&dir);
    assert_eq!(
        saved["coverage"][&id]["heard"].as_u64(),
        Some(committed as u64),
        "a failed request commits no progress"
    );
    assert_eq!(
        saved["sources"][0]["heard"].as_str(),
        Some(heard.as_str()),
        "the acknowledged raw text is untouched"
    );
    assert!(!observed(&saved, &id));

    memory.maintain(true, None).await.expect("retry the tail");
    let requests = requests.lock().unwrap();
    assert_eq!(
        requests.last().unwrap()["sources"][0]["heard_offset"].as_u64(),
        Some(committed as u64),
        "the retry resumes at the committed offset"
    );
    memory.abort_maintenance();
    let _ = fs::remove_dir_all(&dir);
}

/// A confirmed sentence that arrives after the source was already observed is
/// still unobserved text. Finishing the source must not mark it covered just
/// because the source as a whole was observed once.
#[tokio::test]
async fn a_reply_confirmed_after_observation_before_finish_is_still_observed() {
    let (summarize, requests) = chunk_summarize();
    let (dir, memory) = open_chunked("observed-then-confirmed", summarize);
    let gate = crate::turn::TurnGate::new();
    let id = memory
        .record_input("今天天气", &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory
        .maintain(true, None)
        .await
        .expect("observes the source");
    assert!(
        observed(&stored_document(&dir), &id),
        "the whole short source is observed first"
    );

    confirm_reply(&memory, &id, "后来确认的应答").await;
    memory
        .finish_source(&id, SourceState::Interrupted)
        .await
        .unwrap();
    let saved = stored_document(&dir);
    assert_eq!(
        saved["coverage"][&id]["reply"],
        json!(0),
        "the confirmed reply is not covered by an earlier observation"
    );

    memory.maintain(true, None).await.expect("next observation");
    let requests = requests.lock().unwrap();
    let source = &observation_sources(requests.last().unwrap())[0];
    let _ = fs::remove_dir_all(&dir);
    assert_eq!(source["reply_offset"], json!(0));
    assert!(
        source["reply"].as_str().unwrap().contains("后来确认的应答"),
        "the confirmed sentence reaches observation: {source}"
    );
}

/// The interruption ordering: the source ends first, then its last confirmed
/// sentence is recorded. The recorded text is unobserved either way.
#[tokio::test]
async fn a_reply_confirmed_after_finish_is_still_observed() {
    let (summarize, requests) = chunk_summarize();
    let (dir, memory) = open_chunked("finished-then-confirmed", summarize);
    let gate = crate::turn::TurnGate::new();
    let id = memory
        .record_input("今天天气", &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory
        .maintain(true, None)
        .await
        .expect("observes the source");
    memory
        .finish_source(&id, SourceState::Interrupted)
        .await
        .unwrap();
    confirm_reply(&memory, &id, "后来确认的应答").await;

    memory.maintain(true, None).await.expect("next observation");
    let requests = requests.lock().unwrap();
    let source = &observation_sources(requests.last().unwrap())[0];
    let _ = fs::remove_dir_all(&dir);
    assert_eq!(
        source["reply_offset"],
        json!(0),
        "the sentence confirmed after the interruption was never covered"
    );
    assert!(
        source["reply"].as_str().unwrap().contains("后来确认的应答"),
        "the confirmed sentence reaches observation: {source}"
    );
}

/// A restart must not turn the confirmed-but-unobserved reply into covered text.
#[tokio::test]
async fn a_restart_keeps_a_confirmed_reply_unobserved() {
    let (summarize, requests) = chunk_summarize();
    let (dir, memory) = open_chunked("restart-then-confirmed", summarize.clone());
    let gate = crate::turn::TurnGate::new();
    let id = memory
        .record_input("今天天气", &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory
        .maintain(true, None)
        .await
        .expect("observes the source");
    confirm_reply(&memory, &id, "后来确认的应答").await;
    drop(memory);

    let reopened = Arc::new(MemoryStore::open(&dir, summarize, clock_at(9_000)).expect("reopens"));
    reopened
        .maintain(true, None)
        .await
        .expect("next observation");
    let requests = requests.lock().unwrap();
    let source = &observation_sources(requests.last().unwrap())[0];
    assert_eq!(source["reply_offset"], json!(0));
    assert!(
        source["reply"].as_str().unwrap().contains("后来确认的应答"),
        "the sentence confirmed before the restart still reaches observation: {source}"
    );
    let _ = fs::remove_dir_all(&dir);
}

async fn confirm_reply(memory: &Arc<MemoryStore>, id: &str, text: &str) {
    memory
        .record_confirmed(&ConfirmedFragment {
            epoch: memory.epoch(),
            source_id: id.to_owned(),
            playback_id: 7,
            text: text.to_owned(),
            jobs: Vec::new(),
            failure_notice: false,
        })
        .await
        .expect("confirmed reply is recorded");
}

#[tokio::test]
async fn memory_uses_the_budget_it_was_opened_with() {
    let dir = std::env::temp_dir().join(format!(
        "ursa-memory-passed-budget-{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .expect("clock")
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    let budget = MemoryBudget {
        app_input_tokens: 9_000,
        ..MemoryBudget::for_app_input(9_000)
    };
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, summarize(), clock_at(9_000), budget)
            .expect("memory opens with the passed budget"),
    );
    assert_eq!(memory.budget, budget);
    assert_eq!(
        memory.recent_budget(),
        budget.retained_raw_tokens,
        "the ordinary view keeps the 原话 retention budget derived from the same source"
    );
    let envelope: Value =
        serde_json::from_str(&memory.envelope(&Document::default(), Vec::new(), true)).unwrap();
    assert_eq!(
        envelope["observation_token_budget"],
        json!(budget.reflection_target_tokens)
    );
    assert_eq!(
        envelope["reflection_token_budget"],
        json!(budget.reflection_body_tokens)
    );
    assert_eq!(envelope["observation_limit"], json!(80));
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn accumulated_observations_do_not_start_a_reflection_before_their_activation_budget() {
    let (_dir, memory, _jobs) = open_pair("observation-count-is-not-a-trigger");
    let mut doc = Document::default();
    for id in 1..=120u64 {
        doc.observations.push(Observation {
            id: format!("observation-{id}"),
            text: "一条简短的事实".into(),
            kind: "fact".into(),
            source_ids: vec![format!("source-{id}")],
            at_ms: id,
        });
    }
    doc.next_id = 121;
    assert!(
        !memory.needs_reflection(&doc),
        "more than the per-extraction count alone must not start a reflection"
    );
    doc.observations[0].text = "很长的观察".repeat(20_000);
    assert!(
        memory.needs_reflection(&doc),
        "an active observation log at its activation budget starts a reflection"
    );
}

#[test]
fn one_extraction_keeps_its_own_observation_count_bound() {
    let extraction = |count: usize| {
        let observations: Vec<_> = (0..count)
            .map(
                |n| json!({"text": format!("观察{n}"), "kind": "fact", "source_ids": ["source-1"]}),
            )
            .collect();
        json!({"observations": observations, "profile": null, "reflection": ""}).to_string()
    };
    let body_budget = MemoryBudget::default().reflection_body_tokens;
    assert!(parse_extraction(&extraction(80), body_budget).is_ok());
    let error = parse_extraction(&extraction(81), body_budget)
        .err()
        .expect("81 observations exceed one extraction");
    assert!(error.contains("too many extracted observations"), "{error}");
}

#[test]
fn a_reflection_body_is_measured_in_tokens_not_bytes() {
    let budget = MemoryBudget::default().reflection_body_tokens;
    let extraction = |reflection: &str| {
        json!({"observations": [], "profile": null, "reflection": reflection}).to_string()
    };
    // 2100 ASCII bytes would fail the former 2000-byte prompt limit; the token
    // limit is the one both the prompt and the parser use.
    let ascii = "a".repeat(2_100);
    assert!(ascii.len() > 2_000);
    assert!(
        estimate_tokens(&ascii) <= budget,
        "{}",
        estimate_tokens(&ascii)
    );
    assert!(parse_extraction(&extraction(&ascii), budget).is_ok());

    let dense = "中文".repeat(3_000);
    assert!(estimate_tokens(&dense) > budget);
    let error = parse_extraction(&extraction(&dense), budget)
        .err()
        .expect("a dense reflection body exceeds its token budget");
    assert!(error.contains("reflection exceeds"), "{error}");
}

#[test]
fn a_reflection_with_fewer_entries_but_a_larger_log_is_rejected() {
    let observation = |id: &str, text: String| Observation {
        id: id.into(),
        text,
        kind: "fact".into(),
        source_ids: vec!["source-1".into()],
        at_ms: 0,
    };
    let previous = vec![
        observation("observation-1", "旧观察".repeat(200)),
        observation("observation-2", "另一条旧观察".repeat(200)),
    ];
    // One entry fewer, but the remaining entry carries more text than the two
    // it replaces. The serialized log is not smaller, so the previous log must
    // stay and the next ordinary observation can still cross the threshold.
    let wider = vec![observation("observation-1", "合并后的长观察".repeat(650))];
    assert!(wider.len() < previous.len());
    assert!(
        estimate_tokens(&json!(wider).to_string()) >= estimate_tokens(&json!(previous).to_string())
    );
    assert!(!reflect::reduces(&previous, &wider));

    let narrower = vec![observation("observation-1", "合并观察".into())];
    assert!(reflect::reduces(&previous, &narrower));
}

fn reflection_source(id: &str, heard: &str) -> MemorySource {
    MemorySource {
        id: id.into(),
        at_ms: 1,
        heard: heard.into(),
        reply: String::new(),
        revision: 1,
        state: SourceState::Completed,
        segments: Vec::new(),
        job: None,
        jobs: Vec::new(),
    }
}

/// Two observed sources whose four short 观察 reach any 反思 threshold the test
/// derives from the log's measured size.
fn reflection_document() -> Document {
    let mut doc = Document {
        next_id: 7,
        ..Document::default()
    };
    doc.sources.push(reflection_source("source-1", "猫叫三花"));
    doc.sources.push(reflection_source("source-2", "喜欢喝茶"));
    doc.observed.insert("source-1".into());
    doc.observed.insert("source-2".into());
    for (id, index, source) in [
        ("observation-3", 0, "source-1"),
        ("observation-4", 1, "source-1"),
        ("observation-5", 2, "source-2"),
        ("observation-6", 3, "source-2"),
    ] {
        doc.observations.push(Observation {
            id: id.into(),
            text: format!("一条观察事实{index}"),
            kind: "fact".into(),
            source_ids: vec![source.into()],
            at_ms: 1,
        });
    }
    doc
}

fn open_reflection(
    name: &str,
    doc: Document,
    summarize: Summarize,
    budget: impl FnOnce(usize) -> MemoryBudget,
) -> (PathBuf, Arc<MemoryStore>, usize) {
    let tokens = observation_tokens(&doc);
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
    fs::write(dir.join("memory.json"), serde_json::to_vec(&doc).unwrap()).unwrap();
    let memory = Arc::new(
        MemoryStore::open_with_budget(&dir, summarize, clock_at(9_000), budget(tokens))
            .expect("memory opens with a reflection budget derived from the log"),
    );
    (dir, memory, tokens)
}

async fn append_observation(memory: &Arc<MemoryStore>, id: &str, text: &str, source: &str) {
    let mut doc = memory.doc.lock().await;
    let mut next = doc.clone();
    next.next_id = next.next_id.max(
        id.strip_prefix("observation-")
            .and_then(|number| number.parse::<u64>().ok())
            .unwrap_or(0)
            + 1,
    );
    next.observations.push(Observation {
        id: id.into(),
        text: text.into(),
        kind: "fact".into(),
        source_ids: vec![source.into()],
        at_ms: 1,
    });
    commit(&memory.store, &mut doc, next).expect("observation append is durable");
}

/// A 反思 double that merges every 观察 it was shown into one entry citing the
/// first source only, which is what the archive must make safe.
fn merging_reflection(calls: Arc<AtomicU64>) -> Summarize {
    Summarize::unmeasured(Arc::new(move |previous, turns, _, _| {
        let envelope: Value = serde_json::from_str(previous.as_deref().unwrap()).unwrap();
        assert_eq!(envelope["phase"], "reflection");
        assert!(turns.is_empty(), "reflection re-observed raw turns");
        calls.fetch_add(1, Ordering::SeqCst);
        let old = envelope["observations"].as_array().unwrap();
        let text = old
            .iter()
            .map(|entry| entry["text"].as_str().unwrap())
            .collect::<Vec<_>>()
            .join(" ");
        let source_ids = old[0]["source_ids"].clone();
        Box::pin(async move {
            Ok(json!({"observations":[{"text":text,"kind":"fact","source_ids":source_ids}],"profile":null,"reflection":"合并后的反思"})
                .to_string())
        })
    }))
}

#[tokio::test]
async fn a_prepared_reflection_keeps_the_appended_tail_and_archives_its_snapshot() {
    let calls = Arc::new(AtomicU64::new(0));
    let (dir, memory, _) = open_reflection(
        "reflection-tail",
        reflection_document(),
        merging_reflection(Arc::clone(&calls)),
        |tokens| MemoryBudget {
            reflection_precompute_tokens: tokens / 2,
            reflection_activation_tokens: tokens + 1,
            reflection_target_tokens: tokens / 4,
            ..MemoryBudget::default()
        },
    );
    assert!(
        memory.maintain(false, None).await.unwrap(),
        "the precompute budget commits a candidate"
    );
    let saved = stored_document(&dir);
    assert_eq!(saved["observations"].as_array().unwrap().len(), 4);
    assert_eq!(saved["reflection"], "");
    assert!(saved["prepared_reflection"].is_object(), "{saved}");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    // 观察 appended while the candidate waits are the tail it never saw.
    append_observation(&memory, "observation-7", "等待期间追加的观察", "source-2").await;
    assert!(
        memory.maintain(false, None).await.unwrap(),
        "the activation budget is reached"
    );
    let saved = stored_document(&dir);
    let active = saved["observations"].as_array().unwrap();
    assert_eq!(active.len(), 2, "{saved}");
    assert!(active[0]["text"].as_str().unwrap().contains("一条观察事实"));
    assert_eq!(
        active[0]["source_ids"],
        json!(["source-1"]),
        "the replacement names only what it keeps; the archive holds the rest"
    );
    assert_eq!(active[1]["id"], "observation-7");
    assert_eq!(
        active[1]["text"], "等待期间追加的观察",
        "the appended tail survives the activation"
    );
    assert_eq!(saved["reflection"], "合并后的反思");
    assert!(saved["prepared_reflection"].is_null());
    assert_eq!(
        saved["archived"].as_array().unwrap().len(),
        4,
        "the replaced snapshot stays in the store"
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        1,
        "activation costs no model call"
    );

    // The archive is recallable for a source the merged entry no longer names.
    let recalled = memory
        .call(json!({"action":"recall","query":"喜欢喝茶"}), None)
        .await
        .unwrap();
    assert_eq!(recalled["sources"][0]["id"], "source-2");
    assert!(
        recalled["observations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|entry| entry["text"] == "一条观察事实2"),
        "archived 观察 stay recallable: {recalled}"
    );

    // Forgetting a source also deletes the archived 观察 built from it.
    memory
        .call(json!({"action":"forget","source_ids":["source-2"]}), None)
        .await
        .unwrap();
    let saved = stored_document(&dir);
    let archived = saved["archived"].as_array().unwrap();
    assert_eq!(archived.len(), 2, "{saved}");
    assert!(
        archived
            .iter()
            .all(|entry| entry["source_ids"] == json!(["source-1"])),
        "no archived 观察 keeps a forgotten source: {saved}"
    );
    assert_eq!(saved["prepared_reflection"], Value::Null);
    let recalled = memory
        .call(json!({"action":"recall","query":"喜欢喝茶"}), None)
        .await
        .unwrap();
    assert_eq!(recalled["total_matches"], 0);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_reflection_activation_leaves_a_reopenable_document() {
    let calls = Arc::new(AtomicU64::new(0));
    let (dir, memory, _) = open_reflection(
        "reflection-reopen",
        reflection_document(),
        merging_reflection(Arc::clone(&calls)),
        |tokens| MemoryBudget {
            reflection_precompute_tokens: tokens / 2,
            reflection_activation_tokens: 1,
            reflection_target_tokens: tokens / 4,
            ..MemoryBudget::default()
        },
    );
    assert!(
        memory.maintain(false, None).await.unwrap(),
        "the candidate activates in the same pass"
    );
    let saved = stored_document(&dir);
    let next_id = saved["next_id"].as_u64().unwrap();
    for observation in saved["observations"].as_array().unwrap() {
        let id = observation["id"].as_str().unwrap();
        let number: u64 = id.trim_start_matches("observation-").parse().unwrap();
        assert!(
            number < next_id,
            "the saved counter covers every allocated 观察 identity: {saved}"
        );
    }
    drop(memory);
    let reopened = MemoryStore::open(&dir, summarize(), clock_at(10_000))
        .expect("an activated reflection leaves a document that opens again");
    drop(reopened);
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_reflection_prepared_under_an_older_forget_epoch_is_discarded() {
    let mut doc = reflection_document();
    doc.prepared_reflection = Some(
        serde_json::from_value(json!({
            "epoch": 5,
            "covered": ["observation-3","observation-4","observation-5","observation-6"],
            "observations": [{"text":"旧代次的合并","kind":"fact","source_ids":["source-1"]}],
            "reflection": "stale"
        }))
        .unwrap(),
    );
    let (dir, memory, _) =
        open_reflection("reflection-stale-epoch", doc, no_maintenance(), |tokens| {
            MemoryBudget {
                reflection_precompute_tokens: tokens / 2,
                reflection_activation_tokens: tokens,
                reflection_target_tokens: tokens / 4,
                ..MemoryBudget::default()
            }
        });
    assert!(matches!(
        reflect::activate(&memory, true).await.unwrap(),
        reflect::Activation::Discarded
    ));
    let saved = stored_document(&dir);
    assert_eq!(saved["observations"].as_array().unwrap().len(), 4);
    assert_eq!(saved["reflection"], "");
    assert!(saved["prepared_reflection"].is_null());
    assert!(
        !saved.to_string().contains("旧代次的合并"),
        "a candidate from before the 遗忘 must not restore its text"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_uncompressible_reflection_stops_after_a_bounded_number_of_attempts() {
    let calls = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&calls);
    let summarize = Summarize::unmeasured(Arc::new(move |previous, _, _, _| {
        let envelope: Value = serde_json::from_str(previous.as_deref().unwrap()).unwrap();
        counted.fetch_add(1, Ordering::SeqCst);
        let unchanged = envelope["observations"].clone();
        Box::pin(async move {
            Ok(json!({"observations":unchanged,"profile":null,"reflection":""}).to_string())
        })
    }));
    let (dir, memory, _) = open_reflection(
        "reflection-uncompressible",
        reflection_document(),
        summarize,
        |tokens| MemoryBudget {
            reflection_precompute_tokens: tokens / 2,
            reflection_activation_tokens: tokens * 3,
            reflection_target_tokens: tokens / 4,
            ..MemoryBudget::default()
        },
    );
    for attempt in 1..=3 {
        assert!(!memory.maintain(false, None).await.unwrap());
        assert_eq!(calls.load(Ordering::SeqCst), attempt);
        let saved = stored_document(&dir);
        assert_eq!(
            saved["observations"].as_array().unwrap().len(),
            4,
            "a failed 反思 keeps every valid observation"
        );
        assert!(saved["prepared_reflection"].is_null());
    }
    assert!(!memory.maintain(false, None).await.unwrap());
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "the same snapshot is not sent to the model forever"
    );

    // A new observation changes the snapshot and opens a fresh attempt budget.
    append_observation(&memory, "observation-7", "新的观察", "source-1").await;
    assert!(!memory.maintain(false, None).await.unwrap());
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(
        stored_document(&dir)["observations"]
            .as_array()
            .unwrap()
            .len(),
        5
    );
    let _ = fs::remove_dir_all(&dir);
}

/// A maintenance double that never answers. A store that has to call it lost
/// the prepared batch it should have recovered instead.
fn no_maintenance() -> Summarize {
    Summarize::unmeasured(Arc::new(|_, _, _, _| {
        Box::pin(async { Err("no new maintenance request was expected".into()) })
    }))
}

/// The 观察 request that eventually activates this source.
fn prepared_requests(requests: &Arc<std::sync::Mutex<Vec<Value>>>) -> Vec<Value> {
    let requests = requests.lock().unwrap();
    requests.iter().flat_map(observation_sources).collect()
}

#[tokio::test]
async fn a_prepared_batch_persists_its_ranges_without_activating_them() {
    let (summarize, _) = chunk_summarize();
    let (dir, memory) = open_chunked_budget("batch-prepared", summarize, immediate_budget());
    let gate = crate::turn::TurnGate::new();
    let id = memory
        .record_input("今天天气", &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory
        .prepare_only(true)
        .await
        .expect("one batch is prepared");

    let saved = stored_document(&dir);
    assert_eq!(saved["schema_version"], json!(SCHEMA));
    let prepared = &saved["prepared"];
    assert_eq!(
        prepared["epoch"],
        json!(0),
        "the 遗忘代次 it was generated under is recorded: {prepared}"
    );
    assert_eq!(prepared["ranges"][0]["source_id"], json!(id));
    assert_eq!(prepared["ranges"][0]["revision"], json!(1));
    assert_eq!(
        prepared["ranges"][0]["before"],
        json!({"heard": 0, "reply": 0})
    );
    assert_eq!(
        prepared["ranges"][0]["after"],
        json!({"heard": 4, "reply": 0}),
        "the range names the 原话 it would cover: {prepared}"
    );
    assert!(
        !observed(&saved, &id),
        "generation alone must not claim the source is covered"
    );
    assert!(saved["coverage"][&id].is_null());
    assert_eq!(saved["observations"], json!([]));

    memory
        .maintain(false, None)
        .await
        .expect("the prepared batch activates");
    let saved = stored_document(&dir);
    assert!(
        saved.get("prepared").is_none(),
        "activation is its own commit: {saved}"
    );
    assert!(observed(&saved, &id));
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_restart_activates_a_prepared_batch_without_another_request() {
    let (summarize, _) = chunk_summarize();
    let (dir, memory) = open_chunked_budget("batch-restart", summarize, immediate_budget());
    let gate = crate::turn::TurnGate::new();
    let id = memory
        .record_input("今天天气", &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory
        .finish_source(&id, SourceState::Completed)
        .await
        .unwrap();
    memory
        .prepare_only(false)
        .await
        .expect("one batch is prepared");
    drop(memory);

    let reopened = Arc::new(
        MemoryStore::open_with_budget(&dir, no_maintenance(), clock_at(9_000), immediate_budget())
            .expect("reopen"),
    );
    reopened
        .maintain(false, None)
        .await
        .expect("the recovered batch activates without a new request");
    let saved = stored_document(&dir);
    assert!(saved.get("prepared").is_none());
    assert!(
        observed(&saved, &id),
        "the prepared result is recovered, not regenerated: {saved}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_restart_discards_a_batch_prepared_before_its_source_ended() {
    let (dir, memory) = open_chunked_budget(
        "batch-restart-stale",
        citing_summarize().0,
        immediate_budget(),
    );
    let gate = crate::turn::TurnGate::new();
    let id = memory
        .record_input("今天天气", &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory
        .prepare_only(true)
        .await
        .expect("prepared while the turn is still open");
    drop(memory);

    let (summarize, requests) = chunk_summarize();
    let reopened = Arc::new(
        MemoryStore::open_with_budget(&dir, summarize, clock_at(9_000), immediate_budget())
            .expect("reopen"),
    );
    let saved = stored_document(&dir);
    assert_eq!(
        saved["sources"][0]["revision"],
        json!(2),
        "the restart bumps the unfinished source: {saved}"
    );
    reopened
        .maintain(false, None)
        .await
        .expect("the stale batch is discarded and the 原话 re-observed");
    let saved = stored_document(&dir);
    assert!(
        observed(&saved, &id),
        "the 原话 stays pending until a batch really covers it: {saved}"
    );
    assert_eq!(
        saved["observations"],
        json!([]),
        "the discarded batch's 观察 is not applied: {saved}"
    );
    let carried = prepared_requests(&requests);
    assert_eq!(
        carried[0]["heard"],
        json!("今天天气"),
        "the replacement batch reads the same 原话 from its beginning: {carried:?}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_append_during_generation_leaves_that_text_for_the_next_batch() {
    let calls = Arc::new(AtomicU64::new(0));
    let shared: Arc<std::sync::Mutex<Option<Arc<MemoryStore>>>> =
        Arc::new(std::sync::Mutex::new(None));
    let requests = Arc::new(std::sync::Mutex::new(Vec::new()));
    let (counted, memory_slot, captured) = (
        Arc::clone(&calls),
        Arc::clone(&shared),
        Arc::clone(&requests),
    );
    let summarize: Summarize = Summarize::unmeasured(Arc::new(move |previous, _, _, _| {
        captured.lock().unwrap().push(
            serde_json::from_str::<Value>(previous.as_deref().unwrap_or("{}"))
                .expect("observation envelope"),
        );
        let first = counted.fetch_add(1, Ordering::SeqCst) == 0;
        let memory = memory_slot.lock().unwrap().clone();
        Box::pin(async move {
            if first {
                // A confirmed reply lands while this batch is in flight.
                memory
                    .expect("the store is open")
                    .append_segment(0, "source-1", "已确认的应答")
                    .await
                    .expect("append during generation");
            }
            Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
        })
    }));
    let (dir, memory) = open_chunked("batch-append-race", summarize);
    *shared.lock().unwrap() = Some(Arc::clone(&memory));
    let gate = crate::turn::TurnGate::new();
    let id = memory
        .record_input("今天天气", &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();

    memory
        .maintain(true, None)
        .await
        .expect("one regeneration covers the text the first batch missed");

    let saved = stored_document(&dir);
    assert_eq!(saved["sources"][0]["reply"], json!("已确认的应答"));
    assert!(
        observed(&saved, &id),
        "the source is observed exactly once, from text that really existed: {saved}"
    );
    let carried = prepared_requests(&requests);
    assert_eq!(carried.len(), 2, "the stale batch was replaced");
    assert_eq!(
        carried[0]["reply"],
        json!(""),
        "the first batch was generated before the append"
    );
    assert_eq!(
        carried[1]["reply"],
        json!("已确认的应答"),
        "the replacement batch carries the appended text: {carried:?}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_failed_preparation_save_claims_no_coverage() {
    let (summarize, _) = chunk_summarize();
    let (dir, memory) = open_chunked_json("batch-prepare-save-fails", summarize);
    let gate = crate::turn::TurnGate::new();
    let id = memory
        .record_input("今天天气", &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    // The temporary file cannot be created, so no batch becomes durable.
    fs::create_dir(dir.join("memory.tmp")).unwrap();
    let failed = memory
        .maintain(true, None)
        .await
        .expect_err("the failed save is reported");
    assert!(failed.contains("not prepared"), "{failed}");
    let saved = stored_document(&dir);
    assert!(saved.get("prepared").is_none());
    assert!(
        !observed(&saved, &id),
        "a batch whose save failed marks nothing covered"
    );
    assert!(saved["coverage"][&id].is_null());

    fs::remove_dir(dir.join("memory.tmp")).unwrap();
    memory
        .maintain(true, None)
        .await
        .expect("the next attempt prepares and activates");
    assert!(observed(&stored_document(&dir), &id));
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_failed_activation_save_keeps_the_batch_for_the_next_start() {
    let (summarize, _) = chunk_summarize();
    let (dir, memory) =
        open_chunked_budget_json("batch-activate-save-fails", summarize, immediate_budget());
    let gate = crate::turn::TurnGate::new();
    let id = memory
        .record_input("今天天气", &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory
        .finish_source(&id, SourceState::Completed)
        .await
        .unwrap();
    memory
        .prepare_only(false)
        .await
        .expect("one batch is prepared");
    fs::create_dir(dir.join("memory.tmp")).unwrap();
    let failed = memory
        .maintain(false, None)
        .await
        .expect_err("the failed activation is reported");
    assert!(failed.contains("still prepared"), "{failed}");
    let saved = stored_document(&dir);
    assert!(
        saved.get("prepared").is_some(),
        "a failed activation leaves its candidate durable: {saved}"
    );
    assert!(!observed(&saved, &id));
    drop(memory);
    fs::remove_dir(dir.join("memory.tmp")).unwrap();

    let reopened = Arc::new(
        MemoryStore::open_with_budget(&dir, no_maintenance(), clock_at(9_000), immediate_budget())
            .expect("reopen"),
    );
    reopened
        .maintain(false, None)
        .await
        .expect("the recovered candidate activates");
    let saved = stored_document(&dir);
    assert!(saved.get("prepared").is_none());
    assert!(
        observed(&saved, &id),
        "coverage is claimed only once the activation is durable: {saved}"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn forget_discards_a_prepared_batch() {
    let (summarize, _) = chunk_summarize();
    let (dir, memory) = open_chunked("batch-forget", summarize);
    let gate = crate::turn::TurnGate::new();
    let id = memory
        .record_input("今天天气", &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory
        .prepare_only(true)
        .await
        .expect("one batch is prepared");
    assert!(stored_document(&dir).get("prepared").is_some());

    memory
        .forget(&json!({"source_ids":[id]}), None)
        .await
        .expect("explicit forget");
    let saved = stored_document(&dir);
    assert!(
        saved.get("prepared").is_none(),
        "a deletion takes its prepared batch with it: {saved}"
    );
    assert_eq!(saved["generation"], json!(1));
    assert_eq!(saved["sources"], json!([]));
    assert_eq!(saved["observations"], json!([]));
    drop(memory);

    let reopened = Arc::new(
        MemoryStore::open_with_budget(&dir, no_maintenance(), clock_at(9_000), immediate_budget())
            .expect("reopen"),
    );
    reopened
        .maintain(false, None)
        .await
        .expect("nothing is left to observe");
    assert_eq!(
        stored_document(&dir)["observations"],
        json!([]),
        "the forgotten text never becomes an 观察"
    );
    let _ = fs::remove_dir_all(&dir);
}

/// T6: an ordinary short turn ends far below the 观察 interval. It must not
/// spend a model call, and its 原话 stays visible in the ordinary view while it
/// waits.
#[tokio::test]
async fn a_short_turn_does_not_spend_a_model_call_on_observation() {
    let (summarize, requests) = chunk_summarize();
    let (dir, memory) = open_chunked("interval-short-turns", summarize);
    let gate = crate::turn::TurnGate::new();
    for heard in ["记住蓝色雨伞", "明早八点提醒我", "我更喜欢靠窗"] {
        let id = memory
            .record_input(heard, &gate, gate.generation())
            .await
            .unwrap()
            .unwrap();
        memory
            .finish_source(&id, SourceState::Completed)
            .await
            .unwrap();
        memory.quiesce().await;
        let view = memory.view_for(heard, None).await;
        assert!(
            view.recent_sources.iter().any(|source| source.id == id),
            "an unactivated source is still part of the original view"
        );
        assert!(
            view.unobserved_source_ids.contains(&id),
            "the view names it as waiting for observation"
        );
    }
    assert!(
        requests.lock().unwrap().is_empty(),
        "short turns stay below the 观察 interval and spend no model call"
    );
    let saved = stored_document(&dir);
    assert_eq!(saved["observations"], json!([]));
    assert_eq!(saved["observed"], json!([]));
    assert!(saved.get("prepared").is_none());
    let _ = fs::remove_dir_all(&dir);
}

/// One sample 听写 of at least `tokens` tokens, used to cross 记忆 thresholds in
/// a few turns instead of tens of thousands.
fn sample_of_tokens(tokens: usize) -> String {
    let line = "这一段原话用来占满观察间隔。";
    let mut text = line.to_owned();
    while estimate_tokens(&text) < tokens {
        text.push_str(line);
    }
    text
}

/// Thresholds scaled to one sample source, so the 观察 interval and the
/// activation budget are crossed by a handful of turns.
fn scaled_budget(sample: &str) -> MemoryBudget {
    let turn = estimate_tokens(sample);
    MemoryBudget {
        observation_interval_tokens: turn * 3,
        raw_activation_tokens: turn * 9,
        observation_batch_tokens: (turn * 20).max(1),
        // Three whole sources still fit the ordinary view next to the 100-token
        // per-source framing cost.
        retained_raw_tokens: turn * 3 + 600,
        ..MemoryBudget::default()
    }
}

/// Record and end one ordinary turn; returns its source id.
async fn finished_turn(
    memory: &Arc<MemoryStore>,
    gate: &crate::turn::TurnGate,
    heard: &str,
) -> String {
    let id = memory
        .record_input(heard, gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory
        .finish_source(&id, SourceState::Completed)
        .await
        .unwrap();
    id
}

async fn pending_tokens(memory: &MemoryStore) -> usize {
    let doc = memory.doc.lock().await;
    pending_raw_tokens(&doc)
}

/// Drive one background pass and wait for it to retire.
async fn background_pass(memory: &Arc<MemoryStore>) {
    memory.view_for("", None).await;
    memory.quiesce().await;
}

#[tokio::test]
async fn the_interval_prepares_a_batch_that_waits_for_the_activation_budget() {
    let (summarize, requests) = citing_summarize();
    let sample = sample_of_tokens(200);
    let budget = scaled_budget(&sample);
    let (dir, memory) = open_chunked_budget("interval-prepares", summarize, budget);
    let gate = crate::turn::TurnGate::new();
    let mut ids = Vec::new();
    for _ in 0..2 {
        ids.push(finished_turn(&memory, &gate, &sample).await);
        background_pass(&memory).await;
    }
    assert!(
        requests.lock().unwrap().is_empty(),
        "two turns stay below the 观察 interval"
    );

    ids.push(finished_turn(&memory, &gate, &sample).await);
    background_pass(&memory).await;
    assert_eq!(
        requests.lock().unwrap().len(),
        1,
        "the interval starts exactly one 观察 request"
    );
    let saved = stored_document(&dir);
    assert!(
        saved.get("prepared").is_some(),
        "the result is durable before activation: {saved}"
    );
    assert_eq!(saved["observed"], json!([]), "generation activates nothing");
    assert_eq!(saved["observations"], json!([]));
    assert!(saved["coverage"].is_null(), "no coverage is claimed early");

    // Until activation the 原话 is the only memory the model can see: each
    // source appears once, whole, and named as pending.
    let view = memory.view_for("", None).await;
    memory.quiesce().await;
    for id in &ids {
        assert_eq!(
            view.recent_sources
                .iter()
                .filter(|source| &source.id == id)
                .count(),
            1,
            "a pending source is neither duplicated nor skipped"
        );
        assert!(
            view.unobserved_source_ids.contains(id),
            "{id} is named pending"
        );
        let source = view
            .recent_sources
            .iter()
            .find(|source| &source.id == id)
            .expect("pending source");
        assert_eq!(source.heard, sample, "the stored 听写 is shown whole");
    }
    assert!(view.summary.is_none(), "nothing is active yet");

    while pending_tokens(&memory).await < budget.raw_activation_tokens {
        ids.push(finished_turn(&memory, &gate, &sample).await);
    }
    background_pass(&memory).await;
    let saved = stored_document(&dir);
    for id in &ids[..3] {
        assert!(
            observed(&saved, id),
            "the prepared batch becomes the active log at the activation budget: {saved}"
        );
        assert!(
            saved["observations"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|observation| observation["source_ids"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|named| named == id))
                .count()
                == 1,
            "each activated source is cited once: {saved}"
        );
    }
    assert_eq!(
        saved["sources"].as_array().unwrap().len(),
        ids.len(),
        "activation never removes 原话"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn later_original_text_waits_for_its_own_batch_instead_of_being_skipped() {
    let (summarize, requests) = chunk_summarize();
    let sample = sample_of_tokens(200);
    let budget = scaled_budget(&sample);
    let (dir, memory) = open_chunked_budget("interval-growth", summarize, budget);
    let gate = crate::turn::TurnGate::new();
    let mut early = Vec::new();
    for _ in 0..3 {
        early.push(finished_turn(&memory, &gate, &sample).await);
    }
    background_pass(&memory).await;
    assert!(stored_document(&dir).get("prepared").is_some());

    // Source growth while the batch waits: this text was never in its ranges.
    let later = finished_turn(&memory, &gate, &sample).await;
    while pending_tokens(&memory).await < budget.raw_activation_tokens {
        finished_turn(&memory, &gate, &sample).await;
    }
    background_pass(&memory).await;

    let saved = stored_document(&dir);
    for id in &early {
        assert!(observed(&saved, id), "the prepared ranges are covered");
    }
    assert!(
        !observed(&saved, &later),
        "text that arrived after the batch was read is not covered by it: {saved}"
    );
    let carried_later = requests
        .lock()
        .unwrap()
        .iter()
        .flat_map(observation_sources)
        .any(|source| source["id"] == json!(later));
    assert!(
        carried_later,
        "the later source is handed to 观察 instead of being skipped"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn an_interrupted_source_stays_raw_until_its_observation_is_funded() {
    let (summarize, requests) = chunk_summarize();
    let sample = sample_of_tokens(200);
    let budget = scaled_budget(&sample);
    let (dir, memory) = open_chunked_budget("interrupted-pending", summarize, budget);
    let gate = crate::turn::TurnGate::new();
    let id = memory
        .record_input(&sample, &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory
        .append_segment(memory.epoch(), &id, "已经播完的应答")
        .await
        .unwrap();
    memory
        .finish_source(&id, SourceState::Interrupted)
        .await
        .unwrap();
    background_pass(&memory).await;
    assert!(
        requests.lock().unwrap().is_empty(),
        "an interrupted source below the interval spends no model call"
    );
    let view = memory.view_for("", None).await;
    memory.quiesce().await;
    let pending = view
        .recent_sources
        .iter()
        .find(|source| source.id == id)
        .expect("the interrupted source stays in the original view");
    assert_eq!(pending.heard, sample, "the final 听写 stays authoritative");
    assert_eq!(
        pending.reply, "已经播完的应答",
        "a confirmed 应答 survives the interruption"
    );

    while pending_tokens(&memory).await < budget.observation_interval_tokens {
        finished_turn(&memory, &gate, &sample).await;
    }
    background_pass(&memory).await;
    let carried = prepared_requests(&requests);
    let source = carried
        .iter()
        .find(|source| source["id"] == json!(id))
        .expect("the interrupted source reaches 观察");
    assert_eq!(source["state"], json!("interrupted"));
    assert_eq!(source["heard"], json!(sample));
    assert_eq!(source["reply"], json!("已经播完的应答"));
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn the_ordinary_view_keeps_the_retained_budget_in_whole_sources() {
    let (summarize, _) = chunk_summarize();
    let sample = sample_of_tokens(200);
    let budget = scaled_budget(&sample);
    let (dir, memory) = open_chunked_budget("retained-view", summarize, budget);
    let gate = crate::turn::TurnGate::new();
    let mut ids = Vec::new();
    for _ in 0..8 {
        ids.push(finished_turn(&memory, &gate, &sample).await);
    }
    memory
        .maintain(true, None)
        .await
        .expect("observe the turns");
    let view = memory.view_for("", None).await;
    memory.quiesce().await;
    assert!(
        view.recent_sources.len() < ids.len(),
        "the ordinary view keeps about the retention budget, not every turn"
    );
    let used: usize = view
        .recent_sources
        .iter()
        .map(|source| estimate_tokens(&source.heard).saturating_add(estimate_tokens(&source.reply)))
        .sum();
    assert!(
        used <= budget.retained_raw_tokens,
        "the kept 原话 stays inside the retention budget: {used} > {}",
        budget.retained_raw_tokens
    );
    for source in &view.recent_sources {
        assert_eq!(
            source.heard, sample,
            "a kept source is a complete source boundary, never a partial copy"
        );
        assert!(
            !view.truncated_source_ids.contains(&source.id),
            "an observed source is not marked truncated"
        );
    }
    let _ = fs::remove_dir_all(&dir);
}

/// Thresholds whose 观察 batch covers part of a long 原话 and whose activation
/// budget the text still waiting for 观察 has to reach on its own.
fn coverage_budget(turn: usize) -> MemoryBudget {
    MemoryBudget {
        observation_interval_tokens: turn,
        raw_activation_tokens: turn * 7,
        observation_batch_tokens: turn * 3,
        retained_raw_tokens: turn * 10,
        ..MemoryBudget::default()
    }
}

/// The retention budget belongs to 原话 whose 观察 is already active. A backlog
/// of pending sources spends only what is left, so it can never push observed
/// 原话 out of the ordinary view.
#[tokio::test]
async fn pending_sources_never_crowd_observed_raw_out_of_the_view() {
    let (summarize, _) = chunk_summarize();
    let sample = sample_of_tokens(200);
    let budget = scaled_budget(&sample);
    let (dir, memory) = open_chunked_budget("pending-backlog", summarize, budget);
    let gate = crate::turn::TurnGate::new();
    let mut observed_ids = Vec::new();
    for _ in 0..2 {
        observed_ids.push(finished_turn(&memory, &gate, &sample).await);
    }
    memory
        .maintain(true, None)
        .await
        .expect("observe both turns");
    {
        let doc = memory.doc.lock().await;
        for id in &observed_ids {
            assert!(doc.observed.contains(id), "the first turns are observed");
        }
    }
    // The background worker never observes an open 原话, so these stay pending.
    for _ in 0..3 {
        memory
            .record_input(&"这一句还没说完。".repeat(2_000), &gate, gate.generation())
            .await
            .unwrap()
            .unwrap();
    }
    let view = memory.view_for("", None).await;
    for id in &observed_ids {
        let kept = view
            .recent_sources
            .iter()
            .find(|source| &source.id == id)
            .unwrap_or_else(|| {
                panic!(
                    "a pending backlog must not drop the observed 原话 {id}; the view holds {:?}",
                    view.recent_sources
                        .iter()
                        .map(|source| source.id.clone())
                        .collect::<Vec<_>>()
                )
            });
        assert_eq!(kept.heard, sample, "an observed source stays whole");
    }
    assert!(
        !view.truncated_source_ids.is_empty(),
        "the pending backlog is still named for recall"
    );
    memory.quiesce().await;
    let _ = fs::remove_dir_all(&dir);
}

/// A partly covered 原话 is shown by its uncovered tail, not by text an earlier
/// 观察 request already carried.
#[tokio::test]
async fn a_partially_observed_source_shows_its_uncovered_tail() {
    let (summarize, _) = chunk_summarize();
    let sample = sample_of_tokens(200);
    let turn = estimate_tokens(&sample);
    let budget = coverage_budget(turn);
    let (dir, memory) = open_chunked_budget("partial-tail", summarize, budget);
    let gate = crate::turn::TurnGate::new();
    let earlier = finished_turn(&memory, &gate, &sample).await;
    memory
        .maintain(true, None)
        .await
        .expect("observe the first turn");
    let long = sample_of_tokens(turn * 10);
    let id = memory
        .record_input(&long, &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory
        .finish_source(&id, SourceState::Completed)
        .await
        .unwrap();
    memory
        .maintain(true, None)
        .await
        .expect("the first chunk activates");
    let saved = stored_document(&dir);
    let covered = saved["coverage"][&id]["heard"]
        .as_u64()
        .expect("the activated chunk recorded its coverage") as usize;
    assert!(covered > 0, "the chunk covered some of the 原话");
    assert!(!observed(&saved, &id), "the 原话 is not observed yet");

    let view = memory.view_for("", None).await;
    let kept = view
        .recent_sources
        .iter()
        .find(|source| source.id == id)
        .expect("the partly covered 原话 stays in the ordinary view");
    let tail: String = long
        .chars()
        .skip(covered)
        .take(super::chunk::PENDING_PREVIEW_CHARS)
        .collect();
    assert_eq!(
        kept.heard, tail,
        "the view shows the text still waiting for 观察, not the covered prefix"
    );
    assert!(
        view.truncated_source_ids.contains(&id),
        "a partly included 原话 is named as incomplete"
    );
    assert!(
        view.recent_sources
            .iter()
            .any(|source| source.id == earlier && source.heard == sample),
        "the older observed 原话 stays whole beside it"
    );
    memory.quiesce().await;
    let _ = fs::remove_dir_all(&dir);
}

/// Activation counts the text that still waits for 观察. A chunk activated from
/// a long 原话 leaves its tail pending, and that tail has to reach the activation
/// budget on its own instead of being checked twice.
#[tokio::test]
async fn a_partially_covered_source_waits_for_its_uncovered_text_before_activation() {
    let (summarize, _) = chunk_summarize();
    let sample = sample_of_tokens(200);
    let turn = estimate_tokens(&sample);
    let budget = coverage_budget(turn);
    let (dir, memory) = open_chunked_budget("partial-waits", summarize, budget);
    let gate = crate::turn::TurnGate::new();
    let long = sample_of_tokens(turn * 7);
    let id = memory
        .record_input(&long, &gate, gate.generation())
        .await
        .unwrap()
        .unwrap();
    memory
        .finish_source(&id, SourceState::Completed)
        .await
        .unwrap();
    memory
        .maintain(true, None)
        .await
        .expect("the first chunk activates");
    let saved = stored_document(&dir);
    let covered = saved["coverage"][&id]["heard"]
        .as_u64()
        .expect("the activated chunk recorded its coverage");
    assert!(!observed(&saved, &id), "the 原话 is not observed yet");
    let tail: String = long.chars().skip(covered as usize).collect();
    assert!(
        estimate_tokens(&tail) < memory.budget.raw_activation_tokens,
        "the premise of this sample: the uncovered tail alone is below the activation budget"
    );
    memory
        .maintain(false, None)
        .await
        .expect("the next chunk is prepared");
    let saved = stored_document(&dir);
    assert_eq!(
        saved["coverage"][&id]["heard"].as_u64(),
        Some(covered),
        "the uncovered text is below the activation budget, so the prepared chunk waits"
    );
    assert!(
        saved["prepared"].is_object(),
        "the next chunk stays prepared instead of activating early: {saved}"
    );
    assert!(!observed(&saved, &id), "the 原话 still waits for 观察");
    memory.quiesce().await;
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_failing_observation_never_blocks_the_next_turn() {
    let calls = Arc::new(AtomicU64::new(0));
    let counted = Arc::clone(&calls);
    let summarize: Summarize = Summarize::unmeasured(Arc::new(move |_, _, _, _| {
        counted.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err("observation model unavailable".into()) })
    }));
    let sample = sample_of_tokens(200);
    let budget = scaled_budget(&sample);
    let (dir, memory) = open_chunked_budget("observation-fails", summarize, budget);
    let gate = crate::turn::TurnGate::new();
    for _ in 0..3 {
        finished_turn(&memory, &gate, &sample).await;
    }
    background_pass(&memory).await;
    let attempts = calls.load(Ordering::SeqCst);
    assert!(
        (1..=2).contains(&attempts),
        "the interval spends at most one queued 观察 attempt per pass, got {attempts}"
    );

    // The next turn can still be answered: the failed 观察 leaves the stored
    // 原话 readable as bounded previews, so fitting shrinks them instead of
    // failing the turn on one unobservable source.
    let view = memory.view_for("", None).await;
    let (fitted, _) = view
        .fit(budget.retained_raw_tokens, |view| {
            let chars: usize = view
                .recent
                .iter()
                .map(|turn| turn.heard.chars().count())
                .sum();
            Ok(((), chars < 800))
        })
        .await
        .expect("a failed 观察 does not fail the turn");
    assert_eq!(fitted, ());
    assert!(
        calls.load(Ordering::SeqCst) <= attempts + 1,
        "the foreground spends one bounded 观察 attempt, not the whole backlog"
    );
    let refit = memory.view_for("", None).await;
    memory.quiesce().await;
    assert_eq!(
        refit.unobserved_source_ids.len(),
        3,
        "the model is told these sources are still pending"
    );
    let saved = stored_document(&dir);
    assert!(saved.get("prepared").is_none());
    assert_eq!(saved["observed"], json!([]), "a failed 观察 claims nothing");
    assert!(saved["coverage"].is_null());

    let recalled = memory
        .call(json!({"action":"recall","query":"观察间隔"}), None)
        .await
        .expect("the 原话 is still recallable");
    assert_eq!(recalled["total_matches"], json!(3));
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_failed_preparation_save_leaves_the_original_text_pending() {
    let (summarize, _) = chunk_summarize();
    let sample = sample_of_tokens(200);
    let budget = scaled_budget(&sample);
    let (dir, memory) = open_chunked_budget_json("interval-save-fails", summarize, budget);
    let gate = crate::turn::TurnGate::new();
    for _ in 0..3 {
        finished_turn(&memory, &gate, &sample).await;
    }
    // The temporary file cannot be created, so no batch becomes durable.
    fs::create_dir(dir.join("memory.tmp")).unwrap();
    background_pass(&memory).await;
    let saved = stored_document(&dir);
    assert!(
        saved.get("prepared").is_none(),
        "a 观察 whose save failed is not durable: {saved}"
    );
    assert_eq!(saved["observed"], json!([]));
    assert_eq!(
        saved["sources"].as_array().unwrap().len(),
        3,
        "the 原话 is untouched by the failed write"
    );

    // The failed write is reported rather than hidden, and the turn is still
    // answerable from the stored 原话.
    let view = memory.view_for("", None).await;
    let reported = view
        .memory()
        .call(json!({"action":"compact","budget":budget.retained_raw_tokens}))
        .await
        .expect_err("a failed save is reported");
    assert!(reported.contains("not prepared"), "{reported}");
    let view = memory.view_for("", None).await;
    view.fit(budget.retained_raw_tokens, |view| {
        let chars: usize = view
            .recent
            .iter()
            .map(|turn| turn.heard.chars().count())
            .sum();
        Ok(((), chars < 800))
    })
    .await
    .expect("a failed save does not fail the turn");

    fs::remove_dir(dir.join("memory.tmp")).unwrap();
    background_pass(&memory).await;
    assert!(
        stored_document(&dir).get("prepared").is_some(),
        "the next pass prepares the batch the failed save lost"
    );
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_restart_keeps_a_prepared_batch_waiting_for_its_activation_budget() {
    let (summarize, _) = chunk_summarize();
    let sample = sample_of_tokens(200);
    let budget = scaled_budget(&sample);
    let (dir, memory) = open_chunked_budget("interval-restart", summarize, budget);
    let gate = crate::turn::TurnGate::new();
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(finished_turn(&memory, &gate, &sample).await);
    }
    background_pass(&memory).await;
    assert!(stored_document(&dir).get("prepared").is_some());
    drop(memory);

    let (summarize, restarted_requests) = chunk_summarize();
    let reopened =
        Arc::new(MemoryStore::open_with_budget(&dir, summarize, clock_at(9_000), budget).unwrap());
    background_pass(&reopened).await;
    assert!(
        restarted_requests.lock().unwrap().is_empty(),
        "a recovered batch below the activation budget makes no new request"
    );
    let saved = stored_document(&dir);
    assert!(
        saved.get("prepared").is_some(),
        "the candidate survives restart"
    );
    assert_eq!(saved["observed"], json!([]));

    let mut pending = pending_tokens(&reopened).await;
    while pending < budget.raw_activation_tokens {
        finished_turn(&reopened, &gate, &sample).await;
        pending = pending_tokens(&reopened).await;
    }
    background_pass(&reopened).await;
    let saved = stored_document(&dir);
    for id in &ids {
        assert!(
            observed(&saved, id),
            "the recovered batch activates once the budget is reached: {saved}"
        );
    }
    let _ = fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn a_forgotten_pending_source_never_reaches_an_observation() {
    let (summarize, requests) = chunk_summarize();
    let sample = sample_of_tokens(200);
    let budget = scaled_budget(&sample);
    let (dir, memory) = open_chunked_budget("interval-forget", summarize, budget);
    let gate = crate::turn::TurnGate::new();
    let forgotten = finished_turn(&memory, &gate, &sample).await;
    let survivor = finished_turn(&memory, &gate, &sample).await;
    memory
        .forget(&json!({"source_ids":[forgotten]}), None)
        .await
        .expect("explicit forget");
    assert_eq!(
        pending_tokens(&memory).await,
        estimate_tokens(&sample),
        "a forgotten pending source leaves the 观察 thresholds"
    );
    while pending_tokens(&memory).await < budget.observation_interval_tokens {
        finished_turn(&memory, &gate, &sample).await;
    }
    background_pass(&memory).await;

    let carried = prepared_requests(&requests);
    assert!(
        carried
            .iter()
            .all(|source| source["id"] != json!(forgotten)),
        "the forgotten source never becomes 观察 input: {carried:?}"
    );
    assert!(
        carried.iter().any(|source| source["id"] == json!(survivor)),
        "the surviving pending source is observed"
    );
    let recalled = memory
        .call(
            json!({"action":"recall","query":"观察间隔","include_all_ids":true}),
            None,
        )
        .await
        .expect("recall");
    assert!(
        recalled["matching_source_ids"]
            .as_array()
            .unwrap()
            .iter()
            .all(|id| id != &json!(forgotten)),
        "the forgotten text cannot be recalled: {recalled}"
    );
    let _ = fs::remove_dir_all(&dir);
}
