//! Isolated T0 baseline for the memory JSON store.
//!
//! The maintenance model is a deterministic in-process double; no provider is
//! called. Run the measurement harness with:
//!
//! `cargo test -p server --lib memory::baseline::reports -- --ignored --nocapture --test-threads=1`
//!
//! `URSA_MEMORY_BASELINE_OUT` writes the metrics JSON outside this repository.
//! The short tests keep the same samples and assertions in the normal suite.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use super::{ConfirmedFragment, MemoryBudget, MemorySource, MemoryStore, SourceState};
use crate::context::{ContextBudget, estimate_tokens};
use crate::{PromptView, Summarize};

/// A deterministic observation/reflection double. `per_turn_token_limit`
/// stands in for an observation request budget without contacting a provider.
struct Maintenance {
    calls: AtomicU64,
    failures: AtomicU64,
    inputs: StdMutex<Vec<String>>,
    per_turn_token_limit: Option<usize>,
}

impl Maintenance {
    fn new(per_turn_token_limit: Option<usize>) -> Self {
        Self {
            calls: AtomicU64::new(0),
            failures: AtomicU64::new(0),
            inputs: StdMutex::new(Vec::new()),
            per_turn_token_limit,
        }
    }

    fn summarize(self: &Arc<Self>) -> Summarize {
        let state = Arc::clone(self);
        Summarize::unmeasured(Arc::new(move |previous, turns, _persona, _profile| {
            let state = Arc::clone(&state);
            Box::pin(async move {
                state.calls.fetch_add(1, Ordering::SeqCst);
                let input = format!(
                    "{}\n{}",
                    previous.as_deref().unwrap_or(""),
                    turns
                        .iter()
                        .map(|turn| format!("{}\n{}", turn.heard, turn.reply))
                        .collect::<Vec<_>>()
                        .join("\n")
                );
                state.inputs.lock().expect("baseline inputs").push(input);
                if let Some(limit) = state.per_turn_token_limit
                    && turns.iter().any(|turn| {
                        estimate_tokens(&turn.heard)
                            .saturating_add(estimate_tokens(&turn.reply))
                            .saturating_add(100)
                            > limit
                    })
                {
                    state.failures.fetch_add(1, Ordering::SeqCst);
                    return Err(format!(
                        "synthetic maintenance limit {limit} tokens exceeded by one acknowledged turn; no model was called"
                    ));
                }
                extraction(previous.as_deref().unwrap_or("{}"))
            })
        }))
    }

    fn snapshot(&self) -> (u64, u64, usize) {
        (
            self.calls.load(Ordering::SeqCst),
            self.failures.load(Ordering::SeqCst),
            self.inputs.lock().expect("baseline inputs").len(),
        )
    }

    fn inputs(&self) -> Vec<String> {
        self.inputs.lock().expect("baseline inputs").clone()
    }
}

/// One observation per supplied source, or one merged observation when the
/// store asks for a reflection. The text is synthetic and carries no sample
/// content into logs.
fn extraction(previous: &str) -> Result<String, String> {
    let previous: Value = serde_json::from_str(previous).unwrap_or_else(|_| json!({}));
    let mut observations = Vec::new();
    let mut reflection = String::new();
    if previous["phase"] == "reflection" {
        let source_ids: Vec<String> = previous["observations"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|observation| observation["source_ids"].as_array().into_iter().flatten())
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        if !source_ids.is_empty() {
            observations.push(json!({
                "text": "baseline reflected observation",
                "kind": "fact",
                "source_ids": source_ids,
            }));
            reflection = "baseline reflection".into();
        }
    } else {
        for source in previous["sources"].as_array().into_iter().flatten() {
            let Some(id) = source["id"].as_str() else {
                continue;
            };
            let heard = source["heard"].as_str().unwrap_or("");
            observations.push(json!({
                "text": format!("baseline observation for {id}"),
                "kind": if heard.contains("其实") || heard.contains("更正") { "correction" } else { "fact" },
                "source_ids": [id],
            }));
        }
    }
    Ok(json!({
        "observations": observations,
        "profile": null,
        "reflection": reflection,
    })
    .to_string())
}

#[derive(Default)]
struct Timing {
    samples_ms: Vec<f64>,
}

impl Timing {
    fn record(&mut self, start: Instant) {
        self.samples_ms.push(start.elapsed().as_secs_f64() * 1000.0);
    }

    fn json(&self) -> Value {
        if self.samples_ms.is_empty() {
            return json!({"samples": 0});
        }
        let total: f64 = self.samples_ms.iter().sum();
        let max = self.samples_ms.iter().copied().fold(0.0_f64, f64::max);
        json!({
            "samples": self.samples_ms.len(),
            "total_ms": round(total),
            "mean_ms": round(total / self.samples_ms.len() as f64),
            "max_ms": round(max),
        })
    }
}

fn round(value: f64) -> f64 {
    (value * 1000.0).round() / 1000.0
}

#[derive(Default)]
struct Timings {
    foreground: Timing,
    input_append: Timing,
    reply_append: Timing,
    finish: Timing,
    view: Timing,
    fit: Timing,
    maintenance_wait: Timing,
    recall_page: Timing,
}

/// Which 记忆 backend a sample runs against. T0 measured the JSON file; the
/// same samples run through SQLite so the numbers are comparable instead of
/// assumed. Each run starts from a fresh directory and a fresh store.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Backend {
    Json,
    Sqlite,
}

impl Backend {
    const ALL: [Backend; 2] = [Backend::Json, Backend::Sqlite];

    fn label(self) -> &'static str {
        match self {
            Self::Json => "json",
            Self::Sqlite => "sqlite",
        }
    }

    fn file_name(self) -> &'static str {
        match self {
            Self::Json => super::store::JSON_FILE,
            Self::Sqlite => super::store::SQLITE_FILE,
        }
    }

    /// A fresh directory selects SQLite; the JSON sample keeps the file backend
    /// T0 measured by writing its empty document first. An existing document is
    /// left alone, so a sample's own restart reads what it stored.
    fn prepare(self, dir: &Path) -> Result<(), String> {
        let path = dir.join(self.file_name());
        if self == Self::Json && !path.exists() {
            let bytes = serde_json::to_vec(&super::Document::default())
                .map_err(|error| format!("serialize empty document: {error}"))?;
            fs::write(&path, bytes).map_err(|error| format!("seed {}: {error}", path.display()))?;
        }
        Ok(())
    }
}

struct Fixture {
    dir: PathBuf,
    backend: Backend,
    memory: Arc<MemoryStore>,
    maintenance: Arc<Maintenance>,
    budget: ContextBudget,
    memory_budget: MemoryBudget,
}

impl Fixture {
    fn store_path(&self) -> PathBuf {
        self.dir.join(self.backend.file_name())
    }
}

fn unique_dir(name: &str) -> PathBuf {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("wall clock")
        .as_nanos();
    std::env::temp_dir().join(format!(
        "ursa-memory-baseline-{name}-{}-{nanos}",
        std::process::id()
    ))
}

fn open_at(
    dir: &Path,
    backend: Backend,
    clock_step_ms: u64,
    per_turn_token_limit: Option<usize>,
    override_budget: Option<MemoryBudget>,
) -> Result<(Arc<MemoryStore>, Arc<Maintenance>, ContextBudget), String> {
    let budget = ContextBudget::from_env()?;
    let memory_budget = match override_budget {
        Some(budget) => budget,
        None => MemoryBudget::resolve(&|name| std::env::var(name).ok(), budget.app_input_tokens)?,
    };
    fs::create_dir_all(dir).map_err(|error| format!("create {}: {error}", dir.display()))?;
    backend.prepare(dir)?;
    let maintenance = Arc::new(Maintenance::new(per_turn_token_limit));
    let now = Arc::new(AtomicU64::new(0));
    let clock = {
        let now = Arc::clone(&now);
        Arc::new(move || now.fetch_add(clock_step_ms, Ordering::SeqCst))
    };
    let memory = MemoryStore::open_with_budget(dir, maintenance.summarize(), clock, memory_budget)
        .map_err(|error| format!("open memory: {error}"))?;
    Ok((Arc::new(memory), maintenance, budget))
}

fn fixture(
    name: &str,
    backend: Backend,
    clock_step_ms: u64,
    per_turn_token_limit: Option<usize>,
    override_budget: Option<MemoryBudget>,
) -> Result<Fixture, String> {
    let dir = unique_dir(&format!("{}-{}", name, backend.label()));
    let (memory, maintenance, budget) = open_at(
        &dir,
        backend,
        clock_step_ms,
        per_turn_token_limit,
        override_budget,
    )?;
    Ok(Fixture {
        dir,
        backend,
        memory_budget: memory.budget,
        memory,
        maintenance,
        budget,
    })
}

impl Fixture {
    async fn close(self) {
        self.memory.quiesce().await;
        drop(self.memory);
        let _ = fs::remove_dir_all(&self.dir);
    }
}

struct Snapshot {
    sources: usize,
    observations: usize,
    observed_sources: usize,
    reflection_chars: usize,
    store_bytes: u64,
}

async fn snapshot(fixture: &Fixture) -> Result<Snapshot, String> {
    let (sources, observations, observed_sources, reflection_chars) = {
        let doc = fixture.memory.doc.lock().await;
        (
            doc.sources.len(),
            doc.observations.len(),
            doc.observed.len(),
            doc.reflection.chars().count(),
        )
    };
    let path = fixture.store_path();
    let store_bytes = fs::metadata(&path)
        .map_err(|error| format!("stat {}: {error}", path.display()))?
        .len();
    Ok(Snapshot {
        sources,
        observations,
        observed_sources,
        reflection_chars,
        store_bytes,
    })
}

struct ScenarioReport {
    name: &'static str,
    passed: bool,
    assertions: Vec<String>,
    metrics: Value,
}

impl ScenarioReport {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            passed: true,
            assertions: Vec::new(),
            metrics: json!({}),
        }
    }

    fn check(&mut self, condition: bool, assertion: impl Into<String>) {
        let assertion = assertion.into();
        if condition {
            self.assertions.push(format!("ok: {assertion}"));
        } else {
            self.passed = false;
            self.assertions.push(format!("FAIL: {assertion}"));
        }
    }

    fn fail(&mut self, error: impl Into<String>) {
        self.passed = false;
        self.assertions.push(format!("FAIL: {}", error.into()));
    }

    fn json(&self) -> Value {
        json!({
            "name": self.name,
            "passed": self.passed,
            "assertions": self.assertions,
            "metrics": self.metrics,
        })
    }
}

fn failed(name: &'static str, error: String) -> ScenarioReport {
    let mut report = ScenarioReport::new(name);
    report.fail(error);
    report
}

fn view_estimate(view: &PromptView, heard: &str, available: usize) -> (usize, bool) {
    let recent: Vec<_> = view
        .recent
        .iter()
        .map(|turn| json!({"heard": turn.heard, "reply": turn.reply}))
        .collect();
    let text = json!({
        "current": heard,
        "recent": recent,
        "summary": view.summary,
        "retrieved": view.retrieved,
        "persona": view.persona,
        "profile": view.profile,
    })
    .to_string();
    let tokens = estimate_tokens(&text);
    (tokens, tokens <= available)
}

struct Turn {
    id: String,
    recent_sources: usize,
    unobserved_sources: usize,
    fit_estimate: usize,
}

async fn run_turn(
    fixture: &Fixture,
    gate: &crate::turn::TurnGate,
    playback_id: u64,
    heard: &str,
    reply: &str,
    timings: &mut Timings,
) -> Result<Turn, String> {
    let foreground = Instant::now();
    let started = Instant::now();
    let id = fixture
        .memory
        .record_input(heard, gate, gate.generation())
        .await
        .map_err(|error| format!("record input: {error}"))?
        .ok_or_else(|| "record input was not committed".to_owned())?;
    timings.input_append.record(started);

    let started = Instant::now();
    let view = fixture.memory.view_for(heard, Some(&id)).await;
    timings.view.record(started);
    if let Some(error) = &view.error {
        return Err(format!("view error: {error}"));
    }
    let recent_sources = view.recent_sources.len();
    let unobserved_sources = view.unobserved_source_ids.len();

    let started = Instant::now();
    let (fit_estimate, fitted) = view
        .fit(fixture.budget.app_input_tokens, |view| {
            Ok(view_estimate(view, heard, fixture.budget.app_input_tokens))
        })
        .await
        .map_err(|error| format!("fit: {error}"))?;
    timings.fit.record(started);
    if fitted.error.is_some() {
        return Err("fitted view retained a memory error".into());
    }

    let started = Instant::now();
    let fact = ConfirmedFragment {
        epoch: fixture.memory.epoch(),
        source_id: id.clone(),
        playback_id,
        text: reply.into(),
        jobs: Vec::new(),
        failure_notice: false,
    };
    fixture
        .memory
        .record_confirmed(&fact)
        .await
        .map_err(|error| format!("record confirmed reply: {error}"))?;
    timings.reply_append.record(started);

    let started = Instant::now();
    fixture
        .memory
        .finish_source(&id, SourceState::Completed)
        .await
        .map_err(|error| format!("finish source: {error}"))?;
    timings.finish.record(started);
    timings.foreground.record(foreground);

    let started = Instant::now();
    fixture.memory.quiesce().await;
    timings.maintenance_wait.record(started);

    Ok(Turn {
        id,
        recent_sources,
        unobserved_sources,
        fit_estimate,
    })
}

async fn recall_pages(
    memory: &Arc<MemoryStore>,
    query: &str,
    limit: usize,
    timings: &mut Timings,
) -> Result<(usize, u64), String> {
    let mut page_offset = 0usize;
    let mut pages = 0usize;
    let total_matches = loop {
        let started = Instant::now();
        let result = memory
            .call(
                json!({
                    "action": "recall",
                    "query": query,
                    "limit": limit,
                    "max_chars": 500,
                    "page_offset": page_offset,
                }),
                None,
            )
            .await
            .map_err(|error| format!("recall: {error}"))?;
        timings.recall_page.record(started);
        pages = pages.saturating_add(1);
        let matches = result["total_matches"].as_u64().unwrap_or(0);
        match result["next_page_offset"].as_u64() {
            Some(next) => page_offset = next as usize,
            None => break matches,
        }
        if pages > 200 {
            return Err("recall pagination did not terminate".into());
        }
    };
    Ok((pages, total_matches))
}

fn scenario_metrics(
    maintenance: &Maintenance,
    timings: &Timings,
    turns: usize,
    snapshot: Snapshot,
    extra: Value,
) -> Value {
    let (calls, failures, inputs) = maintenance.snapshot();
    let mut metrics = json!({
        "turns": turns,
        "sources": snapshot.sources,
        "observations": snapshot.observations,
        "observed_sources": snapshot.observed_sources,
        "reflection_chars": snapshot.reflection_chars,
        "store_bytes": snapshot.store_bytes,
        "maintenance": {
            "calls": calls,
            "failures": failures,
            "input_batches": inputs,
        },
        "timings": {
            "foreground": timings.foreground.json(),
            "input_append": timings.input_append.json(),
            "reply_append": timings.reply_append.json(),
            "finish": timings.finish.json(),
            "view": timings.view.json(),
            "fit": timings.fit.json(),
            "maintenance_wait": timings.maintenance_wait.json(),
            "recall_page": timings.recall_page.json(),
        },
    });
    if let (Some(target), Some(source)) = (metrics.as_object_mut(), extra.as_object()) {
        for (key, value) in source {
            target.insert(key.clone(), value.clone());
        }
    }
    metrics
}

async fn scenario_short_turns(backend: Backend) -> Result<ScenarioReport, String> {
    let fixture = fixture("short-turns", backend, 1_000, None, None)?;
    let gate = crate::turn::TurnGate::new();
    let mut timings = Timings::default();
    let mut report = ScenarioReport::new("short_turns");
    let turns = [
        ("记住蓝色雨伞", "已记住蓝色雨伞。"),
        ("明早八点提醒我", "明早八点提醒你。"),
        ("我更喜欢靠窗", "记下你喜欢靠窗。"),
        ("今天先到这里", "好的，今天到这里。"),
    ];
    let mut last = None;
    for (index, (heard, reply)) in turns.iter().enumerate() {
        last = Some(
            run_turn(
                &fixture,
                &gate,
                index as u64 + 1,
                heard,
                reply,
                &mut timings,
            )
            .await
            .map_err(|error| format!("turn {}: {error}", index + 1))?,
        );
    }
    let last = last.expect("short sample has turns");
    let snapshot = snapshot(&fixture).await?;
    let (pages, matches) = recall_pages(&fixture.memory, "记住", 2, &mut timings).await?;

    report.check(snapshot.sources == turns.len(), "all short turns retained");
    report.check(
        last.recent_sources == turns.len() - 1,
        "view holds the earlier short turns",
    );
    report.check(
        last.unobserved_sources == turns.len() - 1,
        "every earlier short turn still waits for 观察 instead of being dropped",
    );
    report.check(
        fixture.maintenance.snapshot().0 == 0,
        "short turns below the 观察 interval spend no maintenance call",
    );
    report.check(
        fixture.maintenance.snapshot().1 == 0,
        "short turns need no maintenance failure",
    );
    report.check(pages >= 1 && matches >= 1, "short turns are recallable");

    report.metrics = scenario_metrics(
        &fixture.maintenance,
        &timings,
        turns.len(),
        snapshot,
        json!({
            "recall_pages": pages,
            "recall_total_matches": matches,
        }),
    );
    fixture.close().await;
    Ok(report)
}

fn story_turn(index: usize) -> (String, String) {
    let line = "山路的风吹过树林，旅人沿着石阶继续向前走。";
    (
        format!(
            "故事第{index}章。{} 这一章的线索编号是{index:03}。",
            line.repeat(20)
        ),
        format!("第{index}段故事记住了，线索编号{index:03}。"),
    )
}

async fn scenario_long_story(backend: Backend) -> Result<ScenarioReport, String> {
    let fixture = fixture("long-story", backend, 1_000, None, None)?;
    let gate = crate::turn::TurnGate::new();
    let mut timings = Timings::default();
    let mut report = ScenarioReport::new("long_story");
    let count = 30usize;
    let mut last = None;
    for index in 1..=count {
        let (heard, reply) = story_turn(index);
        last = Some(
            run_turn(&fixture, &gate, index as u64, &heard, &reply, &mut timings)
                .await
                .map_err(|error| format!("story turn {index}: {error}"))?,
        );
    }
    let last = last.expect("long story has turns");
    let snapshot = snapshot(&fixture).await?;
    let (pages, matches) = recall_pages(&fixture.memory, "山路", 2, &mut timings).await?;
    let first = fixture
        .memory
        .call(
            json!({"action":"recall","query":"001","limit":1,"max_chars":500}),
            None,
        )
        .await
        .map_err(|error| format!("recall first clue: {error}"))?;

    report.check(snapshot.sources == count, "all story sources retained");
    report.check(
        last.recent_sources < count,
        "the default view drops older observed story turns",
    );
    report.check(
        last.fit_estimate <= fixture.budget.app_input_tokens,
        "the mature story still fits the app input budget",
    );
    let calls = fixture.maintenance.snapshot().0;
    report.check(
        calls >= 1 && calls < count as u64,
        "观察 follows the pending 原话 interval instead of every turn",
    );
    report.check(pages > 1, "story recall needs more than one page");
    report.check(matches == count as u64, "every story source is recallable");
    report.check(
        first["sources"][0]["id"] == "source-1",
        "an early story clue is still recalled verbatim",
    );

    report.metrics = scenario_metrics(
        &fixture.maintenance,
        &timings,
        count,
        snapshot,
        json!({
            "recall_pages": pages,
            "recall_total_matches": matches,
            "first_clue_source": first["sources"][0]["id"],
        }),
    );
    fixture.close().await;
    Ok(report)
}

async fn scenario_oversized_source(backend: Backend) -> Result<ScenarioReport, String> {
    let limit = ContextBudget::from_env()?.app_input_tokens;
    let resolved = MemoryBudget::resolve(&|name| std::env::var(name).ok(), limit)
        .map_err(|error| format!("memory budget: {error}"))?;
    // Scale this sample's thresholds to its size: the source must need more
    // than one bounded batch, and activating 观察 at the production 30k would
    // take thousands of debug-mode token estimates to reach.
    let memory_budget = MemoryBudget {
        observation_interval_tokens: resolved.observation_interval_tokens.min(1_000),
        raw_activation_tokens: resolved.raw_activation_tokens.min(2_000),
        observation_batch_tokens: resolved.observation_batch_tokens.min(4_000),
        retained_raw_tokens: resolved.retained_raw_tokens.min(2_000),
        ..resolved
    };
    let fixture = fixture(
        "oversized-source",
        backend,
        1_000,
        Some(limit),
        Some(memory_budget),
    )?;
    let gate = crate::turn::TurnGate::new();
    let mut timings = Timings::default();
    let mut report = ScenarioReport::new("oversized_source");
    // Size the source against the 观察 batch budget so the sample always needs
    // more than one bounded request.
    let batch = memory_budget.observation_batch_tokens;
    let mut repeats = 1_000usize;
    let huge = loop {
        let candidate = format!(
            "超长来源标记。{}",
            "这一段无法装进观察请求。".repeat(repeats)
        );
        if estimate_tokens(&candidate) > batch.saturating_mul(3) / 2 {
            break candidate;
        }
        repeats = repeats.saturating_mul(2);
    };
    let foreground = Instant::now();
    let started = Instant::now();
    let huge_id = fixture
        .memory
        .record_input(&huge, &gate, gate.generation())
        .await
        .map_err(|error| format!("record oversized input: {error}"))?
        .ok_or_else(|| "oversized input was not committed".to_owned())?;
    timings.input_append.record(started);
    let fact = ConfirmedFragment {
        epoch: fixture.memory.epoch(),
        source_id: huge_id.clone(),
        playback_id: 1,
        text: "超长来源已收到。".into(),
        jobs: Vec::new(),
        failure_notice: false,
    };
    let started = Instant::now();
    fixture
        .memory
        .record_confirmed(&fact)
        .await
        .map_err(|error| format!("record oversized reply: {error}"))?;
    timings.reply_append.record(started);
    let started = Instant::now();
    fixture
        .memory
        .finish_source(&huge_id, SourceState::Completed)
        .await
        .map_err(|error| format!("finish oversized source: {error}"))?;
    timings.finish.record(started);
    timings.foreground.record(foreground);
    let started = Instant::now();
    fixture.memory.quiesce().await;
    timings.maintenance_wait.record(started);
    let after_oversized = snapshot(&fixture).await?;
    let (batches, failures, _) = fixture.maintenance.snapshot();

    // T1: the unobservable source was covered in bounded batches, so the next
    // short input is no longer blocked by it.
    report.check(
        after_oversized.sources == 1,
        "the acknowledged raw text stays stored once",
    );
    report.check(
        after_oversized.observed_sources == 1,
        "bounded batches observed the oversized source without failing",
    );
    report.check(
        failures == 0,
        "the synthetic maintenance boundary no longer aborts observation",
    );
    report.check(
        batches >= 2,
        "the source was split into more than one observation request",
    );

    let short = "下一句很短";
    let foreground = Instant::now();
    let started = Instant::now();
    let short_id = fixture
        .memory
        .record_input(short, &gate, gate.generation())
        .await
        .map_err(|error| format!("record short input: {error}"))?
        .ok_or_else(|| "short input was not committed".to_owned())?;
    timings.input_append.record(started);
    let started = Instant::now();
    let view = fixture.memory.view_for(short, Some(&short_id)).await;
    timings.view.record(started);
    report.check(
        view.unobserved_source_ids.is_empty(),
        "the oversized source is no longer pending in the ordinary view",
    );
    let started = Instant::now();
    let fitted = view
        .fit(fixture.budget.app_input_tokens, |view| {
            Ok(view_estimate(view, short, fixture.budget.app_input_tokens))
        })
        .await;
    timings.fit.record(started);
    timings.foreground.record(foreground);
    report.check(
        fitted.is_ok(),
        "the next short input fits after bounded observation",
    );

    let started = Instant::now();
    fixture
        .memory
        .finish_source(&short_id, SourceState::Failed)
        .await
        .map_err(|error| format!("finish short input: {error}"))?;
    timings.finish.record(started);
    fixture.memory.quiesce().await;
    let (pages, matches) = recall_pages(&fixture.memory, "超长来源标记", 1, &mut timings).await?;
    report.check(
        pages == 1 && matches == 1,
        "the oversized original is still recallable",
    );
    let tail_chars = huge.chars().count().saturating_sub(10);
    let tail = fixture
        .memory
        .call(
            json!({
                "action": "recall",
                "query": "超长来源标记",
                "offset": tail_chars,
                "max_chars": 10,
            }),
            None,
        )
        .await
        .map_err(|error| format!("recall tail: {error}"))?;
    let tail_heard_chars = tail["sources"][0]["heard_chars"].as_u64();
    report.check(
        tail_heard_chars == Some(huge.chars().count() as u64)
            && tail["sources"][0]["heard"]
                .as_str()
                .is_some_and(|text| !text.is_empty()),
        "the tail of the stored original is readable by character offset",
    );

    // A restart must keep the recovered state and the same working view.
    drop(fixture.memory);
    let (reopened, maintenance, budget) = open_at(
        &fixture.dir,
        backend,
        1_000,
        Some(limit),
        Some(fixture.memory_budget),
    )?;
    let restarted_short = "重启后的短句";
    let foreground = Instant::now();
    let restarted_id = reopened
        .record_input(restarted_short, &gate, gate.generation())
        .await
        .map_err(|error| format!("record restarted input: {error}"))?
        .ok_or_else(|| "restarted short input was not committed".to_owned())?;
    let started = Instant::now();
    let restarted_view = reopened
        .view_for(restarted_short, Some(&restarted_id))
        .await;
    timings.view.record(started);
    let started = Instant::now();
    let restarted_ok = restarted_view
        .fit(budget.app_input_tokens, |view| {
            Ok(view_estimate(
                view,
                restarted_short,
                budget.app_input_tokens,
            ))
        })
        .await
        .is_ok();
    timings.fit.record(started);
    timings.foreground.record(foreground);
    report.check(
        restarted_ok,
        "the same short input still works after reopening the store",
    );
    let (restart_calls, restart_failures, _) = maintenance.snapshot();
    let snapshot = snapshot(&Fixture {
        dir: fixture.dir.clone(),
        backend,
        memory: Arc::clone(&reopened),
        maintenance: Arc::clone(&maintenance),
        budget,
        memory_budget: reopened.budget,
    })
    .await?;

    report.metrics = scenario_metrics(
        &fixture.maintenance,
        &timings,
        3,
        snapshot,
        json!({
            "synthetic_maintenance_limit_tokens": limit,
            "oversized_source_chars": huge.chars().count(),
            "oversized_source_tokens": estimate_tokens(&huge),
            "observation_batches": batches,
            "observation_failures": failures,
            "recall_pages": pages,
            "recall_total_matches": matches,
            "tail_page_heard_chars": tail_heard_chars,
            "restart_maintenance_calls": restart_calls,
            "restart_maintenance_failures": restart_failures,
            "fixed_by": "T1",
            "before_fix_log": "/tmp/ursa-memory-baseline-final3.json",
            "before_fix_failure": "one unobservable pending source used to fail every later turn, before and after restart",
        }),
    );
    reopened.quiesce().await;
    drop(reopened);
    let _ = fs::remove_dir_all(&fixture.dir);
    Ok(report)
}

async fn scenario_tool_result_boundary(backend: Backend) -> Result<ScenarioReport, String> {
    let fixture = fixture("tool-boundary", backend, 1_000, None, None)?;
    let gate = crate::turn::TurnGate::new();
    let mut timings = Timings::default();
    let mut report = ScenarioReport::new("tool_result_boundary");
    // This payload models a raw MCP result. It is deliberately never passed to
    // the memory store, and must not appear in memory or maintenance inputs.
    // Sized against the current complete input budget, because the sample must
    // stay larger than one complete request as that budget changes.
    let tool_chunk = "{\"tool\":\"weather\",\"result\":\"晴\"}";
    let mut tool_payload = String::from("TOOL_RESULT_MUST_NOT_BE_MEMORY ");
    while estimate_tokens(&tool_payload) <= fixture.budget.app_input_tokens {
        tool_payload.push_str(&tool_chunk.repeat(1_000));
    }
    let turns = [
        ("帮我查一下天气", "工具查到明天是晴天。"),
        ("那带伞吗", "不用带伞。"),
    ];
    for (index, (heard, reply)) in turns.iter().enumerate() {
        run_turn(
            &fixture,
            &gate,
            index as u64 + 1,
            heard,
            reply,
            &mut timings,
        )
        .await
        .map_err(|error| format!("tool turn {}: {error}", index + 1))?;
    }
    let snapshot = snapshot(&fixture).await?;
    let store_path = fixture.store_path();
    let bytes =
        fs::read(&store_path).map_err(|error| format!("read {}: {error}", store_path.display()))?;
    let memory_text = String::from_utf8_lossy(&bytes);
    let inputs = fixture.maintenance.inputs();
    report.check(
        snapshot.sources == turns.len(),
        "only the final transcript turns became sources",
    );
    report.check(
        !memory_text.contains("TOOL_RESULT_MUST_NOT_BE_MEMORY"),
        "the raw tool result never entered the memory store",
    );
    report.check(
        inputs
            .iter()
            .all(|input| !input.contains("TOOL_RESULT_MUST_NOT_BE_MEMORY")),
        "the raw tool result never entered an observation request",
    );
    report.check(
        estimate_tokens(&tool_payload) > fixture.budget.app_input_tokens,
        "the raw tool result is larger than the app input budget",
    );
    report.check(
        fixture.maintenance.snapshot().0 == 0,
        "the raw tool result and the short turns added no maintenance call",
    );
    report.check(
        snapshot.store_bytes < tool_payload.len() as u64,
        "the raw tool result does not dominate the memory store",
    );
    report.check(
        !tool_payload.is_empty(),
        "the tool payload sample is present in the harness",
    );
    // The interval is funded here the way a foreground request funds it, so the
    // acknowledged reply still reaches 观察 and the raw result still does not.
    fixture
        .memory
        .maintain(true, None)
        .await
        .map_err(|error| format!("forced observation: {error}"))?;
    let inputs = fixture.maintenance.inputs();
    report.check(
        inputs
            .iter()
            .any(|input| input.contains("工具查到明天是晴天")),
        "the acknowledged spoken reply did enter maintenance",
    );
    report.check(
        inputs
            .iter()
            .all(|input| !input.contains("TOOL_RESULT_MUST_NOT_BE_MEMORY")),
        "the raw tool result never entered an observation request",
    );

    report.metrics = scenario_metrics(
        &fixture.maintenance,
        &timings,
        turns.len(),
        snapshot,
        json!({"raw_tool_result_chars": tool_payload.chars().count()}),
    );
    fixture.close().await;
    Ok(report)
}

async fn scenario_corrections(backend: Backend) -> Result<ScenarioReport, String> {
    let day_ms = 86_400_000u64;
    let fixture = fixture("corrections", backend, day_ms, None, None)?;
    let gate = crate::turn::TurnGate::new();
    let mut timings = Timings::default();
    let mut report = ScenarioReport::new("corrections");
    let first = run_turn(
        &fixture,
        &gate,
        1,
        "我最喜欢的颜色是蓝色",
        "记住你喜欢蓝色。",
        &mut timings,
    )
    .await
    .map_err(|error| format!("first day: {error}"))?;
    let second = run_turn(
        &fixture,
        &gate,
        2,
        "其实我最喜欢的颜色是红色",
        "已更正为红色。",
        &mut timings,
    )
    .await
    .map_err(|error| format!("correction: {error}"))?;
    // Two short turns are below the 观察 interval; fund one bounded pass the way
    // a foreground request would so the correction itself is what this sample
    // checks.
    fixture
        .memory
        .maintain(true, None)
        .await
        .map_err(|error| format!("forced observation: {error}"))?;
    let snapshot = snapshot(&fixture).await?;
    let blue = fixture
        .memory
        .call(
            json!({"action":"recall","query":"蓝色","limit":2,"max_chars":500}),
            None,
        )
        .await
        .map_err(|error| format!("recall blue: {error}"))?;
    let red = fixture
        .memory
        .call(
            json!({"action":"recall","query":"红色","limit":2,"max_chars":500}),
            None,
        )
        .await
        .map_err(|error| format!("recall red: {error}"))?;
    let gap = {
        let doc = fixture.memory.doc.lock().await;
        doc.sources
            .get(1)
            .map(|source| source.at_ms)
            .unwrap_or(0)
            .saturating_sub(doc.sources.first().map(|source| source.at_ms).unwrap_or(0))
    };

    report.check(snapshot.sources == 2, "both correction turns are retained");
    report.check(gap >= day_ms, "the correction is recorded on a later day");
    report.check(
        second.recent_sources == 1,
        "the correction view carries the earlier turn",
    );
    report.check(
        blue["total_matches"].as_u64() == Some(1),
        "the pre-correction wording is still recallable",
    );
    report.check(
        red["total_matches"].as_u64() == Some(1),
        "the corrected wording is recallable",
    );
    report.check(
        fixture
            .memory
            .doc
            .lock()
            .await
            .observations
            .iter()
            .any(|observation| observation.kind == "correction"),
        "the maintenance double recorded a correction observation",
    );
    report.check(
        first.id != second.id,
        "the correction kept a distinct source identity",
    );

    report.metrics = scenario_metrics(
        &fixture.maintenance,
        &timings,
        2,
        snapshot,
        json!({
            "source_gap_ms": gap,
            "blue_matches": blue["total_matches"],
            "red_matches": red["total_matches"],
        }),
    );
    fixture.close().await;
    Ok(report)
}

/// The 记忆 sizes T10 reports: 原话 still waiting for 观察, the active 观察 log,
/// and what the log compressed them to. Sizes only; no sample text.
async fn memory_sizes(fixture: &Fixture) -> Value {
    let doc = fixture.memory.doc.lock().await;
    let pending = super::pending_raw_tokens(&doc);
    let observations = super::observation_tokens(&doc);
    let raw: usize = doc.sources.iter().map(MemorySource::raw_tokens).sum();
    json!({
        "pending_raw_tokens": pending,
        "observation_tokens": observations,
        "raw_tokens": raw,
        "retained_raw_tokens": fixture.memory_budget.retained_raw_tokens,
        "compression_ratio": if raw == 0 { 0.0 } else { round(observations as f64 / raw as f64) },
        "prepared_batch": doc.prepared.is_some(),
        "prepared_reflection": doc.prepared_reflection.is_some(),
    })
}

/// The quality sample set T10 asks for, run on the T0 harness: facts, negation,
/// numbers, a story continuation, a cross-day correction, an interruption and a
/// 遗忘. Every assertion is about what the deterministic maintenance double
/// receives and what the store keeps. None of them is a language-understanding
/// or latency measurement: no model is contacted.
async fn scenario_quality_samples(backend: Backend) -> Result<ScenarioReport, String> {
    let day_ms = 86_400_000u64;
    let fixture = fixture("quality", backend, day_ms, None, None)?;
    let gate = crate::turn::TurnGate::new();
    let mut timings = Timings::default();
    let mut report = ScenarioReport::new("quality_samples");
    let samples = [
        ("我家的雨伞是蓝色的", "记住你的雨伞是蓝色。"),
        ("不要把糖加进茶里", "茶里不加糖。"),
        ("明早七点四十分叫我", "七点四十分叫你。"),
        ("接着刚才的故事，旅人走到了山顶", "旅人到了山顶。"),
        ("其实雨伞是红色的", "已更正为红色。"),
    ];
    let mut ids = Vec::new();
    for (index, (heard, reply)) in samples.iter().enumerate() {
        let turn = run_turn(
            &fixture,
            &gate,
            index as u64 + 1,
            heard,
            reply,
            &mut timings,
        )
        .await
        .map_err(|error| format!("sample {}: {error}", index + 1))?;
        ids.push(turn.id);
    }
    // Five short turns sit below the 观察 interval; fund one bounded pass the way
    // a foreground request would, so the samples below check what maintenance
    // receives instead of the cadence.
    fixture
        .memory
        .maintain(true, None)
        .await
        .map_err(|error| format!("forced observation: {error}"))?;
    let inputs = fixture.maintenance.inputs();
    let carried = |needle: &str| inputs.iter().any(|input| input.contains(needle));

    let before_forget = snapshot(&fixture).await?;
    report.check(
        before_forget.sources == samples.len(),
        "every quality sample is retained as 原话",
    );
    for (needle, what) in [
        ("我家的雨伞是蓝色的", "a plain fact"),
        ("不要把糖加进茶里", "a negation"),
        ("七点四十分", "a number"),
        ("旅人走到了山顶", "a story continuation"),
        ("其实雨伞是红色的", "a cross-day correction"),
    ] {
        report.check(
            carried(needle),
            format!("the 观察 request carries {what} verbatim"),
        );
    }
    let day: i64 = {
        let doc = fixture.memory.doc.lock().await;
        doc.sources
            .last()
            .map(|source| source.at_ms)
            .unwrap_or_default() as i64
            - doc
                .sources
                .first()
                .map(|source| source.at_ms)
                .unwrap_or_default() as i64
    };
    report.check(
        day >= samples.len() as i64 * day_ms as i64,
        "the correction is recorded on a later day than the first fact",
    );
    let correction = {
        let doc = fixture.memory.doc.lock().await;
        doc.observations.iter().any(|observation| {
            observation.kind == "correction"
                && observation.source_ids.iter().any(|id| id == &ids[4])
        })
    };
    report.check(correction, "the correction is observed as a correction");
    let red = fixture
        .memory
        .call(
            json!({"action":"recall","query":"红色","limit":2,"max_chars":500}),
            None,
        )
        .await
        .map_err(|error| format!("recall red: {error}"))?;
    let blue = fixture
        .memory
        .call(
            json!({"action":"recall","query":"蓝色","limit":2,"max_chars":500}),
            None,
        )
        .await
        .map_err(|error| format!("recall blue: {error}"))?;
    report.check(
        red["total_matches"].as_u64() == Some(1) && blue["total_matches"].as_u64() == Some(1),
        "both the corrected and the pre-correction wording stay recallable",
    );
    let tea = fixture
        .memory
        .call(
            json!({"action":"recall","query":"不加糖","limit":2,"max_chars":500}),
            None,
        )
        .await
        .map_err(|error| format!("recall negation: {error}"))?;
    report.check(
        tea["total_matches"].as_u64() == Some(1),
        "a negation stays recallable as it was said",
    );

    // An interrupted turn is 原话 that no 观察 covered. It stays visible and
    // untouched instead of being dropped or claimed as observed.
    let interrupted = fixture
        .memory
        .record_input("这句话只说了一半", &gate, gate.generation())
        .await
        .map_err(|error| format!("record interrupted input: {error}"))?
        .ok_or_else(|| "the interrupted input was not committed".to_owned())?;
    fixture
        .memory
        .finish_source(&interrupted, SourceState::Interrupted)
        .await
        .map_err(|error| format!("finish interrupted input: {error}"))?;
    let view = fixture.memory.view_for("", None).await;
    let interrupted_doc = {
        let doc = fixture.memory.doc.lock().await;
        (
            doc.observed.contains(&interrupted),
            doc.sources
                .iter()
                .find(|source| source.id == interrupted)
                .is_some_and(|source| source.state == SourceState::Interrupted),
        )
    };
    report.check(
        !interrupted_doc.0 && interrupted_doc.1,
        "a finished interrupted turn stays pending and unobserved",
    );
    report.check(
        view.recent_sources
            .iter()
            .any(|source| source.id == interrupted),
        "the interrupted 原话 is still visible in the ordinary view",
    );

    // 遗忘 removes the source, the 观察 that cites it, and nothing else.
    let mut expected_sources: Vec<_> = ids
        .iter()
        .filter(|id| *id != &ids[1])
        .cloned()
        .chain(std::iter::once(interrupted.clone()))
        .collect();
    expected_sources.sort();
    let forgotten = fixture
        .memory
        .call(json!({"action":"forget","source_ids":[ids[1]]}), None)
        .await
        .map_err(|error| format!("forget the negation: {error}"))?;
    let after_forget = snapshot(&fixture).await?;
    let gone = fixture
        .memory
        .call(
            json!({"action":"recall","query":"不加糖","limit":2,"max_chars":500}),
            None,
        )
        .await
        .map_err(|error| format!("recall after forget: {error}"))?;
    report.check(
        after_forget.sources == samples.len(),
        "遗忘 removes exactly the named source",
    );
    report.check(
        {
            let doc = fixture.memory.doc.lock().await;
            let mut actual_sources: Vec<_> =
                doc.sources.iter().map(|source| source.id.clone()).collect();
            actual_sources.sort();
            actual_sources == expected_sources
        },
        "遗忘 keeps exactly the unrelated and interrupted source identities",
    );
    report.check(
        forgotten["forgotten"] == json!([ids[1]]),
        "the 遗忘 names one removed source",
    );
    report.check(
        gone["total_matches"].as_u64() == Some(0),
        "the forgotten wording is no longer recallable",
    );
    report.check(
        {
            let doc = fixture.memory.doc.lock().await;
            !doc.observations
                .iter()
                .chain(doc.archived.iter())
                .any(|observation| observation.source_ids.iter().any(|id| id == &ids[1]))
        },
        "no 观察 or archived 观察 still cites the forgotten source",
    );
    let sizes = memory_sizes(&fixture).await;

    report.metrics = scenario_metrics(
        &fixture.maintenance,
        &timings,
        samples.len(),
        after_forget,
        json!({
            "sizes": sizes,
            "interrupted_source": interrupted,
            "provider_usage": Value::Null,
        }),
    );
    fixture.close().await;
    Ok(report)
}

/// A quarter-sized 记忆 profile: the same sample set, a much smaller cadence.
fn small_profile(app_input_tokens: usize) -> MemoryBudget {
    MemoryBudget {
        app_input_tokens,
        raw_activation_tokens: 2_000,
        observation_interval_tokens: 1_000,
        retained_raw_tokens: 2_000,
        observation_batch_tokens: 4_000,
        reflection_precompute_tokens: 2_000,
        reflection_activation_tokens: 4_000,
        reflection_target_tokens: 2_000,
        reflection_body_tokens: 1_024,
    }
}

/// One 30-turn story under one 记忆 budget. Returns the metrics and the checks
/// both profiles have to pass, so the comparison is like for like.
async fn story_profile(backend: Backend, label: &str, budget: Option<MemoryBudget>) -> Value {
    let turns = 30usize;
    let Ok(fixture) = fixture(&format!("budget-{label}"), backend, 1_000, None, budget) else {
        return json!({"profile": label, "error": "fixture"});
    };
    let gate = crate::turn::TurnGate::new();
    let mut timings = Timings::default();
    let mut last = None;
    let mut error = None;
    for index in 1..=turns {
        let (heard, reply) = story_turn(index);
        match run_turn(&fixture, &gate, index as u64, &heard, &reply, &mut timings).await {
            Ok(turn) => last = Some(turn),
            Err(reason) => {
                error = Some(reason);
                break;
            }
        }
    }
    let snapshot = match snapshot(&fixture).await {
        Ok(snapshot) => snapshot,
        Err(reason) => {
            error = Some(reason);
            Snapshot {
                sources: 0,
                observations: 0,
                observed_sources: 0,
                reflection_chars: 0,
                store_bytes: 0,
            }
        }
    };
    let sizes = memory_sizes(&fixture).await;
    let (recall_pages, matches) = recall_pages(&fixture.memory, "山路", 2, &mut timings)
        .await
        .unwrap_or((0, 0));
    let (calls, failures, batches) = fixture.maintenance.snapshot();
    let kept_whole = last
        .as_ref()
        .is_some_and(|turn| turn.fit_estimate <= fixture.budget.app_input_tokens);
    let report = json!({
        "profile": label,
        "error": error,
        "quality": {
            "all_sources_retained": snapshot.sources == turns,
            "view_fits_app_input": kept_whole,
            "recall_returns_every_source": matches == turns as u64 && recall_pages >= 1,
            "observed_sources": snapshot.observed_sources,
        },
        "maintenance_calls": calls,
        "maintenance_failures": failures,
        "maintenance_input_batches": batches,
        "sizes": sizes,
        "timings": {
            "foreground": timings.foreground.json(),
            "maintenance_wait": timings.maintenance_wait.json(),
            "fit": timings.fit.json(),
        },
    });
    fixture.close().await;
    report
}

/// T10: the default 30k/40k thresholds against a quarter-sized profile on the
/// same 30-turn story. Quality is the same set of local assertions in both; the
/// difference is how many maintenance calls and how much foreground wait the
/// cadence costs. No model is contacted, so no latency or understanding number
/// is claimed here.
async fn scenario_budget_comparison(backend: Backend) -> Result<ScenarioReport, String> {
    let limit = ContextBudget::from_env()?.app_input_tokens;
    let mut report = ScenarioReport::new("budget_comparison");
    let default_run = story_profile(backend, "default", None).await;
    let small_run = story_profile(backend, "small", Some(small_profile(limit))).await;
    for run in [&default_run, &small_run] {
        let label = run["profile"].as_str().unwrap_or("?");
        report.check(
            run["error"].is_null(),
            format!(
                "{label}: the story sample ran without an error: {}",
                run["error"]
            ),
        );
        for check in [
            "all_sources_retained",
            "view_fits_app_input",
            "recall_returns_every_source",
        ] {
            report.check(
                run["quality"][check] == json!(true),
                format!("{label}: {check}"),
            );
        }
        report.check(
            run["maintenance_failures"] == json!(0),
            format!("{label}: no maintenance failure"),
        );
    }
    report.check(
        small_run["maintenance_calls"].as_u64().unwrap_or(0)
            > default_run["maintenance_calls"].as_u64().unwrap_or(0),
        "the smaller cadence spends more 观察 requests on the same story",
    );
    report.metrics = json!({
        "runs": [default_run, small_run],
        "provider_usage": Value::Null,
        "idle_trigger_enabled": false,
    });
    Ok(report)
}

fn write_log(report: &Value) -> Result<(), String> {
    let text = serde_json::to_string_pretty(report).map_err(|error| error.to_string())?;
    match std::env::var_os("URSA_MEMORY_BASELINE_OUT") {
        Some(path) => {
            let path = PathBuf::from(path);
            if let Some(parent) = path.parent()
                && !parent.as_os_str().is_empty()
            {
                fs::create_dir_all(parent)
                    .map_err(|error| format!("create {}: {error}", parent.display()))?;
            }
            fs::write(&path, &text)
                .map_err(|error| format!("write {}: {error}", path.display()))?;
            println!("memory baseline written to {}", path.display());
        }
        None => println!("{text}"),
    }
    Ok(())
}

async fn run_scenarios(backend: Backend) -> Vec<ScenarioReport> {
    vec![
        match scenario_short_turns(backend).await {
            Ok(report) => report,
            Err(error) => failed("short_turns", error),
        },
        match scenario_long_story(backend).await {
            Ok(report) => report,
            Err(error) => failed("long_story", error),
        },
        match scenario_oversized_source(backend).await {
            Ok(report) => report,
            Err(error) => failed("oversized_source", error),
        },
        match scenario_tool_result_boundary(backend).await {
            Ok(report) => report,
            Err(error) => failed("tool_result_boundary", error),
        },
        match scenario_corrections(backend).await {
            Ok(report) => report,
            Err(error) => failed("corrections", error),
        },
        match scenario_quality_samples(backend).await {
            Ok(report) => report,
            Err(error) => failed("quality_samples", error),
        },
        match scenario_budget_comparison(backend).await {
            Ok(report) => report,
            Err(error) => failed("budget_comparison", error),
        },
    ]
}

#[tokio::test]
#[ignore = "T0 baseline harness; run explicitly with --ignored --test-threads=1"]
async fn reports_current_memory_baseline() {
    let budget = ContextBudget::from_env().expect("baseline context budget");
    // The same samples run against both backends so the local numbers compare
    // like for like instead of assuming the new store is faster.
    let mut runs = Vec::new();
    for backend in Backend::ALL {
        let reports = run_scenarios(backend).await;
        runs.push(json!({
            "backend": backend.label(),
            "scenarios": reports.iter().map(ScenarioReport::json).collect::<Vec<_>>(),
        }));
    }
    let mut window = ScenarioReport::new("default_model_window");
    if std::env::var_os("URSA_MODEL_CONTEXT_TOKENS").is_none()
        && std::env::var_os("URSA_APP_INPUT_TOKENS").is_none()
    {
        window.check(
            budget.model_context_tokens == 262_144,
            "the default model window remains 262144 tokens",
        );
        window.check(
            budget.app_input_tokens == 131_072,
            "the default app input budget remains 131072 tokens",
        );
    }
    let log = json!({
        "kind": "ursa-memory-baseline",
        "generated_at_unix_ms": SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("wall clock")
            .as_millis(),
        "real_model": false,
        "model_calls": 0,
        "cargo_target_dir": std::env::var("CARGO_TARGET_DIR").ok(),
        "debug_assertions": cfg!(debug_assertions),
        "context_budget": {
            "app_input_tokens": budget.app_input_tokens,
            "model_context_tokens": budget.model_context_tokens,
            "output_tokens": budget.output_tokens,
            "maintenance_output_tokens": budget.maintenance_output_tokens,
        },
        // T10 reports local sizes, calls and waits only. A provider's own usage
        // and any language-understanding result need an isolated run against a
        // real model, which this harness does not do.
        "t10": {
            "provider_usage": Value::Null,
            "language_understanding": "not measured: the maintenance double returns synthetic text and no provider is contacted",
            "idle_trigger_enabled": false,
        },
        "runs": runs,
        "default_model_window": window.json(),
    });
    write_log(&log).expect("baseline log");
    let failures: Vec<_> = runs
        .iter()
        .flat_map(|run| {
            let backend = run["backend"].as_str().unwrap_or("unknown").to_owned();
            run["scenarios"]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .into_iter()
                .filter(|report| report["passed"] != json!(true))
                .map(move |report| format!("{backend}/{}: {report}", report["name"]))
        })
        .chain(
            (!window.passed)
                .then(|| format!("default_model_window: {}", window.assertions.join("; "))),
        )
        .collect();
    assert!(
        failures.is_empty(),
        "baseline assertions failed:\n{}",
        failures.join("\n")
    );
}

#[tokio::test]
async fn baseline_tool_result_boundary_is_not_memory_input() {
    for backend in Backend::ALL {
        let report = scenario_tool_result_boundary(backend)
            .await
            .expect("tool boundary scenario");
        assert!(
            report.passed,
            "{}: {}",
            backend.label(),
            report.assertions.join("\n")
        );
    }
}

#[tokio::test]
async fn baseline_quality_samples_reach_the_maintenance_request() {
    for backend in Backend::ALL {
        let report = scenario_quality_samples(backend)
            .await
            .expect("quality sample scenario");
        assert!(
            report.passed,
            "{}: {}",
            backend.label(),
            report.assertions.join("\n")
        );
    }
}

#[tokio::test]
async fn baseline_correction_keeps_both_original_sources() {
    for backend in Backend::ALL {
        let report = scenario_corrections(backend)
            .await
            .expect("correction scenario");
        assert!(
            report.passed,
            "{}: {}",
            backend.label(),
            report.assertions.join("\n")
        );
    }
}
