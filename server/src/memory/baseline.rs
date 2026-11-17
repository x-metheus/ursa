//! Isolated current-combination baseline (MessageHistory + Working Memory +
//! thread text OM).
//!
//! The maintenance model is a deterministic in-process double; no provider is
//! called. Run the measurement harness with:
//!
//! `cargo test -p server --lib memory::baseline::reports -- --ignored --nocapture --test-threads=1`
//!
//! `URSA_MEMORY_BASELINE_TEXT_OUT` writes the metrics JSON outside this
//! repository. The short test keeps the same samples and assertions in the
//! normal suite. The T0/T8/T10 document numbers in `docs/memory-baseline.md`
//! are historical artifacts, not measurements of this harness.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};

use super::{ConfirmedFragment, MemoryBudget, MemoryStore, SourceState};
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
                let envelope: Value = previous
                    .as_deref()
                    .and_then(|value| serde_json::from_str(value).ok())
                    .unwrap_or(Value::Null);
                if envelope["phase"] == "observation_text" {
                    return Ok(text_observation(&envelope));
                }
                if envelope["phase"] == "reflection_text" {
                    return Ok("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) Condensed local fact.\n</observations>".into());
                }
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
                Err("baseline double received an unknown maintenance phase".into())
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
}

/// Synthetic observation text for the current thread OM. The line is chosen
/// from the envelope shape, never copied from the sample.
fn text_observation(envelope: &Value) -> String {
    let messages = envelope["messages"].to_string();
    let line = if messages.contains("tool") || messages.contains("lookup") {
        "A tool result was recorded; it was not spoken."
    } else if messages.contains("not like") || messages.contains("never") {
        "The user stated a negation."
    } else if messages.contains("42") {
        "The user stated the number 42."
    } else if messages.contains("red") {
        "The corrected color is red."
    } else {
        "A local fact was recorded."
    };
    format!("<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) {line}\n</observations>")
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
}

struct Fixture {
    dir: PathBuf,
    memory: Arc<MemoryStore>,
    maintenance: Arc<Maintenance>,
    budget: ContextBudget,
}

impl Fixture {
    fn store_path(&self) -> PathBuf {
        self.dir.join(super::store::SQLITE_FILE)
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

fn open_current(
    dir: &Path,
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

fn fixture_text(
    name: &str,
    clock_step_ms: u64,
    per_turn_token_limit: Option<usize>,
    override_budget: Option<MemoryBudget>,
) -> Result<Fixture, String> {
    let dir = unique_dir(&format!("{name}-sqlite-text"));
    let (memory, maintenance, budget) =
        open_current(&dir, clock_step_ms, per_turn_token_limit, override_budget)?;
    Ok(Fixture {
        dir,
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

    fn json(&self) -> Value {
        json!({
            "name": self.name,
            "passed": self.passed,
            "assertions": self.assertions,
            "metrics": self.metrics,
        })
    }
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

async fn run_turn(
    fixture: &Fixture,
    gate: &crate::turn::TurnGate,
    playback_id: u64,
    heard: &str,
    reply: &str,
    timings: &mut Timings,
) -> Result<String, String> {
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

    let started = Instant::now();
    let (_, fitted) = view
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

    Ok(id)
}

/// M25 current-combination baseline: facts, negation, numbers, story,
/// correction, interruption, forget, a real tool pair and multi-chunk
/// activation. The maintenance double returns synthetic text only.
async fn scenario_text_combination() -> Result<ScenarioReport, String> {
    use super::history::{HistoryOutcome, ToolEvent, ToolScope};

    let mut report = ScenarioReport::new("text_combination");
    let fixture = fixture_text("text-combination", 1_000, None, None)?;
    let gate = crate::turn::TurnGate::new();
    let mut timings = Timings::default();
    let mut ids = Vec::new();
    for (index, (heard, reply)) in [
        ("I do not like cilantro.", "Noted."),
        ("My lucky number is 42.", "Okay."),
        ("Actually my lucky number is 7.", "Corrected."),
        ("The fox crossed the river at dawn.", "The story continues."),
    ]
    .into_iter()
    .enumerate()
    {
        let turn = run_turn(
            &fixture,
            &gate,
            index as u64 + 1,
            heard,
            reply,
            &mut timings,
        )
        .await?;
        ids.push(turn);
    }
    let calls_after_turns = fixture.maintenance.snapshot().0;
    report.check(
        calls_after_turns == 0,
        "short turns below the observation interval spend no maintenance call",
    );
    let interrupted = fixture
        .memory
        .record_input("An interrupted sentence", &gate, gate.generation())
        .await
        .map_err(|error| format!("record interrupted: {error}"))?
        .ok_or_else(|| "interrupted input was not committed".to_owned())?;
    fixture
        .memory
        .append_segment(0, &interrupted, "Partial reply")
        .await
        .map_err(|error| format!("append partial reply: {error}"))?;
    fixture
        .memory
        .finish_source(&interrupted, SourceState::Interrupted)
        .await
        .map_err(|error| format!("finish interrupted: {error}"))?;
    let tool_source = fixture
        .memory
        .record_input("Look up the weather", &gate, gate.generation())
        .await
        .map_err(|error| format!("record tool input: {error}"))?
        .ok_or_else(|| "tool input was not committed".to_owned())?;
    let scope = ToolScope {
        source_id: tool_source.clone(),
        run: 1,
        epoch: fixture.memory.epoch(),
    };
    fixture
        .memory
        .record_tool(
            &scope,
            ToolEvent::Request {
                call_id: "call".into(),
                tool: "lookup".into(),
                arguments: json!({"q":"weather"}),
            },
        )
        .await
        .map_err(|error| format!("record tool request: {error}"))?;
    fixture
        .memory
        .record_tool(
            &scope,
            ToolEvent::Finish {
                call_id: "call".into(),
                outcome: HistoryOutcome::Succeeded {
                    result: json!({"value":"sunny"}),
                },
            },
        )
        .await
        .map_err(|error| format!("record tool finish: {error}"))?;
    let mut observation_calls = 0usize;
    while fixture
        .memory
        .maintain(true, None)
        .await
        .map_err(|error| format!("maintain: {error}"))?
    {
        observation_calls += 1;
        if observation_calls > 50 {
            return Err("text observation did not terminate".into());
        }
    }
    fixture
        .memory
        .activate_text_observations()
        .await
        .map_err(|error| format!("activate: {error}"))?;
    let observed = fixture
        .memory
        .store
        .text_observation_state(fixture.memory.epoch())
        .map_err(|error| format!("observed state: {error}"))?;
    report.check(
        observed.text.contains("tool result") || observed.text.contains("not spoken"),
        "the tool result is observed as not spoken",
    );
    let initial = fixture
        .memory
        .store
        .read_working_memory()
        .map_err(|error| format!("working memory: {error}"))?;
    let old = "# User Information\n- **Facts**: lucky number is 7\n- **Interests**: music\n";
    let saved = fixture
        .memory
        .store
        .replace_working_memory(
            super::working_memory::WorkingMemoryExpectation {
                version: initial.row.version,
                epoch: initial.epoch,
            },
            old.into(),
            &[ids[2].clone()],
            || true,
        )
        .map_err(|error| format!("working memory update: {error}"))?;
    let replacement = "# User Information\n- **Facts**:\n- **Interests**: music\n";
    fixture
        .memory
        .forget(
            &json!({
                "source_ids":[ids[2]],
                "expected_markdown":old,
                "replacement_markdown":replacement,
                "working_memory_version":saved.row.version,
                "memory_epoch":saved.epoch,
                "working_memory_resource":saved.resource,
            }),
            None,
        )
        .await
        .map_err(|error| format!("forget: {error}"))?;
    let epoch = fixture.memory.epoch();
    let state = fixture
        .memory
        .store
        .text_observation_state(epoch)
        .map_err(|error| format!("text state: {error}"))?;
    let history = fixture
        .memory
        .call(json!({"action":"history","limit":50}), None)
        .await
        .map_err(|error| format!("history: {error}"))?
        .to_string();
    let working = fixture
        .memory
        .store
        .read_working_memory()
        .map_err(|error| format!("working memory after forget: {error}"))?;
    report.check(
        !history.contains("Actually my lucky number"),
        "the forgotten correction is absent from history",
    );
    report.check(
        !working.row.markdown.contains("lucky number"),
        "the forgotten fact is absent from Working Memory",
    );
    report.check(
        working.row.markdown.contains("Interests**: music"),
        "unrelated Working Memory content is preserved",
    );
    report.check(
        history.contains("I do not like cilantro"),
        "the negated raw text survives",
    );
    report.check(history.contains("42"), "the number raw text survives");
    report.check(
        history.contains("fox crossed"),
        "the story raw text survives",
    );
    report.check(
        history.contains("An interrupted sentence"),
        "the interrupted raw text survives",
    );
    let conn = rusqlite::Connection::open(fixture.store_path())
        .map_err(|error| format!("open baseline store: {error}"))?;
    let forgotten_ranges: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM observation_text_ranges WHERE source_id=?1",
            [&ids[2]],
            |row| row.get(0),
        )
        .map_err(|error| format!("count forgotten ranges: {error}"))?;
    report.check(
        forgotten_ranges == 0,
        "the forgotten source has no active observation range",
    );
    let activated_blocks: i64 = conn
        .query_row("SELECT COUNT(*) FROM observation_text_blocks", [], |row| {
            row.get(0)
        })
        .map_err(|error| format!("count active blocks: {error}"))?;
    drop(conn);
    let (calls, failures, batches) = fixture.maintenance.snapshot();
    let (raw_sources, raw_tokens) = {
        let doc = fixture.memory.doc.lock().await;
        (
            doc.sources.len(),
            doc.sources
                .iter()
                .map(|source| {
                    estimate_tokens(&source.heard).saturating_add(estimate_tokens(&source.reply))
                })
                .sum::<usize>(),
        )
    };
    let active_tokens = estimate_tokens(&state.text);
    let store_bytes = fs::metadata(fixture.store_path())
        .map_err(|error| format!("stat baseline store: {error}"))?
        .len();

    let chunk_budget = MemoryBudget {
        observation_interval_tokens: 1,
        raw_activation_tokens: 1,
        observation_batch_tokens: 500,
        observation_block_after_tokens: 1,
        ..MemoryBudget::default()
    };
    let chunks_fixture = fixture_text("text-chunks", 1_000, None, Some(chunk_budget))?;
    let long = "a long local fact ".repeat(400);
    chunks_fixture
        .memory
        .record_input(&long, &gate, gate.generation())
        .await
        .map_err(|error| format!("record long source: {error}"))?
        .ok_or_else(|| "long source was not committed".to_owned())?;
    let mut chunk_calls = 0usize;
    while chunks_fixture
        .memory
        .maintain(false, None)
        .await
        .map_err(|error| format!("chunk maintain: {error}"))?
    {
        chunk_calls += 1;
        if chunk_calls > 200 {
            return Err("long text observation did not terminate".into());
        }
    }
    chunks_fixture
        .memory
        .activate_text_observations()
        .await
        .map_err(|error| format!("activate chunks: {error}"))?;
    let chunk_state = chunks_fixture
        .memory
        .store
        .text_observation_state(chunks_fixture.memory.epoch())
        .map_err(|error| format!("chunk state: {error}"))?;
    let queue_blocks = chunks_fixture
        .memory
        .store
        .text_queue_boundaries(chunks_fixture.memory.epoch(), chunk_state.boundary.clone())
        .map_err(|error| format!("chunk queue: {error}"))?
        .len();
    let (chunk_maintenance_calls, chunk_failures, chunk_batches) =
        chunks_fixture.maintenance.snapshot();
    report.check(
        chunk_calls > 1,
        "the long source spans more than one prepared chunk",
    );
    report.check(
        queue_blocks < chunk_calls,
        "activation consumed at least one prepared chunk",
    );
    report.metrics = json!({
        "turns": ids.len(),
        "maintenance_calls": calls,
        "maintenance_failures": failures,
        "maintenance_batches": batches,
        "observation_calls": observation_calls,
        "activated_blocks": activated_blocks,
        "prepared_chunks": chunk_calls,
        "chunk_maintenance_calls": chunk_maintenance_calls,
        "chunk_failures": chunk_failures,
        "chunk_batches": chunk_batches,
        "queue_blocks": queue_blocks,
        "active_text_tokens": active_tokens,
        "raw_sources": raw_sources,
        "raw_tokens": raw_tokens,
        "store_bytes": store_bytes,
        "timings": {
            "foreground": timings.foreground.json(),
            "input_append": timings.input_append.json(),
            "reply_append": timings.reply_append.json(),
            "finish": timings.finish.json(),
            "view": timings.view.json(),
            "fit": timings.fit.json(),
            "maintenance_wait": timings.maintenance_wait.json(),
        },
        "tokenizer": "crate::context::estimate_tokens (local offline tokenizer)",
        "json_backend": "unsupported: the current text format requires SQLite",
        "real_model": false,
    });
    fixture.close().await;
    chunks_fixture.close().await;
    Ok(report)
}

fn write_text_log(report: &Value) -> Result<(), String> {
    let text = serde_json::to_string_pretty(report).map_err(|error| error.to_string())?;
    match std::env::var_os("URSA_MEMORY_BASELINE_TEXT_OUT") {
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
            println!("text memory baseline written to {}", path.display());
        }
        None => println!("{text}"),
    }
    Ok(())
}

#[tokio::test]
#[ignore = "M25 text baseline; run explicitly with --ignored --test-threads=1"]
async fn reports_text_combination_baseline() {
    let budget = ContextBudget::from_env().expect("baseline context budget");
    let report = scenario_text_combination()
        .await
        .expect("text combination scenario");
    let log = json!({
        "kind": "ursa-memory-baseline-text",
        "generated_at_unix_ms": SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("wall clock")
            .as_millis(),
        "mode": "text_observation",
        "backend": "sqlite",
        "real_model": false,
        "model_calls": 0,
        "tokenizer": "crate::context::estimate_tokens (local offline tokenizer)",
        "json_backend": "unsupported: the current text format requires SQLite",
        "cargo_target_dir": std::env::var("CARGO_TARGET_DIR").ok(),
        "cargo_lock": std::env::var("URSA_MEMORY_BASELINE_LOCK").ok(),
        "debug_assertions": cfg!(debug_assertions),
        "context_budget": {
            "app_input_tokens": budget.app_input_tokens,
            "model_context_tokens": budget.model_context_tokens,
            "output_tokens": budget.output_tokens,
            "maintenance_output_tokens": budget.maintenance_output_tokens,
        },
        "scenarios": [report.json()],
    });
    write_text_log(&log).expect("text baseline log");
    assert!(
        report.passed,
        "text baseline assertions failed: {}",
        report.assertions.join("; ")
    );
}

#[tokio::test]
async fn baseline_text_combination_is_current() {
    let report = scenario_text_combination()
        .await
        .expect("text combination scenario");
    assert!(
        report.passed,
        "text baseline assertions failed: {}",
        report.assertions.join("; ")
    );
}
