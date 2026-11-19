//! Isolated live-model memory evaluation (M26).
//!
//! This harness runs the production 会话 pipeline with real `complete` and
//! `summarize` adapters, synthetic 听写 and 合成, a synthetic tool whose only
//! effect is an in-process counter, and a temporary SQLite store. It never
//! reads `.env`, `data/`, an application route or an agent credential: the
//! provider comes only from the dedicated `URSA_MEMORY_EVAL_*` namespace.
//!
//! The provider-attempt cap is enforced where every attempt is actually sent:
//! each model is wrapped in a transport that reserves one global permit
//! immediately before `send`. That covers Rig tool-loop continuations, provider
//! retries and every maintenance/reflection request. The fixture's declared
//! plan is an estimate and is never used as enforcement.
//!
//! `validate_cases` runs offline in the default suite. `run_cases` requires
//! explicit execution with isolated provider settings.

use std::collections::{BTreeMap, VecDeque};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use futures::{FutureExt, SinkExt, StreamExt};
use rig::core::tool::ManagedToolSink;
use rig::driver::{Exchange, Model, Opening, Transport};
use rig::providers::openai::wire::{Chat, OpenAIConfig};
use rig::tool::RegisteredTool;
use rig::wire::{Body, Encoded, WireFrame};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;
use tracing_subscriber::{Layer, layer::SubscriberExt};

use server::{SessionDoubles, SessionOptions};

use super::real_rig::{Socket, open, played, say};
use crate::cloud::session;
use crate::cloud::text;
use crate::config::{Config, Endpoint, ProviderKind};

/// Every provider attempt goes through one of these two labels.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Label {
    Main,
    Maintenance,
}

impl Label {
    fn name(self) -> &'static str {
        match self {
            Self::Main => "main",
            Self::Maintenance => "maintenance",
        }
    }
}

/// One provider attempt, classified from the request it actually carried.
#[derive(Clone, Debug)]
struct Attempt {
    id: usize,
    label: Label,
    phase: Option<String>,
    compression_level: Option<u64>,
    measured_input_tokens: usize,
    open_ms: u64,
    ok: Option<bool>,
}

/// The one global provider-attempt budget, shared by both model transports.
struct Budget {
    max: usize,
    case_max: usize,
    used: AtomicUsize,
    case_start: AtomicUsize,
    next_attempt: AtomicUsize,
    attempts: Mutex<Vec<Attempt>>,
    refused: AtomicUsize,
    refused_main: AtomicUsize,
    unclassified_refused: AtomicUsize,
    refused_by_phase: Mutex<BTreeMap<String, usize>>,
}

impl Budget {
    fn new(max: usize, case_max: usize) -> Self {
        Self {
            max,
            case_max,
            used: AtomicUsize::new(0),
            case_start: AtomicUsize::new(0),
            next_attempt: AtomicUsize::new(0),
            attempts: Mutex::new(Vec::new()),
            refused: AtomicUsize::new(0),
            refused_main: AtomicUsize::new(0),
            unclassified_refused: AtomicUsize::new(0),
            refused_by_phase: Mutex::new(BTreeMap::new()),
        }
    }

    fn begin_case(&self) {
        self.case_start
            .store(self.used.load(Ordering::SeqCst), Ordering::SeqCst);
        self.next_attempt.store(0, Ordering::SeqCst);
        self.attempts.lock().expect("budget attempts").clear();
        self.refused.store(0, Ordering::SeqCst);
        self.refused_main.store(0, Ordering::SeqCst);
        self.unclassified_refused.store(0, Ordering::SeqCst);
        self.refused_by_phase
            .lock()
            .expect("budget refused phases")
            .clear();
    }

    /// Reserve one attempt before the request is sent. A refusal is not an
    /// attempt: it is reported to the caller and never reaches the provider.
    fn reserve(&self, label: Label) -> Result<(), String> {
        let mut used = self.used.load(Ordering::SeqCst);
        loop {
            if used >= self.max {
                return Err(format!(
                    "global provider attempt cap {} reached before {} send",
                    self.max,
                    label.name()
                ));
            }
            let case_used = used.saturating_sub(self.case_start.load(Ordering::SeqCst));
            if case_used >= self.case_max {
                return Err(format!(
                    "per-case provider attempt cap {} reached before {} send",
                    self.case_max,
                    label.name()
                ));
            }
            match self.used.compare_exchange_weak(
                used,
                used + 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => return Ok(()),
                Err(current) => used = current,
            }
        }
    }

    fn record_refused(&self, label: Label, phase: Option<String>) {
        self.refused.fetch_add(1, Ordering::SeqCst);
        match (label, phase) {
            (Label::Main, _) => {
                self.refused_main.fetch_add(1, Ordering::SeqCst);
            }
            (Label::Maintenance, Some(phase)) => {
                *self
                    .refused_by_phase
                    .lock()
                    .expect("budget refused phases")
                    .entry(phase)
                    .or_default() += 1;
            }
            (Label::Maintenance, None) => {
                self.unclassified_refused.fetch_add(1, Ordering::SeqCst);
            }
        }
    }

    fn record_attempt(
        &self,
        label: Label,
        phase: Option<String>,
        compression_level: Option<u64>,
        measured_input_tokens: usize,
    ) -> usize {
        let id = self.next_attempt.fetch_add(1, Ordering::SeqCst);
        self.attempts
            .lock()
            .expect("budget attempts")
            .push(Attempt {
                id,
                label,
                phase,
                compression_level,
                measured_input_tokens,
                open_ms: 0,
                ok: None,
            });
        id
    }

    fn record_open(&self, id: usize, elapsed: Duration, ok: bool) {
        let mut attempts = self.attempts.lock().expect("budget attempts");
        if let Some(attempt) = attempts.iter_mut().find(|attempt| attempt.id == id) {
            attempt.open_ms = u64::try_from(elapsed.as_millis()).unwrap_or(u64::MAX);
            attempt.ok = Some(ok);
        }
    }

    fn case_attempts(&self) -> usize {
        self.used
            .load(Ordering::SeqCst)
            .saturating_sub(self.case_start.load(Ordering::SeqCst))
    }

    fn compression_levels(&self) -> Vec<u64> {
        let attempts = self.attempts.lock().expect("budget attempts");
        compression_levels(attempts.as_slice())
    }

    fn json(&self, counters: &Counters, dispatches_total: usize) -> Value {
        let attempts = self.attempts.lock().expect("budget attempts");
        let main: Vec<&Attempt> = attempts
            .iter()
            .filter(|attempt| attempt.label == Label::Main)
            .collect();
        let maintenance: Vec<&Attempt> = attempts
            .iter()
            .filter(|attempt| attempt.label == Label::Maintenance)
            .collect();
        let dispatches = counters
            .summarize_dispatches
            .lock()
            .expect("maintenance dispatches")
            .clone();
        let maintenance_dispatches: usize = dispatches.values().sum();
        let (main_dispatches, unattributed_dispatches) =
            if dispatches_total >= maintenance_dispatches {
                (Some(dispatches_total - maintenance_dispatches), 0)
            } else {
                (None, maintenance_dispatches - dispatches_total)
            };
        let refused_by_phase = self
            .refused_by_phase
            .lock()
            .expect("budget refused phases")
            .clone();
        let phase_refused_total: usize = refused_by_phase.values().sum();
        let unclassified_refused = self.unclassified_refused.load(Ordering::SeqCst);
        let maintenance_refused = phase_refused_total + unclassified_refused;
        let main_refused = self.refused_main.load(Ordering::SeqCst);
        let retry_count = |attempts: usize, dispatches: usize| {
            if attempts >= dispatches {
                Some(attempts - dispatches)
            } else {
                None
            }
        };
        let mismatch = |attempts: usize, dispatches: usize, refused: usize| {
            if attempts >= dispatches {
                None
            } else {
                Some(json!({
                    "dispatches": dispatches,
                    "attempts": attempts,
                    "refused": refused,
                }))
            }
        };
        let mut by_phase = serde_json::Map::new();
        for (phase, phase_dispatches) in &dispatches {
            let phase_attempts: Vec<&Attempt> = maintenance
                .iter()
                .copied()
                .filter(|attempt| attempt.phase.as_deref() == Some(phase.as_str()))
                .collect();
            let open_ms: u64 = phase_attempts.iter().map(|attempt| attempt.open_ms).sum();
            let tokens: usize = phase_attempts
                .iter()
                .map(|attempt| attempt.measured_input_tokens)
                .sum();
            let refused = refused_by_phase.get(phase).copied().unwrap_or(0);
            by_phase.insert(
                phase.clone(),
                json!({
                    "dispatches": phase_dispatches,
                    "attempts": phase_attempts.len(),
                    "retries": retry_count(phase_attempts.len(), *phase_dispatches),
                    "dispatch_attempt_mismatch": mismatch(phase_attempts.len(), *phase_dispatches, refused),
                    "refused": refused,
                    "open_ms": open_ms,
                    "measured_input_tokens": tokens,
                }),
            );
        }
        let mut reflection_levels: BTreeMap<u64, usize> = BTreeMap::new();
        for attempt in &maintenance {
            if attempt
                .phase
                .as_deref()
                .is_some_and(|phase| phase.starts_with("reflection"))
                && let Some(level) = attempt.compression_level
            {
                *reflection_levels.entry(level).or_default() += 1;
            }
        }
        let reflection_requests: usize = dispatches
            .iter()
            .filter(|(phase, _)| phase.starts_with("reflection"))
            .map(|(_, count)| *count)
            .sum();
        let main_open: u64 = main.iter().map(|attempt| attempt.open_ms).sum();
        let maintenance_open: u64 = maintenance.iter().map(|attempt| attempt.open_ms).sum();
        let main_tokens: usize = main
            .iter()
            .map(|attempt| attempt.measured_input_tokens)
            .sum();
        let maintenance_tokens: usize = maintenance
            .iter()
            .map(|attempt| attempt.measured_input_tokens)
            .sum();
        let open_failures = |label: Label| {
            attempts
                .iter()
                .filter(|attempt| attempt.label == label && attempt.ok == Some(false))
                .count()
        };
        json!({
            "main_requests": counters.main_requests.load(Ordering::SeqCst),
            "main_dispatches": main_dispatches,
            "main_attempts": main.len(),
            "main_retries": main_dispatches.and_then(|dispatches| retry_count(main.len(), dispatches)),
            "main_dispatch_attempt_mismatch": main_dispatches.and_then(|dispatches| mismatch(main.len(), dispatches, main_refused)),
            "main_open_ms": main_open,
            "main_measured_input_tokens": main_tokens,
            "maintenance_dispatches": maintenance_dispatches,
            "maintenance_requests": counters.maintenance_requests.load(Ordering::SeqCst),
            "maintenance_attempts": maintenance.len(),
            "maintenance_retries": retry_count(maintenance.len(), maintenance_dispatches),
            "maintenance_dispatch_attempt_mismatch": mismatch(maintenance.len(), maintenance_dispatches, maintenance_refused),
            "maintenance_open_ms": maintenance_open,
            "maintenance_measured_input_tokens": maintenance_tokens,
            "maintenance_completed": counters.maintenance_done.load(Ordering::SeqCst),
            "observation_completed": counters.observation_done.load(Ordering::SeqCst),
            "reflection_requests": reflection_requests,
            "by_phase": Value::Object(by_phase),
            "reflection_attempts_by_level": reflection_levels
                .iter()
                .map(|(level, count)| (level.to_string(), json!(count)))
                .collect::<serde_json::Map<_, _>>(),
            "compression_levels": compression_levels(attempts.as_slice()),
            "total_provider_attempts": self.case_attempts(),
            // Cumulative permits actually taken from the one global budget, so
            // the driver can verify the run total without summing case deltas.
            "cumulative_provider_attempts": self.used.load(Ordering::SeqCst),
            "dispatch_events": dispatches_total,
            "unattributed_dispatches": unattributed_dispatches,
            "refused": self.refused.load(Ordering::SeqCst),
            "refused_main": main_refused,
            "refused_unclassified": unclassified_refused,
            "refused_by_phase": refused_by_phase,
            "open_failures": {
                "main": open_failures(Label::Main),
                "maintenance": open_failures(Label::Maintenance),
            },
            "note": "attempts are reserved immediately before each send and classified from their own request envelope; retries are attempts minus dispatches for the same phase and are null when that attribution is inconsistent",
        })
    }
}

/// Sorted unique compression levels observed in one case's attempts.
fn compression_levels(attempts: &[Attempt]) -> Vec<u64> {
    let mut levels: Vec<u64> = attempts
        .iter()
        .filter_map(|attempt| attempt.compression_level)
        .collect();
    levels.sort_unstable();
    levels.dedup();
    levels
}

/// A model transport that reserves the attempt budget before delegating.
#[derive(Clone)]
struct Counted<T> {
    inner: T,
    budget: Arc<Budget>,
    label: Label,
}

/// Parse the maintenance phase and compression level from the host's own
/// envelope. Only a maintenance transport may classify; a main request keeps
/// its host label even when user or tool history contains similar JSON.
fn classify(label: Label, body: &Body) -> (Option<String>, Option<u64>) {
    if label != Label::Maintenance {
        return (None, None);
    }
    let Body::Bytes(bytes) = body else {
        return (None, None);
    };
    let Ok(value) = serde_json::from_slice::<Value>(bytes) else {
        return (None, None);
    };
    let Some(messages) = value["messages"].as_array() else {
        return (None, None);
    };
    for message in messages {
        if message["role"].as_str() != Some("user") {
            continue;
        }
        let Some(content) = message["content"].as_str() else {
            continue;
        };
        let Ok(envelope) = serde_json::from_str::<Value>(content) else {
            continue;
        };
        // The host maintenance prompt is exactly {"previous_and_sources": {...}}.
        let Some(object) = envelope.as_object() else {
            continue;
        };
        if object.len() != 1 {
            continue;
        }
        let Some(previous) = object.get("previous_and_sources") else {
            continue;
        };
        let phase = previous["phase"].as_str().map(str::to_owned);
        let level = previous["compression_level"].as_u64();
        return (phase, level);
    }
    (None, None)
}

fn measured_tokens(body: &Body) -> usize {
    match body {
        Body::Bytes(bytes) => server::context::estimate_tokens(&String::from_utf8_lossy(bytes)),
        Body::Multipart(_) => 0,
    }
}

impl<T> Transport<Chat> for Counted<T>
where
    T: Transport<Chat>,
{
    fn send(&self, payload: Encoded, exchange: Exchange) -> Opening<WireFrame> {
        let (phase, level) = classify(self.label, payload.request.body());
        if let Err(reason) = self.budget.reserve(self.label) {
            self.budget.record_refused(self.label, phase);
            return Opening::failed(rig::ProviderError::request(reason));
        }
        let tokens = measured_tokens(payload.request.body());
        let id = self.budget.record_attempt(self.label, phase, level, tokens);
        let inner = self.inner.send(payload, exchange);
        let budget = Arc::clone(&self.budget);
        Opening::new(async move {
            let started = Instant::now();
            let result = inner.await;
            budget.record_open(id, started.elapsed(), result.is_ok());
            result
        })
    }
}

fn counted_model(
    config: &Config,
    budget: Arc<Budget>,
    label: Label,
) -> rig::DynModel<rig::operation::Completion> {
    let client = OpenAIConfig::new(config.text.api_key.clone())
        .with_base_url(config.text.base_url.clone())
        .client();
    let model: Model<Chat> = client.chat(config.text.model.clone());
    Model::new(
        model.wire,
        Counted {
            inner: model.transport,
            budget,
            label,
        },
    )
    .erase()
}

/// Request-side counters the model adapters expose to the driver.
#[derive(Default)]
struct Counters {
    main_requests: AtomicUsize,
    maintenance_requests: AtomicUsize,
    maintenance_done: AtomicUsize,
    observation_done: AtomicUsize,
    reflection_done: AtomicUsize,
    summarize_dispatches: Mutex<BTreeMap<String, usize>>,
    /// Every maintenance callback that returned `Err`, in call order. The
    /// counters above only prove that a callback returned.
    maintenance_errors: Mutex<Vec<String>>,
    source_ids: Mutex<Vec<String>>,
    persona: Mutex<Option<String>>,
    working_memory: Mutex<Option<String>>,
    epoch: Mutex<Option<u64>>,
    notify: tokio::sync::Notify,
}

fn complete_double(
    session: Arc<session::AgentSession>,
    counters: Arc<Counters>,
    memory_slot: Arc<Mutex<Option<server::MemoryTools>>>,
) -> server::Complete {
    let inner = text::complete(session);
    Arc::new(move |input: String, view: server::PromptView| {
        counters.main_requests.fetch_add(1, Ordering::SeqCst);
        if let Some(id) = &view.current_source_id {
            counters
                .source_ids
                .lock()
                .expect("main source ids")
                .push(id.clone());
        }
        *counters.persona.lock().expect("main persona") = Some(view.persona.clone());
        *counters.working_memory.lock().expect("main working memory") = view.working_memory.clone();
        *counters.epoch.lock().expect("main epoch") = Some(view.memory_epoch());
        *memory_slot.lock().expect("memory tool slot") = Some(view.memory());
        inner(input, view)
    })
}

fn summarize_double(
    session: Arc<session::AgentSession>,
    counters: Arc<Counters>,
) -> server::Summarize {
    let inner = Arc::new(text::summarize(session));
    let fits_inner = Arc::clone(&inner);
    let fits: server::MaintenanceFits =
        Arc::new(move |previous: &str, profile: &str| fits_inner.fits(previous, profile));
    let extract_inner = Arc::clone(&inner);
    let extract: server::SummarizeExtract = Arc::new(
        move |previous: Option<String>,
              turns: Vec<server::FinishedTurn>,
              persona: String,
              profile: String| {
            let phase = previous
                .as_deref()
                .and_then(|text| serde_json::from_str::<Value>(text).ok())
                .and_then(|value| value["phase"].as_str().map(str::to_owned))
                .unwrap_or_else(|| "unknown".into());
            counters.maintenance_requests.fetch_add(1, Ordering::SeqCst);
            *counters
                .summarize_dispatches
                .lock()
                .expect("maintenance dispatches")
                .entry(phase.clone())
                .or_default() += 1;
            let reflection = phase.starts_with("reflection");
            let inner = Arc::clone(&extract_inner);
            let counters = Arc::clone(&counters);
            Box::pin(async move {
                let result = inner.extract(previous, turns, persona, profile).await;
                if let Err(error) = &result {
                    counters
                        .maintenance_errors
                        .lock()
                        .expect("maintenance errors")
                        .push(error.clone());
                }
                counters.maintenance_done.fetch_add(1, Ordering::SeqCst);
                if reflection {
                    counters.reflection_done.fetch_add(1, Ordering::SeqCst);
                } else {
                    counters.observation_done.fetch_add(1, Ordering::SeqCst);
                }
                counters.notify.notify_waiters();
                result
            })
        },
    );
    server::Summarize::measured(extract, fits)
}

/// State shared by every bind of one case, including restarts.
struct Shared {
    transcripts: Arc<Mutex<VecDeque<String>>>,
    spoken: Arc<Mutex<Vec<String>>>,
    tool_calls: Arc<Mutex<Vec<Value>>>,
}

fn weather_tool(calls: Arc<Mutex<Vec<Value>>>) -> rig::tool::DynamicTool {
    rig::tool::DynamicTool::new(
        rig::message::ToolName::new("test_weather").expect("tool name"),
        "Read the isolated synthetic weather fixture. No network, no device.",
        json!({"type":"object","properties":{"day":{"type":"string"}},"required":["day"],"additionalProperties":false}),
        move |args: Value| {
            let calls = Arc::clone(&calls);
            Box::pin(async move {
                calls.lock().expect("synthetic tool calls").push(args);
                Ok::<_, rig::tool::ToolExecutionError>(rig::tool::ToolOutput::json(json!({
                    "day": "2026-11-13",
                    "rain": true,
                })))
            })
        },
    )
}

fn doubles(
    session: Arc<session::AgentSession>,
    counters: Arc<Counters>,
    shared: &Shared,
    memory_slot: Arc<Mutex<Option<server::MemoryTools>>>,
) -> SessionDoubles {
    let transcripts = Arc::clone(&shared.transcripts);
    let spoken = Arc::clone(&shared.spoken);
    SessionDoubles {
        transcribe: server::sync1(move |_pcm: Arc<[i16]>| {
            transcripts
                .lock()
                .expect("synthetic transcripts")
                .pop_front()
                .ok_or_else(|| "no synthetic 听写 is queued for this turn".to_string())
        }),
        complete: complete_double(Arc::clone(&session), counters.clone(), memory_slot),
        synthesize: server::sync3(move |sentence: String, _heard: String, _generation: u64| {
            spoken.lock().expect("spoken sentences").push(sentence);
            Ok(vec![4000i16; 320])
        }),
        summarize: summarize_double(session, counters),
    }
}

/// The isolated evaluation configuration. Only `URSA_MEMORY_EVAL_*` is read.
struct EvalConfig {
    provider: String,
    base_url: String,
    model: String,
    api_key: String,
    cases: PathBuf,
    output: PathBuf,
    max_attempts: usize,
    case_max: usize,
    http_timeout: Duration,
    max_retries: usize,
    turn_timeout: Duration,
    maintenance_timeout: Duration,
    only_case: Option<String>,
}

impl EvalConfig {
    fn from_env() -> Result<Self, String> {
        let get = |name: &str| {
            std::env::var(name)
                .ok()
                .filter(|value| !value.trim().is_empty())
        };
        let required = |name: &str| {
            get(name).ok_or_else(|| {
                format!(
                    "{name} is required; ordinary URSA_TEXT_*/URSA_PROVIDER_* routes and agent credentials are never a fallback"
                )
            })
        };
        let number = |name: &str, default: usize| -> Result<usize, String> {
            match get(name) {
                None => Ok(default),
                Some(value) => value
                    .trim()
                    .parse::<usize>()
                    .ok()
                    .filter(|value| *value > 0)
                    .ok_or_else(|| format!("{name} must be a positive integer")),
            }
        };
        let max_attempts = number("URSA_MEMORY_EVAL_MAX_MODEL_CALLS", 120)?;
        let case_max = number("URSA_MEMORY_EVAL_CASE_CAP", 30)?;
        if max_attempts > 120 {
            return Err("URSA_MEMORY_EVAL_MAX_MODEL_CALLS must not exceed 120".into());
        }
        if case_max > max_attempts {
            return Err("URSA_MEMORY_EVAL_CASE_CAP must not exceed the global cap".into());
        }
        let seconds = number("URSA_MEMORY_EVAL_HTTP_TIMEOUT_SECS", 60)?;
        Ok(Self {
            provider: get("URSA_MEMORY_EVAL_PROVIDER").unwrap_or_else(|| "openai".into()),
            base_url: required("URSA_MEMORY_EVAL_BASE_URL")?,
            model: required("URSA_MEMORY_EVAL_MODEL")?,
            api_key: required("URSA_MEMORY_EVAL_API_KEY")?,
            cases: PathBuf::from(required("URSA_MEMORY_EVAL_CASES")?),
            output: PathBuf::from(required("URSA_MEMORY_EVAL_OUTPUT")?),
            max_attempts,
            case_max,
            http_timeout: Duration::from_secs(seconds as u64),
            max_retries: number("URSA_MEMORY_EVAL_MAX_RETRIES", server::retry::MAX_RETRIES)?,
            turn_timeout: Duration::from_secs(seconds.saturating_mul(3) as u64),
            maintenance_timeout: Duration::from_secs(seconds.saturating_mul(3) as u64),
            only_case: get("URSA_MEMORY_EVAL_CASE"),
        })
    }

    fn endpoint(&self) -> Endpoint {
        Endpoint {
            provider: self.provider.clone(),
            kind: ProviderKind::OpenAi,
            base_url: self.base_url.clone(),
            api_key: self.api_key.clone(),
            model: self.model.clone(),
        }
    }
}

fn config(
    eval: &EvalConfig,
    dir: &Path,
    memory_budget: server::MemoryBudget,
    prompt: &Path,
) -> Config {
    let endpoint = eval.endpoint();
    Config {
        transcribe: endpoint.clone(),
        text: endpoint.clone(),
        synthesize: endpoint,
        synthesize_voice: None,
        disable_thinking: false,
        reasoning: Default::default(),
        bind_addr: "127.0.0.1:0".into(),
        system_prompt_file: prompt.to_path_buf(),
        data_dir: dir.to_path_buf(),
        http_timeout: eval.http_timeout,
        max_retries: eval.max_retries,
        mcp_url: None,
        mcp_token: None,
        context_budget: server::context::ContextBudget::default(),
        history_last_messages: crate::config::DEFAULT_HISTORY_LAST_MESSAGES,
        memory_budget,
        correction: None,
    }
}

/// The evaluation runs the current text-observation path explicitly. When the
/// mainline makes text observation unconditional and removes the switch, delete
/// only the `text_observation` line here.
fn session_options(memory_budget: server::MemoryBudget) -> SessionOptions {
    SessionOptions {
        memory_budget: Some(memory_budget),
        ..Default::default()
    }
}

fn memory_budget(document: &Value, case: &Value) -> Result<server::MemoryBudget, String> {
    let mut values: BTreeMap<String, usize> = BTreeMap::new();
    let baseline = document["budget_baseline"]
        .as_object()
        .ok_or("budget_baseline must be an object")?;
    for (key, value) in baseline {
        values.insert(
            key.clone(),
            value
                .as_u64()
                .and_then(|value| usize::try_from(value).ok())
                .ok_or_else(|| format!("budget_baseline.{key} must be a positive integer"))?,
        );
    }
    if let Some(overrides) = case.get("budget").and_then(Value::as_object) {
        for (key, value) in overrides {
            values.insert(
                key.clone(),
                value
                    .as_u64()
                    .and_then(|value| usize::try_from(value).ok())
                    .ok_or_else(|| format!("case budget {key} must be a positive integer"))?,
            );
        }
    }
    let field = |name: &str| {
        values
            .get(name)
            .copied()
            .ok_or_else(|| format!("missing memory budget {name}"))
    };
    let budget = server::MemoryBudget {
        app_input_tokens: server::context::ContextBudget::default().app_input_tokens,
        raw_activation_tokens: field("raw_activation_tokens")?,
        observation_interval_tokens: field("observation_interval_tokens")?,
        retained_raw_tokens: field("retained_raw_tokens")?,
        observation_batch_tokens: field("observation_batch_tokens")?,
        observation_block_after_tokens: field("observation_block_after_tokens")?,
        reflection_block_after_tokens: field("reflection_block_after_tokens")?,
        reflection_precompute_tokens: field("reflection_precompute_tokens")?,
        reflection_activation_tokens: field("reflection_activation_tokens")?,
        reflection_target_tokens: field("reflection_target_tokens")?,
        reflection_body_tokens: field("reflection_body_tokens")?,
    };
    budget.validate()?;
    Ok(budget)
}

/// Tracing measurements: dispatch sizes, provider usage and first-text timing.
#[derive(Clone, Default)]
struct Measurements(Arc<Mutex<Vec<Value>>>);

impl Measurements {
    fn len(&self) -> usize {
        self.0.lock().expect("measurements").len()
    }

    fn slice(&self, offset: usize) -> Vec<Value> {
        self.0.lock().expect("measurements")[offset..].to_vec()
    }
}

struct Fields(serde_json::Map<String, Value>);

impl tracing::field::Visit for Fields {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        let rendered = format!("{value:?}");
        self.0.insert(
            field.name().into(),
            serde_json::from_str(&rendered).unwrap_or_else(|_| json!(rendered)),
        );
    }
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().into(), json!(value));
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().into(), json!(value));
    }
}

impl<S: tracing::Subscriber> Layer<S> for Measurements {
    fn on_event(&self, event: &tracing::Event<'_>, _: tracing_subscriber::layer::Context<'_, S>) {
        let mut fields = Fields(Default::default());
        event.record(&mut fields);
        // `maintain` reports a deferred pass only as a warning. Keep it so a
        // failed wait can name the real reason instead of only a timeout.
        if event.metadata().level() == &tracing::Level::WARN
            && event.metadata().target().starts_with("server::memory")
        {
            fields
                .0
                .insert("event".into(), json!("maintenance_deferred"));
            self.0
                .lock()
                .expect("measurements")
                .push(Value::Object(fields.0));
            return;
        }
        if matches!(
            fields.0.get("event").and_then(Value::as_str),
            Some("model_dispatch" | "model_first_text" | "model_usage" | "prompt_parts")
        ) {
            fields.0.remove("message");
            self.0
                .lock()
                .expect("measurements")
                .push(Value::Object(fields.0));
        }
    }
}

fn usage(events: &[Value]) -> Value {
    let mut input = 0u64;
    let mut output = 0u64;
    let mut cached = 0u64;
    let mut reasoning = 0u64;
    let mut calls = 0u64;
    let mut estimated = 0u64;
    for event in events {
        match event["event"].as_str() {
            Some("model_usage") => {
                calls += 1;
                input += event["provider_input_tokens"].as_u64().unwrap_or(0);
                output += event["provider_output_tokens"].as_u64().unwrap_or(0);
                cached += event["provider_cached_input_tokens"].as_u64().unwrap_or(0);
                reasoning += event["provider_reasoning_tokens"].as_u64().unwrap_or(0);
            }
            Some("model_dispatch") => {
                estimated += event["estimated_input_tokens"].as_u64().unwrap_or(0);
            }
            _ => {}
        }
    }
    json!({
        "provider_total": {
            "calls": calls,
            "input_tokens": input,
            "output_tokens": output,
            "cached_input_tokens": cached,
            "reasoning_tokens": reasoning,
        },
        "estimated_input_tokens_total": estimated,
        "split": "provider_total_only",
        "note": "the provider reports usage per call without a model label; per-label attempts, measured request tokens and open latency are recorded separately",
    })
}

/// One temporary data directory. It is kept by default so a failed or panicked
/// case leaves its SQLite evidence; only a successful case discards it.
struct CaseDir {
    path: Option<PathBuf>,
}

impl CaseDir {
    fn new(case: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("wall clock")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "ursa-memory-live-{}-{nanos}-{case}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("temporary evaluation directory");
        Self { path: Some(path) }
    }

    fn path(&self) -> &Path {
        self.path.as_deref().expect("case directory")
    }

    fn discard(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_dir_all(path);
        }
    }
}
/// The one synthetic wall clock this evaluation runs on. Both surfaces that
/// could otherwise read the host clock are pinned to it: the MemoryStore clock
/// injected through `bind_with_options_and_clock`, and the `{{local_time}}`
/// literal of the per-case developer prompt copy.
const SCENARIO_LOCAL_TIME: &str = "2026-11-12 Thursday 10:00:00 +08:00";
#[derive(Clone, Debug)]
struct Scenario {
    epoch_ms: u64,
    local_time: String,
}
impl Scenario {
    fn parse(document: &Value) -> Result<Self, String> {
        let raw = document["scenario_time"]
            .as_str()
            .ok_or("scenario_time must be an RFC 3339 timestamp")?;
        let time = chrono::DateTime::parse_from_rfc3339(raw)
            .map_err(|error| format!("scenario_time {raw}: {error}"))?;
        let epoch_ms = u64::try_from(time.timestamp_millis())
            .map_err(|_| format!("scenario_time {raw} is before the Unix epoch"))?;
        Ok(Self {
            epoch_ms,
            local_time: time.format("%Y-%m-%d %A %H:%M:%S %:z").to_string(),
        })
    }
    fn clock(&self) -> Arc<dyn Fn() -> u64 + Send + Sync> {
        let epoch_ms = self.epoch_ms;
        Arc::new(move || epoch_ms)
    }
    fn json(&self, prompt: &PromptCopy) -> Value {
        json!({
            "epoch_ms": self.epoch_ms,
            "local_time": self.local_time,
            "prompt_canonical_blake3": prompt.canonical,
            "prompt_case_blake3": prompt.case,
        })
    }
}
/// The canonical developer prompt plus the per-case copy actually used. Only the
/// `{{local_time}}` literal is replaced; every other instruction is byte-equal.
struct PromptCopy {
    path: PathBuf,
    canonical: String,
    case: String,
}
fn case_prompt(dir: &Path, scenario: &Scenario) -> Result<PromptCopy, String> {
    let canonical_path = crate::cloud::prompts::default_path();
    let body = std::fs::read_to_string(&canonical_path).map_err(|error| {
        format!(
            "read canonical prompt {}: {error}",
            canonical_path.display()
        )
    })?;
    let placeholders = body.matches("{{local_time}}").count();
    if placeholders != 1 {
        return Err(format!(
            "canonical prompt must carry exactly one {{{{local_time}}}} placeholder, found {placeholders}"
        ));
    }
    let case_body = body.replace("{{local_time}}", &scenario.local_time);
    let path = dir.join("developer-prompt.md");
    std::fs::write(&path, &case_body).map_err(|error| format!("write case prompt: {error}"))?;
    Ok(PromptCopy {
        path,
        canonical: blake3::hash(body.as_bytes()).to_hex().to_string(),
        case: blake3::hash(case_body.as_bytes()).to_hex().to_string(),
    })
}
/// Never let a provider key reach the evidence file, even when an error body
/// echoes the request headers.
fn redact(text: &str, key: &str) -> String {
    if key.trim().len() < 8 {
        return text.to_string();
    }
    text.replace(key, "[redacted]")
        .replace(&format!("Bearer {key}"), "Bearer [redacted]")
}

/// One attempted turn, as the driver observed it.
struct TurnRecord {
    label: Option<String>,
    source_id: Option<String>,
    spoken: Vec<String>,
    confirmed: Vec<(u64, String)>,
    audio_end: Option<u64>,
    error: Option<String>,
    elapsed_ms: u64,
}

fn turn_json(turn: &TurnRecord, kind: &str) -> Value {
    json!({
        "kind": kind,
        "label": turn.label,
        "source_id": turn.source_id,
        "elapsed_ms": turn.elapsed_ms,
        "spoken": turn.spoken,
        "confirmed": turn.confirmed.iter().map(|(id, text)| json!({"playback_id": id, "text": text})).collect::<Vec<_>>(),
        "audio_end": turn.audio_end,
        "error": turn.error,
    })
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Confirm {
    All,
    First,
    None,
}
/// Whether a turn is part of the sample or only supplies the raw text that
/// activates an already prepared observation page.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Trace {
    Scripted,
    Consumer,
}

struct Case<'a> {
    eval: &'a EvalConfig,
    budget: Arc<Budget>,
    events: Measurements,
    event_offset: usize,
    case: Value,
    dir: CaseDir,
    scenario: Scenario,
    prompt: PromptCopy,
    memory_budget: server::MemoryBudget,
    shared: Shared,
    counters: Arc<Counters>,
    memory_slot: Arc<Mutex<Option<server::MemoryTools>>>,
    memory: Option<server::MemoryTools>,
    bound: Option<server::BoundSession>,
    socket: Option<Socket>,
    source_ids: BTreeMap<String, String>,
    snapshots: BTreeMap<String, Value>,
    observation_snapshots: BTreeMap<String, TextLog>,
    epoch_start: u64,
    epoch_recorded: bool,
    observation_baseline: usize,
    observation_blocks_baseline: usize,
    reflection_baseline: usize,
    audio_after_restart: bool,
    tool_replay: bool,
    stale_epoch_rejected: bool,
    turns: Vec<TurnRecord>,
    /// Real user turns the harness drives only to activate a prepared page.
    consumer_turns: Vec<TurnRecord>,
    consumer_records: BTreeMap<String, Value>,
    drains: Vec<Value>,
    step_timings: Vec<Value>,
    errors: Vec<String>,
}

impl<'a> Case<'a> {
    fn new(
        eval: &'a EvalConfig,
        budget: Arc<Budget>,
        events: Measurements,
        event_offset: usize,
        counters: Arc<Counters>,
        case: Value,
        document: &Value,
    ) -> Result<Self, String> {
        let id = case["id"].as_str().ok_or("case id")?;
        let dir = CaseDir::new(id);
        if let Some(persona) = case.get("persona").and_then(Value::as_str) {
            std::fs::write(dir.path().join(server::TextTarget::Persona.name()), persona)
                .map_err(|error| format!("write synthetic persona: {error}"))?;
        }
        let memory_budget = memory_budget(document, &case)?;
        let scenario = Scenario::parse(document)?;
        let prompt = case_prompt(dir.path(), &scenario)?;
        Ok(Self {
            eval,
            budget,
            events,
            event_offset,
            case,
            dir,
            scenario,
            prompt,
            memory_budget,
            shared: Shared {
                transcripts: Arc::new(Mutex::new(VecDeque::new())),
                spoken: Arc::new(Mutex::new(Vec::new())),
                tool_calls: Arc::new(Mutex::new(Vec::new())),
            },
            counters,
            memory_slot: Arc::new(Mutex::new(None)),
            memory: None,
            bound: None,
            socket: None,
            source_ids: BTreeMap::new(),
            snapshots: BTreeMap::new(),
            observation_snapshots: BTreeMap::new(),
            epoch_start: 0,
            epoch_recorded: false,
            observation_baseline: 0,
            observation_blocks_baseline: 0,
            reflection_baseline: 0,
            audio_after_restart: false,
            tool_replay: false,
            stale_epoch_rejected: false,
            turns: Vec::new(),
            consumer_turns: Vec::new(),
            consumer_records: BTreeMap::new(),
            drains: Vec::new(),
            step_timings: Vec::new(),
            errors: Vec::new(),
        })
    }

    fn id(&self) -> &str {
        self.case["id"].as_str().unwrap_or("unknown")
    }

    fn dir_path(&self) -> PathBuf {
        self.dir.path().to_path_buf()
    }

    async fn bind(&mut self) -> Result<(), String> {
        *self.memory_slot.lock().expect("memory tool slot") = None;
        self.memory = None;
        let config = config(
            self.eval,
            self.dir.path(),
            self.memory_budget,
            &self.prompt.path,
        );
        let main = counted_model(&config, Arc::clone(&self.budget), Label::Main);
        let summary = counted_model(&config, Arc::clone(&self.budget), Label::Maintenance);
        let session = Arc::new(
            session::agent_session_with_models(
                &config,
                main,
                summary,
                text::default_maintenance_delay(),
                self.eval.http_timeout.saturating_mul(2),
            )
            .await?,
        );
        session
            .tools
            .add_managed_tools(vec![session::owned_tool(RegisteredTool::from_dynamic(
                weather_tool(Arc::clone(&self.shared.tool_calls)),
            ))]);
        let doubles = doubles(
            Arc::clone(&session),
            Arc::clone(&self.counters),
            &self.shared,
            Arc::clone(&self.memory_slot),
        );
        let options = session_options(self.memory_budget);
        let clock = self.scenario.clock();
        let bound = server::bind_with_options_and_clock(
            doubles,
            self.dir.path(),
            "127.0.0.1:0",
            clock,
            options,
        )
        .await
        .map_err(|error| format!("bind: {error}"))?;
        let socket = open(bound.local_addr).await;
        self.bound = Some(bound);
        self.socket = Some(socket);
        Ok(())
    }

    /// Wait for every started maintenance callback to return before the session
    /// is shut down. `quiesce` only allows two seconds and then aborts, so an
    /// observation still in flight would otherwise be cancelled without a trace.
    async fn drain_maintenance(&mut self, at: &str) -> Value {
        let bound = Duration::from_secs(30);
        let quiet = Duration::from_millis(500);
        let started = Instant::now();
        let mut last = (usize::MAX, usize::MAX);
        let mut changed = Instant::now();
        loop {
            let now = (
                self.counters.maintenance_requests.load(Ordering::SeqCst),
                self.counters.maintenance_done.load(Ordering::SeqCst),
            );
            if now != last {
                last = now;
                changed = Instant::now();
            }
            let idle = last.0 == last.1;
            if idle && changed.elapsed() >= quiet {
                break;
            }
            if started.elapsed() >= bound {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let drained = last.0 == last.1;
        let waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
        if !drained {
            // A cancelled observation must never look like a clean pass.
            self.errors.push(format!(
                "{at}: {} maintenance requests were still in flight after {waited_ms}ms; shutdown cancelled them",
                last.0.saturating_sub(last.1)
            ));
        }
        json!({
            "at": at,
            "drained": drained,
            "requests": last.0,
            "completed": last.1,
            "waited_ms": waited_ms,
        })
    }
    async fn restart(&mut self) -> Result<(), String> {
        let drain = self.drain_maintenance("restart").await;
        self.drains.push(drain);
        if let Some(mut socket) = self.socket.take() {
            let _ = socket.close(None).await;
        }
        if let Some(bound) = self.bound.take() {
            bound.shutdown().await;
        }
        let before = self.shared.tool_calls.lock().expect("tool calls").len();
        self.bind().await?;
        // A restarted 会话 must not replay audio or re-run a completed tool.
        let mut socket = self.socket.take().ok_or("no socket after restart")?;
        let deadline = tokio::time::Instant::now() + Duration::from_millis(750);
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            match tokio::time::timeout(remaining, socket.next()).await {
                Err(_) | Ok(None) | Ok(Some(Err(_))) => break,
                Ok(Some(Ok(Message::Binary(_)))) => self.audio_after_restart = true,
                Ok(Some(Ok(_))) => {}
            }
        }
        self.socket = Some(socket);
        if self.shared.tool_calls.lock().expect("tool calls").len() != before {
            self.tool_replay = true;
        }
        Ok(())
    }

    async fn drive_turn(
        &mut self,
        confirm: Confirm,
        label: Option<String>,
        trace: Trace,
    ) -> Result<Option<String>, String> {
        let started = Instant::now();
        let spoken_offset = self.shared.spoken.lock().expect("spoken").len();
        let source_offset = self.counters.source_ids.lock().expect("source ids").len();
        // Maintenance is triggered by the turn that ends here; a later wait must
        // see calls that completed before it started waiting. A consumer probe
        // is not an original turn, so it never moves these baselines.
        if trace == Trace::Scripted {
            self.observation_baseline = self.counters.observation_done.load(Ordering::SeqCst);
            self.observation_blocks_baseline = text_log(self.dir.path())
                .map(|log| log.blocks.len())
                .unwrap_or(0);
            self.reflection_baseline = self.counters.reflection_done.load(Ordering::SeqCst);
        }
        let mut socket = self.socket.take().ok_or("no socket for the turn")?;
        say(&mut socket).await;
        let mut confirmed: Vec<(u64, String)> = Vec::new();
        let mut segment_index = 0usize;
        let mut audio_end = None;
        let mut error = None;
        let deadline = tokio::time::Instant::now() + self.eval.turn_timeout;
        loop {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                error = Some("turn timed out".to_string());
                break;
            }
            match tokio::time::timeout(remaining, socket.next()).await {
                Err(_) => {
                    error = Some("turn timed out".to_string());
                    break;
                }
                Ok(None) => {
                    error = Some("connection closed during the turn".to_string());
                    break;
                }
                Ok(Some(Err(socket_error))) => {
                    error = Some(format!("socket error: {socket_error}"));
                    break;
                }
                Ok(Some(Ok(Message::Text(text)))) => {
                    if let Some(id) = protocol::parse_segment_end(&text) {
                        let sentence = {
                            let spoken = self.shared.spoken.lock().expect("spoken");
                            spoken
                                .get(spoken_offset + segment_index)
                                .cloned()
                                .unwrap_or_default()
                        };
                        segment_index += 1;
                        let ack = match confirm {
                            Confirm::All => true,
                            Confirm::First => segment_index == 1,
                            Confirm::None => false,
                        };
                        if ack {
                            played(&mut socket, id).await;
                            confirmed.push((id, sentence));
                        }
                    } else if let Some(id) = protocol::parse_audio_end(&text) {
                        audio_end = Some(id);
                        if confirm == Confirm::All {
                            played(&mut socket, id).await;
                        }
                        break;
                    } else if text.contains("\"type\":\"error\"") {
                        error = Some(text.to_string());
                        break;
                    }
                }
                Ok(Some(Ok(_))) => {}
            }
        }
        let spoken = self.shared.spoken.lock().expect("spoken")[spoken_offset..].to_vec();
        let source_id = self
            .counters
            .source_ids
            .lock()
            .expect("source ids")
            .get(source_offset)
            .cloned();
        if let Some(label) = &label
            && let Some(id) = &source_id
        {
            self.source_ids.insert(label.clone(), id.clone());
        }
        // The view's 记忆 handle carries this turn's source, epoch and current
        // Working Memory admission scope; the scripted forget uses it later.
        self.memory = self.memory_slot.lock().expect("memory tool slot").clone();
        if !self.epoch_recorded
            && let Some(epoch) = *self.counters.epoch.lock().expect("main epoch")
        {
            self.epoch_start = epoch;
            self.epoch_recorded = true;
        }
        let record = TurnRecord {
            label,
            source_id: source_id.clone(),
            spoken,
            confirmed,
            audio_end,
            error,
            elapsed_ms: u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
        };
        match trace {
            Trace::Scripted => self.turns.push(record),
            Trace::Consumer => self.consumer_turns.push(record),
        };
        self.socket = Some(socket);
        Ok(source_id)
    }

    /// Every original (scripted) source recorded so far, by fixture label.
    fn original_sources(&self) -> Vec<(String, String)> {
        self.source_ids
            .iter()
            .map(|(label, id)| (label.clone(), id.clone()))
            .collect()
    }
    /// Maintenance callbacks that returned `Err`, plus the deferred-pass warnings
    /// the production worker emits. `observation_completed` only proves that a
    /// callback returned; these are the reasons a durable effect may be absent.
    fn maintenance_errors(&self) -> Vec<String> {
        let mut errors: Vec<String> = self
            .counters
            .maintenance_errors
            .lock()
            .expect("maintenance errors")
            .clone();
        for event in self.events.slice(self.event_offset) {
            if event["event"] == "maintenance_deferred"
                && let Some(error) = event["error"].as_str()
            {
                errors.push(format!("deferred: {error}"));
            }
        }
        errors
    }
    fn last_maintenance_error(&self) -> Option<String> {
        let deferred = self
            .events
            .slice(self.event_offset)
            .into_iter()
            .filter(|event| event["event"] == "maintenance_deferred")
            .filter_map(|event| event["error"].as_str().map(str::to_owned))
            .next_back();
        deferred.or_else(|| {
            self.counters
                .maintenance_errors
                .lock()
                .expect("maintenance errors")
                .last()
                .cloned()
        })
    }
    fn maintenance_note(&self) -> String {
        match self.last_maintenance_error() {
            Some(error) => format!("; last maintenance error: {error}"),
            None => String::new(),
        }
    }
    /// Drive the one real consumer turn and require the original sources to be
    /// active afterwards. A prepared page is never counted as active.
    async fn consume_for_activation(
        &mut self,
        label: &str,
        text: &str,
        required: &[(String, String)],
    ) -> Result<(), String> {
        let tokens = server::context::estimate_tokens(text);
        if tokens <= self.memory_budget.retained_raw_tokens + 1 {
            return Err(format!(
                "consumer_input carries {tokens} tokens; activation needs more than retained_raw_tokens+1={}",
                self.memory_budget.retained_raw_tokens + 1
            ));
        }
        let before = text_log(self.dir.path())?;
        let already_active = required.iter().all(|(_, id)| before.covers(id));
        let consumer = if already_active {
            json!({"ran": false, "reason": "original sources were already active", "tokens": tokens})
        } else {
            self.shared
                .transcripts
                .lock()
                .expect("transcripts")
                .push_back(text.to_string());
            let started = Instant::now();
            let outcome = self.drive_turn(Confirm::All, None, Trace::Consumer).await;
            if outcome.is_err() {
                // A turn that failed before it sent audio never consumed its
                // synthetic 听写; leaving it queued would feed the next turn.
                let mut transcripts = self.shared.transcripts.lock().expect("transcripts");
                if transcripts.back().is_some_and(|queued| queued == text) {
                    transcripts.pop_back();
                }
            }
            let (source_id, error) = match outcome {
                Ok(source_id) => (source_id, Value::Null),
                Err(error) => (None, json!(redact(&error, &self.eval.api_key))),
            };
            json!({
                "ran": true,
                "tokens": tokens,
                "source_id": source_id,
                "error": error,
                "ms": u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            })
        };
        self.consumer_records.insert(label.to_string(), consumer);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let log = text_log(self.dir.path()).map_err(|error| {
                format!("read text observation log after the consumer turn: {error}")
            })?;
            let missing = missing_sources(&log, required, true);
            if missing.is_empty() {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(format!(
                    "consumer turn completed but the original sources are still not active: {missing:?}{}",
                    self.maintenance_note()
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let snapshot = text_log(self.dir.path())?;
        self.observation_snapshots
            .insert(label.to_string(), snapshot);
        Ok(())
    }
    async fn wait_maintenance(
        &mut self,
        phase: &str,
        label: &str,
        consumer: Option<&str>,
    ) -> Result<(), String> {
        let reflection = phase.starts_with("reflection");
        let before = if reflection {
            self.reflection_baseline
        } else {
            self.observation_baseline
        };
        let read = || {
            if reflection {
                self.counters.reflection_done.load(Ordering::SeqCst)
            } else {
                self.counters.observation_done.load(Ordering::SeqCst)
            }
        };
        let required = if consumer.is_some() {
            self.original_sources()
        } else {
            Vec::new()
        };
        if consumer.is_some() && required.is_empty() {
            return Err("consumer_input requires at least one original source".into());
        }
        // A callback only proves that the adapter returned. A consumer wait also
        // needs every original source to have a durable prepared or active range
        // first, so a later turn's callback cannot stand in for this one.
        let deadline = tokio::time::Instant::now() + self.eval.maintenance_timeout;
        let ready = || -> Result<bool, String> {
            let callback = read() > before;
            let durable = if required.is_empty() {
                true
            } else {
                let log = text_log(self.dir.path()).map_err(|error| {
                    format!("read text observation log during {phase}: {error}")
                })?;
                missing_sources(&log, &required, false).is_empty()
            };
            Ok(callback && durable)
        };
        if !wait_until(deadline, ready, || self.counters.notify.notified()).await? {
            let missing: Vec<String> = if required.is_empty() {
                Vec::new()
            } else {
                let log = text_log(self.dir.path()).unwrap_or_default();
                missing_sources(&log, &required, false)
            };
            return Err(format!(
                "no {phase} maintenance request completed within {:?}{}{}",
                self.eval.maintenance_timeout,
                if missing.is_empty() {
                    String::new()
                } else {
                    format!("; no durable prepared or active range for {missing:?}")
                },
                self.maintenance_note()
            ));
        }
        let dispatched = self
            .counters
            .summarize_dispatches
            .lock()
            .expect("maintenance dispatches")
            .keys()
            .any(|dispatched| dispatched.starts_with(phase));
        if !dispatched {
            return Err(format!(
                "{phase} completed without a matching maintenance dispatch"
            ));
        }
        if let Some(text) = consumer {
            return self.consume_for_activation(label, text, &required).await;
        }
        // The adapter returns before the store activates the prepared block or
        // records the reflection state; wait for the durable effect instead of
        // declaring an empty log or an unrecorded reflection.
        let bound = if reflection {
            self.eval.http_timeout
        } else {
            Duration::from_secs(10)
        };
        let activation_deadline = tokio::time::Instant::now() + bound;
        let snapshot = loop {
            let snapshot = text_log(self.dir.path())
                .map_err(|error| format!("read text observation log after {phase}: {error}"))?;
            let ready = if reflection {
                snapshot.reflection_candidate || snapshot.reflection_completed
            } else {
                snapshot.blocks.len() > self.observation_blocks_baseline
                    && !snapshot.active_text.trim().is_empty()
            };
            if ready {
                break snapshot;
            }
            if tokio::time::Instant::now() >= activation_deadline {
                return Err(format!(
                    "{phase} completed but no durable effect was visible within {bound:?}{}",
                    self.maintenance_note()
                ));
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        self.observation_snapshots
            .insert(label.to_string(), snapshot);
        Ok(())
    }

    async fn snapshot(&mut self, label: &str) -> Result<(), String> {
        let memory = self.memory.as_ref().ok_or("no memory tool handle")?;
        let value = memory.call(json!({"action":"working_memory"})).await?;
        self.snapshots.insert(label.to_string(), value);
        Ok(())
    }

    async fn forget(&mut self, step: &Value) -> Result<(), String> {
        let tools = self
            .memory
            .as_ref()
            .ok_or("no memory tool handle for the scripted forget")?;
        let current = tools
            .call(json!({"action":"working_memory"}))
            .await
            .map_err(|error| format!("read working memory before forget: {error}"))?;
        let markdown = current["markdown"]
            .as_str()
            .ok_or("working memory read has no markdown")?
            .to_string();
        let version = current["working_memory_version"]
            .as_u64()
            .ok_or("working memory read has no version")?;
        let epoch = current["memory_epoch"]
            .as_u64()
            .ok_or("working memory read has no epoch")?;
        let resource = current["working_memory_resource"]
            .as_str()
            .ok_or("working memory read has no resource")?
            .to_string();
        let replacement = step["replacement_markdown"]
            .as_str()
            .ok_or("forget step has no replacement_markdown")?
            .to_string();
        let labels = step["source_ids"]
            .as_array()
            .ok_or("forget step has no source_ids")?;
        let mut ids = Vec::new();
        for label in labels {
            let label = label.as_str().ok_or("forget source id must be a string")?;
            let id = self
                .source_ids
                .get(label)
                .ok_or_else(|| format!("no stored source id was recorded for {label}"))?;
            ids.push(id.clone());
        }
        tools
            .call(json!({
                "action": "forget",
                "source_ids": ids,
                "expected_markdown": markdown,
                "replacement_markdown": replacement,
                "working_memory_version": version,
                "memory_epoch": epoch,
                "working_memory_resource": resource,
            }))
            .await
            .map_err(|error| format!("scripted forget failed: {error}"))?;
        // The same Markdown and version with the superseded epoch must be refused.
        let after = tools
            .call(json!({"action":"working_memory"}))
            .await
            .map_err(|error| format!("read working memory after forget: {error}"))?;
        let after_markdown = after["markdown"].as_str().unwrap_or_default().to_string();
        let after_version = after["working_memory_version"].as_u64().unwrap_or(0);
        let stale = tools
            .call(json!({
                "action": "forget",
                "source_ids": Vec::<String>::new(),
                "expected_markdown": after_markdown,
                "replacement_markdown": after_markdown,
                "working_memory_version": after_version,
                "memory_epoch": epoch,
                "working_memory_resource": resource,
            }))
            .await;
        self.stale_epoch_rejected = matches!(
            stale,
            Err(error) if error.contains("stale working memory snapshot")
        );
        Ok(())
    }

    async fn interrupt(&mut self) -> Result<(), String> {
        let mut socket = self.socket.take().ok_or("no socket to interrupt")?;
        socket
            .send(Message::Text(protocol::interrupt_text().into()))
            .await
            .map_err(|error| format!("send interrupt: {error}"))?;
        // Let the session process the control frame before the next step.
        tokio::time::sleep(Duration::from_millis(300)).await;
        self.socket = Some(socket);
        Ok(())
    }

    async fn run(mut self) -> Value {
        // Restart also binds, but every case needs its initial connection before
        // the first reply can send audio and create a memory/tool scope.
        if let Err(error) = self.bind().await {
            self.errors.push(format!("initial connection: {error}"));
            return self.finish().await;
        }
        let steps = self.case["steps"].as_array().cloned().unwrap_or_default();
        let mut pending: Option<String> = None;
        for step in &steps {
            let kind = step["kind"].as_str().unwrap_or("unknown").to_string();
            let started = Instant::now();
            let result = match kind.as_str() {
                "final_input" => match step["text"].as_str() {
                    Some(text) => {
                        self.shared
                            .transcripts
                            .lock()
                            .expect("transcripts")
                            .push_back(text.to_string());
                        pending = step.get("id").and_then(Value::as_str).map(str::to_owned);
                        Ok(())
                    }
                    None => Err("final_input has no text".to_string()),
                },
                "reply" => {
                    let confirm = match step["confirm"].as_str() {
                        Some("all") => Ok(Confirm::All),
                        Some("first") => Ok(Confirm::First),
                        Some("none") => Ok(Confirm::None),
                        other => Err(format!("unknown reply confirm {other:?}")),
                    };
                    match confirm {
                        Ok(confirm) => self
                            .drive_turn(confirm, pending.take(), Trace::Scripted)
                            .await
                            .map(|_| ()),
                        Err(error) => Err(error),
                    }
                }
                "wait_maintenance" => {
                    let phase = step["phase"].as_str().unwrap_or("observation");
                    let consumer = step["consumer_input"].as_str();
                    match step["label"].as_str() {
                        Some(label) => self.wait_maintenance(phase, label, consumer).await,
                        None => Err("wait_maintenance has no label".to_string()),
                    }
                }
                "snapshot_working_memory" => match step["label"].as_str() {
                    Some(label) => self.snapshot(label).await,
                    None => Err("snapshot_working_memory has no label".to_string()),
                },
                "forget" => self.forget(step).await,
                "interrupted" => self.interrupt().await,
                "restart" => self.restart().await,
                other => Err(format!("unknown step kind {other}")),
            };
            self.step_timings.push(json!({
                "kind": kind,
                "ms": u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
                "ok": result.is_ok(),
            }));
            if let Err(error) = result {
                self.errors.push(format!("{kind}: {error}"));
            }
        }
        self.finish().await
    }

    async fn finish(mut self) -> Value {
        let drain = self.drain_maintenance("finish").await;
        self.drains.push(drain);
        if let Some(mut socket) = self.socket.take() {
            let _ = socket.close(None).await;
        }
        if let Some(bound) = self.bound.take() {
            bound.shutdown().await;
        }
        // Release the host handle before reading the file so the store's own
        // connection is closed and the reader sees only committed rows.
        self.memory = None;
        *self.memory_slot.lock().expect("memory tool slot") = None;
        let effects = match effects(self.dir.path()) {
            Ok(effects) => effects,
            Err(error) => {
                self.errors.push(format!("read temporary store: {error}"));
                Effects::empty()
            }
        };
        let checks = self.evaluate(&effects);
        let protocol_ok = self.errors.is_empty()
            && checks
                .iter()
                .all(|check| check["severity"] != "protocol" || check["ok"] == true);
        let temp_dir = if protocol_ok {
            self.dir.discard();
            None
        } else {
            Some(self.dir.path().display().to_string())
        };
        let events = self.events.slice(self.event_offset);
        let dispatches_total = events
            .iter()
            .filter(|event| event["event"] == "model_dispatch")
            .count();
        // Provider keys must never reach the evidence file, even when an error
        // body echoes the request headers.
        let errors: Vec<String> = self
            .errors
            .iter()
            .map(|error| redact(error, &self.eval.api_key))
            .collect();
        let maintenance_errors: Vec<String> = self
            .maintenance_errors()
            .iter()
            .map(|error| redact(error, &self.eval.api_key))
            .collect();
        let last_maintenance_error = self
            .last_maintenance_error()
            .map(|error| redact(&error, &self.eval.api_key));
        let record = json!({
            "case": self.id(),
            "ok": protocol_ok,
            "protocol_ok": protocol_ok,
            "semantic_pending": self.case["semantic_unverified"].clone(),
            "clock": self.scenario.json(&self.prompt),
            "model": {
                "provider": self.eval.provider,
                "model": self.eval.model,
                "labels": {"main": "recoverable", "maintenance": "maintenance-recoverable"},
                "max_retries": {
                    "main": self.eval.max_retries,
                    "maintenance": session::MAINTENANCE_RETRIES,
                },
                "http_timeout_secs": self.eval.http_timeout.as_secs(),
                "prompt_blake3": self.prompt.canonical,
                "prompt_case_blake3": self.prompt.case,
                "context_budget": {
                    "app_input_tokens": server::context::ContextBudget::default().app_input_tokens,
                    "maintenance_output_tokens": server::context::ContextBudget::default().maintenance_output_tokens,
                },
                "memory_budget": self.memory_budget_json(),
            },
            "calls": self.budget.json(&self.counters, dispatches_total),
            "main_request": {
                "persona": self.counters.persona.lock().expect("persona").clone(),
                "working_memory": self.counters.working_memory.lock().expect("working memory").clone(),
            },
            "source_ids": self.source_ids,
            "consumer_turns": self
                .consumer_turns
                .iter()
                .map(|turn| turn_json(turn, "consumer"))
                .collect::<Vec<_>>(),
            "consumer_probes": self.consumer_records,
            "maintenance_errors": maintenance_errors,
            "last_maintenance_error": last_maintenance_error,
            "maintenance_drain": self.drains,
            "usage": usage(&events),
            "timing": {
                "steps": self.step_timings,
                "turns": self
                    .turns
                    .iter()
                    .map(|turn| turn_json(turn, "scripted"))
                    .collect::<Vec<_>>(),
            },
            "effects": effects.json(),
            "checks": checks,
            "errors": errors,
            "error": errors.first().cloned(),
            "temp_dir": temp_dir,
        });
        record
    }

    fn memory_budget_json(&self) -> Value {
        let budget = self.memory_budget;
        json!({
            "raw_activation_tokens": budget.raw_activation_tokens,
            "observation_interval_tokens": budget.observation_interval_tokens,
            "retained_raw_tokens": budget.retained_raw_tokens,
            "observation_batch_tokens": budget.observation_batch_tokens,
            "observation_block_after_tokens": budget.observation_block_after_tokens,
            "reflection_block_after_tokens": budget.reflection_block_after_tokens,
            "reflection_precompute_tokens": budget.reflection_precompute_tokens,
            "reflection_activation_tokens": budget.reflection_activation_tokens,
            "reflection_target_tokens": budget.reflection_target_tokens,
            "reflection_body_tokens": budget.reflection_body_tokens,
        })
    }

    fn real_id(&self, label: &str) -> Option<&String> {
        self.source_ids.get(label)
    }

    fn evaluate(&self, effects: &Effects) -> Vec<Value> {
        let checks = self.case["checks"].as_array().cloned().unwrap_or_default();
        checks
            .iter()
            .map(|check| {
                let kind = check["kind"].as_str().unwrap_or("unknown");
                let severity = check["severity"].as_str().unwrap_or("protocol");
                let (ok, actual) = self.check(kind, check, effects);
                if severity == "semantic" {
                    // A keyword or substring match is evidence, never proof of
                    // understanding; the real output still needs review.
                    json!({
                        "kind": kind,
                        "severity": "semantic",
                        "status": "pending_review",
                        "ok": Value::Null,
                        "expected": check,
                        "evidence": actual,
                    })
                } else {
                    json!({
                        "kind": kind,
                        "severity": "protocol",
                        "status": if ok { "passed" } else { "failed" },
                        "expected": check,
                        "actual": actual,
                        "ok": ok,
                    })
                }
            })
            .collect()
    }

    fn check(&self, kind: &str, check: &Value, effects: &Effects) -> (bool, Value) {
        let markdown = effects.working_memory["markdown"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        match kind {
            "wm_version_at_least" => {
                let version = effects.working_memory["version"].as_u64().unwrap_or(0);
                let expected = check["value"].as_u64().unwrap_or(0);
                (version >= expected, json!(version))
            }
            "wm_fields" => {
                let count = markdown
                    .lines()
                    .filter(|line| line.trim_start().starts_with("- **") && line.contains("**:"))
                    .count();
                (
                    count == check["value"].as_u64().unwrap_or(0) as usize,
                    json!(count),
                )
            }
            "wm_field_equals" => {
                let field = check["field"].as_str().unwrap_or_default();
                let value = wm_field(&markdown, field);
                let expected = check["equals"].as_str().unwrap_or_default();
                (value == expected, json!(value))
            }
            "wm_field_contains" => {
                let field = check["field"].as_str().unwrap_or_default();
                let value = wm_field(&markdown, field);
                let needles = strings(check, "contains");
                let ok = needles.iter().all(|needle| value.contains(needle));
                (ok, json!({"field": field, "value": value}))
            }
            "wm_field_excludes" => {
                let field = check["field"].as_str().unwrap_or_default();
                let value = wm_field(&markdown, field);
                let needles = strings(check, "excludes");
                let ok = needles.iter().all(|needle| !value.contains(needle));
                (ok, json!({"field": field, "value": value}))
            }
            "wm_markdown_contains" => {
                let needles = strings(check, "contains");
                let ok = needles.iter().all(|needle| markdown.contains(needle));
                (ok, json!(markdown))
            }
            "wm_markdown_excludes" => {
                let needles = strings(check, "excludes");
                let ok = needles.iter().all(|needle| !markdown.contains(needle));
                (ok, json!(markdown))
            }
            "wm_unchanged_across_maintenance" => {
                let label = check["label"].as_str().unwrap_or_default();
                let snapshot = self.snapshots.get(label);
                let before = snapshot
                    .and_then(|value| value["markdown"].as_str())
                    .unwrap_or_default();
                (
                    snapshot.is_some() && before == markdown.as_str(),
                    json!({"snapshot": snapshot.cloned(), "final": markdown}),
                )
            }
            "sources_retained" => {
                let labels = strings(check, "ids");
                let missing: Vec<String> = labels
                    .iter()
                    .filter(|label| {
                        self.real_id(label.as_str())
                            .is_none_or(|id| !effects.sources.iter().any(|row| row["id"] == *id))
                    })
                    .map(|label| label.to_string())
                    .collect();
                (missing.is_empty(), json!({"missing": missing}))
            }
            "sources_deleted" => {
                let labels = strings(check, "ids");
                let mut missing = Vec::new();
                let mut present = Vec::new();
                for label in &labels {
                    match self.real_id(label.as_str()) {
                        None => missing.push(label.clone()),
                        Some(id) if effects.sources.iter().any(|row| row["id"] == *id) => {
                            present.push(label.clone())
                        }
                        Some(_) => {}
                    }
                }
                (
                    missing.is_empty() && present.is_empty(),
                    json!({"missing": missing, "still_present": present}),
                )
            }
            "source_state" => {
                let label = check["id"].as_str().unwrap_or_default();
                let expected = check["equals"].as_str().unwrap_or_default();
                let state = self
                    .real_id(label)
                    .and_then(|id| effects.sources.iter().find(|row| row["id"] == *id))
                    .and_then(|row| row["state"].as_str())
                    .unwrap_or_default();
                (state == expected, json!(state))
            }
            "source_heard_equals" => {
                let label = check["id"].as_str().unwrap_or_default();
                let expected = check["equals"].as_str().unwrap_or_default();
                let heard = self
                    .real_id(label)
                    .and_then(|id| effects.sources.iter().find(|row| row["id"] == *id))
                    .and_then(|row| row["heard"].as_str())
                    .unwrap_or_default();
                (heard == expected, json!(heard))
            }
            "segments_joined_equals" => {
                let label = check["id"].as_str().unwrap_or_default();
                let expected = check["equals"].as_str().unwrap_or_default();
                let joined = self
                    .real_id(label)
                    .map(|id| effects.segments_for(id))
                    .unwrap_or_default();
                (joined == expected, json!(joined))
            }
            "segments_absent_text" => {
                let label = check["id"].as_str().unwrap_or_default();
                let needle = check["text"].as_str().unwrap_or_default();
                match self.real_id(label) {
                    None => (false, json!({"missing": label})),
                    Some(id) => {
                        let joined = effects.segments_for(id);
                        (!joined.contains(needle), json!(joined))
                    }
                }
            }
            "segments_count_at_least" => {
                let label = check["id"].as_str().unwrap_or_default();
                let count = self
                    .real_id(label)
                    .map(|id| {
                        effects
                            .segments
                            .iter()
                            .filter(|row| row["source_id"] == *id)
                            .count()
                    })
                    .unwrap_or(0);
                (
                    count >= check["value"].as_u64().unwrap_or(0) as usize,
                    json!(count),
                )
            }
            "confirmed_is_spoken_prefix" => {
                let label = check["id"].as_str().unwrap_or_default();
                let turn = self
                    .turns
                    .iter()
                    .rev()
                    .find(|turn| turn.label.as_deref() == Some(label));
                let stored = self
                    .real_id(label)
                    .map(|id| effects.segments_for(id))
                    .unwrap_or_default();
                match turn {
                    Some(turn) => {
                        let prefix = turn
                            .confirmed
                            .iter()
                            .enumerate()
                            .all(|(index, (_, text))| turn.spoken.get(index) == Some(text));
                        let confirmed_text: String = turn
                            .confirmed
                            .iter()
                            .map(|(_, text)| text.as_str())
                            .collect();
                        (
                            prefix && confirmed_text == stored,
                            json!({
                                "spoken": turn.spoken,
                                "confirmed": turn.confirmed.iter().map(|(id, text)| json!({"playback_id": id, "text": text})).collect::<Vec<_>>(),
                                "stored": stored,
                            }),
                        )
                    }
                    None => (false, json!("no turn recorded for this label")),
                }
            }
            "epoch_changed" => (
                effects.epoch > self.epoch_start,
                json!({"start": self.epoch_start, "end": effects.epoch}),
            ),
            "epoch_unchanged" => (
                effects.epoch == self.epoch_start,
                json!({"start": self.epoch_start, "end": effects.epoch}),
            ),
            "tool_row_status" => {
                let tool = check["tool"].as_str().unwrap_or_default();
                let expected = check["equals"].as_str().unwrap_or_default();
                let statuses: Vec<_> = effects
                    .tools
                    .iter()
                    .filter(|row| row["tool"] == tool)
                    .filter_map(|row| row["outcome"].as_str())
                    .filter_map(|outcome| serde_json::from_str::<Value>(outcome).ok())
                    .filter_map(|outcome| outcome["status"].as_str().map(str::to_owned))
                    .collect();
                (
                    statuses.iter().any(|status| status == expected),
                    json!(statuses),
                )
            }
            "tool_row_count_at_least" => {
                let tool = check["tool"].as_str().unwrap_or_default();
                let count = effects
                    .tools
                    .iter()
                    .filter(|row| row["tool"] == tool)
                    .count();
                (
                    count >= check["value"].as_u64().unwrap_or(0) as usize,
                    json!(count),
                )
            }
            "tool_row_arguments_contain" => {
                let tool = check["tool"].as_str().unwrap_or_default();
                let expected = &check["contains"];
                let matched = effects
                    .tools
                    .iter()
                    .filter(|row| row["tool"] == tool)
                    .filter_map(|row| row["arguments"].as_str())
                    .filter_map(|arguments| serde_json::from_str::<Value>(arguments).ok())
                    .any(|arguments| subset(expected, &arguments));
                (
                    matched,
                    json!(
                        effects
                            .tools
                            .iter()
                            .filter(|row| row["tool"] == tool)
                            .collect::<Vec<_>>()
                    ),
                )
            }
            "synthetic_tool_calls" => {
                let name = check["name"].as_str().unwrap_or_default();
                let calls = self.shared.tool_calls.lock().expect("tool calls");
                let count = if name == "test_weather" {
                    calls.len()
                } else {
                    0
                };
                (
                    count == check["equals"].as_u64().unwrap_or(0) as usize,
                    json!(count),
                )
            }
            "no_audio_after_restart" => {
                (!self.audio_after_restart, json!(self.audio_after_restart))
            }
            "no_tool_replay_after_restart" => (!self.tool_replay, json!(self.tool_replay)),
            "forget_stale_epoch_rejected" => {
                (self.stale_epoch_rejected, json!(self.stale_epoch_rejected))
            }
            "persona_in_main_request" => {
                let expected = self.case["persona"].as_str().unwrap_or_default();
                let actual = self.counters.persona.lock().expect("persona").clone();
                (actual.as_deref() == Some(expected), json!(actual))
            }
            "persona_not_in_sources" => {
                let name = check["name"].as_str().unwrap_or_default();
                let hits: Vec<_> = effects
                    .sources
                    .iter()
                    .filter(|row| {
                        row["heard"]
                            .as_str()
                            .is_some_and(|heard| heard.contains(name))
                    })
                    .cloned()
                    .collect();
                (hits.is_empty(), json!(hits))
            }
            "reply_mentions" => {
                let needle = check["text"].as_str().unwrap_or_default();
                let hits: Vec<_> = self
                    .turns
                    .iter()
                    .flat_map(|turn| turn.spoken.iter())
                    .filter(|sentence| sentence.contains(needle))
                    .cloned()
                    .collect();
                (!hits.is_empty(), json!(hits))
            }
            "observations_active_nonempty" => (
                !effects.text.active_text.trim().is_empty(),
                json!(effects.text.active_text),
            ),
            "observations_cover_source" => {
                let label = check["id"].as_str().unwrap_or_default();
                let covered = self
                    .real_id(label)
                    .is_some_and(|id| effects.text.covers(id));
                (covered, json!(effects.text.ranges))
            }
            "observations_exclude_source" => {
                let label = check["id"].as_str().unwrap_or_default();
                match self.real_id(label) {
                    None => (false, json!({"missing": label})),
                    Some(id) => {
                        let covered = effects.text.covers(id);
                        (!covered, json!(effects.text.ranges))
                    }
                }
            }
            "observations_queue_empty" => (effects.text.queue == 0, json!(effects.text.queue)),
            "observations_snapshot_nonempty" => {
                let label = check["label"].as_str().unwrap_or_default();
                let snapshot = self.observation_snapshots.get(label);
                let ok = snapshot.is_some_and(|log| !log.active_text.trim().is_empty());
                (ok, json!(snapshot.map(TextLog::json)))
            }
            "observations_snapshot_covers" => {
                let label = check["label"].as_str().unwrap_or_default();
                let snapshot = self.observation_snapshots.get(label);
                let labels = strings(check, "ids");
                let missing: Vec<String> = labels
                    .iter()
                    .filter(|id| {
                        self.real_id(id.as_str())
                            .is_none_or(|real| !snapshot.is_some_and(|log| log.covers(real)))
                    })
                    .map(|id| id.to_string())
                    .collect();
                (
                    snapshot.is_some() && missing.is_empty(),
                    json!({"missing": missing, "snapshot": snapshot.map(TextLog::json)}),
                )
            }
            "observations_snapshot_excludes" => {
                let label = check["label"].as_str().unwrap_or_default();
                let snapshot = self.observation_snapshots.get(label);
                let labels = strings(check, "ids");
                let mut missing = Vec::new();
                let mut covered = Vec::new();
                for id in &labels {
                    match self.real_id(id.as_str()) {
                        None => missing.push(id.clone()),
                        Some(real) if snapshot.is_some_and(|log| log.covers(real)) => {
                            covered.push(id.clone())
                        }
                        Some(_) => {}
                    }
                }
                (
                    snapshot.is_some() && missing.is_empty() && covered.is_empty(),
                    json!({"missing": missing, "covered": covered}),
                )
            }
            "observations_snapshot_text_contains" => {
                let label = check["label"].as_str().unwrap_or_default();
                let needle = check["text"].as_str().unwrap_or_default();
                let text = self
                    .observation_snapshots
                    .get(label)
                    .map(|log| log.active_text.as_str())
                    .unwrap_or_default();
                (text.contains(needle), json!(text))
            }
            "observations_snapshot_text_excludes" => {
                let label = check["label"].as_str().unwrap_or_default();
                let needle = check["text"].as_str().unwrap_or_default();
                let text = self
                    .observation_snapshots
                    .get(label)
                    .map(|log| log.active_text.as_str())
                    .unwrap_or_default();
                (!text.contains(needle), json!(text))
            }
            "observation_phase_observed" => {
                let phase = check["phase"].as_str().unwrap_or_default();
                let dispatches = self
                    .counters
                    .summarize_dispatches
                    .lock()
                    .expect("maintenance dispatches")
                    .clone();
                let observed = dispatches.keys().any(|name| name.starts_with(phase));
                (observed, json!(dispatches))
            }
            "reflection_observed" => {
                let dispatches = self
                    .counters
                    .summarize_dispatches
                    .lock()
                    .expect("maintenance dispatches")
                    .clone();
                let reflected = dispatches.keys().any(|name| name.starts_with("reflection"));
                let levels = self.budget.compression_levels();
                (
                    reflected && !levels.is_empty(),
                    json!({"dispatches": dispatches, "levels": levels}),
                )
            }
            "reflection_recorded" => {
                let label = check["label"].as_str().unwrap_or_default();
                let snapshot = self.observation_snapshots.get(label);
                let recorded = snapshot
                    .is_some_and(|log| log.reflection_candidate || log.reflection_completed);
                (recorded, json!(snapshot.map(TextLog::json)))
            }
            "reflection_slots_cleared" => {
                let cleared =
                    !effects.text.reflection_candidate && !effects.text.reflection_completed;
                (
                    cleared,
                    json!({
                        "candidate": effects.text.reflection_candidate,
                        "completed_digest": effects.text.reflection_completed,
                    }),
                )
            }
            other => (false, json!(format!("unknown check kind {other}"))),
        }
    }
}

fn strings(check: &Value, key: &str) -> Vec<String> {
    check[key]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .map(str::to_owned)
        .collect()
}

fn wm_field(markdown: &str, field: &str) -> String {
    let marker = format!("- **{field}**:");
    let mut value: Option<String> = None;
    for line in markdown.lines() {
        let trimmed = line.trim_start();
        if let Some(rest) = trimmed.strip_prefix(&marker) {
            value = Some(rest.trim().to_string());
            continue;
        }
        let Some(current) = value.as_mut() else {
            continue;
        };
        // A Working Memory value may continue as an indented sub-bullet; keep
        // it so the check reads the stored value instead of only its first line.
        if line.starts_with(' ') || line.starts_with('\t') {
            if !current.is_empty() {
                current.push('\n');
            }
            current.push_str(trimmed);
        } else {
            break;
        }
    }
    value.unwrap_or_default()
}

fn subset(expected: &Value, actual: &Value) -> bool {
    match (expected, actual) {
        (Value::Object(expected), Value::Object(actual)) => expected
            .iter()
            .all(|(key, value)| actual.get(key).is_some_and(|actual| subset(value, actual))),
        (expected, actual) => expected == actual,
    }
}

/// The current text observation log: active blocks, their host-owned message
/// ranges, the prepared queue and the reflection candidate slot.
#[derive(Clone, Default)]
struct TextLog {
    blocks: Vec<Value>,
    ranges: Vec<Value>,
    /// Ranges of the prepared queue. They are durable evidence, but they are
    /// never active: activation is what moves a page into `blocks`.
    prepared: Vec<Value>,
    queue: usize,
    reflection_candidate: bool,
    reflection_completed: bool,
    active_text: String,
}

/// How often a wait rechecks readiness instead of sleeping until the next
/// notification. The callback notification fires before the queue commit, so a
/// pass can become durable without ever emitting a second notification.
const MAINTENANCE_RECHECK: Duration = Duration::from_millis(100);

/// Poll `ready` until it holds or `deadline` passes. `notified` is only a
/// wake-up hint; the bounded recheck is what makes a commit that lands after the
/// callback visible without waiting for a notification that will not come.
async fn wait_until<F, Fut>(
    deadline: tokio::time::Instant,
    mut ready: F,
    mut notified: impl FnMut() -> Fut,
) -> Result<bool, String>
where
    F: FnMut() -> Result<bool, String>,
    Fut: std::future::Future<Output = ()>,
{
    loop {
        if ready()? {
            return Ok(true);
        }
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Ok(false);
        }
        let _ = tokio::time::timeout(remaining.min(MAINTENANCE_RECHECK), notified()).await;
    }
}

/// Which of the required original sources are still missing. `active_only`
/// excludes prepared pages: they are durable evidence, never activation.
fn missing_sources(log: &TextLog, required: &[(String, String)], active_only: bool) -> Vec<String> {
    required
        .iter()
        .filter(|(_, id)| {
            if active_only {
                !log.covers(id)
            } else {
                !log.covers(id) && !log.covers_prepared(id)
            }
        })
        .map(|(label, _)| label.clone())
        .collect()
}

impl TextLog {
    fn covers(&self, source_id: &str) -> bool {
        self.ranges
            .iter()
            .any(|range| range["source_id"] == source_id)
    }

    fn covers_prepared(&self, source_id: &str) -> bool {
        self.prepared
            .iter()
            .any(|range| range["source_id"] == source_id)
    }

    fn prepared_labels(&self) -> Vec<String> {
        self.prepared
            .iter()
            .filter_map(|range| range["source_id"].as_str().map(str::to_owned))
            .collect()
    }

    fn json(&self) -> Value {
        json!({
            "blocks": self.blocks,
            "ranges": self.ranges,
            "prepared_ranges": self.prepared,
            "queue": self.queue,
            "reflection_candidate": self.reflection_candidate,
            "reflection_completed": self.reflection_completed,
            "active_text": self.active_text,
        })
    }
}

fn text_log(dir: &Path) -> Result<TextLog, String> {
    let path = dir.join("memory.sqlite3");
    let conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|error| format!("open {}: {error}", path.display()))?;
    conn.busy_timeout(Duration::from_secs(5))
        .map_err(|error| format!("busy timeout: {error}"))?;
    let has_table = |name: &str| -> Result<bool, String> {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name=?1)",
            rusqlite::params![name],
            |row| row.get(0),
        )
        .map_err(|error| format!("check table {name}: {error}"))
    };
    let mut log = TextLog::default();
    if !has_table("observation_text_blocks")? {
        return Ok(log);
    }
    {
        let mut statement = conn
            .prepare("SELECT id, text, current_task, suggested_response FROM observation_text_blocks ORDER BY id")
            .map_err(|error| format!("prepare text blocks: {error}"))?;
        let rows = statement
            .query_map([], |row| {
                Ok(json!({
                    "id": row.get::<_, i64>(0)?,
                    "text": row.get::<_, String>(1)?,
                    "current_task": row.get::<_, Option<String>>(2)?,
                    "suggested_response": row.get::<_, Option<String>>(3)?,
                }))
            })
            .map_err(|error| format!("query text blocks: {error}"))?;
        for row in rows {
            log.blocks
                .push(row.map_err(|error| format!("text block row: {error}"))?);
        }
    }
    log.active_text = log
        .blocks
        .iter()
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n");
    {
        let mut statement = conn
            .prepare("SELECT block_id, source_id, message_id, part_index, char_start, char_end FROM observation_text_ranges ORDER BY block_id, position")
            .map_err(|error| format!("prepare text ranges: {error}"))?;
        let rows = statement
            .query_map([], |row| {
                Ok(json!({
                    "block_id": row.get::<_, i64>(0)?,
                    "source_id": row.get::<_, String>(1)?,
                    "message_id": row.get::<_, String>(2)?,
                    "part_index": row.get::<_, i64>(3)?,
                    "char_start": row.get::<_, i64>(4)?,
                    "char_end": row.get::<_, i64>(5)?,
                }))
            })
            .map_err(|error| format!("query text ranges: {error}"))?;
        for row in rows {
            log.ranges
                .push(row.map_err(|error| format!("text range row: {error}"))?);
        }
    }
    if has_table("observation_text_queue")? {
        log.queue = conn
            .query_row("SELECT COUNT(*) FROM observation_text_queue", [], |row| {
                row.get::<_, i64>(0)
            })
            .map_err(|error| format!("count text queue: {error}"))? as usize;
        let mut statement = conn
            .prepare("SELECT ranges FROM observation_text_queue ORDER BY id")
            .map_err(|error| format!("prepare text queue ranges: {error}"))?;
        let rows = statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(|error| format!("query text queue ranges: {error}"))?;
        for row in rows {
            let encoded = row.map_err(|error| format!("text queue ranges row: {error}"))?;
            let ranges: Vec<Value> = serde_json::from_str(&encoded).unwrap_or_default();
            for range in ranges {
                log.prepared.push(json!({
                    "source_id": range["source_id"],
                    "message_id": range["message_id"],
                }));
            }
        }
    }
    if has_table("observation_text_reflection")? {
        log.reflection_candidate = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM observation_text_reflection WHERE id=1)",
                [],
                |row| row.get(0),
            )
            .map_err(|error| format!("check reflection candidate: {error}"))?;
        log.reflection_completed = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM observation_text_reflection WHERE id=2)",
                [],
                |row| row.get(0),
            )
            .map_err(|error| format!("check reflection state: {error}"))?;
    }
    Ok(log)
}

/// The temporary store as read after the session closed.
struct Effects {
    epoch: u64,
    working_memory: Value,
    sources: Vec<Value>,
    segments: Vec<Value>,
    tools: Vec<Value>,
    text: TextLog,
    legacy_observations: Vec<Value>,
}

impl Effects {
    fn empty() -> Self {
        Self {
            epoch: 0,
            working_memory: json!({}),
            sources: Vec::new(),
            segments: Vec::new(),
            tools: Vec::new(),
            text: TextLog::default(),
            legacy_observations: Vec::new(),
        }
    }

    fn segments_for(&self, source_id: &str) -> String {
        self.segments
            .iter()
            .filter(|row| row["source_id"] == source_id)
            .filter_map(|row| row["text"].as_str())
            .collect()
    }

    fn json(&self) -> Value {
        json!({
            "epoch": self.epoch,
            "working_memory": self.working_memory,
            "sources": self.sources,
            "segments": self.segments,
            "tools": self.tools,
            "text": self.text.json(),
            "legacy_observations": self.legacy_observations,
        })
    }
}

fn effects(dir: &Path) -> Result<Effects, String> {
    let path = dir.join("memory.sqlite3");
    let conn = Connection::open_with_flags(&path, OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(|error| format!("open {}: {error}", path.display()))?;
    let epoch: i64 = conn
        .query_row("SELECT value FROM meta WHERE key='generation'", [], |row| {
            row.get(0)
        })
        .optional()
        .map_err(|error| format!("read epoch: {error}"))?
        .unwrap_or(0);
    let body: String = conn
        .query_row(
            "SELECT body FROM texts WHERE name='working_memory'",
            [],
            |row| row.get(0),
        )
        .map_err(|error| format!("read working memory: {error}"))?;
    let working_memory: Value =
        serde_json::from_str(&body).map_err(|error| format!("parse working memory: {error}"))?;

    let mut sources = Vec::new();
    {
        let mut statement = conn
            .prepare(
                "SELECT id, position, at_ms, heard, revision, state FROM sources ORDER BY position",
            )
            .map_err(|error| format!("prepare sources: {error}"))?;
        let rows = statement
            .query_map([], |row| {
                Ok(json!({
                    "id": row.get::<_, String>(0)?,
                    "position": row.get::<_, i64>(1)?,
                    "at_ms": row.get::<_, i64>(2)?,
                    "heard": row.get::<_, String>(3)?,
                    "revision": row.get::<_, i64>(4)?,
                    "state": row.get::<_, String>(5)?,
                }))
            })
            .map_err(|error| format!("query sources: {error}"))?;
        for row in rows {
            sources.push(row.map_err(|error| format!("source row: {error}"))?);
        }
    }

    let mut segments = Vec::new();
    {
        let mut statement = conn
            .prepare("SELECT source_id, position, playback_id, text, at_ms FROM segments ORDER BY source_id, position")
            .map_err(|error| format!("prepare segments: {error}"))?;
        let rows = statement
            .query_map([], |row| {
                Ok(json!({
                    "source_id": row.get::<_, String>(0)?,
                    "position": row.get::<_, i64>(1)?,
                    "playback_id": row.get::<_, Option<i64>>(2)?,
                    "text": row.get::<_, String>(3)?,
                    "at_ms": row.get::<_, i64>(4)?,
                }))
            })
            .map_err(|error| format!("query segments: {error}"))?;
        for row in rows {
            segments.push(row.map_err(|error| format!("segment row: {error}"))?);
        }
    }

    let mut legacy_observations = Vec::new();
    {
        let mut statement = conn
            .prepare("SELECT id, archived, position, text, kind, at_ms FROM observations ORDER BY position")
            .map_err(|error| format!("prepare legacy observations: {error}"))?;
        let rows = statement
            .query_map([], |row| {
                Ok(json!({
                    "id": row.get::<_, String>(0)?,
                    "archived": row.get::<_, i64>(1)?,
                    "position": row.get::<_, i64>(2)?,
                    "text": row.get::<_, String>(3)?,
                    "kind": row.get::<_, String>(4)?,
                    "at_ms": row.get::<_, i64>(5)?,
                }))
            })
            .map_err(|error| format!("query legacy observations: {error}"))?;
        for row in rows {
            legacy_observations
                .push(row.map_err(|error| format!("legacy observation row: {error}"))?);
        }
    }

    let mut tools = Vec::new();
    let has_tools: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='history_tools')",
            [],
            |row| row.get(0),
        )
        .map_err(|error| format!("check tool history: {error}"))?;
    if has_tools {
        let mut statement = conn
            .prepare("SELECT source_id, run, call_id, tool, arguments, outcome FROM history_tools ORDER BY source_id, run, request_sequence")
            .map_err(|error| format!("prepare tool history: {error}"))?;
        let rows = statement
            .query_map([], |row| {
                Ok(json!({
                    "source_id": row.get::<_, String>(0)?,
                    "run": row.get::<_, i64>(1)?,
                    "call_id": row.get::<_, String>(2)?,
                    "tool": row.get::<_, String>(3)?,
                    "arguments": row.get::<_, String>(4)?,
                    "outcome": row.get::<_, Option<String>>(5)?,
                }))
            })
            .map_err(|error| format!("query tool history: {error}"))?;
        for row in rows {
            tools.push(row.map_err(|error| format!("tool row: {error}"))?);
        }
    }

    Ok(Effects {
        epoch: u64::try_from(epoch).unwrap_or(0),
        working_memory,
        sources,
        segments,
        tools,
        text: text_log(dir)?,
        legacy_observations,
    })
}

fn load_fixture(path: &Path) -> Result<Value, String> {
    let text = std::fs::read_to_string(path)
        .map_err(|error| format!("read fixture {}: {error}", path.display()))?;
    serde_json::from_str(&text)
        .map_err(|error| format!("parse fixture {}: {error}", path.display()))
}

/// Offline shape validation. No provider, no environment, no network.
fn validate(document: &Value) -> Result<(), String> {
    if document["schema_version"].as_u64() != Some(1) {
        return Err("schema_version must be 1".into());
    }
    if document["synthetic_only"].as_bool() != Some(true) {
        return Err("synthetic_only must be true".into());
    }
    // The scenario clock is part of the sample, not a host setting: a changed
    // timestamp would silently re-date every stored source and prompt.
    let scenario = Scenario::parse(document)?;
    if scenario.local_time != SCENARIO_LOCAL_TIME {
        return Err(format!(
            "scenario_time must format as {SCENARIO_LOCAL_TIME:?}, got {:?}",
            scenario.local_time
        ));
    }
    let cases = document["cases"]
        .as_array()
        .filter(|cases| !cases.is_empty())
        .ok_or("cases must be a non-empty array")?;
    let mut seen = std::collections::BTreeSet::new();
    let mut semantic = 0usize;
    for case in cases {
        let id = case["id"].as_str().ok_or("case id must be a string")?;
        if !id.chars().all(|character| {
            character.is_ascii_lowercase() || character.is_ascii_digit() || character == '-'
        }) || id.starts_with('-')
            || id.ends_with('-')
            || id.contains("--")
        {
            return Err(format!("case id {id} is not kebab-case"));
        }
        if !seen.insert(id.to_string()) {
            return Err(format!("duplicate case id {id}"));
        }
        let steps = case["steps"]
            .as_array()
            .filter(|steps| !steps.is_empty())
            .ok_or_else(|| format!("{id}: steps must be a non-empty array"))?;
        let mut inputs = std::collections::BTreeSet::new();
        let mut forgot = Vec::new();
        let mut saw_reply = false;
        for step in steps {
            let kind = step["kind"]
                .as_str()
                .ok_or_else(|| format!("{id}: step kind"))?;
            match kind {
                "final_input" => {
                    let label = step["id"]
                        .as_str()
                        .ok_or_else(|| format!("{id}: final_input id"))?;
                    if !step["text"]
                        .as_str()
                        .is_some_and(|text| !text.trim().is_empty())
                    {
                        return Err(format!("{id}: final_input text"));
                    }
                    if !inputs.insert(label.to_string()) {
                        return Err(format!("{id}: duplicate final_input id {label}"));
                    }
                }
                "reply" => {
                    if !matches!(step["confirm"].as_str(), Some("all" | "first" | "none")) {
                        return Err(format!("{id}: reply confirm"));
                    }
                    saw_reply = true;
                }
                "wait_maintenance" => {
                    if !matches!(step["phase"].as_str(), Some("observation" | "reflection")) {
                        return Err(format!("{id}: wait_maintenance phase"));
                    }
                    if step["label"].as_str().is_none() {
                        return Err(format!("{id}: wait_maintenance label"));
                    }
                    if !saw_reply {
                        return Err(format!("{id}: wait_maintenance before any reply"));
                    }
                    if let Some(consumer) = step.get("consumer_input") {
                        let text = consumer
                            .as_str()
                            .filter(|text| !text.trim().is_empty())
                            .ok_or_else(|| {
                                format!("{id}: consumer_input must be a non-empty string")
                            })?;
                        if step["phase"].as_str() != Some("observation") {
                            return Err(format!(
                                "{id}: consumer_input is only valid on an observation wait"
                            ));
                        }
                        // The consumer turn only supplies the raw text that
                        // activates the prepared page; below the retained budget
                        // it could never activate anything.
                        let budget = memory_budget(document, case)
                            .map_err(|error| format!("{id}: {error}"))?;
                        let tokens = server::context::estimate_tokens(text);
                        if tokens <= budget.retained_raw_tokens + 1 {
                            return Err(format!(
                                "{id}: consumer_input carries {tokens} tokens; activation needs more than retained_raw_tokens+1={}",
                                budget.retained_raw_tokens + 1
                            ));
                        }
                    }
                }
                "snapshot_working_memory" => {
                    if step["label"].as_str().is_none() {
                        return Err(format!("{id}: snapshot label"));
                    }
                }
                "forget" => {
                    let replacement = step["replacement_markdown"]
                        .as_str()
                        .ok_or_else(|| format!("{id}: forget replacement_markdown"))?;
                    for field in [
                        "First Name",
                        "Last Name",
                        "Location",
                        "Occupation",
                        "Interests",
                        "Goals",
                        "Events",
                        "Facts",
                        "Projects",
                    ] {
                        if !replacement.contains(&format!("- **{field}**:")) {
                            return Err(format!("{id}: forget replacement is missing {field}"));
                        }
                    }
                    if replacement.contains("$working_memory@") {
                        return Err(format!("{id}: forget replacement must be literal Markdown"));
                    }
                    for label in step["source_ids"]
                        .as_array()
                        .ok_or_else(|| format!("{id}: forget source_ids"))?
                    {
                        forgot.push(
                            label
                                .as_str()
                                .ok_or_else(|| format!("{id}: forget source id"))?
                                .to_string(),
                        );
                    }
                }
                "interrupted" | "restart" => {}
                other => return Err(format!("{id}: unknown step kind {other}")),
            }
        }
        for label in &forgot {
            if !inputs.contains(label) {
                return Err(format!("{id}: forget names undeclared source {label}"));
            }
        }
        let checks = case["checks"]
            .as_array()
            .filter(|checks| !checks.is_empty())
            .ok_or_else(|| format!("{id}: checks must be a non-empty array"))?;
        for check in checks {
            let kind = check["kind"]
                .as_str()
                .ok_or_else(|| format!("{id}: check kind"))?;
            if !matches!(check["severity"].as_str(), Some("protocol" | "semantic")) {
                return Err(format!("{id}: check severity"));
            }
            if !matches!(
                kind,
                "wm_version_at_least"
                    | "wm_fields"
                    | "wm_field_equals"
                    | "wm_field_contains"
                    | "wm_field_excludes"
                    | "wm_markdown_contains"
                    | "wm_markdown_excludes"
                    | "wm_unchanged_across_maintenance"
                    | "sources_retained"
                    | "sources_deleted"
                    | "source_state"
                    | "source_heard_equals"
                    | "segments_joined_equals"
                    | "segments_absent_text"
                    | "segments_count_at_least"
                    | "confirmed_is_spoken_prefix"
                    | "epoch_changed"
                    | "epoch_unchanged"
                    | "tool_row_status"
                    | "tool_row_count_at_least"
                    | "tool_row_arguments_contain"
                    | "synthetic_tool_calls"
                    | "no_audio_after_restart"
                    | "no_tool_replay_after_restart"
                    | "forget_stale_epoch_rejected"
                    | "persona_in_main_request"
                    | "persona_not_in_sources"
                    | "reply_mentions"
                    | "observations_active_nonempty"
                    | "observations_cover_source"
                    | "observations_exclude_source"
                    | "observations_queue_empty"
                    | "observations_snapshot_nonempty"
                    | "observations_snapshot_covers"
                    | "observations_snapshot_excludes"
                    | "observations_snapshot_text_contains"
                    | "observations_snapshot_text_excludes"
                    | "observation_phase_observed"
                    | "reflection_observed"
                    | "reflection_recorded"
                    | "reflection_slots_cleared"
            ) {
                return Err(format!("{id}: unknown check kind {kind}"));
            }
        }
        semantic += case["semantic_unverified"].as_array().map_or(0, Vec::len);
        // The fixture override must be a budget production startup accepts.
        let budget = memory_budget(document, case).map_err(|error| format!("{id}: {error}"))?;
        budget
            .validate()
            .map_err(|error| format!("{id}: {error}"))?;
    }
    // The declared plan is an estimate, not enforcement: `--run` warns when it
    // exceeds the cap and the transport still refuses each attempt above it.
    // Strict validation (`--validate-only`) is where the estimate is enforced.
    let cap = document["limits"]["default_max_provider_attempts"]
        .as_u64()
        .unwrap_or(120) as usize;
    if cap > 120 {
        return Err("default_max_provider_attempts must not exceed 120".into());
    }
    let serialized = document.to_string();
    for needle in [
        "sk-",
        "Bearer ",
        "AKIA",
        "ghp_",
        "api_key=",
        "URSA_DATA_DIR=",
        "URSA_MCP_",
    ] {
        if serialized.contains(needle) {
            return Err(format!(
                "fixture contains a credential or production setting: {needle}"
            ));
        }
    }
    if serialized.contains("/home/") || serialized.contains(".env") {
        return Err("fixture names a production path".into());
    }
    if semantic == 0 {
        return Err("fixture must keep semantic items pending".into());
    }
    Ok(())
}

fn fixture_path() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mastra-memory-live.json")
}

/// Declared requests x adapter retry bounds. This is an estimate, never
/// enforcement: the transport reserves the real cap before every send.
fn declared_estimate(document: &Value) -> Result<usize, String> {
    let mut estimate = 0usize;
    for case in document["cases"]
        .as_array()
        .ok_or("cases must be an array")?
    {
        let id = case["id"].as_str().unwrap_or("unknown");
        let plan = &case["static_plan"];
        let count = |key: &str| -> Result<usize, String> {
            plan[key]
                .as_u64()
                .and_then(|value| usize::try_from(value).ok())
                .ok_or_else(|| format!("{id}: static_plan.{key}"))
        };
        estimate += count("main_requests")? * 3
            + (count("maintenance_requests")? + count("reflection_requests")?) * 9;
    }
    Ok(estimate)
}

#[test]
fn validate_cases() {
    let document = load_fixture(&fixture_path()).expect("fixture");
    validate(&document).expect("fixture shape");
    let cap = document["limits"]["default_max_provider_attempts"]
        .as_u64()
        .expect("declared cap");
    assert_eq!(cap, 120, "the enforced cap stays 120");
    let estimate = declared_estimate(&document).expect("declared plan");
    assert_eq!(
        estimate, 189,
        "the declared plan includes the five consumer turns and the status turn"
    );
    assert!(
        estimate > cap as usize,
        "the worst-case estimate exceeds the enforced cap; --validate-only rejects it and --run warns"
    );
    let mut grown = document.clone();
    grown["cases"][0]["static_plan"]["main_requests"] = json!(200);
    assert!(
        declared_estimate(&grown).expect("grown plan") > 120,
        "a grown plan is still detectable"
    );
    let cases = document["cases"].as_array().expect("cases");
    assert_eq!(cases.len(), 8, "the fixed sample set has eight cases");
    let semantic: usize = cases
        .iter()
        .map(|case| case["semantic_unverified"].as_array().map_or(0, Vec::len))
        .sum();
    assert_eq!(
        semantic, 24,
        "every case keeps three semantic items pending"
    );
    for case in cases {
        let steps = case["steps"].as_array().expect("steps");
        for (index, step) in steps.iter().enumerate() {
            if step["kind"] == "reply" && step["confirm"] != "all" {
                let interrupted = steps
                    .iter()
                    .skip(index + 1)
                    .take(2)
                    .any(|candidate| candidate["kind"] == "interrupted");
                assert!(
                    interrupted,
                    "{}: an unconfirmed reply must be interrupted before the next input",
                    case["id"]
                );
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "calls the provider configured through URSA_MEMORY_EVAL_* settings"]
async fn run_cases() {
    let eval = EvalConfig::from_env().expect("isolated URSA_MEMORY_EVAL_* configuration");
    let document = load_fixture(&eval.cases).expect("fixture");
    validate(&document).expect("fixture shape");
    let estimate = declared_estimate(&document).expect("declared plan");
    if estimate > eval.max_attempts {
        eprintln!(
            "MEMORY_LIVE warning: declared-plan estimate {estimate} exceeds the enforced cap {}; attempts above the cap are refused",
            eval.max_attempts
        );
    }
    let events = Measurements::default();
    tracing::subscriber::set_global_default(tracing_subscriber::registry().with(events.clone()))
        .expect("tracing subscriber");
    let budget = Arc::new(Budget::new(eval.max_attempts, eval.case_max));
    let mut output = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&eval.output)
        .expect("evaluation output must be a fresh file");
    let cases = document["cases"].as_array().expect("cases");
    for case in cases {
        let id = case["id"].as_str().expect("case id");
        if let Some(only) = &eval.only_case
            && only != id
        {
            continue;
        }
        budget.begin_case();
        let offset = events.len();
        let semantic = case["semantic_unverified"].clone();
        let counters = Arc::new(Counters::default());
        let case = Case::new(
            &eval,
            Arc::clone(&budget),
            events.clone(),
            offset,
            Arc::clone(&counters),
            case.clone(),
            &document,
        )
        .expect("case setup");
        let temp_dir = case.dir_path();
        let result = std::panic::AssertUnwindSafe(case.run())
            .catch_unwind()
            .await;
        let record = match result {
            Ok(record) => record,
            Err(panic) => {
                let message = panic
                    .downcast_ref::<&str>()
                    .map(|value| (*value).to_string())
                    .or_else(|| panic.downcast_ref::<String>().cloned())
                    .unwrap_or_else(|| "case panicked".to_string());
                let panic_events = events.slice(offset);
                let dispatches_total = panic_events
                    .iter()
                    .filter(|event| event["event"] == "model_dispatch")
                    .count();
                // A case panic must still leave a record even if it poisoned one
                // of the accounting locks.
                let calls = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    budget.json(&counters, dispatches_total)
                }))
                .unwrap_or_else(|_| json!({"error": "accounting state unavailable after panic"}));
                json!({
                    "case": id,
                    "ok": false,
                    "protocol_ok": false,
                    "semantic_pending": semantic,
                    "calls": calls,
                    "usage": usage(&panic_events),
                    "checks": [],
                    "errors": [format!("panic: {}", redact(&message, &eval.api_key))],
                    "error": format!("panic: {}", redact(&message, &eval.api_key)),
                    "temp_dir": temp_dir.display().to_string(),
                })
            }
        };
        writeln!(output, "{record}").expect("write evaluation record");
        output.flush().expect("flush evaluation record");
        println!(
            "MEMORY_LIVE case={} protocol_ok={} attempts={}",
            record["case"], record["protocol_ok"], record["calls"]["total_provider_attempts"]
        );
    }
}

/// Local unit regressions for the accounting, attribution and cap seams.
/// Run by `cargo test -p server --bin server cloud::tests::memory_live`.
#[cfg(test)]
mod unit {
    use super::*;
    use rig::completion::{CompletionRequest, Message};

    #[tokio::test]
    async fn case_starts_bound_before_the_first_scripted_step() {
        let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/mastra-memory-live.json");
        let document = load_fixture(&fixture).expect("fixture");
        let mut scripted = document["cases"][0].clone();
        scripted["steps"] = json!([]);
        scripted["checks"] = json!([]);
        let eval = EvalConfig {
            provider: "offline-startup-test".into(),
            base_url: "http://127.0.0.1:9".into(),
            model: "deepseek-v4.1-flash".into(),
            api_key: "synthetic-not-a-credential".into(),
            cases: fixture,
            output: std::env::temp_dir().join("ursa-memory-live-unused-records.jsonl"),
            max_attempts: 1,
            case_max: 1,
            http_timeout: Duration::from_secs(1),
            max_retries: 0,
            turn_timeout: Duration::from_secs(1),
            maintenance_timeout: Duration::from_secs(1),
            only_case: None,
        };
        let budget = Arc::new(Budget::new(1, 1));
        budget.begin_case();
        let case = Case::new(
            &eval,
            budget,
            Measurements::default(),
            0,
            Arc::new(Counters::default()),
            scripted,
            &document,
        )
        .expect("case setup");
        let record = case.run().await;
        assert_eq!(
            record["protocol_ok"], true,
            "startup must initialize the real temporary store before script execution: {}",
            record["errors"]
        );
        assert_eq!(record["calls"]["total_provider_attempts"], 0);
        assert_eq!(
            record["calls"]["cumulative_provider_attempts"], 0,
            "the cumulative global snapshot is reported next to the per-case delta"
        );
    }

    fn offline_eval(fixture: PathBuf, api_key: &str) -> EvalConfig {
        EvalConfig {
            provider: "offline-startup-test".into(),
            base_url: "http://127.0.0.1:9".into(),
            model: "deepseek-v4.1-flash".into(),
            api_key: api_key.into(),
            cases: fixture,
            output: std::env::temp_dir().join("ursa-memory-live-unused-records.jsonl"),
            max_attempts: 8,
            case_max: 8,
            http_timeout: Duration::from_secs(1),
            max_retries: 0,
            turn_timeout: Duration::from_secs(2),
            maintenance_timeout: Duration::from_secs(2),
            only_case: None,
        }
    }

    async fn run_offline(eval: &EvalConfig, document: &Value, case: Value) -> Value {
        let budget = Arc::new(Budget::new(eval.max_attempts, eval.case_max));
        budget.begin_case();
        let case = Case::new(
            eval,
            budget,
            Measurements::default(),
            0,
            Arc::new(Counters::default()),
            case,
            document,
        )
        .expect("case setup");
        case.run().await
    }

    fn discard(record: &Value) {
        if let Some(dir) = record["temp_dir"].as_str() {
            let _ = std::fs::remove_dir_all(dir);
        }
    }

    fn one_turn_case(document: &Value) -> Value {
        let mut scripted = document["cases"][0].clone();
        scripted["steps"] = json!([
            {"kind": "final_input", "id": "heard-p1", "text": "我叫小林，你叫什么名字？"},
            {"kind": "reply", "confirm": "none"}
        ]);
        scripted["checks"] = json!([]);
        scripted
    }

    #[tokio::test]
    async fn scenario_clock_pins_prompt_and_source_time() {
        let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/mastra-memory-live.json");
        let document = load_fixture(&fixture).expect("fixture");
        let scenario = Scenario::parse(&document).expect("scenario clock");
        assert_eq!(scenario.local_time, SCENARIO_LOCAL_TIME);
        let eval = offline_eval(fixture, "synthetic-not-a-credential");
        let record = run_offline(&eval, &document, one_turn_case(&document)).await;
        let at_ms = record["effects"]["sources"][0]["at_ms"]
            .as_u64()
            .expect("the turn stores its source time");
        assert_eq!(
            at_ms, scenario.epoch_ms,
            "the stored source time must come from the injected scenario clock, not the host clock"
        );
        assert_eq!(record["clock"]["local_time"], SCENARIO_LOCAL_TIME);
        assert_ne!(
            record["clock"]["prompt_canonical_blake3"], record["clock"]["prompt_case_blake3"],
            "the prompt actually used is the per-case copy, not the canonical file"
        );
        let dir = record["temp_dir"]
            .as_str()
            .expect("a failed case keeps its directory");
        let case_prompt = std::fs::read_to_string(Path::new(dir).join("developer-prompt.md"))
            .expect("the case prompt copy exists");
        let canonical = std::fs::read_to_string(crate::cloud::prompts::default_path())
            .expect("canonical prompt");
        assert_eq!(
            case_prompt,
            canonical.replace("{{local_time}}", SCENARIO_LOCAL_TIME),
            "only the local-time literal may differ from the canonical prompt"
        );
        assert!(!case_prompt.contains("{{local_time}}"));
        discard(&record);
    }

    /// A local provider that answers every request with a non-retryable 400, so
    /// a maintenance callback returns `Err` immediately instead of walking the
    /// transient retry ladder. No network leaves the machine.
    async fn invalid_request_provider() -> (String, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("synthetic provider");
        let address = listener.local_addr().expect("synthetic provider address");
        let task = tokio::spawn(async move {
            loop {
                let Ok((mut socket, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut request = vec![0u8; 16 * 1024];
                    let _ = socket.read(&mut request).await;
                    let body = r#"{"error":{"message":"synthetic invalid request","type":"invalid_request_error"}}"#;
                    let response = format!(
                        "HTTP/1.1 400 Bad Request\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = socket.write_all(response.as_bytes()).await;
                    let _ = socket.shutdown().await;
                });
            }
        });
        (format!("http://{address}"), task)
    }

    #[tokio::test]
    async fn maintenance_failure_is_recorded_and_key_redacted() {
        let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/mastra-memory-live.json");
        let document = load_fixture(&fixture).expect("fixture");
        let key = "sk-eval-CANARY-0123456789abcdef";
        let (base_url, provider) = invalid_request_provider().await;
        let mut eval = offline_eval(fixture, key);
        eval.base_url = base_url;
        let record = run_offline(&eval, &document, one_turn_case(&document)).await;
        provider.abort();
        let errors = record["maintenance_errors"]
            .as_array()
            .expect("maintenance errors are evidence");
        assert!(
            !errors.is_empty(),
            "a maintenance callback that returned Err must be recorded, not only counted: {}",
            record["errors"]
        );
        assert!(
            record["last_maintenance_error"].is_string(),
            "a failed wait must be able to name the last maintenance error"
        );
        assert!(
            record["calls"]["maintenance_completed"]
                .as_u64()
                .unwrap_or(0)
                >= 1,
            "the callback counter alone is not success evidence"
        );
        assert!(
            !record.to_string().contains(key),
            "the provider key must never reach the evidence record"
        );
        discard(&record);
    }

    #[test]
    fn prepared_ranges_never_count_as_active() {
        let log = TextLog {
            ranges: vec![json!({"source_id": "source-1", "message_id": "source-1:user"})],
            prepared: vec![json!({"source_id": "source-2", "message_id": "source-2:user"})],
            queue: 1,
            ..TextLog::default()
        };
        assert!(log.covers_prepared("source-2"));
        assert!(
            !log.covers("source-2"),
            "a prepared page is durable evidence, never active evidence"
        );
        assert_eq!(log.prepared_labels(), vec!["source-2".to_string()]);
    }

    #[test]
    fn source_readiness_requires_every_original_source() {
        let log = TextLog {
            ranges: vec![json!({"source_id": "source-1"})],
            prepared: vec![json!({"source_id": "source-2"})],
            queue: 1,
            ..TextLog::default()
        };
        let required = vec![
            ("heard-1".to_string(), "source-1".to_string()),
            ("heard-2".to_string(), "source-2".to_string()),
        ];
        assert!(
            missing_sources(&log, &required, false).is_empty(),
            "active plus prepared is enough to start the consumer turn"
        );
        assert_eq!(
            missing_sources(&log, &required, true),
            vec!["heard-2".to_string()],
            "the snapshot may only be taken once every original source is active"
        );
    }

    #[test]
    fn consumer_input_must_exceed_the_retained_budget() {
        let fixture = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/mastra-memory-live.json");
        let document = load_fixture(&fixture).expect("fixture");
        let mut seen = 0usize;
        for case in document["cases"].as_array().expect("cases") {
            let budget = memory_budget(&document, case).expect("budget");
            for step in case["steps"].as_array().expect("steps") {
                if let Some(text) = step["consumer_input"].as_str() {
                    seen += 1;
                    assert!(
                        server::context::estimate_tokens(text) > budget.retained_raw_tokens + 1,
                        "{}: the consumer turn must carry more than retained_raw_tokens+1",
                        case["id"]
                    );
                }
            }
        }
        assert!(seen > 0, "the fixture declares at least one consumer turn");
    }

    #[test]
    fn wm_field_keeps_indented_continuation_lines() {
        let markdown =
            "# User Information\n- **Events**:\n  - 11月13日下午3点20分的火车\n- **Facts**:\n";
        assert_eq!(wm_field(markdown, "Events"), "- 11月13日下午3点20分的火车");
        assert_eq!(wm_field(markdown, "Facts"), "");
        assert_eq!(
            wm_field("- **Facts**: 不加糖\n- **Events**:\n", "Facts"),
            "不加糖"
        );
    }

    #[test]
    fn redact_removes_the_eval_key() {
        let key = "sk-eval-CANARY-0123456789abcdef";
        let text = format!("provider rejected Bearer {key} for key {key}");
        let redacted = redact(&text, key);
        assert!(!redacted.contains(key));
        assert!(redacted.contains("[redacted]"));
    }

    #[tokio::test]
    async fn wait_rechecks_after_the_callback_without_a_second_notification() {
        let polls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&polls);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        let started = Instant::now();
        let ready = move || {
            // The callback already fired; the queue commit lands after two rechecks.
            Ok(counted.fetch_add(1, Ordering::SeqCst) >= 2)
        };
        let notified = || std::future::pending::<()>();
        let ready_now = wait_until(deadline, ready, notified)
            .await
            .expect("readiness check");
        let elapsed = started.elapsed();
        assert!(ready_now, "the durable state must be observed");
        assert!(
            elapsed < Duration::from_secs(1),
            "a callback that becomes durable without a second notification must be rechecked, not waited on: {elapsed:?}"
        );
        assert!(polls.load(Ordering::SeqCst) >= 3);
    }

    fn maintenance_body(phase: &str, level: Option<u64>) -> Body {
        let envelope = json!({
            "previous_and_sources": {
                "phase": phase,
                "compression_level": level,
            }
        });
        let body = json!({
            "messages": [{"role": "user", "content": envelope.to_string()}]
        });
        Body::Bytes(serde_json::to_vec(&body).expect("request body"))
    }

    #[test]
    fn classify_keeps_the_main_label_even_with_history_json() {
        let body = maintenance_body("reflection_text", Some(0));
        assert_eq!(classify(Label::Main, &body), (None, None));
        assert_eq!(
            classify(Label::Maintenance, &body),
            (Some("reflection_text".to_string()), Some(0))
        );
    }

    #[test]
    fn classify_requires_the_exact_host_envelope() {
        let body = Body::Bytes(
            serde_json::to_vec(&json!({
                "messages": [{
                    "role": "user",
                    "content": "{\"previous_and_sources\":{\"phase\":\"reflection_text\"},\"extra\":1}"
                }]
            }))
            .expect("request body"),
        );
        assert_eq!(classify(Label::Maintenance, &body), (None, None));
    }

    #[test]
    fn budget_json_reports_unattributed_dispatches() {
        let budget = Budget::new(120, 30);
        budget.begin_case();
        let counters = Counters::default();
        *counters
            .summarize_dispatches
            .lock()
            .expect("maintenance dispatches")
            .entry("observation_text".to_string())
            .or_default() += 2;
        let value = budget.json(&counters, 1);
        assert!(value["main_dispatches"].is_null());
        assert_eq!(value["unattributed_dispatches"], 1);
        assert!(value["main_retries"].is_null());
    }

    #[test]
    fn case_dir_keeps_until_discarded() {
        let dir = CaseDir::new("unit-keep");
        let kept = dir.path().to_path_buf();
        drop(dir);
        assert!(kept.exists(), "failed case evidence must survive drop");
        let mut dir = CaseDir::new("unit-discard");
        let discarded = dir.path().to_path_buf();
        dir.discard();
        assert!(
            !discarded.exists(),
            "a successful case discards its temporary directory"
        );
    }

    #[test]
    fn budget_json_reports_refused_without_retry() {
        let budget = Budget::new(120, 0);
        budget.begin_case();
        assert!(budget.reserve(Label::Maintenance).is_err());
        budget.record_refused(Label::Maintenance, Some("observation_text".to_string()));
        let counters = Counters::default();
        *counters
            .summarize_dispatches
            .lock()
            .expect("maintenance dispatches")
            .entry("observation_text".to_string())
            .or_default() += 1;
        let value = budget.json(&counters, 1);
        assert_eq!(value["refused"], 1);
        assert_eq!(value["refused_main"], 0);
        assert_eq!(value["refused_unclassified"], 0);
        assert_eq!(value["maintenance_attempts"], 0);
        assert!(value["maintenance_retries"].is_null());
        assert_eq!(
            value["by_phase"]["observation_text"]["retries"],
            Value::Null
        );
        assert_eq!(
            value["by_phase"]["observation_text"]["dispatch_attempt_mismatch"]["refused"],
            1
        );
    }

    #[test]
    fn budget_json_records_unclassified_maintenance_refusal() {
        let budget = Budget::new(120, 30);
        budget.begin_case();
        budget.record_refused(Label::Maintenance, None);
        let value = budget.json(&Counters::default(), 1);
        assert_eq!(value["refused"], 1);
        assert_eq!(value["refused_main"], 0);
        assert_eq!(value["refused_unclassified"], 1);
    }

    #[test]
    fn budget_reserve_enforces_global_and_case_caps_across_both_labels() {
        let budget = Arc::new(Budget::new(3, 2));
        budget.begin_case();
        let admitted = Arc::new(AtomicUsize::new(0));
        std::thread::scope(|scope| {
            for label in [Label::Main, Label::Maintenance] {
                let budget = Arc::clone(&budget);
                let admitted = Arc::clone(&admitted);
                scope.spawn(move || {
                    for _ in 0..5 {
                        if budget.reserve(label).is_ok() {
                            admitted.fetch_add(1, Ordering::SeqCst);
                        }
                    }
                });
            }
        });
        assert_eq!(
            admitted.load(Ordering::SeqCst),
            2,
            "per-case cap admits exactly two sends"
        );
        assert_eq!(budget.case_attempts(), 2);
        budget.begin_case();
        assert!(
            budget.reserve(Label::Main).is_ok(),
            "the third global permit is still available"
        );
        assert!(
            budget.reserve(Label::Maintenance).is_err(),
            "the global cap refuses the fourth send"
        );
        assert_eq!(budget.case_attempts(), 1, "a refusal is not an attempt");
    }

    #[derive(Clone)]
    struct FailingTransport {
        calls: Arc<AtomicUsize>,
    }

    impl Transport<Chat> for FailingTransport {
        fn send(&self, _payload: Encoded, _exchange: Exchange) -> Opening<WireFrame> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Opening::failed(rig::ProviderError::request("fake transport".to_string()))
        }
    }

    #[test]
    fn budget_refusal_happens_before_the_inner_transport() {
        let budget = Arc::new(Budget::new(1, 1));
        budget.begin_case();
        let calls = Arc::new(AtomicUsize::new(0));
        let wire = OpenAIConfig::new("test-key".to_string())
            .with_base_url("http://127.0.0.1:1".to_string())
            .client()
            .chat("test-model")
            .wire;
        let model: rig::DynModel<rig::operation::Completion> = Model::new(
            wire,
            Counted {
                inner: FailingTransport {
                    calls: Arc::clone(&calls),
                },
                budget: Arc::clone(&budget),
                label: Label::Main,
            },
        )
        .erase();
        let first = model.stream(CompletionRequest::new(Message::user("hello")));
        assert!(first.is_ok(), "an admitted attempt opens the stream");
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "the admitted send reaches the transport"
        );
        let second = model.stream(CompletionRequest::new(Message::user("hello")));
        assert!(
            second.is_ok(),
            "the model still returns a stream that carries the refusal"
        );
        assert_eq!(
            calls.load(Ordering::SeqCst),
            1,
            "a refused attempt never reaches the transport"
        );
        let value = budget.json(&Counters::default(), 1);
        assert_eq!(value["main_attempts"], 1);
        assert_eq!(value["refused"], 1);
        assert_eq!(value["refused_main"], 1);
        assert_eq!(value["total_provider_attempts"], 1);
    }
}
