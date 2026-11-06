//! Session ownership of issued direct tools, not of the old model plan or audio.
//!
//! An answer receives a revocable dispatch permit. Issuing a tool atomically
//! hands its body to this owner; dropping the answer only drops its result wait.
//! Results remain queryable for this process's session, until explicit forgetting
//! invalidates them. There is no replay, automatic continuation, or Job identity.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use rig::tool::{ToolContext, ToolExecutionError, ToolOutput};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use crate::memory::MemoryStore;
use crate::turn::TurnGate;

pub(crate) struct DirectCalls(Mutex<State>);

#[derive(Default)]
struct State {
    revision: u64,
    next: u64,
    availability: Availability,
    records: BTreeMap<String, Call>,
    running: BTreeMap<String, JoinHandle<()>>,
}

#[derive(Default)]
enum Availability {
    #[default]
    Open,
    Forgetting,
    Closed,
}

#[derive(Serialize)]
struct Call {
    id: String,
    source_id: Option<String>,
    tool: String,
    arguments: Value,
    #[serde(flatten)]
    outcome: CallOutcome,
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum CallOutcome {
    Running,
    Succeeded { result: ToolOutput },
    Failed { error: Value },
}

impl DirectCalls {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self(Mutex::new(State::default())))
    }

    pub(crate) fn foreground(
        self: &Arc<Self>,
        memory: &Arc<MemoryStore>,
        epoch: u64,
        source: Option<String>,
        gate: Arc<TurnGate>,
        generation: u64,
    ) -> DirectRun {
        DirectRun(Arc::new(Permit {
            owner: Arc::clone(self),
            revision: self.0.lock().expect("direct calls").revision,
            memory: Arc::downgrade(memory),
            epoch,
            continuation_epoch: AtomicU64::new(epoch),
            source,
            gate,
            generation,
            closed: AtomicBool::new(false),
        }))
    }

    /// Fail closed before a validated forget starts mutating stores. Even if a
    /// later persistence step fails, neither old results nor new dispatch escape.
    pub(crate) fn forget(&self) {
        let mut state = self.0.lock().expect("direct calls");
        if matches!(state.availability, Availability::Closed) {
            return;
        }
        state.revision += 1;
        state.availability = Availability::Forgetting;
        state.records.clear();
        for (_, task) in std::mem::take(&mut state.running) {
            task.abort();
        }
    }

    pub(crate) fn forget_completed(&self) {
        let mut state = self.0.lock().expect("direct calls");
        if matches!(state.availability, Availability::Forgetting) {
            state.availability = Availability::Open;
        }
    }

    pub(crate) fn close(&self) {
        let mut state = self.0.lock().expect("direct calls");
        state.availability = Availability::Closed;
        for (_, task) in std::mem::take(&mut state.running) {
            task.abort();
        }
    }

    pub(crate) async fn shutdown(&self) {
        let tasks = {
            let mut state = self.0.lock().expect("direct calls");
            state.availability = Availability::Closed;
            std::mem::take(&mut state.running)
        };
        for task in tasks.values() {
            task.abort();
        }
        for (_, task) in tasks {
            let _ = task.await;
        }
    }
}

impl Drop for DirectCalls {
    fn drop(&mut self) {
        self.close();
    }
}

/// Capability for one foreground model run. It never grants a later run the
/// right to continue that model plan; a new dialogue can query real call facts.
#[derive(Clone)]
pub struct DirectRun(Arc<Permit>);

struct Permit {
    owner: Arc<DirectCalls>,
    revision: u64,
    memory: Weak<MemoryStore>,
    epoch: u64,
    continuation_epoch: AtomicU64,
    source: Option<String>,
    gate: Arc<TurnGate>,
    generation: u64,
    closed: AtomicBool,
}

impl std::fmt::Debug for DirectRun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("DirectRun")
    }
}
impl PartialEq for DirectRun {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}
impl Eq for DirectRun {}

type ToolAnswer = (Result<ToolOutput, ToolExecutionError>, ToolContext);

impl DirectRun {
    pub fn close(&self) {
        self.0.closed.store(true, Ordering::Release);
    }

    fn valid(&self, state: &State) -> bool {
        !self.0.closed.load(Ordering::Acquire)
            && matches!(state.availability, Availability::Open)
            && state.revision == self.0.revision
            && self
                .0
                .memory
                .upgrade()
                .is_some_and(|memory| memory.epoch() == self.0.epoch)
    }

    /// Delivery cancellation or another run's forget revokes all subsequent
    /// model/tool dispatches, even if a result raced with invalidation.
    pub fn is_current(&self) -> bool {
        !self.0.closed.load(Ordering::Acquire)
            && self.0.gate.generation() == self.0.generation
            && self.0.memory.upgrade().is_some_and(|memory| {
                memory.epoch() == self.0.continuation_epoch.load(Ordering::Acquire)
            })
    }

    /// Only the run that successfully invoked forget may explain its outcome,
    /// at that operation's exact epoch (not a later concurrent deletion's).
    /// Its original direct-tool permit and staged writers stay invalid.
    pub fn finish_forget(&self, epoch: u64) {
        self.0.continuation_epoch.store(epoch, Ordering::Release);
    }

    /// The tool adapter crosses this seam only at actual execution. Ownership
    /// is installed before the body is polled, ordered with speech cancellation.
    /// The oneshot is only the old model's wait; the session records completion
    /// independently, including when that wait no longer exists.
    pub async fn issue(
        &self,
        name: String,
        args: Value,
        body: impl Future<Output = ToolAnswer> + Send + 'static,
    ) -> Result<ToolAnswer, ToolExecutionError> {
        let waiting = self.0.gate.commit_if_live(self.0.generation, || {
            let mut state = self.0.owner.0.lock().expect("direct calls");
            if !self.valid(&state) {
                return Err(ToolExecutionError::cancelled("direct execution is no longer authorized"));
            }
            state.next += 1;
            let id = format!("direct-{}", state.next);
            state.records.insert(id.clone(), Call {
                id: id.clone(), source_id: self.0.source.clone(), tool: name,
                arguments: args, outcome: CallOutcome::Running,
            });
            let (tx, rx) = oneshot::channel();
            let owner = Arc::downgrade(&self.0.owner);
            let revision = self.0.revision;
            let task_id = id.clone();
            let task = tokio::spawn(async move {
                // Convert panics into a real failed local outcome, rather than
                // leaving a call permanently marked running.
                let answer = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(body)).await;
                if let Some(owner) = owner.upgrade() {
                    let mut state = owner.0.lock().expect("direct calls");
                    if state.revision == revision && matches!(state.availability, Availability::Open) {
                        let outcome = match &answer {
                            Ok((Ok(output), _)) => CallOutcome::Succeeded { result: output.clone() },
                            Ok((Err(error), _)) => CallOutcome::Failed { error: json!({
                                "kind":error.kind(), "output":error.model_output(), "retryable":error.retryable(),
                            }) },
                            Err(_) => CallOutcome::Failed { error: json!({"output":"tool panicked; external effects may already have occurred"}) },
                        };
                        if let Some(record) = state.records.get_mut(&task_id) {
                            record.outcome = outcome;
                        }
                        state.running.remove(&task_id);
                    }
                }
                let _ = tx.send(answer);
            });
            state.running.insert(id, task);
            Ok(rx)
        });
        let waiting = waiting.ok_or_else(|| {
            ToolExecutionError::cancelled("the old answer may not dispatch tools")
        })??;
        waiting
            .await
            .map_err(|_| {
                ToolExecutionError::cancelled(
                    "direct call stopped locally; external effects may already have occurred",
                )
            })?
            .map_err(|_| {
                ToolExecutionError::other(
                    "tool panicked; external effects may already have occurred",
                )
            })
    }

    pub fn query(&self, args: Value) -> Result<Value, ToolExecutionError> {
        let state = self.0.owner.0.lock().expect("direct calls");
        if !self.valid(&state) {
            return Err(ToolExecutionError::cancelled(
                "direct results are no longer available to this run",
            ));
        }
        match args["action"].as_str() {
            Some("list") => Ok(json!({"calls":state.records.values().collect::<Vec<_>>()})),
            Some("get") => state
                .records
                .get(args["id"].as_str().unwrap_or_default())
                .map(|call| json!(call))
                .ok_or_else(|| ToolExecutionError::not_found("unknown direct call")),
            _ => Err(ToolExecutionError::invalid_args("use list or get")),
        }
    }
}
