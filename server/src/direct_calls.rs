//! Session ownership of issued direct tools, not of the old model plan or audio.
//!
//! An answer receives a revocable dispatch permit. Issuing a tool atomically
//! hands its body to this owner; dropping the answer only drops its result wait.
//! Results remain queryable for this process's session, until explicit forgetting
//! invalidates them. Unhandled returned facts can enter a current answer; their
//! reservation/first explanation also belongs here, not to a second result store.
//! There is no replay, automatic continuation, or Job identity.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, Weak};

use rig::tool::{ToolContext, ToolExecutionError, ToolOutput};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Notify, Semaphore, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

const PREPARATION_RETRY: std::time::Duration = std::time::Duration::from_secs(1);
// Bound live task/connection ownership across interrupted turns and replacement
// sockets. This is an admission budget, never a time limit or fact eviction.
const OUTSTANDING_CALLS: usize = 16;

use crate::memory::MemoryStore;
use crate::turn::TurnGate;

pub(crate) struct DirectCalls {
    state: Mutex<State>,
    capacity: Arc<Semaphore>,
    changed: Notify,
    ready: watch::Sender<u64>,
}

/// A local admission refusal, not an external execution failure. The concrete
/// source lets the model adapter answer it without guessing about remote effects
/// from an untrusted provider error code or message.
#[derive(Debug)]
pub struct DirectCallCapacity(());

impl std::fmt::Display for DirectCallCapacity {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "session direct-call capacity is full ({OUTSTANDING_CALLS} outstanding bodies); this attempt was NOT issued; existing work and results are unchanged; wait for actual completion or use another appropriate execution path; cancellation still requires current user authorization"
        )
    }
}

impl std::error::Error for DirectCallCapacity {}

/// Actions and their model schema share one definition. Continuing is not an
/// action: only a current dialogue may decide fresh steps using retained facts.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum DirectCallAction {
    List {},
    Get { id: String },
    Cancel { id: String },
}

impl DirectCallAction {
    pub fn schema() -> Value {
        crate::job_action::action_schema::<Self>()
    }
}

struct RunningCall {
    task: JoinHandle<()>,
    abort: futures::future::AbortHandle,
}

#[derive(Default)]
struct State {
    revision: u64,
    next: u64,
    next_run: u64,
    availability: Availability,
    records: BTreeMap<String, Call>,
    running: BTreeMap<String, RunningCall>,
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
    #[serde(skip)]
    handling: Handling,
    #[serde(skip)]
    retry_at: Option<Instant>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Handling {
    Pending,
    Claimed(u64),
    Handled,
}

impl Call {
    fn returned(&self) -> bool {
        matches!(
            self.outcome,
            CallOutcome::Succeeded { .. } | CallOutcome::Failed { .. }
        )
    }

    fn claim(&mut self, run: u64) -> bool {
        if !self.returned() || self.handling == Handling::Handled {
            return false;
        }
        self.handling = Handling::Claimed(run);
        true
    }

    fn ready(&self) -> bool {
        self.returned()
            && self.handling == Handling::Pending
            && self.retry_at.is_none_or(|at| at <= Instant::now())
    }
}

#[derive(Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
enum CallOutcome {
    Running,
    Cancelling,
    Cancelled { external_effects: &'static str },
    Succeeded { result: ToolOutput },
    Failed { error: Value },
}

impl DirectCalls {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State::default()),
            capacity: Arc::new(Semaphore::new(OUTSTANDING_CALLS)),
            changed: Notify::new(),
            ready: watch::channel(0).0,
        })
    }

    pub(crate) fn foreground(
        self: &Arc<Self>,
        memory: &Arc<MemoryStore>,
        epoch: u64,
        source: Option<String>,
        gate: Arc<TurnGate>,
        generation: u64,
        result_only: bool,
    ) -> DirectRun {
        let mut state = self.state.lock().expect("direct calls");
        state.next_run += 1;
        DirectRun(Arc::new(Permit {
            owner: Arc::clone(self),
            revision: state.revision,
            run: state.next_run,
            result_only,
            memory: Arc::downgrade(memory),
            epoch,
            continuation_epoch: AtomicU64::new(epoch),
            source,
            gate,
            generation,
            closed: AtomicBool::new(false),
        }))
    }

    pub(crate) fn ready(&self) -> watch::Receiver<u64> {
        self.ready.subscribe()
    }

    pub(crate) fn has_ready(&self) -> bool {
        let state = self.state.lock().expect("direct calls");
        matches!(state.availability, Availability::Open) && state.records.values().any(Call::ready)
    }

    pub(crate) fn retry_at(&self) -> Option<Instant> {
        let state = self.state.lock().expect("direct calls");
        if !matches!(state.availability, Availability::Open) {
            return None;
        }
        state
            .records
            .values()
            .filter(|call| call.returned() && call.handling == Handling::Pending)
            .filter_map(|call| call.retry_at)
            .filter(|at| *at > Instant::now())
            .min()
    }

    fn release(&self, run: u64, retry: bool) {
        let mut state = self.state.lock().expect("direct calls");
        let mut released = false;
        for call in state.records.values_mut() {
            if call.handling == Handling::Claimed(run) {
                call.handling = Handling::Pending;
                // Only an unbegun result-only attempt needs retry backoff.
                // Successful/silent handling never delays other calls or Jobs.
                call.retry_at = retry.then(|| Instant::now() + PREPARATION_RETRY);
                released = true;
            }
        }
        if released {
            self.ready.send_modify(|revision| *revision += 1);
        }
    }

    /// Fail closed before a validated forget starts mutating stores. Even if a
    /// later persistence step fails, neither old results nor new dispatch escape.
    pub(crate) fn forget(&self) {
        let mut state = self.state.lock().expect("direct calls");
        if matches!(state.availability, Availability::Closed) {
            return;
        }
        state.revision += 1;
        state.availability = Availability::Forgetting;
        state.records.clear();
        // Invalidating facts does not end supervision: abort only requests
        // cancellation. Keep every join until actual exit/reaping or shutdown.
        for running in state.running.values() {
            running.task.abort();
        }
        self.changed.notify_waiters();
    }

    pub(crate) fn forget_completed(&self) {
        let mut state = self.state.lock().expect("direct calls");
        if matches!(state.availability, Availability::Forgetting) {
            state.availability = Availability::Open;
        }
    }

    pub(crate) fn close(&self) {
        let mut state = self.state.lock().expect("direct calls");
        state.availability = Availability::Closed;
        for running in state.running.values() {
            running.task.abort();
        }
        self.changed.notify_waiters();
    }

    pub(crate) async fn shutdown(&self) {
        let tasks = {
            let mut state = self.state.lock().expect("direct calls");
            state.availability = Availability::Closed;
            std::mem::take(&mut state.running)
        };
        self.changed.notify_waiters();
        for running in tasks.values() {
            running.task.abort();
        }
        for (_, running) in tasks {
            let _ = running.task.await;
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
    run: u64,
    result_only: bool,
    memory: Weak<MemoryStore>,
    epoch: u64,
    continuation_epoch: AtomicU64,
    source: Option<String>,
    gate: Arc<TurnGate>,
    generation: u64,
    closed: AtomicBool,
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.owner.release(self.run, self.result_only);
    }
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
        self.0.owner.release(self.0.run, self.0.result_only);
    }

    /// A result notification carries data, never renewed action authority.
    pub fn result_only(&self) -> bool {
        self.0.result_only
    }

    /// Claim before source I/O. Replacement can then accept input without
    /// competing for the same facts or blocking its socket on that source save.
    pub(crate) fn reserve_ready(&self) -> bool {
        self.0.gate.commit_if_live(self.0.generation, || {
            let mut state = self.0.owner.state.lock().expect("direct calls");
            if !self.valid(&state) {
                return false;
            }
            let mut claimed = false;
            for call in state.records.values_mut() {
                if call.ready() {
                    claimed |= call.claim(self.0.run);
                }
            }
            claimed
        }) == Some(true)
    }

    /// Reserve/read returned facts under this current answer. No copied result
    /// store or presentation cursor survives it. Preparation failure releases
    /// the claim; first text or normal silence ends handling forever.
    pub(crate) fn facts(&self) -> Option<Value> {
        self.0
            .gate
            .commit_if_live(self.0.generation, || {
                let mut state = self.0.owner.state.lock().expect("direct calls");
                if !self.valid(&state) {
                    return None;
                }
                let calls: Vec<_> = state
                    .records
                    .values_mut()
                    .filter_map(|call| {
                        // A genuine current dialogue supersedes a retired preparer.
                        // Its later release compares run identity, so it cannot make
                        // facts already decided here pending again.
                        call.claim(self.0.run).then(|| json!(call))
                    })
                    .collect();
                (!calls.is_empty()).then(|| json!({"calls":calls}))
            })
            .flatten()
    }

    pub(crate) fn handled(&self) {
        let _ = self.0.gate.commit_if_live(self.0.generation, || {
            let mut state = self.0.owner.state.lock().expect("direct calls");
            if !self.valid(&state) {
                return;
            }
            for call in state.records.values_mut() {
                if call.handling == Handling::Claimed(self.0.run) {
                    call.handling = Handling::Handled;
                }
            }
        });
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
        if self.result_only() {
            return Err(ToolExecutionError::cancelled(
                "returned facts do not authorize new external work",
            ));
        }
        let waiting = self.0.gate.commit_if_live(self.0.generation, || {
            let mut state = self.0.owner.state.lock().expect("direct calls");
            if !self.valid(&state) {
                return Err(ToolExecutionError::cancelled("direct execution is no longer authorized"));
            }
            // A forgotten task cannot publish/remove its old record. Reap only
            // supervisors whose destruction has actually finished, not merely
            // those whose public facts were invalidated.
            state.running.retain(|_, running| !running.task.is_finished());
            let capacity = self.0.owner.capacity.clone().try_acquire_owned().map_err(|_| {
                let refusal = DirectCallCapacity(());
                ToolExecutionError::rate_limited(refusal.to_string()).with_source(refusal)
            })?;
            state.next += 1;
            let id = format!("direct-{}", state.next);
            state.records.insert(id.clone(), Call {
                id: id.clone(), source_id: self.0.source.clone(), tool: name,
                arguments: args, outcome: CallOutcome::Running, handling: Handling::Pending, retry_at: None,
            });
            let (tx, rx) = oneshot::channel();
            let owner = Arc::downgrade(&self.0.owner);
            let revision = self.0.revision;
            let task_id = id.clone();
            let (abort, registration) = futures::future::AbortHandle::new_pair();
            let task = tokio::spawn(async move {
                // Keep the slot through actual body destruction, including
                // cancellation/forget cleanup; clearing records cannot free it.
                let _capacity = capacity;
                // Cooperative abort stops the body but lets this owner publish
                // its terminal outcome. Dropping an old model wait cannot abort it.
                // Catch both polling failures and destruction failures during
                // abort. A broken adapter's cleanup must not strand a control
                // waiter or be reported as confirmed local cancellation.
                let answer = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(async move {
                    let body = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(body));
                    futures::future::Abortable::new(body, registration).await
                })).await;
                let cleanup_failed = answer.is_err();
                let answer = answer.map_err(|_| ToolExecutionError::other(
                    "tool cleanup panicked; local cancellation and external effects are unknown",
                )).and_then(|answer| answer.map_err(|_| ToolExecutionError::cancelled(
                    "direct call stopped locally; external effects may already have occurred",
                ))).and_then(|answer| answer.map_err(|_| ToolExecutionError::other(
                    "tool panicked; external effects may already have occurred",
                )));
                if let Some(owner) = owner.upgrade() {
                    let mut state = owner.state.lock().expect("direct calls");
                    if state.revision == revision && matches!(state.availability, Availability::Open) {
                        if let Some(record) = state.records.get_mut(&task_id) {
                            // This lock orders completion against cancel. Even a
                            // body returning in the same poll cannot overwrite a
                            // winning control with a late success or failure.
                            record.outcome = if matches!(record.outcome, CallOutcome::Cancelling) && !cleanup_failed {
                                CallOutcome::Cancelled { external_effects: "unknown; local execution stopped, remote effects cannot be retracted" }
                            } else {
                                match &answer {
                                    Ok((Ok(output), _)) => CallOutcome::Succeeded { result: output.clone() },
                                    Ok((Err(error), _)) | Err(error) => CallOutcome::Failed { error: json!({
                                        "kind":error.kind(), "output":error.model_output(), "retryable":error.retryable(),
                                    }) },
                                }
                            };
                        }
                        state.running.remove(&task_id);
                        owner.changed.notify_waiters();
                        owner.ready.send_modify(|revision| *revision += 1);
                    }
                }
                let _ = tx.send(answer);
            });
            state.running.insert(id.clone(), RunningCall { task, abort });
            Ok((id, rx))
        });
        let waiting = waiting.ok_or_else(|| {
            ToolExecutionError::cancelled("the old answer may not dispatch tools")
        })??;
        let (id, waiting) = waiting;
        let answer = waiting.await.map_err(|_| {
            ToolExecutionError::cancelled(
                "direct call stopped locally; external effects may already have occurred",
            )
        })?;
        let _ = self.0.gate.commit_if_live(self.0.generation, || {
            let mut state = self.0.owner.state.lock().expect("direct calls");
            if self.valid(&state)
                && let Some(call) = state.records.get_mut(&id)
            {
                call.claim(self.0.run);
            }
        });
        answer
    }

    /// Status and immediate control cross the same authority. A control never
    /// revives the old model, stages a write, or waits for speech playback.
    pub async fn act(&self, action: DirectCallAction) -> Result<Value, ToolExecutionError> {
        let cancel = matches!(action, DirectCallAction::Cancel { .. });
        if cancel && self.result_only() {
            return Err(ToolExecutionError::cancelled(
                "returned facts do not authorize work control",
            ));
        }
        let id = match action {
            DirectCallAction::List {} => None,
            DirectCallAction::Get { id } | DirectCallAction::Cancel { id } => Some(id),
        };
        loop {
            // Register before reading state so completion/invalidation cannot
            // race between observing `cancelling` and waiting for its outcome.
            let changed = self.0.owner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let result = self
                .0
                .gate
                .commit_if_live(self.0.generation, || {
                    let mut state = self.0.owner.state.lock().expect("direct calls");
                    if !self.valid(&state) {
                        return Err(ToolExecutionError::cancelled(
                            "direct results are no longer available to this run",
                        ));
                    }
                    let Some(id) = &id else {
                        for call in state.records.values_mut() {
                            call.claim(self.0.run);
                        }
                        return Ok(Some(
                            json!({"calls":state.records.values().collect::<Vec<_>>()}),
                        ));
                    };
                    let call = state.records.get(id).ok_or_else(|| {
                        ToolExecutionError::not_found("unknown direct call; no work was controlled")
                    })?;
                    if cancel && matches!(call.outcome, CallOutcome::Running) {
                        // Running records always have a body owned by this module.
                        // Abort leaves its supervisor alive to publish the outcome.
                        state
                            .running
                            .get(id)
                            .expect("running direct body")
                            .abort
                            .abort();
                        state.records.get_mut(id).expect("direct record").outcome =
                            CallOutcome::Cancelling;
                    }
                    let call = state.records.get_mut(id).expect("direct record");
                    call.claim(self.0.run);
                    if cancel && matches!(call.outcome, CallOutcome::Cancelling) {
                        Ok(None)
                    } else {
                        Ok(Some(json!(call)))
                    }
                })
                .ok_or_else(|| {
                    ToolExecutionError::cancelled("the old answer may not control work")
                })??;
            if let Some(result) = result {
                return Ok(result);
            }
            changed.await;
        }
    }
}
