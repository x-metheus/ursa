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

use rig::message::ToolResultContent;
use rig::tool::{ToolContext, ToolErrorKind, ToolExecutionError, ToolOutput};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::{Notify, Semaphore, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;

use crate::context::estimate_tokens;

const PREPARATION_RETRY: std::time::Duration = std::time::Duration::from_secs(1);
// Bound live task/connection ownership across interrupted turns and replacement
// sockets. This is an admission budget, never a time limit or fact eviction.
const OUTSTANDING_CALLS: usize = 16;

/// Tokens one retained result may occupy in a single model-visible field. A
/// larger result stays here and reaches the model as a reference plus one page,
/// so one MCP body can never spend the request budget of the next turn. The
/// pages are read back through `direct_calls get`; nothing is copied elsewhere.
const RESULT_PAGE_TOKENS: usize = 2_000;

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

/// A host admission refusal before the external body is polled. Remote error
/// text and provider codes cannot impersonate this execution boundary.
#[derive(Debug)]
struct DirectNotIssued;

impl std::fmt::Display for DirectNotIssued {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("direct tool dispatch was not started")
    }
}
impl std::error::Error for DirectNotIssued {}

/// Actions and their model schema share one definition. Continuing is not an
/// action: only a current dialogue may decide fresh steps using retained facts.
#[derive(Debug, Deserialize, schemars::JsonSchema)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum DirectCallAction {
    List {},
    Get {
        id: String,
        /// Character offset into the retained result; absent reads the first page.
        #[serde(default)]
        page_offset: Option<usize>,
    },
    Cancel {
        id: String,
    },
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

struct Call {
    id: String,
    source_id: Option<String>,
    tool: String,
    arguments: Value,
    outcome: CallOutcome,
    handling: Handling,
    retry_at: Option<Instant>,
    history_unconfirmed: bool,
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

    /// The model-visible record. A result larger than one page is published as a
    /// reference to what this owner keeps, with at most one page of its text, so
    /// the model knows the body exists without meeting it whole. `page` selects
    /// the returned page; `None` names the reference without sending any page.
    fn model_json(&self, page: Option<usize>) -> Value {
        let mut record = json!({
            "id": self.id, "source_id": self.source_id,
            "tool": self.tool, "arguments": self.arguments,
        });
        if self.history_unconfirmed {
            record["history_status"] = json!("unconfirmed");
        }
        match &self.outcome {
            CallOutcome::Running => record["status"] = json!("running"),
            CallOutcome::Cancelling => record["status"] = json!("cancelling"),
            CallOutcome::Cancelled { external_effects } => {
                record["status"] = json!("cancelled");
                record["external_effects"] = json!(external_effects);
            }
            CallOutcome::Failed { error } => {
                record["status"] = json!("failed");
                let output = self.output_json(&error.output, page, &mut record);
                record["error"] =
                    json!({"kind":error.kind, "output":output, "retryable":error.retryable});
            }
            CallOutcome::Succeeded { result } => {
                record["status"] = json!("succeeded");
                record["result"] = self.output_json(result, page, &mut record);
            }
        }
        record
    }

    fn output_json(&self, output: &ToolOutput, page: Option<usize>, record: &mut Value) -> Value {
        let rendered = output.render();
        let retained = estimate_tokens(&rendered);
        if retained <= RESULT_PAGE_TOKENS {
            return json!(output);
        }
        record["retained_tokens"] = json!(retained);
        match page {
            Some(offset) => match result_page(&rendered, offset, RESULT_PAGE_TOKENS) {
                Some(page) => json!({
                    "reference":self.id, "offset":page.offset, "text":page.text,
                    "next_page_offset":page.next, "complete":page.next.is_none(),
                }),
                None => json!({
                    "reference":self.id, "complete":false,
                    "unavailable":format!("page_offset {offset} is outside this retained result; it has {} characters", rendered.chars().count()),
                }),
            },
            None => json!({"reference":self.id, "complete":false}),
        }
    }

    /// What the model sees where a result too large for one field would be: a
    /// reference to this record plus its first page, marked as incomplete.
    fn reference_notice(&self) -> Option<String> {
        let output = self.outcome.output()?;
        let rendered = output.render();
        let retained = estimate_tokens(&rendered);
        if retained <= RESULT_PAGE_TOKENS {
            return None;
        }
        let page = result_page(&rendered, 0, RESULT_PAGE_TOKENS)?;
        let next = page.next?;
        let read = json!({"action": "get", "id": self.id, "page_offset": next});
        let kind = if matches!(self.outcome, CallOutcome::Failed { .. }) {
            "错误输出"
        } else {
            "结果"
        };
        Some(format!(
            "工具 `{}` 的{kind}超出单页（约 {retained} tokens）。全文已由本会话保留为引用 `{}`，这里只有第 1 页，不是完整结果，也不要当作已经读完。\n用 direct_calls 读取后续页：{read}；`next_page_offset` 为 null 时才是读完。\n第 1 页（字符 0..{next}）：\n{}",
            self.tool, self.id, page.text,
        ))
    }
}

/// One bounded slice of a retained result, cut on a character boundary.
struct ResultPage {
    offset: usize,
    text: String,
    /// Character offset of the page after this one; `None` when it is the last.
    next: Option<usize>,
}

/// The page of `text` that starts at character `offset` and stays within
/// `budget` tokens, or `None` when `offset` is outside `text`.
fn result_page(text: &str, offset: usize, budget: usize) -> Option<ResultPage> {
    let starts: Vec<usize> = text.char_indices().map(|(at, _)| at).collect();
    let from = match offset.cmp(&starts.len()) {
        std::cmp::Ordering::Less => starts[offset],
        std::cmp::Ordering::Equal => text.len(),
        std::cmp::Ordering::Greater => return None,
    };
    let rest = &text[from..];
    if estimate_tokens(rest) <= budget {
        return Some(ResultPage {
            offset,
            text: rest.to_owned(),
            next: None,
        });
    }
    // The whole rest does not fit, so the page ends inside it. Grow a window
    // until it overflows, then bisect it; probing the whole rest first would
    // count a megabyte-sized body many times over.
    let total = starts.len() - offset;
    let fits = |probe: usize| estimate_tokens(&rest[..starts[offset + probe] - from]) <= budget;
    let (mut low, mut high) = (0, total);
    let mut step = 1;
    while low + step < high {
        let probe = low + step;
        if fits(probe) {
            low = probe;
            step *= 2;
        } else {
            high = probe;
            break;
        }
    }
    while high - low > 1 {
        let probe = low + (high - low) / 2;
        if fits(probe) {
            low = probe;
        } else {
            high = probe;
        }
    }
    // One character always fits a positive budget; never publish an empty page
    // with a next offset that would make the reader loop forever.
    let taken = low.max(1).min(total);
    Some(ResultPage {
        offset,
        text: rest[..starts[offset + taken] - from].to_owned(),
        next: (offset + taken < starts.len()).then_some(offset + taken),
    })
}

#[derive(Clone, Serialize)]
struct ToolFailure {
    kind: ToolErrorKind,
    output: ToolOutput,
    retryable: Option<bool>,
}

impl From<&ToolExecutionError> for ToolFailure {
    fn from(error: &ToolExecutionError) -> Self {
        Self {
            kind: error.kind(),
            output: error.model_output().clone(),
            retryable: error.retryable(),
        }
    }
}

#[derive(Clone)]
enum CallOutcome {
    Running,
    Cancelling,
    Cancelled { external_effects: &'static str },
    Succeeded { result: ToolOutput },
    Failed { error: ToolFailure },
}

impl CallOutcome {
    fn output(&self) -> Option<&ToolOutput> {
        match self {
            Self::Succeeded { result } => Some(result),
            Self::Failed { error } => Some(&error.output),
            _ => None,
        }
    }

    fn history(self) -> Option<crate::HistoryOutcome> {
        match self {
            Self::Succeeded { result } => Some(crate::HistoryOutcome::Succeeded {
                result: json!(result),
            }),
            Self::Failed { error } => Some(crate::HistoryOutcome::Failed {
                error: json!(error),
            }),
            Self::Cancelled { external_effects } => Some(crate::HistoryOutcome::Cancelled {
                external_effects: external_effects.into(),
            }),
            Self::Running | Self::Cancelling => None,
        }
    }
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
        let history = memory.history_for(source.clone(), epoch);
        let mut state = self.state.lock().expect("direct calls");
        state.next_run += 1;
        DirectRun(Arc::new(Permit {
            history: history.for_run(state.next_run),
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

    /// The sources this owner actually holds results for. Host ownership, never
    /// a source id read back out of a tool result.
    fn owned_sources(&self, id: Option<&str>) -> Vec<String> {
        let state = self.state.lock().expect("direct calls");
        match id {
            Some(id) => state
                .records
                .get(id)
                .and_then(|call| call.source_id.clone())
                .into_iter()
                .collect(),
            None => state
                .records
                .values()
                .filter_map(|call| call.source_id.clone())
                .collect(),
        }
    }

    pub(crate) fn accepts_tool_facts(&self) -> bool {
        matches!(
            self.state.lock().expect("direct calls").availability,
            Availability::Open
        )
    }

    /// Whether this owner still answers for what a run actually did. A closed
    /// owner refuses new facts, but a forget in progress does not: the turn has
    /// to record the tool results that report the failed forget, and the direct
    /// reads and dispatch stay closed through `valid()` instead.
    pub(crate) fn accepts_history_facts(&self) -> bool {
        !matches!(
            self.state.lock().expect("direct calls").availability,
            Availability::Closed
        )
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
    /// Returns whether this call made the transition, so a caller that fails
    /// before any store mutated can reopen exactly its own transition.
    pub(crate) fn forget(&self) -> bool {
        let mut state = self.state.lock().expect("direct calls");
        if matches!(state.availability, Availability::Closed) {
            return false;
        }
        let transitioned = !matches!(state.availability, Availability::Forgetting);
        state.revision += 1;
        state.availability = Availability::Forgetting;
        state.records.clear();
        // Invalidating facts does not end supervision: abort only requests
        // cancellation. Keep every join until actual exit/reaping or shutdown.
        for running in state.running.values() {
            running.task.abort();
        }
        self.changed.notify_waiters();
        transitioned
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
    history: crate::MessageHistory,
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
    /// History for the current continuation epoch; this does not restore external dispatch authority.
    pub fn continuation_history(&self) -> Option<crate::MessageHistory> {
        let epoch = self.0.continuation_epoch.load(Ordering::Acquire);
        if !self.is_current() || self.0.continuation_epoch.load(Ordering::Acquire) != epoch {
            return None;
        }
        let memory = self.0.memory.upgrade()?;
        Some(memory.history_for(self.0.source.clone(), epoch))
    }

    /// The epoch a successful forget in this run established. It equals the
    /// turn-start epoch until such a forget, so a caller can tell them apart by
    /// comparing it with the run's original snapshot.
    pub fn continuation_epoch(&self) -> u64 {
        self.0.continuation_epoch.load(Ordering::Acquire)
    }

    /// The host facts for rebuilding this run's next outbound request after a
    /// forget: the current 档案, Working Memory, observation state and formal
    /// history at the continuation epoch. `current_source_present` is false
    /// when the forget removed the very source this run answers, so the caller
    /// drops its current input instead of replaying forgotten speech.
    pub async fn rebuild_snapshot(&self) -> Result<(crate::RebuildSnapshot, bool), String> {
        if !self.is_current() {
            return Err("the old answer may not dispatch further actions".into());
        }
        let memory = self.0.memory.upgrade().ok_or("memory unavailable")?;
        let epoch = self.0.continuation_epoch.load(Ordering::Acquire);
        let present = match self.0.source.as_deref() {
            Some(source) => memory.source_exists_at_epoch(source, epoch).await?,
            None => false,
        };
        let snapshot = memory.rebuild_snapshot(epoch, self.0.source.as_deref())?;
        Ok((snapshot, present))
    }

    /// A successful forget may have removed the very source that carried its call.
    /// In that case no part of the call may be recreated.
    pub async fn finish_forget_history(
        &self,
        run: u64,
        call_id: &str,
        outcome: crate::HistoryOutcome,
        refs: crate::ToolRefs,
    ) -> Result<(), String> {
        let epoch = self.0.continuation_epoch.load(Ordering::Acquire);
        if !self.is_current() || self.0.continuation_epoch.load(Ordering::Acquire) != epoch {
            return Err("forget continuation is stale".into());
        }
        let memory = self.0.memory.upgrade().ok_or("memory unavailable")?;
        let Some(source) = self.0.source.as_deref() else {
            return Err("history source unavailable".into());
        };
        if !memory.source_exists_at_epoch(source, epoch).await? {
            return Ok(());
        }
        memory
            .history_for(Some(source.to_owned()), epoch)
            .for_run(run)
            .finish_with_refs(call_id, outcome, refs)
            .await
    }

    /// The sources this run's owner holds results for, by host ownership.
    pub fn owned_sources(&self, id: Option<&str>) -> Vec<String> {
        self.0.owner.owned_sources(id)
    }

    /// The sources that own the content a `jobs` read returns, from the memory
    /// owner that holds the same job store. Host lineage only: the store's job
    /// record supplies the id, never the returned body. Empty once memory is
    /// gone, so a stale run cannot invent an edge.
    pub fn job_sources(&self, action: &crate::JobAction) -> Vec<String> {
        self.0
            .memory
            .upgrade()
            .map_or_else(Vec::new, |memory| memory.job_sources(action))
    }

    /// The sources that own the content a `scheduled_tasks` read returns, from
    /// the memory owner that holds the same task store. The prompt source and
    /// the real latest execution source come from the stores and the host origin
    /// graph, never from the returned body. Empty once memory is gone.
    pub fn scheduled_sources(&self, action: &str, id: Option<&str>) -> Vec<String> {
        self.0
            .memory
            .upgrade()
            .map_or_else(Vec::new, |memory| memory.scheduled_sources(action, id))
    }

    pub(crate) fn history(&self) -> crate::MessageHistory {
        self.0.history.clone()
    }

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
                        call.claim(self.0.run).then(|| call.model_json(Some(0)))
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
    ) -> Result<(String, ToolAnswer), ToolExecutionError> {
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
                id: id.clone(), source_id: self.0.source.clone(), tool: name.clone(),
                arguments: args.clone(), outcome: CallOutcome::Running, handling: Handling::Pending, retry_at: None,
                history_unconfirmed: false,
            });
            let (tx, rx) = oneshot::channel();
            let owner = Arc::downgrade(&self.0.owner);
            let revision = self.0.revision;
            let run = self.0.run;
            let history = self.history();
            let source_id = self.0.source.clone();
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
                let recorded = Arc::new(AtomicBool::new(false));
                let requested = recorded.clone();
                let recording = history.clone();
                let request_id = task_id.clone();
                let request_source = source_id.clone();
                let execution = async move {
                    if !recording.is_legacy() {
                        let created = recording
                            .request(&request_id, &name, args)
                            .await
                            .map_err(|_| {
                            tracing::warn!(event="tool_history_unconfirmed", entry_point="voice_direct", source_id=?request_source, run, call_id=%request_id, phase="request", "tool request was not reliably saved");
                            ToolExecutionError::other("tool was not issued because its request history could not be reliably saved").with_retryable(false).with_source(DirectNotIssued)
                        })?;
                        if !created {
                            return Err(ToolExecutionError::permission_denied("this call identity was already recorded; this attempt was not started; inspect existing facts instead of reissuing").with_retryable(false).with_source(DirectNotIssued));
                        }
                        requested.store(true, Ordering::Release);
                    }
                    Ok(body.await)
                };
                let answer = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(async move {
                    let execution = futures::FutureExt::catch_unwind(std::panic::AssertUnwindSafe(execution));
                    futures::future::Abortable::new(execution, registration).await
                })).await;
                let cleanup_failed = answer.is_err();
                let answer = answer.map_err(|_| ToolExecutionError::other(
                    "tool cleanup panicked; local cancellation and external effects are unknown",
                )).and_then(|answer| answer.map_err(|_| ToolExecutionError::cancelled(
                    "direct call stopped locally; external effects may already have occurred",
                ))).and_then(|answer| answer.map_err(|_| ToolExecutionError::other(
                    "tool panicked; external effects may already have occurred",
                ))).and_then(|answer| answer);
                let outcome = owner.upgrade().and_then(|owner| {
                    let mut state = owner.state.lock().expect("direct calls");
                    if state.revision != revision || !matches!(state.availability, Availability::Open) {
                        return None;
                    }
                    if answer.as_ref().is_err_and(|error| error.downcast_ref::<DirectNotIssued>().is_some()) {
                        state.records.remove(&task_id);
                        owner.changed.notify_waiters();
                        return None;
                    }
                    let outcome = state.records.get_mut(&task_id).map(|record| {
                        // Order actual completion against cancellation before
                        // doing persistence; no async I/O holds this owner lock.
                        record.outcome = if matches!(record.outcome, CallOutcome::Cancelling) && !cleanup_failed {
                            CallOutcome::Cancelled { external_effects: "unknown; local execution stopped, remote effects cannot be retracted" }
                        } else {
                            match &answer {
                                Ok((Ok(output), _)) => CallOutcome::Succeeded { result: output.clone() },
                                Ok((Err(error), _)) | Err(error) => CallOutcome::Failed { error:ToolFailure::from(error) },
                            }
                        };
                        record.outcome.clone()
                    });
                    owner.changed.notify_waiters();
                    outcome
                });
                let mut unconfirmed = false;
                if recorded.load(Ordering::Acquire) && let Some(outcome) = outcome.and_then(CallOutcome::history) {
                    unconfirmed = history
                        .finish(&task_id, outcome)
                        .await
                        .is_err();
                    if unconfirmed {
                        tracing::warn!(event="tool_history_unconfirmed", entry_point="voice_direct", source_id=?source_id, run, call_id=%task_id, phase="result", "actual tool outcome was not reliably saved");
                    }
                }
                if let Some(owner) = owner.upgrade() {
                    let mut state = owner.state.lock().expect("direct calls");
                    if state.revision == revision && matches!(state.availability, Availability::Open) {
                        let returned = if let Some(record) = state.records.get_mut(&task_id) {
                            record.history_unconfirmed = unconfirmed;
                            true
                        } else { false };
                        state.running.remove(&task_id);
                        owner.changed.notify_waiters();
                        if returned {
                            owner.ready.send_modify(|revision| *revision += 1);
                        }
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
        Ok((id, answer?))
    }

    /// The model-visible output of a completed direct call. A result larger than
    /// one page reaches the model as a reference to the record this owner keeps,
    /// so one MCP body cannot spend the next request's budget; the rest stays
    /// readable through `direct_calls get`. A normal small result passes through
    /// unchanged, and a failure keeps its own model-visible error.
    pub fn publish_result(
        &self,
        id: &str,
        answer: Result<ToolOutput, ToolExecutionError>,
    ) -> Result<ToolOutput, ToolExecutionError> {
        let output = match &answer {
            Ok(output) => output,
            Err(error) => error.model_output(),
        };
        let oversized = estimate_tokens(&output.render()) > RESULT_PAGE_TOKENS;
        let (notice, unconfirmed) = {
            let state = self.0.owner.state.lock().expect("direct calls");
            let record = state.records.get(id);
            (
                if oversized {
                    record.and_then(Call::reference_notice)
                } else {
                    None
                },
                record.is_some_and(|record| record.history_unconfirmed),
            )
        };
        let answer = if oversized {
            let output = ToolOutput::text(notice.unwrap_or_else(|| format!(
                "工具输出过大，且已不在本会话保留（引用 `{id}` 已失效）；这一轮没有拿到完整输出，不要当作已经读到。"
            )));
            match answer {
                Ok(_) => Ok(output),
                Err(error) => Err(error.with_model_output(output)),
            }
        } else {
            answer
        };
        if !unconfirmed {
            return answer;
        }
        match answer {
            Ok(output) => Ok(history_notice(output)),
            Err(error) => {
                let output = history_notice(error.model_output().clone());
                Err(error.with_model_output(output))
            }
        }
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
        let (id, page_offset) = match action {
            DirectCallAction::List {} => (None, None),
            DirectCallAction::Get { id, page_offset } => {
                (Some(id), Some(page_offset.unwrap_or_default()))
            }
            DirectCallAction::Cancel { id } => (Some(id), None),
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
                        let calls: Vec<_> = state
                            .records
                            .values()
                            .map(|call| call.model_json(None))
                            .collect();
                        return Ok(Some(json!({"calls": calls})));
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
                        Ok(Some(call.model_json(page_offset)))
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

fn history_notice(output: ToolOutput) -> ToolOutput {
    let mut content = vec![ToolResultContent::text(
        "工具已有实际终态，结果记录未可靠确认。下面保留真实输出；保存失败不表示未执行，不得因此重试外部操作。",
    )];
    content.extend(output.into_content());
    ToolOutput::content(content).expect("the history notice supplies a nonempty block")
}

#[cfg(test)]
mod tests;
