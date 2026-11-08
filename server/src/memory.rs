//! Final inputs and acknowledged replies are authoritative; observations are disposable context.
use std::collections::{HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::context::{estimate_tokens, validate_tokenizer};
use crate::{BoxFuture, FinishedTurn, PromptView, Summarize, TextTarget};

#[cfg(test)]
mod baseline;
mod batch;
mod budget;
mod chunk;
mod forget;
mod reflect;
mod store;
pub use budget::MemoryBudget;
use chunk::Coverage;
use forget::PendingForget;
use store::Store;

const SCHEMA: u32 = 6;
const MAX_RECALLED: usize = 5;
/// Bound on one 提炼 reply: a resource limit on the model's answer, not a
/// reason to start a 反思.
const MAX_EXTRACTED_OBSERVATIONS: usize = 80;
/// The 观察 kinds a maintenance reply may name.
const OBSERVATION_KINDS: [&str; 5] = ["fact", "story", "preference", "correction", "question"];
const QUIESCE_BOUND: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceState {
    InProgress,
    Completed,
    Interrupted,
    Failed,
    Disconnected,
    Restarted,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemorySegment {
    /// Client boundary identity within this original source. Separate heard
    /// sentences may have identical text; retries must identify the fact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub playback_id: Option<u64>,
    pub text: String,
    pub at_ms: u64,
    /// A confirmed fragment belongs to the named Jobs. Missing on old schema-3
    /// fragments, which use the source-level `job`/`jobs` attribution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub jobs: Option<Vec<String>>,
    /// Legacy attribution preserved when reading and rewriting existing memory.
    /// New heard facts carry only Job identities and the actual spoken text.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub result_prefixes: Vec<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemorySource {
    pub id: String,
    pub at_ms: u64,
    /// The user's own 听写, empty for a no-input 应答 (Job or returned direct facts).
    pub heard: String,
    pub reply: String,
    pub revision: u64,
    pub state: SourceState,
    pub segments: Vec<MemorySegment>,
    /// The 独立任务 this 应答 reports, so the answer is attributed to the work
    /// rather than to words the user never said. One field cannot name every
    /// job a single confirmed sentence accounted for; `jobs` keeps each of
    /// them. Old files have only `job`, which still counts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job: Option<String>,
    /// Every 独立任务 whose own sentence this source confirmed. Empty on files
    /// written before a source could name more than one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub jobs: Vec<String>,
}
impl MemorySource {
    fn reports(&self, job: &str) -> bool {
        self.job.as_deref() == Some(job) || self.jobs.iter().any(|id| id == job)
    }

    /// Remember `job` without dropping one this source already reports.
    fn note_job(&mut self, job: &str) -> bool {
        if self.reports(job) && self.jobs.iter().any(|id| id == job) {
            return false;
        }
        if let Some(existing) = &self.job
            && !self.jobs.iter().any(|id| id == existing)
        {
            self.jobs.push(existing.clone());
        }
        if !self.jobs.iter().any(|id| id == job) {
            self.jobs.push(job.to_owned());
        }
        self.job = Some(job.to_owned());
        true
    }

    fn turn(&self) -> FinishedTurn {
        FinishedTurn {
            heard: self.heard.clone(),
            reply: self.reply.clone(),
        }
    }

    /// Keep the first `heard` and `reply` characters of this view copy. The
    /// stored source is untouched; segment text follows the shortened reply so
    /// the copy never claims text it does not show.
    pub(crate) fn truncate(&mut self, heard: usize, reply: usize) {
        self.heard = self.heard.chars().take(heard).collect();
        self.reply = self.reply.chars().take(reply).collect();
        let mut left = reply;
        for segment in &mut self.segments {
            if left == 0 {
                segment.text.clear();
                continue;
            }
            let count = segment.text.chars().count();
            if count > left {
                segment.text = segment.text.chars().take(left).collect();
                left = 0;
            } else {
                left -= count;
            }
        }
        self.segments.retain(|segment| !segment.text.is_empty());
    }
    /// Tokens of the 听写 and confirmed 应答 alone. The 原话 thresholds count
    /// this, so a 观察 budget never includes request framing.
    fn raw_tokens(&self) -> usize {
        estimate_tokens(&self.heard).saturating_add(estimate_tokens(&self.reply))
    }
    /// Tokens this view copy spends on its identity alone: the fields a request
    /// repeats for every source. A pending index carrying no text costs only
    /// this, so a long backlog cannot spend the budget on empty envelopes.
    fn index_tokens(&self) -> usize {
        estimate_tokens(
            &json!({"id":self.id,"at_ms":self.at_ms,"state":self.state,"revision":self.revision})
                .to_string(),
        )
    }
    fn tokens(&self) -> usize {
        self.raw_tokens().saturating_add(self.index_tokens())
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Observation {
    id: String,
    text: String,
    kind: String,
    source_ids: Vec<String>,
    at_ms: u64,
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TextCommit {
    origin: String,
    body: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    schema_version: u32,
    next_id: u64,
    generation: u64,
    sources: Vec<MemorySource>,
    observed: HashSet<String>,
    /// Characters of a still-pending source already carried by successful
    /// observation requests. Absent once the source is fully observed.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    coverage: HashMap<String, Coverage>,
    observations: Vec<Observation>,
    /// 观察 a 反思 replaced. Recall and forgetting still reach them, but no
    /// model request carries them and they never count toward a threshold.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    archived: Vec<Observation>,
    reflection: String,
    profile_sources: HashSet<String>,
    profile_commit: Option<TextCommit>,
    /// Set only after every old 独立任务 was invalidated. Open finishes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_forget: Option<PendingForget>,
    /// A 观察 result whose request finished but which is not yet the active
    /// log. Activation appends it or discards it; being here advances nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prepared: Option<batch::PreparedBatch>,
    /// A 反思 result generated from one active-log snapshot and not yet
    /// activated. It replaces only that snapshot and keeps appended 观察.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    prepared_reflection: Option<reflect::PreparedReflection>,
    /// How many 反思 attempts the current snapshot already spent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reflection_attempt: Option<reflect::Attempt>,
    /// Links a completed in-memory deletion to the explicit forget that authorized it.
    #[serde(default, skip_serializing_if = "is_false")]
    forget_recovery_marker: bool,
}
fn is_false(value: &bool) -> bool {
    !*value
}
impl Default for Document {
    fn default() -> Self {
        Self {
            schema_version: SCHEMA,
            next_id: 1,
            generation: 0,
            sources: Vec::new(),
            observed: HashSet::new(),
            coverage: HashMap::new(),
            observations: Vec::new(),
            archived: Vec::new(),
            reflection: String::new(),
            profile_sources: HashSet::new(),
            profile_commit: None,
            pending_forget: None,
            prepared: None,
            prepared_reflection: None,
            reflection_attempt: None,
            forget_recovery_marker: false,
        }
    }
}

/// Source recall and immediate explicit forgetting, available to completion tools.
#[derive(Clone)]
pub struct MemoryTools(Arc<dyn Fn(Value) -> BoxFuture<Result<Value, String>> + Send + Sync>);
impl Default for MemoryTools {
    fn default() -> Self {
        Self(Arc::new(|_| {
            Box::pin(async { Err("memory tools are unavailable".into()) })
        }))
    }
}
impl std::fmt::Debug for MemoryTools {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MemoryTools")
    }
}
impl PartialEq for MemoryTools {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
impl Eq for MemoryTools {}
impl MemoryTools {
    pub fn from_handler(
        handler: impl Fn(Value) -> BoxFuture<Result<Value, String>> + Send + Sync + 'static,
    ) -> Self {
        Self(Arc::new(handler))
    }

    pub async fn call(&self, args: Value) -> Result<Value, String> {
        (self.0)(args).await
    }
}

#[derive(Default)]
struct MaintenanceJob {
    task: Option<JoinHandle<()>>,
    running: bool,
    requested: bool,
}

pub(crate) struct ConfirmedFragment {
    pub(crate) epoch: u64,
    pub(crate) source_id: String,
    pub(crate) playback_id: u64,
    pub(crate) text: String,
    pub(crate) jobs: Vec<String>,
    pub(crate) failure_notice: bool,
}

pub(crate) struct MemoryStore {
    store: Store,
    doc: Mutex<Document>,
    summarize: Summarize,
    budget: MemoryBudget,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    epoch: AtomicU64,
    pub(crate) direct: Arc<crate::direct_calls::DirectCalls>,
    maintenance: Mutex<()>,
    folding: StdMutex<MaintenanceJob>,
    text_commit: StdMutex<()>,
    recording_retries: StdMutex<Vec<JoinHandle<()>>>,
    /// The 独立任务 store this session forgets through. Empty until bind.
    jobs: StdMutex<Option<Arc<crate::jobs::JobStore>>>,
    /// Test hook: pause after job invalidation and before the memory intent.
    #[cfg(test)]
    pause_after_job_invalidation:
        StdMutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    /// Test hook: after the pending deletion is durable, stop before the text
    /// is removed. This is the crash between the two memory writes.
    #[cfg(test)]
    pause_after_forget_intent: AtomicU64,
}
impl MemoryStore {
    /// Test-only convenience: a store with the default 记忆 thresholds.
    /// Startup paths pass what they resolved to [`MemoryStore::open_with_budget`].
    #[cfg(test)]
    pub(crate) fn open(
        dir: &Path,
        summarize: Summarize,
        clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> std::io::Result<Self> {
        Self::open_with_budget(dir, summarize, clock, MemoryBudget::default())
    }

    pub(crate) fn open_with_budget(
        dir: &Path,
        summarize: Summarize,
        clock: Arc<dyn Fn() -> u64 + Send + Sync>,
        budget: MemoryBudget,
    ) -> std::io::Result<Self> {
        validate_tokenizer().map_err(invalid)?;
        fs::create_dir_all(dir)?;
        let store = Store::open(dir)?;
        let stored = store.load()?.unwrap_or_default();
        let mut marked = stored.clone();
        // Only the 观察 activation commit that carried the text advances
        // 覆盖: a stored prefix is where the next request starts, and an
        // 观察 mark still covers its whole source. Rebuilding either here
        // would move the request cursor outside such a commit.
        for source in &mut marked.sources {
            if source.state != SourceState::InProgress {
                continue;
            }
            source.state = SourceState::Restarted;
            source.revision = source
                .revision
                .checked_add(1)
                .ok_or_else(|| invalid("source revision exhausted"))?;
        }
        store
            .write(&stored, &marked)
            .map_err(crate::durable::WriteFailure::into_io)?;
        let mut doc = marked;
        // A crash after the job invalidation left the deletion unfinished.
        // Finish it before anything can recall or prompt with the old text.
        // A failed write keeps the intent, so the next open tries again.
        forget::recover_document(&store, &mut doc)?;
        Ok(Self {
            store,
            epoch: AtomicU64::new(doc.generation),
            direct: forget::open_direct(&doc),
            doc: Mutex::new(doc),
            summarize,
            budget,
            clock,
            maintenance: Mutex::new(()),
            folding: StdMutex::new(MaintenanceJob::default()),
            text_commit: StdMutex::new(()),
            recording_retries: StdMutex::new(Vec::new()),
            jobs: StdMutex::new(None),
            #[cfg(test)]
            pause_after_job_invalidation: StdMutex::new(None),
            #[cfg(test)]
            pause_after_forget_intent: AtomicU64::new(0),
        })
    }

    /// Pause after durable job invalidation without holding the JobStore lock.
    #[cfg(test)]
    pub(crate) fn pause_after_job_invalidation(
        &self,
    ) -> (std::sync::mpsc::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (entered, wait_for_resume) = std::sync::mpsc::channel();
        let (resume, released) = std::sync::mpsc::channel();
        *self
            .pause_after_job_invalidation
            .lock()
            .expect("memory forget pause") = Some((entered, released));
        (wait_for_resume, resume)
    }

    /// Stop `forget` once the deletion intent is durable and before sources go.
    #[cfg(test)]
    pub(crate) fn pause_after_forget_intent(&self) {
        self.pause_after_forget_intent.store(1, Ordering::SeqCst);
    }

    /// Test-only: one preparation and no activation, which is the durable state
    /// a crash between the two commits of a batch leaves behind.
    #[cfg(test)]
    pub(crate) async fn prepare_only(&self, force: bool) -> Result<bool, String> {
        let persona = read_text(&self.text_path(TextTarget::Persona)).map_err(|e| e.to_string())?;
        let profile = read_text(&self.text_path(TextTarget::Profile)).map_err(|e| e.to_string())?;
        self.prepare_observations(force, None, &persona, &profile)
            .await
    }

    /// Forget uses this store to invalidate every old 独立任务 before deleting
    /// text. The two files cannot commit together, so the job write is first
    /// and a failure there leaves the 记忆 text untouched.
    pub(crate) fn attach_jobs(&self, jobs: Arc<crate::jobs::JobStore>) {
        forget::attach_jobs(self, jobs);
    }
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    fn job_invalid(&self, id: &str) -> bool {
        self.jobs
            .lock()
            .expect("jobs")
            .as_ref()
            .is_some_and(|jobs| jobs.is_invalid(id))
    }
    fn recent_budget(&self) -> usize {
        self.budget.retained_raw_tokens
    }
    fn text_path(&self, target: TextTarget) -> PathBuf {
        self.store.path().with_file_name(target.name())
    }
    pub(crate) fn contents(&self, target: TextTarget) -> String {
        match read_text(&self.text_path(target)) {
            Ok(value) => value,
            Err(error) => {
                tracing::error!(%error,"cannot read memory text");
                String::new()
            }
        }
    }

    pub(crate) async fn view(self: &Arc<Self>, heard: &str) -> PromptView {
        self.view_for(heard, None).await
    }

    pub(crate) async fn view_for(
        self: &Arc<Self>,
        heard: &str,
        current_source_id: Option<&str>,
    ) -> PromptView {
        let mut error = self.store.retry().err().map(|error| error.to_string());
        let mut doc = self.doc.lock().await;
        {
            let _guard = self.text_commit.lock().expect("memory text");
            // A deletion whose job invalidation landed is not readable, even in
            // this process, while its final write is still unfinished. The
            // document stays as stored: clearing it here would drop the intent.
            if let Err(message) = forget::recover(self, &mut doc) {
                error = Some(message.to_string());
            }
        }
        // While the intent is still unfinished, answer as if the old text were
        // already gone. The stored document keeps the intent for the next try.
        let readable = if doc.pending_forget.is_some() {
            let mut hidden = doc.clone();
            hidden.sources.clear();
            hidden.observations.clear();
            hidden.archived.clear();
            hidden.reflection.clear();
            hidden.observed.clear();
            hidden.coverage.clear();
            hidden.prepared = None;
            hidden.prepared_reflection = None;
            hidden.reflection_attempt = None;
            hidden
        } else {
            doc.clone()
        };
        let chunk::RecentView {
            sources,
            truncated_source_ids,
        } = chunk::select_recent(&readable, self.recent_budget());
        let recent_sources = sources
            .into_iter()
            .filter(|source| Some(source.id.as_str()) != current_source_id)
            .collect::<Vec<_>>();
        let unobserved_source_ids = recent_sources
            .iter()
            .filter(|s| !readable.observed.contains(&s.id))
            .map(|s| s.id.clone())
            .collect();
        let mut excluded: HashSet<_> = recent_sources.iter().map(|s| s.id.as_str()).collect();
        excluded.extend(current_source_id);
        let retrieved = search_sources(&readable, heard, &excluded, MAX_RECALLED)
            .into_iter()
            .map(|s| source_value(s, 0, 1000))
            .map(|v| v.to_string())
            .collect();
        let summary = if readable.observations.is_empty() && readable.reflection.is_empty() {
            None
        } else {
            Some(
                json!({"reflection":readable.reflection,"observations":readable.observations})
                    .to_string(),
            )
        };
        let mut text = |target| match read_text(&self.text_path(target)) {
            Ok(value) => value,
            Err(message) => {
                error = Some(message.to_string());
                String::new()
            }
        };
        let persona = text(TextTarget::Persona);
        // profile_commit means the authorized replacement has not landed. The
        // file may still be the old 档案, so a prompt must not read it. The
        // recovery error above stays, and an unfinished pending_forget is the
        // same window before that commit is stored.
        let profile = if doc.profile_commit.is_some() || doc.pending_forget.is_some() {
            String::new()
        } else {
            text(TextTarget::Profile)
        };
        let epoch = readable.generation;
        drop(doc);
        let tools = self.tools(None);
        self.spawn_maintenance();
        PromptView {
            recent: recent_sources.iter().map(MemorySource::turn).collect(),
            recent_sources,
            unobserved_source_ids,
            truncated_source_ids: truncated_source_ids
                .into_iter()
                .filter(|id| Some(id.as_str()) != current_source_id)
                .collect(),
            summary,
            retrieved,
            persona,
            profile,
            error,
            memory_epoch: epoch,
            memory: tools,
            current_source_id: current_source_id.map(str::to_owned),
            ..Default::default()
        }
    }

    fn spawn_maintenance(self: &Arc<Self>) {
        let mut job = self.folding.lock().expect("memory maintenance");
        job.requested = true;
        if job.running {
            return;
        }
        job.running = true;
        job.requested = false;
        let memory = Arc::clone(self);
        job.task = Some(tokio::spawn(async move {
            loop {
                let result = memory.maintain(false, None).await;
                if let Err(error) = &result {
                    tracing::warn!(%error,"memory maintenance deferred; sources and observations retained");
                }
                let progressed = matches!(result, Ok(true));
                let doc = memory.doc.lock().await;
                let mut job = memory.folding.lock().expect("memory maintenance");
                // A pass that changed nothing retires here even when a queued
                // request asked for it: short turns leave no worker behind.
                let keep = progressed || job.requested;
                if keep && memory.work_pending(&doc) {
                    job.requested = false;
                    continue;
                }
                // Retire under the source lock so a terminal write cannot miss its worker.
                job.running = false;
                job.task.take();
                break;
            }
        }));
    }
    fn needs_reflection(&self, doc: &Document) -> bool {
        self.budget
            .observation_precompute_reached(observation_tokens(doc))
    }
    /// Whether a prepared 反思 may become the active log. Its own activation
    /// budget decides that; the foreground cannot spend the candidate early.
    fn reflection_activation_due(&self, doc: &Document) -> bool {
        doc.prepared_reflection.is_some()
            && self
                .budget
                .observation_activation_reached(observation_tokens(doc))
    }
    /// Whether one 反思 request may start now: the log reached its precompute
    /// budget, no candidate is waiting, and this snapshot has attempts left.
    fn reflection_precompute_due(&self, doc: &Document) -> bool {
        self.needs_reflection(doc)
            && doc.prepared_reflection.is_none()
            && reflect::attempts_left(doc)
    }
    /// Whether 观察 that is already prepared may become the active log. Below
    /// the activation budget the prepared result stays durable and the 原话 it
    /// covers stays visible as 原话.
    fn activation_due(&self, doc: &Document, pressure: bool) -> bool {
        doc.prepared.is_some()
            && (pressure || pending_raw_tokens(doc) >= self.budget.raw_activation_tokens)
    }
    /// Whether one more 观察 request may start now. A turn that ends below the
    /// interval spends no model call; the foreground may skip the interval
    /// because it is already out of room.
    fn observation_due(&self, doc: &Document, pressure: bool) -> bool {
        pressure
            || (doc.prepared.is_none()
                && pending_raw_tokens(doc) >= self.budget.observation_interval_tokens)
    }
    /// Whether one maintenance pass would do anything now. This is what keeps a
    /// short turn from leaving a worker spinning on a threshold it cannot reach.
    fn work_pending(&self, doc: &Document) -> bool {
        self.activation_due(doc, false)
            || self.observation_due(doc, false)
            || self.reflection_activation_due(doc)
            || self.reflection_precompute_due(doc)
    }
    /// Whether the foreground has anything 记忆 can do for this request.
    fn pressure_pending(&self, doc: &Document) -> bool {
        self.reflection_precompute_due(doc)
            || doc.prepared.is_some()
            || doc
                .sources
                .iter()
                .any(|source| !doc.observed.contains(&source.id))
    }
    /// Activate the prepared batch when the 原话 waiting for it reached the
    /// activation budget.
    async fn activate_prepared(&self, pressure: bool) -> Result<batch::Activation, String> {
        let due = {
            let doc = self.doc.lock().await;
            self.activation_due(&doc, pressure)
        };
        batch::activate(self, due).await
    }
    /// The maintenance document the adapter receives. The same text sizes its
    /// admission test, so nothing is measured twice with different formulas.
    fn envelope(&self, doc: &Document, sources: Vec<Value>, reflecting: bool) -> String {
        json!({
            "phase": if reflecting { "reflection" } else { "observation" },
            "reflection": doc.reflection,
            "observations": doc.observations,
            "sources": sources,
            "observation_limit": MAX_EXTRACTED_OBSERVATIONS,
            "observation_token_budget": self.budget.reflection_target_tokens,
            "reflection_token_budget": self.budget.reflection_body_tokens,
        })
        .to_string()
    }
    /// What the source fragments alone may spend: the smaller of the request
    /// the adapter would admit and the 观察 batch budget.
    fn fragment_budget(&self, doc: &Document) -> usize {
        self.budget
            .app_input_tokens
            .saturating_sub(estimate_tokens(&self.envelope(doc, Vec::new(), false)))
            .min(self.budget.observation_batch_tokens)
    }
    /// One background or foreground maintenance pass.
    ///
    /// Returns whether it committed anything. A pass starts at most one 观察
    /// request and only once the pending 原话 reached the 观察 interval, so a
    /// short turn costs no model call. `pressure` is the foreground running out
    /// of room: it may activate a prepared batch and observe without waiting for
    /// the interval.
    async fn maintain(&self, pressure: bool, current: Option<&str>) -> Result<bool, String> {
        let _single = self.maintenance.lock().await;
        let persona = read_text(&self.text_path(TextTarget::Persona)).map_err(|e| e.to_string())?;
        self.recover_pending().await?;
        // A batch an earlier run prepared is finished before any new request:
        // it already names the 原话 ranges it covers and needs no model call.
        if matches!(
            self.activate_prepared(pressure).await?,
            batch::Activation::Activated
        ) {
            return Ok(true);
        }
        // A prepared 反思 also costs no model call: activate it before asking
        // for more work. It replaces only the snapshot it was generated from.
        let reflection_due = {
            let doc = self.doc.lock().await;
            self.reflection_activation_due(&doc)
        };
        if matches!(
            reflect::activate(self, reflection_due).await?,
            reflect::Activation::Activated
        ) {
            return Ok(true);
        }
        let profile = read_text(&self.text_path(TextTarget::Profile)).map_err(|e| e.to_string())?;
        let observing = {
            let doc = self.doc.lock().await;
            self.observation_due(&doc, pressure)
        };
        if observing {
            // One batch can go stale while the model runs: an append, a finish or a
            // 遗忘 changes its sources. Prepare again at most once, so the
            // foreground never drains a backlog, and every attempt is one request.
            // Nothing left to observe falls through to the 反思 stage: the
            // pressure that forced this pass may be about the 观察 log instead.
            let mut discarded = 0u32;
            loop {
                if !self
                    .prepare_observations(pressure, current, &persona, &profile)
                    .await?
                {
                    if discarded == 0 {
                        break;
                    }
                    return Ok(false);
                }
                match self.activate_prepared(pressure).await? {
                    batch::Activation::Activated => return Ok(true),
                    // The candidate is the result of this pass; it becomes the active
                    // log once the 原话 waiting for 观察 reaches the activation budget.
                    batch::Activation::Waiting => return Ok(true),
                    // The 原话 changed while the model ran, so read it again once.
                    batch::Activation::Discarded => {
                        discarded = discarded.saturating_add(1);
                        if discarded >= 2 {
                            return Err("a prepared 观察 batch no longer matched the 原话 it covers; nothing was activated and those sources stay pending".into());
                        }
                    }
                }
            }
        }
        let (reflecting, activation_reached) = {
            let doc = self.doc.lock().await;
            (
                self.reflection_precompute_due(&doc),
                self.budget
                    .observation_activation_reached(observation_tokens(&doc)),
            )
        };
        if !reflecting {
            return Ok(false);
        }
        // Precomputing is optional background work, so a failed attempt keeps
        // the old log and the turn continues. A log already at its activation
        // budget has to be compressed for the foreground to keep fitting, so
        // there the failure is reported like any other maintenance failure.
        // A 反思 candidate is prepared below its activation budget and becomes
        // the active log only when that budget is reached. Reaching it with no
        // candidate (a failed precompute) is bounded by [`reflect::attempts_left`].
        match self.prepare_reflection(persona, profile).await {
            Ok(true) => {
                let due = {
                    let doc = self.doc.lock().await;
                    self.reflection_activation_due(&doc)
                };
                let activation = reflect::activate(self, due).await?;
                Ok(!matches!(activation, reflect::Activation::Discarded))
            }
            Ok(false) => Ok(false),
            Err(reason) if activation_reached => Err(reason),
            Err(reason) => {
                tracing::warn!(%reason, "反思 deferred; the previous observation log and all 原话 are retained");
                Ok(false)
            }
        }
    }

    /// Finish an unfinished 遗忘 or 档案 commit before any text is read.
    async fn recover_pending(&self) -> Result<(), String> {
        let mut doc = self.doc.lock().await;
        let _guard = self.text_commit.lock().expect("memory text");
        forget::recover(self, &mut doc).map_err(|error| {
            format!(
                "memory recovery could not be finished: {error}; maintenance did not read the old text"
            )
        })
    }

    /// Ask the maintenance model for one 观察 batch and persist it as prepared.
    ///
    /// Returns `false` when there is nothing to observe, or when the 遗忘代次
    /// the result was generated under no longer holds.
    async fn prepare_observations(
        &self,
        pressure: bool,
        current: Option<&str>,
        persona: &str,
        profile: &str,
    ) -> Result<bool, String> {
        let (batch, previous, epoch) = {
            let doc = self.doc.lock().await;
            let budget = self.fragment_budget(&doc);
            let batch = chunk::select_batch(&doc, pressure, current, budget, &|sources| {
                self.summarize
                    .fits(&self.envelope(&doc, sources.to_vec(), false), profile)
            })?;
            if batch.is_empty() {
                return Ok(false);
            }
            let sources: Vec<Value> = batch.iter().map(|chunk| chunk.value.clone()).collect();
            (batch, self.envelope(&doc, sources, false), doc.generation)
        };
        let result = self
            .summarize
            .extract(
                Some(previous),
                batch.iter().map(chunk::Chunk::turn).collect(),
                persona.to_owned(),
                profile.to_owned(),
            )
            .await?;
        let extraction = parse_extraction(&result, self.budget.reflection_body_tokens)?;
        batch::prepare(self, epoch, &batch, extraction, profile).await
    }

    /// Ask the maintenance model for one 反思 candidate and persist it as
    /// prepared. Nothing is replaced until [`reflect::activate`] runs at the
    /// activation budget; a failed attempt is counted and the old log stays.
    async fn prepare_reflection(&self, persona: String, profile: String) -> Result<bool, String> {
        let (previous, epoch) = {
            let doc = self.doc.lock().await;
            (self.envelope(&doc, Vec::new(), true), doc.generation)
        };
        let extraction = match self
            .summarize
            .extract(Some(previous), Vec::new(), persona, profile)
            .await
        {
            Ok(result) => parse_extraction(&result, self.budget.reflection_body_tokens),
            Err(reason) => Err(reason),
        };
        reflect::prepare(self, epoch, extraction).await
    }

    /// Name a current source before model output. `heard` is empty only for an
    /// admitted no-input answer: it records no invented user words or Job ID.
    pub(crate) async fn record_input(
        self: &Arc<Self>,
        heard: &str,
        gate: &crate::turn::TurnGate,
        generation: u64,
    ) -> std::io::Result<Option<String>> {
        let mut doc = self.doc.lock().await;
        if generation != gate.generation() {
            return Ok(None);
        }
        let mut next = doc.clone();
        let id = format!("source-{}", next.next_id);
        next.next_id = next
            .next_id
            .checked_add(1)
            .ok_or_else(|| invalid("memory ID exhausted"))?;
        next.sources.push(MemorySource {
            id: id.clone(),
            at_ms: (self.clock)(),
            heard: heard.to_owned(),
            reply: String::new(),
            revision: 1,
            state: SourceState::InProgress,
            segments: Vec::new(),
            job: None,
            jobs: Vec::new(),
        });
        let saved = self.store.commit_guarded(&mut doc, next, || {
            match gate.commit_if_live(generation, || Ok(())) {
                Some(result) => result.map(|()| true),
                None => Ok(false),
            }
        });
        if !saved.map_err(crate::durable::WriteFailure::into_io)? {
            return Ok(None);
        }
        after_save_hook(self.store.path());
        drop(doc);
        Ok(Some(id))
    }

    /// A 应答 that reports one finished 独立任务. It has no 听写: the source is
    /// attributed to the job instead, and only confirmed segments join it. A job
    /// an explicit 遗忘 already invalidated does not get a new source.
    pub(crate) async fn record_delivery(&self, job: &str) -> std::io::Result<String> {
        if self.job_invalid(job) {
            return Err(std::io::Error::other(
                "this 独立任务 was forgotten; its result is not recorded",
            ));
        }
        let mut doc = self.doc.lock().await;
        let mut next = doc.clone();
        let id = format!("source-{}", next.next_id);
        next.next_id = next
            .next_id
            .checked_add(1)
            .ok_or_else(|| invalid("memory ID exhausted"))?;
        next.sources.push(MemorySource {
            id: id.clone(),
            at_ms: (self.clock)(),
            heard: String::new(),
            reply: String::new(),
            revision: 1,
            state: SourceState::InProgress,
            segments: Vec::new(),
            job: Some(job.to_owned()),
            jobs: vec![job.to_owned()],
        });
        commit(&self.store, &mut doc, next)?;
        drop(doc);
        Ok(id)
    }

    pub(crate) async fn finish_source(
        self: &Arc<Self>,
        id: &str,
        state: SourceState,
    ) -> std::io::Result<()> {
        let mut doc = self.doc.lock().await;
        // A previous finish may be visible in this document without being
        // durable. Even an idempotent return must complete that write first.
        self.store.retry()?;
        let mut next = doc.clone();
        let Some(source) = next.sources.iter_mut().find(|source| source.id == id) else {
            return Ok(());
        };
        if source.state != SourceState::InProgress {
            return Ok(());
        }
        source.state = state;
        source.revision = source
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("source revision exhausted"))?;
        unobserve(&mut next, id);
        commit(&self.store, &mut doc, next)?;
        drop(doc);
        self.spawn_maintenance();
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn append_segment(
        self: &Arc<Self>,
        epoch: u64,
        id: &str,
        text: &str,
    ) -> std::io::Result<()> {
        self.append_source_segment(epoch, id, text, &[SourceState::InProgress], &[], None)
            .await
    }

    /// Persist the confirmed sentence and every Job it reports in one memory write.
    #[cfg(test)]
    pub(crate) async fn append_result_segment(
        self: &Arc<Self>,
        epoch: u64,
        id: &str,
        text: &str,
        jobs: &[String],
    ) -> std::io::Result<()> {
        if self.epoch() != epoch {
            return Err(std::io::Error::other(
                "memory generation changed before playback confirmation",
            ));
        }
        self.append_source_segment(epoch, id, text, &[SourceState::InProgress], jobs, None)
            .await
    }

    /// Persist an accepted confirmation by identity, including after the
    /// transport ended. This interface owns visible-write sync recovery.
    pub(crate) async fn record_confirmed(
        self: &Arc<Self>,
        fact: &ConfirmedFragment,
    ) -> std::io::Result<()> {
        let states: &[SourceState] = if fact.failure_notice {
            &[SourceState::Failed]
        } else {
            &[
                SourceState::InProgress,
                SourceState::Interrupted,
                SourceState::Failed,
                SourceState::Disconnected,
            ]
        };
        self.append_source_segment(
            fact.epoch,
            &fact.source_id,
            &fact.text,
            states,
            &fact.jobs,
            Some(fact.playback_id),
        )
        .await
    }

    /// Only accepted heard facts outlive a connection. No staged changes or
    /// unconfirmed speech enter these managed, recording-only retries.
    pub(crate) fn retain_confirmed(self: &Arc<Self>, facts: Vec<(ConfirmedFragment, SourceState)>) {
        if facts.is_empty() {
            return;
        }
        let memory = Arc::clone(self);
        let task = tokio::spawn(async move {
            for (fact, state) in facts {
                loop {
                    if fact.epoch != memory.epoch()
                        || fact.jobs.iter().any(|job| memory.job_invalid(job))
                    {
                        break;
                    }
                    match memory.record_confirmed(&fact).await {
                        Ok(()) => {
                            if memory.finish_source(&fact.source_id, state).await.is_ok() {
                                break;
                            }
                        }
                        Err(error) => tracing::error!(%error, "断线后已确认片段保存等待重试"),
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
                }
            }
        });
        let mut tasks = self.recording_retries.lock().expect("confirmed recordings");
        tasks.retain(|task| !task.is_finished());
        tasks.push(task);
    }

    pub(crate) fn abort_recordings(&self) {
        for task in self
            .recording_retries
            .lock()
            .expect("confirmed recordings")
            .drain(..)
        {
            task.abort();
        }
    }

    async fn append_source_segment(
        self: &Arc<Self>,
        epoch: u64,
        id: &str,
        text: &str,
        states: &[SourceState],
        jobs: &[String],
        playback_id: Option<u64>,
    ) -> std::io::Result<()> {
        self.store.retry()?;
        let mut doc = self.doc.lock().await;
        if doc.generation != epoch {
            return if jobs.is_empty() {
                Ok(())
            } else {
                Err(std::io::Error::other(
                    "memory generation changed before playback confirmation",
                ))
            };
        }
        let mut next = doc.clone();
        let Some(source) = next.sources.iter_mut().find(|source| source.id == id) else {
            return if jobs.is_empty() {
                Ok(())
            } else {
                Err(std::io::Error::other("playback source missing"))
            };
        };
        if source
            .job
            .as_deref()
            .is_some_and(|job| self.job_invalid(job))
        {
            return if jobs.is_empty() {
                Ok(())
            } else {
                Err(std::io::Error::other("the source's Job was forgotten"))
            };
        }
        if !states.contains(&source.state) {
            return if jobs.is_empty() {
                Ok(())
            } else {
                Err(std::io::Error::other(
                    "source ended before playback confirmation",
                ))
            };
        }
        // Retrying the same heard fact must not append it twice.
        if playback_id.is_some_and(|id| {
            source
                .segments
                .iter()
                .any(|segment| segment.playback_id == Some(id))
        }) {
            return Ok(());
        }
        for job in jobs {
            if self.job_invalid(job) {
                return Err(std::io::Error::other(
                    "this 独立任务 was forgotten; its result is not recorded",
                ));
            }
            source.note_job(job);
        }
        let reply_before = source.reply.chars().count();
        source.segments.push(MemorySegment {
            playback_id,
            text: text.to_owned(),
            at_ms: (self.clock)(),
            jobs: Some(jobs.to_vec()),
            result_prefixes: Vec::new(),
        });
        source.reply.push_str(text);
        let ended = source.state != SourceState::InProgress;
        source.revision = source
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("source revision exhausted"))?;
        // Text confirmed after an earlier observation is not covered by it; the
        // heard side keeps the progress it already had.
        if next.observed.remove(id) {
            let covered = Coverage {
                heard: source.heard.chars().count(),
                reply: reply_before,
            };
            next.coverage.insert(id.to_owned(), covered);
        }
        commit(&self.store, &mut doc, next)?;
        drop(doc);
        if ended {
            self.spawn_maintenance();
        }
        Ok(())
    }

    pub(crate) async fn commit_playback_at(
        self: &Arc<Self>,
        epoch: u64,
        source_id: Option<&str>,
        texts: &mut crate::StagedTexts,
        authority: Option<(&crate::turn::TurnGate, u64)>,
    ) -> std::io::Result<()> {
        let result = {
            let mut doc = self.doc.lock().await;
            let mut commit_playback = || {
                let _guard = self.text_commit.lock().expect("memory text");
                // Idempotent completion still verifies any visible unsynced file.
                self.store.retry()?;
                if self.epoch() != epoch {
                    *texts = crate::StagedTexts::default();
                    return Ok(());
                }
                recover_profile(&self.store, &mut doc)?;
                let mut conflicts = Vec::new();
                let mut accepted = [None, None];
                for target in [TextTarget::Persona, TextTarget::Profile] {
                    if let Some(staged) = texts.slots[target.index()].as_ref() {
                        let current = read_text(&self.text_path(target))?;
                        if current == staged.origin || current == staged.body {
                            accepted[target.index()] = Some(staged.clone());
                        } else {
                            conflicts.push(format!(
                                "{} changed since completion began; retained current version",
                                target.name()
                            ));
                        }
                    }
                }
                let mut next = doc.clone();
                if let Some(id) = source_id {
                    let Some(source) = next.sources.iter_mut().find(|source| source.id == id)
                    else {
                        return Ok(());
                    };
                    match source.state {
                        SourceState::InProgress => {
                            source.state = SourceState::Completed;
                            source.revision = source
                                .revision
                                .checked_add(1)
                                .ok_or_else(|| invalid("source revision exhausted"))?;
                            unobserve(&mut next, id);
                        }
                        SourceState::Completed => {}
                        _ => return Ok(()),
                    }
                }
                let accepted_profile = accepted[TextTarget::Profile.index()].is_some();
                if let Some(profile) = accepted[TextTarget::Profile.index()].take() {
                    next.profile_commit = Some(TextCommit {
                        origin: profile.origin,
                        body: profile.body,
                    });
                }
                commit(&self.store, &mut doc, next)?;
                recover_profile(&self.store, &mut doc)?;
                if accepted_profile {
                    texts.take(TextTarget::Profile);
                }
                if let Some(persona) = accepted[TextTarget::Persona.index()].take() {
                    atomic_write(
                        &self.text_path(TextTarget::Persona),
                        persona.body.as_bytes(),
                    )?;
                    texts.take(TextTarget::Persona);
                }
                if conflicts.is_empty() {
                    Ok(())
                } else {
                    Err(invalid(conflicts.join("; ")))
                }
            };
            match authority {
                Some((gate, generation)) => gate
                    .commit_if_live(generation, commit_playback)
                    .unwrap_or(Ok(())),
                None => commit_playback(),
            }
        };
        self.spawn_maintenance();
        result
    }
    /// Commit the 人格 and 档案 a background run staged. A file that changed
    /// since the run began keeps what it has now, and the error names it so the
    /// discarded change is answerable instead of looking committed.
    pub(crate) fn commit_texts_at(
        &self,
        epoch: u64,
        mut texts: crate::StagedTexts,
    ) -> std::io::Result<()> {
        let _guard = self.text_commit.lock().expect("memory text");
        if self.epoch() != epoch {
            return Ok(());
        }
        for target in [TextTarget::Persona, TextTarget::Profile] {
            if let Some(staged) = texts.take(target) {
                let path = self.text_path(target);
                if read_text(&path)? != staged.origin {
                    return Err(std::io::Error::other(format!(
                        "{} changed since completion began; retained current version",
                        target.name()
                    )));
                }
                atomic_write(&path, staged.body.as_bytes())?;
            }
        }
        Ok(())
    }
    pub(crate) fn tools(
        self: &Arc<Self>,
        authority: Option<(Arc<crate::turn::TurnGate>, u64)>,
    ) -> MemoryTools {
        let memory = Arc::clone(self);
        MemoryTools::from_handler(move |args| {
            let memory = Arc::clone(&memory);
            let authority = authority.clone();
            Box::pin(async move { memory.call(args, authority).await })
        })
    }

    async fn call(
        &self,
        args: Value,
        authority: Option<(Arc<crate::turn::TurnGate>, u64)>,
    ) -> Result<Value, String> {
        self.store.retry().map_err(|error| error.to_string())?;
        match args.get("action").and_then(Value::as_str) {
            Some("recall") => self.recall(&args).await,
            Some("forget") => self.forget(&args, authority).await,
            Some("compact") => self.compact(&args).await,
            _ => Err("unknown memory action; use recall or forget".into()),
        }
    }
    async fn compact(&self, args: &Value) -> Result<Value, String> {
        // The foreground never shows more 原话 than the 观察 保留 budget; the rest
        // stays reachable through recall.
        let budget = number(
            args,
            "budget",
            self.recent_budget(),
            0,
            self.budget.app_input_tokens,
        )?
        .min(self.budget.retained_raw_tokens);
        let current_source_id = args.get("current_source_id").and_then(Value::as_str);
        // The foreground may fund the view, not drain the whole backlog; the
        // background worker owns the rest. Each pass is one bounded batch.
        for _ in 0..2 {
            let pending = {
                let mut doc = self.doc.lock().await;
                {
                    let _guard = self.text_commit.lock().expect("memory text");
                    forget::recover(self, &mut doc).map_err(|error| {
                        format!("memory recovery could not be finished: {error}; the old text is not available")
                    })?;
                }
                self.pressure_pending(&doc)
            };
            if !pending {
                break;
            }
            self.maintain(true, current_source_id).await?;
        }
        let doc = self.doc.lock().await;
        if doc.pending_forget.is_some() {
            return Err("a deletion is still pending; the old text is not available".into());
        }
        let chunk::RecentView {
            sources,
            truncated_source_ids,
        } = chunk::select_recent(&doc, budget);
        let recent_sources = sources
            .into_iter()
            .filter(|source| Some(source.id.as_str()) != current_source_id)
            .collect::<Vec<_>>();
        let unobserved_source_ids = recent_sources
            .iter()
            .filter(|source| !doc.observed.contains(&source.id))
            .map(|source| source.id.clone())
            .collect::<Vec<_>>();
        let truncated_source_ids = truncated_source_ids
            .into_iter()
            .filter(|id| Some(id.as_str()) != current_source_id)
            .collect::<Vec<_>>();
        let summary = if doc.observations.is_empty() && doc.reflection.is_empty() {
            None
        } else {
            Some(json!({"reflection":doc.reflection,"observations":doc.observations}).to_string())
        };
        let profile = read_text(&self.text_path(TextTarget::Profile)).map_err(|e| e.to_string())?;
        Ok(
            json!({"summary":summary,"recent_sources":recent_sources,"unobserved_source_ids":unobserved_source_ids,"truncated_source_ids":truncated_source_ids,"memory_epoch":doc.generation,"profile":profile}),
        )
    }
    async fn recall(&self, args: &Value) -> Result<Value, String> {
        let limit = number(args, "limit", MAX_RECALLED, 1, MAX_RECALLED)?;
        let offset = number(args, "offset", 0, 0, usize::MAX)?;
        let page_offset = number(args, "page_offset", 0, 0, usize::MAX)?;
        let chars = number(args, "max_chars", 2000, 1, 4000)?;
        let ids = ids_arg(args, false)?;
        let query = args.get("query").and_then(Value::as_str).unwrap_or("");
        if query.len() > 4000 {
            return Err("recall query exceeds 4000 bytes".into());
        }
        if ids.is_empty() && query.trim().is_empty() {
            return Err("recall requires query or source_ids".into());
        }
        let mut doc = self.doc.lock().await;
        {
            let _guard = self.text_commit.lock().expect("memory text");
            forget::recover(self, &mut doc).map_err(|error| {
                format!(
                    "memory recovery could not be finished: {error}; the old text is not available"
                )
            })?;
        }
        let sources = if ids.is_empty() {
            search_sources(&doc, query, &HashSet::new(), usize::MAX)
        } else {
            for id in &ids {
                if !doc.sources.iter().any(|s| &s.id == id) {
                    return Err(format!("unknown source ID {id}"));
                }
            }
            doc.sources.iter().filter(|s| ids.contains(&s.id)).collect()
        };
        let total_matches = sources.len();
        let mut values = Vec::new();
        let token_budget = self.budget.app_input_tokens / 6;
        if let Some(flag) = args.get("include_all_ids") {
            let include = flag.as_bool().ok_or("include_all_ids must be boolean")?;
            if include {
                let matching_source_ids: Vec<_> = sources.iter().map(|s| s.id.as_str()).collect();
                let result = json!({"matching_source_ids":matching_source_ids,"total_matches":total_matches,"next_page_offset":null,"sources":[],"observations":[]});
                if estimate_tokens(&result.to_string()) > token_budget {
                    return Err("complete matching IDs exceed recall budget; narrow query and collect all pages before claiming complete deletion".into());
                }
                return Ok(result);
            }
        }
        'page: for source in sources.into_iter().skip(page_offset).take(limit) {
            let mut size = chars;
            loop {
                let value = source_value(source, offset, size);
                let mut candidate = values.clone();
                candidate.push(value.clone());
                if estimate_tokens(&json!({"sources":candidate,"observations":[],"total_matches":total_matches,"next_page_offset":page_offset+candidate.len()}).to_string())<=token_budget {values.push(value);break;}
                if !values.is_empty() {
                    break 'page;
                }
                if size <= 1 {
                    return Err("memory result metadata does not fit recall budget".into());
                }
                size /= 2;
            }
        }
        let next = page_offset.saturating_add(values.len());
        let next_page_offset = (next < total_matches).then_some(next);
        let selected: HashSet<_> = values.iter().filter_map(|v| v["id"].as_str()).collect();
        let mut observations = Vec::new();
        for observation in doc
            .observations
            .iter()
            .chain(doc.archived.iter())
            .filter(|o| o.source_ids.iter().any(|id| selected.contains(id.as_str())))
            .take(10)
        {
            let mut candidate = observations.clone();
            candidate.push(observation);
            if estimate_tokens(&json!({"sources":values,"observations":candidate,"total_matches":total_matches,"next_page_offset":next_page_offset}).to_string())>token_budget {break;}
            observations.push(observation);
        }
        Ok(
            json!({"sources":values,"observations":observations,"total_matches":total_matches,"next_page_offset":next_page_offset}),
        )
    }
    async fn forget(
        &self,
        args: &Value,
        authority: Option<(Arc<crate::turn::TurnGate>, u64)>,
    ) -> Result<Value, String> {
        forget::Transaction::new(self)
            .execute(args, authority)
            .await
    }
    pub(crate) fn abort_maintenance(&self) {
        let mut job = self.folding.lock().expect("memory maintenance");
        if let Some(task) = job.task.take() {
            task.abort();
        }
        job.running = false;
        job.requested = false;
    }
    pub(crate) async fn quiesce(&self) {
        let recordings: Vec<_> = self
            .recording_retries
            .lock()
            .expect("confirmed recordings")
            .drain(..)
            .collect();
        for task in &recordings {
            task.abort();
        }
        for mut task in recordings {
            let _ = tokio::time::timeout(QUIESCE_BOUND, &mut task).await;
        }
        let task = self.folding.lock().expect("memory maintenance").task.take();
        if let Some(mut task) = task
            && tokio::time::timeout(QUIESCE_BOUND, &mut task)
                .await
                .is_err()
        {
            task.abort();
        }
    }
}

/// Size of the active 观察 log: the one measure that starts a 反思.
fn observation_tokens(doc: &Document) -> usize {
    estimate_tokens(&json!(doc.observations).to_string())
}

/// 原话 of sources that still wait for 观察: the only measure the 观察
/// thresholds count. It is the stored 听写 and confirmed 应答, never raw
/// tool/MCP data, which does not become a source at all. An open turn counts
/// because a foreground batch may already cover it; the background only
/// observes a source once it ends.
fn pending_raw_tokens(doc: &Document) -> usize {
    doc.sources
        .iter()
        .filter(|source| !doc.observed.contains(&source.id))
        .map(|source| uncovered_raw_tokens(doc, source))
        .sum()
}

/// 听写 and confirmed 应答 this source still waits to have observed. Text an
/// activated 观察 already carried is not counted again: charging the whole
/// source would move both the 观察 interval and the activation budget away from
/// the text they measure.
fn uncovered_raw_tokens(doc: &Document, source: &MemorySource) -> usize {
    let covered = Coverage::of(doc, &source.id);
    let heard: String = source.heard.chars().skip(covered.heard).collect();
    let reply: String = source.reply.chars().skip(covered.reply).collect();
    estimate_tokens(&heard).saturating_add(estimate_tokens(&reply))
}

/// Reject entries that name something the request did not carry: a source it
/// never showed, an unknown kind, or a superseded 观察 that no longer exists.
///
/// `doc` is the document the reply is applied to. A prepared batch is checked
/// again against the document it activates on, because both a 遗忘 and an
/// activation can change what exists in between.
fn check_entries(
    doc: &Document,
    supplied_ids: &HashSet<String>,
    entries: &[ExtractedObservation],
) -> Result<(), String> {
    let all_ids: HashSet<_> = doc
        .sources
        .iter()
        .map(|source| source.id.as_str())
        .collect();
    let observation_ids: HashSet<_> = doc
        .observations
        .iter()
        .map(|observation| observation.id.as_str())
        .collect();
    for entry in entries {
        if entry.source_ids.is_empty()
            || entry
                .source_ids
                .iter()
                .any(|id| !all_ids.contains(id.as_str()) || !supplied_ids.contains(id))
        {
            return Err("observation has missing or unsupplied source IDs".into());
        }
        if !OBSERVATION_KINDS.contains(&entry.kind.as_str()) {
            return Err("unknown observation kind".into());
        }
        if entry
            .supersedes
            .iter()
            .any(|id| !observation_ids.contains(id.as_str()))
        {
            return Err("correction supersedes unknown observation IDs".into());
        }
    }
    Ok(())
}

/// Append the 观察 one maintenance reply returned. `doc` is what the request
/// carried, and `reuse_ids` keeps a 反思's surviving 观察 identities.
fn apply_entries(
    doc: &Document,
    next: &mut Document,
    entries: Vec<ExtractedObservation>,
    supplied_ids: &HashSet<String>,
    reuse_ids: bool,
) -> Result<(), String> {
    check_entries(doc, supplied_ids, &entries)?;
    for entry in entries {
        if !entry.supersedes.is_empty() {
            next.reflection.clear();
        }
        next.observations
            .retain(|old| !entry.supersedes.contains(&old.id));
        let at_ms = entry
            .source_ids
            .iter()
            .filter_map(|id| {
                next.sources
                    .iter()
                    .find(|source| &source.id == id)
                    .map(|source| source.at_ms)
            })
            .max()
            .unwrap_or(0);
        if entry
            .at_ms
            .is_some_and(|claimed| claimed != 0 && claimed != at_ms)
        {
            return Err("observation timestamp must match its latest acknowledged source".into());
        }
        let entry_sources: HashSet<_> = entry.source_ids.iter().collect();
        if next.observations.iter().any(|old| {
            old.text == entry.text
                && old.kind == entry.kind
                && old.source_ids.iter().collect::<HashSet<_>>() == entry_sources
        }) {
            continue;
        }
        let id = if reuse_ids {
            doc.observations
                .iter()
                .find(|old| {
                    old.text == entry.text
                        && old.kind == entry.kind
                        && old.at_ms == at_ms
                        && old.source_ids.iter().collect::<HashSet<_>>() == entry_sources
                })
                .map(|old| old.id.clone())
        } else {
            None
        }
        .unwrap_or_else(|| {
            let id = format!("observation-{}", next.next_id);
            next.next_id += 1;
            id
        });
        next.observations.push(Observation {
            id,
            text: entry.text,
            kind: entry.kind,
            source_ids: entry.source_ids,
            at_ms,
        });
    }
    Ok(())
}

#[derive(Deserialize)]
struct Extraction {
    observations: Vec<ExtractedObservation>,
    profile: Option<String>,
    reflection: String,
}
#[derive(Clone, Deserialize, Serialize)]
struct ExtractedObservation {
    text: String,
    kind: String,
    source_ids: Vec<String>,
    #[serde(default)]
    supersedes: Vec<String>,
    #[serde(default)]
    at_ms: Option<u64>,
}
fn parse_extraction(text: &str, reflection_body_tokens: usize) -> Result<Extraction, String> {
    let value: Extraction =
        serde_json::from_str(text).map_err(|e| format!("invalid observation extraction: {e}"))?;
    if value.observations.len() > MAX_EXTRACTED_OBSERVATIONS {
        return Err("too many extracted observations".into());
    }
    if value.observations.iter().any(|o| o.text.len() > 4000) {
        return Err("observation exceeds 4000 bytes".into());
    }
    if estimate_tokens(&value.reflection) > reflection_body_tokens {
        return Err("reflection exceeds its token budget; raw sources retained".into());
    }
    Ok(value)
}
fn ids_arg(args: &Value, required: bool) -> Result<Vec<String>, String> {
    let Some(value) = args.get("source_ids") else {
        return if required {
            Err("forget requires explicit source_ids".into())
        } else {
            Ok(Vec::new())
        };
    };
    let array = value.as_array().ok_or("source_ids must be an array")?;
    if array.len() > 10000 {
        return Err("source_ids may contain at most 10000 explicit IDs".into());
    }
    let mut ids = Vec::new();
    for item in array {
        let id = item.as_str().ok_or("source ID must be a string")?;
        if id.len() > 100 {
            return Err("invalid source ID".into());
        }
        if !ids.iter().any(|s| s == id) {
            ids.push(id.to_owned());
        }
    }
    Ok(ids)
}
fn number(
    args: &Value,
    key: &str,
    default: usize,
    min: usize,
    max: usize,
) -> Result<usize, String> {
    match args.get(key) {
        None => Ok(default),
        Some(v) => v
            .as_u64()
            .and_then(|v| usize::try_from(v).ok())
            .filter(|v| *v >= min && *v <= max)
            .ok_or_else(|| format!("{key} out of range")),
    }
}
fn source_value(source: &MemorySource, offset: usize, limit: usize) -> Value {
    let heard: String = source.heard.chars().skip(offset).take(limit).collect();
    let reply: String = source.reply.chars().skip(offset).take(limit).collect();
    let heard_chars = source.heard.chars().count();
    let reply_chars = source.reply.chars().count();
    let mut start = 0usize;
    let segments: Vec<_> = source.segments.iter().enumerate().filter_map(|(index, segment)| {
        let count = segment.text.chars().count();
        let end = start.saturating_add(count);
        let from = offset.saturating_sub(start).min(count);
        let to = offset.saturating_add(limit).saturating_sub(start).min(count);
        start = end;
        (from < to).then(|| json!({"index":index,"at_ms":segment.at_ms,"text":segment.text.chars().skip(from).take(to-from).collect::<String>(),"offset":from,"text_chars":count}))
    }).collect();
    let mut value = json!({"id":source.id,"at_ms":source.at_ms,"heard":heard,"reply":reply,"segments":segments,"state":source.state,"revision":source.revision,"offset":offset,"heard_chars":heard_chars,"reply_chars":reply_chars,"truncated":heard_chars>offset.saturating_add(limit)||reply_chars>offset.saturating_add(limit)});
    if let Some(job) = &source.job {
        value["job"] = json!(job);
    }
    if !source.jobs.is_empty() {
        value["jobs"] = json!(source.jobs);
    }
    value
}
fn search_sources<'a>(
    doc: &'a Document,
    query: &str,
    excluded: &HashSet<&str>,
    limit: usize,
) -> Vec<&'a MemorySource> {
    let query = query.to_lowercase();
    let words: Vec<_> = query
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
        .collect();
    let cjk: Vec<_> = query.chars().filter(|c| *c > '\u{2e80}').collect();
    let mut scored: Vec<_> = doc
        .sources
        .iter()
        .filter(|s| !excluded.contains(s.id.as_str()))
        .filter_map(|s| {
            let text = format!("{}\n{}", s.heard, s.reply).to_lowercase();
            let score = words.iter().filter(|w| text.contains(**w)).count() * 10
                + cjk
                    .windows(2)
                    .filter(|w| text.contains(&w.iter().collect::<String>()))
                    .count()
                    * 4
                + usize::from(text.contains(&query)) * 100;
            (score > 0).then_some((score, s))
        })
        .collect();
    scored.sort_by(|(a, x), (b, y)| {
        b.cmp(a)
            .then_with(|| y.at_ms.cmp(&x.at_ms))
            .then_with(|| y.id.cmp(&x.id))
    });
    scored
        .into_iter()
        .take(limit)
        .map(|(_, source)| source)
        .collect()
}
/// Stop treating a source as observed without resending text it already showed.
fn unobserve(doc: &mut Document, id: &str) {
    if !doc.observed.remove(id) {
        return;
    }
    let covered = doc
        .sources
        .iter()
        .find(|source| source.id == id)
        .map(|source| Coverage {
            heard: source.heard.chars().count(),
            reply: source.reply.chars().count(),
        });
    if let Some(covered) = covered {
        doc.coverage.insert(id.to_owned(), covered);
    }
}
/// Decode and validate without applying restart recovery or writing either store.
pub(crate) fn compatibility_sources(dir: &Path) -> std::io::Result<Vec<MemorySource>> {
    match fs::read(dir.join("memory.json")) {
        Ok(bytes) => Ok(decode_document(&bytes)?.sources),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(error) => Err(error),
    }
}

fn decode_document(bytes: &[u8]) -> std::io::Result<Document> {
    let mut value: Value = serde_json::from_slice(bytes).map_err(invalid)?;
    match value.get("schema_version").and_then(Value::as_u64) {
        Some(2) => {
            let sources = value["sources"]
                .as_array_mut()
                .ok_or_else(|| invalid("missing memory sources"))?;
            for source in sources {
                let source = source
                    .as_object_mut()
                    .ok_or_else(|| invalid("invalid memory source"))?;
                if source.contains_key("state") || source.contains_key("revision") {
                    return Err(invalid("schema 2 source contains schema 3 fields"));
                }
                source.insert("state".into(), json!("completed"));
                source.insert("revision".into(), json!(1));
                let text = source.get("reply").and_then(Value::as_str).unwrap_or("");
                let segments = if text.is_empty() {
                    json!([])
                } else {
                    json!([{"text":text,"at_ms":source["at_ms"]}])
                };
                source.insert("segments".into(), segments);
            }
            value["schema_version"] = json!(SCHEMA);
        }
        // Schema 3 has no per-source coverage: every observed source is
        // already fully covered, and a pending one starts from its beginning.
        // Schema 4 has no prepared 观察 batch; one appears only after the next
        // preparation commit. Schema 5 has no archived 观察 or prepared 反思.
        Some(3) | Some(4) | Some(5) => value["schema_version"] = json!(SCHEMA),
        Some(version) if version == u64::from(SCHEMA) => {}
        _ => {
            return Err(invalid(
                "unsupported memory schema; restore a compatible memory.json without deleting existing data",
            ));
        }
    }
    let loaded: Document = serde_json::from_value(value).map_err(invalid)?;
    validate_document(&loaded).map_err(|reason| {
        invalid(format!(
            "{reason}; restore a valid memory.json without deleting existing data"
        ))
    })?;
    Ok(loaded)
}

fn validate_document(doc: &Document) -> Result<(), String> {
    let ids: HashSet<_> = doc.sources.iter().map(|s| s.id.as_str()).collect();
    let valid_counter = |id: &str, prefix: &str| {
        id.strip_prefix(prefix)
            .and_then(|suffix| suffix.parse::<u64>().ok())
            .is_some_and(|number| number > 0 && number < doc.next_id)
    };
    let observation_ids: HashSet<_> = doc.observations.iter().map(|o| o.id.as_str()).collect();
    let archived_ids: HashSet<_> = doc.archived.iter().map(|o| o.id.as_str()).collect();
    if ids.len() != doc.sources.len()
        || observation_ids.len() != doc.observations.len()
        || archived_ids.len() != doc.archived.len()
        || !archived_ids.is_disjoint(&observation_ids)
        || doc.next_id == 0
        || doc.sources.iter().any(|source| source.revision == 0)
        || doc.sources.iter().any(|source| {
            source
                .segments
                .iter()
                .map(|segment| segment.text.len())
                .sum::<usize>()
                != source.reply.len()
                || !source
                    .segments
                    .iter()
                    .flat_map(|segment| segment.text.bytes())
                    .eq(source.reply.bytes())
        })
        || doc.sources.iter().any(|source| {
            source.segments.iter().any(|segment| {
                segment
                    .jobs
                    .as_ref()
                    .map_or(!segment.result_prefixes.is_empty(), |jobs| {
                        (!segment.result_prefixes.is_empty()
                            && jobs.len() != segment.result_prefixes.len())
                            || segment.result_prefixes.iter().any(String::is_empty)
                    })
            })
        })
        || doc.sources.iter().any(|s| !valid_counter(&s.id, "source-"))
        || doc
            .observations
            .iter()
            .any(|o| !valid_counter(&o.id, "observation-"))
        || doc
            .archived
            .iter()
            .any(|o| !valid_counter(&o.id, "observation-"))
        || doc.observed.iter().any(|id| !ids.contains(id.as_str()))
        || !chunk::validate(doc)
        || !batch::validate(doc)
        || !reflect::validate(doc)
        || doc
            .profile_sources
            .iter()
            .any(|id| !ids.contains(id.as_str()))
        || doc.observations.iter().any(|o| {
            o.source_ids.is_empty() || o.source_ids.iter().any(|id| !ids.contains(id.as_str()))
        })
        || doc.archived.iter().any(|o| {
            o.source_ids.is_empty() || o.source_ids.iter().any(|id| !ids.contains(id.as_str()))
        })
    {
        return Err("invalid memory source references/counter".to_owned());
    }
    Ok(())
}
fn recover_profile(store: &Store, doc: &mut Document) -> std::io::Result<()> {
    store.retry()?;
    let Some(update) = doc.profile_commit.clone() else {
        return Ok(());
    };
    let profile = store.path().with_file_name(TextTarget::Profile.name());
    let current = read_text(&profile)?;
    if current != update.body {
        if current != update.origin {
            return Err(std::io::Error::other(
                "pending memory profile update conflicts with a file edit; reconcile 档案 with the stored profile_commit before restarting",
            ));
        }
        atomic_write(&profile, update.body.as_bytes())?;
    } else {
        fs::File::open(profile.parent().expect("profile directory"))?.sync_all()?;
    }
    let mut next = doc.clone();
    next.profile_commit = None;
    commit(store, doc, next)
}
fn read_text(path: &Path) -> std::io::Result<String> {
    match fs::read_to_string(path) {
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        result => result,
    }
}
fn invalid(error: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, error.to_string())
}
fn commit(store: &Store, doc: &mut Document, next: Document) -> std::io::Result<()> {
    let saved = store.commit(doc, next);
    if saved.is_ok() {
        after_save_hook(store.path());
    }
    saved
}

fn after_save_hook(path: &Path) {
    let hook = AFTER_SAVE.lock().expect("memory save hook").clone();
    if let Some(hook) = hook {
        hook(path);
    }
}

type AfterSaveHook = Arc<dyn Fn(&Path) + Send + Sync>;
static AFTER_SAVE: StdMutex<Option<AfterSaveHook>> = StdMutex::new(None);
#[cfg(test)]
pub(crate) static MEMORY_SAVE_HOOK_TEST: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Run after every successful 记忆 save. Tests use this to make a later write
/// fail only once the sentence it would remove is already durable. The saved
/// path is the file that just committed, so a hook installed for one store
/// ignores another test's save. The hook stays installed until cleared, and
/// production never sets one.
pub fn set_after_memory_save(hook: Option<AfterSaveHook>) {
    *AFTER_SAVE.lock().expect("memory save hook") = hook;
}
fn atomic_write(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    crate::durable::DurableFile::new(path.to_path_buf(), path.with_extension("tmp"))
        .replace(bytes)
        .map_err(crate::durable::WriteFailure::into_io)
}

/// Test-only: create the JSON backend's empty document, which keeps a
/// directory on the legacy backend.
#[cfg(test)]
pub(crate) fn seed_json_store(dir: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dir)?;
    fs::write(
        dir.join(store::JSON_FILE),
        serde_json::to_vec(&Document::default()).map_err(invalid)?,
    )
}

/// Test-only: what the directory durably holds, read back through the store it
/// uses, without relying on the in-memory copy or on a JSON-only file name.
#[cfg(test)]
pub(crate) fn stored_document(dir: &Path) -> std::io::Result<Value> {
    let store = Store::open(dir)?;
    serde_json::to_value(store.load()?.unwrap_or_default()).map_err(invalid)
}

#[cfg(test)]
mod tests;
