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
use crate::{BoxFuture, PromptView, Summarize, TextTarget};

#[cfg(test)]
mod baseline;
mod budget;
mod chunk;
mod forget;
mod history;
pub mod log;
mod reflect;
mod store;
mod working_memory;
pub use budget::MemoryBudget;
use chunk::Coverage;
use forget::PendingForget;
pub(crate) use history::ExecutionOrigin;
pub use history::{
    HistoryBoundary, HistoryFragment, HistoryOutcome, HistoryRangeCursor, HistoryRangePage,
    HistorySelection, HistoryWindow, MessageHistory, ToolRefs, WorkingMemoryRef,
};
use store::Store;
pub(crate) use working_memory::ProfileToken;

pub(crate) fn working_memory_template() -> &'static str {
    working_memory::DEFAULT_WORKING_MEMORY
}

const MAX_RECALLED: usize = 5;
const QUIESCE_BOUND: std::time::Duration = std::time::Duration::from_secs(2);
/// A foreground turn must not wait indefinitely on maintenance or its lock.
const FOREGROUND_MAINTENANCE_BOUND: std::time::Duration = std::time::Duration::from_secs(60);

/// Lifecycle of one 听写 source as the host reported it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceState {
    /// The user is still speaking.
    InProgress,
    /// The 应答 played out completely.
    Completed,
    /// The user interrupted playback.
    Interrupted,
    /// The turn ended in an error.
    Failed,
    /// The client disconnected before the turn finished.
    Disconnected,
    /// The server restarted with the turn unfinished.
    Restarted,
}

/// One confirmed playback fragment of a source.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemorySegment {
    /// Client boundary identity within this original source. Separate heard
    /// sentences may have identical text; retries must identify the fact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub playback_id: Option<u64>,
    /// The spoken text of this fragment.
    pub text: String,
    /// When the client reported the fragment, in milliseconds.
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

/// One 听写 and its 应答, as stored in memory.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemorySource {
    /// Stable source identity within this memory store.
    pub id: String,
    /// When the source started, in milliseconds.
    pub at_ms: u64,
    /// The user's own 听写, empty for a no-input 应答 (Job or returned direct facts).
    pub heard: String,
    /// The 应答 text the user heard, or the empty string while none exists.
    pub reply: String,
    /// Monotonic revision of this source, bumped by every acknowledged change.
    pub revision: u64,
    /// How the turn ended.
    pub state: SourceState,
    /// Confirmed fragments in playback order.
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
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct TextCommit {
    origin: String,
    body: String,
}

/// The current 记忆 document: raw sources, their current-format bookkeeping and
/// the durable deletion/档案-commit intents. Observations live in the SQLite
/// text log, not here.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    next_id: u64,
    generation: u64,
    sources: Vec<MemorySource>,
    observed: HashSet<String>,
    /// Characters of a still-pending source already carried by successful
    /// observation requests. Absent once the source is fully observed.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    coverage: HashMap<String, Coverage>,
    profile_commit: Option<TextCommit>,
    /// Set only after every old 独立任务 was invalidated. Open finishes it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pending_forget: Option<PendingForget>,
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
            next_id: 1,
            generation: 0,
            sources: Vec::new(),
            observed: HashSet::new(),
            coverage: HashMap::new(),
            profile_commit: None,
            pending_forget: None,
            forget_recovery_marker: false,
        }
    }
}

type MemoryHandler =
    dyn Fn(Value, Option<String>) -> BoxFuture<Result<Value, String>> + Send + Sync;
type WorkingMemoryUpdate = dyn Fn(String, String) -> BoxFuture<Result<Value, String>> + Send + Sync;

/// Source recall and immediate explicit forgetting, available to completion tools.
#[derive(Clone)]
pub struct MemoryTools {
    handler: Arc<MemoryHandler>,
    history: MessageHistory,
    update: Option<Arc<WorkingMemoryUpdate>>,
}
impl Default for MemoryTools {
    fn default() -> Self {
        Self::from_handler(|_| Box::pin(async { Err("memory tools are unavailable".into()) }))
    }
}
impl std::fmt::Debug for MemoryTools {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MemoryTools")
    }
}
impl MemoryTools {
    /// Builds tools backed by `handler`, with no formal history or Working
    /// Memory writer until the host adds them.
    pub fn from_handler(
        handler: impl Fn(Value) -> BoxFuture<Result<Value, String>> + Send + Sync + 'static,
    ) -> Self {
        Self {
            handler: Arc::new(move |args, _| handler(args)),
            history: MessageHistory::default(),
            update: None,
        }
    }

    pub(crate) fn with_history(mut self, history: MessageHistory) -> Self {
        self.history = history;
        self
    }

    /// Immediate replacement scoped to the host's current source and run.
    pub(crate) fn with_update(
        mut self,
        update: impl Fn(String, String) -> BoxFuture<Result<Value, String>> + Send + Sync + 'static,
    ) -> Self {
        self.update = Some(Arc::new(update));
        self
    }

    /// Host-only formal-message access; model recall/forget arguments cannot
    /// change its bound source or forget epoch.
    pub fn history(&self) -> MessageHistory {
        self.history.clone()
    }

    /// Dispatches one memory tool call.
    pub async fn call(&self, args: Value) -> Result<Value, String> {
        (self.handler)(args, self.history.source_id().map(str::to_owned)).await
    }

    /// Immediate replacement scoped to the host's current source and run.
    pub async fn update_working_memory(&self, markdown: String) -> Result<Value, String> {
        let source = self
            .history
            .source_id()
            .ok_or("working memory source unavailable")?;
        let update = self
            .update
            .as_ref()
            .ok_or("working memory update unavailable")?;
        update(markdown, source.to_owned()).await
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

/// The host facts a same-run request rebuild needs after a forget: the current
/// 档案, the Working Memory body, the active observation state and the formal
/// history window at the epoch the forget established. Nothing here comes from
/// a model argument or a stored tool payload.
pub struct RebuildSnapshot {
    pub profile: String,
    pub working_memory: Option<String>,
    pub summary: Option<String>,
    pub observation_continuation: Option<String>,
    pub history: HistoryWindow,
}

pub(crate) struct MemoryStore {
    store: Store,
    doc: Mutex<Document>,
    summarize: Summarize,
    #[cfg(feature = "semantic-recall")]
    semantic_recall: ursa_memory::semantic_recall::SemanticRecall,
    budget: MemoryBudget,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    epoch: AtomicU64,
    pub(crate) direct: Arc<crate::direct_calls::DirectCalls>,
    maintenance: Mutex<()>,
    reflection_owner: Mutex<()>,
    folding: StdMutex<MaintenanceJob>,
    text_commit: StdMutex<()>,
    recording_retries: StdMutex<Vec<JoinHandle<()>>>,
    /// The 独立任务 store this session forgets through. Empty until bind.
    jobs: StdMutex<Option<Arc<crate::jobs::JobStore>>>,
    /// The 定时任务 store this session reads execution lineage through. Empty
    /// until bind; a missing handle contributes no scheduled execution edge.
    tasks: StdMutex<Option<Arc<crate::tasks::TaskStore>>>,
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
    #[cfg(test)]
    pub(crate) fn set_profile_for_test(&self, text: &str) {
        let snapshot = self.store.profile_snapshot().unwrap();
        self.store
            .replace_legacy_profile(snapshot.expected, text, &[], || true)
            .unwrap();
    }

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

    /// Open the one current 记忆 format: SQLite MessageHistory, the nine-field
    /// Markdown Working Memory and the thread-scoped text observation log.
    /// Unsupported older stores are refused without being modified.
    pub(crate) fn open_with_budget(
        dir: &Path,
        summarize: Summarize,
        clock: Arc<dyn Fn() -> u64 + Send + Sync>,
        budget: MemoryBudget,
    ) -> std::io::Result<Self> {
        validate_tokenizer().map_err(invalid)?;
        fs::create_dir_all(dir)?;
        Store::preflight_text_mode(dir, true)?;
        let store = Store::open(dir)?;
        let mut stored = store.load()?.unwrap_or_default();
        forget::recover_document(&store, &mut stored)?;
        if !stored.forget_recovery_marker {
            let state = store.text_observation_state(stored.generation)?;
            store.initialize_text_observation(stored.generation)?;
            store.text_generation_boundary(stored.generation, state.boundary)?;
        }
        if !stored.forget_recovery_marker {
            bootstrap_working_memory(&store, &stored)?;
            store.read_working_memory().map_err(invalid)?;
        }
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
        let doc = marked;
        Ok(Self {
            store,
            epoch: AtomicU64::new(doc.generation),
            direct: forget::open_direct(&doc),
            doc: Mutex::new(doc),
            summarize,
            #[cfg(feature = "semantic-recall")]
            semantic_recall: Default::default(),
            budget,
            clock,
            maintenance: Mutex::new(()),
            reflection_owner: Mutex::new(()),
            folding: StdMutex::new(MaintenanceJob::default()),
            text_commit: StdMutex::new(()),
            recording_retries: StdMutex::new(Vec::new()),
            jobs: StdMutex::new(None),
            tasks: StdMutex::new(None),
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

    /// Forget uses this store to invalidate every old 独立任务 before deleting
    /// text. The two files cannot commit together, so the job write is first
    /// and a failure there leaves the 记忆 text untouched.
    pub(crate) fn attach_jobs(&self, jobs: Arc<crate::jobs::JobStore>) {
        forget::attach_jobs(self, jobs);
    }
    /// The 定时任务 store whose execution sources a `scheduled_tasks` read must
    /// record. Read-only: forgetting never cancels or edits a saved task.
    pub(crate) fn attach_tasks(&self, tasks: Arc<crate::tasks::TaskStore>) {
        *self.tasks.lock().expect("tasks") = Some(tasks);
    }
    pub(crate) async fn recover_attached_forget(&self) -> std::io::Result<()> {
        forget::recover_attached(self).await
    }
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    /// Read the current host facts for a same-run request rebuild. The caller
    /// has already established `epoch` as the forget's continuation epoch; a
    /// store that moved again is an error, not a reason to replay old data.
    /// This is the only source of the rebuilt profile, Working Memory and
    /// observation state: never the model's arguments or a stored payload.
    pub(crate) fn rebuild_snapshot(
        &self,
        epoch: u64,
        current_source_id: Option<&str>,
    ) -> Result<RebuildSnapshot, String> {
        let profile = match self.store.checked_profile() {
            Ok(snapshot) => snapshot.text,
            Err(working_memory::WorkingMemoryError::Unmapped) => String::new(),
            Err(error) => return Err(error.to_string()),
        };
        let working_memory = match self.store.read_working_memory() {
            Ok(snapshot) if snapshot.epoch == epoch => Some(snapshot.row.markdown),
            Ok(_) => return Err("working memory epoch changed; retry the current input".into()),
            Err(error) => return Err(error.to_string()),
        };
        let (state, history) = self
            .store
            .text_prompt_snapshot(epoch, current_source_id)
            .map_err(|error| error.to_string())?;
        Ok(RebuildSnapshot {
            profile,
            working_memory,
            summary: (!state.text.is_empty()).then_some(state.text),
            observation_continuation: (state.current_task.is_some()
                || state.suggested_response.is_some())
            .then(|| {
                json!({
                    "current_task": state.current_task,
                    "suggested_response": state.suggested_response
                })
                .to_string()
            }),
            history,
        })
    }

    fn job_invalid(&self, id: &str) -> bool {
        self.jobs
            .lock()
            .expect("jobs")
            .as_ref()
            .is_some_and(|jobs| jobs.is_invalid(id))
    }
    /// The sources that own the content a `jobs` read returns. The attached job
    /// store names the accepting sources and the jobs whose shown body came from
    /// a real run; the host origin graph resolves that run's execution source.
    /// The returned body never supplies these ids.
    pub(crate) fn job_sources(&self, action: &crate::JobAction) -> Vec<String> {
        let jobs = self.jobs.lock().expect("jobs").clone();
        let Some(jobs) = jobs else {
            return Vec::new();
        };
        let scope = jobs.read_scope(action);
        let mut sources = scope.parents;
        match self.store.execution_sources("job", &scope.executed) {
            Ok(executions) => sources.extend(executions),
            Err(error) => {
                tracing::warn!(%error, "job execution source lookup failed; the read edge keeps only the accepting source")
            }
        }
        sources.sort_unstable();
        sources.dedup();
        sources
    }

    /// The sources that own the content a `scheduled_tasks` read returns. The
    /// attached task store names the prompt sources and the tasks whose shown
    /// latest body came from a real run; the host origin graph resolves that
    /// run's execution source. Forgetting a source never cancels a saved task.
    pub(crate) fn scheduled_sources(&self, action: &str, id: Option<&str>) -> Vec<String> {
        let tasks = self.tasks.lock().expect("tasks").clone();
        let Some(tasks) = tasks else {
            return Vec::new();
        };
        let scope = tasks.read_scope(action, id);
        let mut sources = scope.definitions;
        match self.store.execution_sources("scheduled", &scope.executed) {
            Ok(executions) => sources.extend(executions),
            Err(error) => {
                tracing::warn!(%error, "scheduled execution source lookup failed; the read edge keeps only the definition source")
            }
        }
        sources.sort_unstable();
        sources.dedup();
        sources
    }
    fn text_path(&self, target: TextTarget) -> PathBuf {
        self.store.path().with_file_name(target.name())
    }
    fn checked_profile(&self) -> std::io::Result<working_memory::CheckedProfileSnapshot> {
        self.store.checked_profile().map_err(invalid)
    }
    pub(crate) fn checked_contents(&self, target: TextTarget) -> std::io::Result<String> {
        if target == TextTarget::Profile {
            return Ok(self.checked_profile()?.text);
        }
        read_text(&self.text_path(target))
    }

    pub(crate) fn profile_token_for(&self, text: &str) -> Result<Option<ProfileToken>, String> {
        let snapshot = self.checked_profile().map_err(|e| e.to_string())?;
        if snapshot.text == text {
            Ok(Some(snapshot.token))
        } else {
            Err("profile snapshot changed".into())
        }
    }

    pub(crate) fn persona_contents(&self) -> String {
        match read_text(&self.text_path(TextTarget::Persona)) {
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
        _heard: &str,
        current_source_id: Option<&str>,
    ) -> PromptView {
        let mut error = self.store.retry().err().map(|error| error.to_string());
        // A formal history that alone exceeds the application input budget
        // cannot be sent. Do not spend foreground maintenance work on it; the
        // adapter's budget check rejects the turn before any provider request.
        let history_over_budget = if error.is_none() {
            let doc = self.doc.lock().await;
            // Count the stored 原话 directly. This is the text the foreground
            // request carries; a source already over the window cannot be sent
            // and must not spend maintenance work first.
            let tokens: usize = doc
                .sources
                .iter()
                .map(|source| {
                    estimate_tokens(&source.heard).saturating_add(estimate_tokens(&source.reply))
                })
                .sum();
            tokens > self.budget.app_input_tokens.saturating_sub(4_096)
        } else {
            false
        };
        if !history_over_budget && error.is_none() {
            error = self.ensure_text_reflection(current_source_id).await.err();
        }
        if !history_over_budget && error.is_none() {
            let pending = {
                let doc = self.doc.lock().await;
                self.text_observation_reaches(&doc, self.budget.observation_block_after_tokens)
            };
            match pending {
                Ok(true) => {
                    // Prepared chunks can commit while a background model call is
                    // still running; do not wait for that call to release maintenance.
                    if let Err(reason) = self.activate_text_observations().await {
                        error = Some(reason);
                    }
                    let args = json!({"current_source_id": current_source_id});
                    if error.is_none()
                        && let Err(reason) = self
                            .compact_with_wait(&args, FOREGROUND_MAINTENANCE_BOUND)
                            .await
                    {
                        error = Some(reason);
                    }
                }
                Ok(false) => {}
                Err(reason) => error = Some(reason),
            }
        }
        if !history_over_budget && error.is_none() {
            error = self.ensure_text_reflection(current_source_id).await.err();
        }
        let mut doc = self.doc.lock().await;
        {
            let _guard = self.text_commit.lock().expect("memory text");
            // A deletion whose job invalidation landed is not readable, even in
            // this process, while its final write is still unfinished. The
            // document stays as stored: clearing it here would drop the intent.
            if let Err(message) = forget::recover(self, &mut doc)
                .and_then(|()| bootstrap_working_memory(&self.store, &doc))
            {
                error = Some(message.to_string());
            }
        }
        let epoch = doc.generation;
        // The current combination reads its turns from the selected formal
        // history snapshot, not from a document preview.
        let recent_sources: Vec<MemorySource> = Vec::new();
        let unobserved_source_ids = Vec::new();
        let truncated_source_ids: Vec<String> = Vec::new();
        let mut summary = None;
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
            match self.store.checked_profile() {
                Ok(snapshot) => snapshot.text,
                Err(working_memory::WorkingMemoryError::Unmapped) => {
                    if let Err(message) = self.store.read_working_memory() {
                        error = Some(message.to_string());
                    }
                    String::new()
                }
                Err(message) => {
                    error = Some(message.to_string());
                    String::new()
                }
            }
        };
        let mut working_memory_scope = None;
        let working_memory =
            if error.is_none() && doc.pending_forget.is_none() && !doc.forget_recovery_marker {
                match self.store.read_working_memory() {
                    Ok(snapshot) if snapshot.epoch == epoch => {
                        working_memory_scope = Some(ProfileToken {
                            resource: snapshot.resource,
                            expected: working_memory::WorkingMemoryExpectation {
                                version: snapshot.row.version,
                                epoch: snapshot.epoch,
                            },
                        });
                        Some(snapshot.row.markdown)
                    }
                    Ok(_) => {
                        error =
                            Some("working memory epoch changed; retry the current input".into());
                        None
                    }
                    Err(message) => {
                        error = Some(message.to_string());
                        None
                    }
                }
            } else {
                None
            };
        let mut observation_continuation = None;
        let mut history = self.history_for(current_source_id.map(str::to_owned), epoch);
        if error.is_none() {
            let selected = self.store.text_prompt_snapshot(epoch, current_source_id);
            match selected {
                Ok((state, window)) => {
                    summary = (!state.text.is_empty()).then_some(state.text);
                    if state.current_task.is_some() || state.suggested_response.is_some() {
                        observation_continuation = Some(json!({"current_task":state.current_task,"suggested_response":state.suggested_response}).to_string());
                    }
                    history = history.with_selected_snapshot(window);
                }
                Err(reason) => error = Some(reason.to_string()),
            }
        }
        drop(doc);
        let tools = self.tools(None).with_history(history);
        if error.is_none() && !history_over_budget {
            self.spawn_maintenance();
        }
        PromptView {
            recent: Vec::new(),
            recent_sources,
            unobserved_source_ids,
            truncated_source_ids,
            summary,
            observation_continuation,
            persona,
            profile,
            working_memory,
            working_memory_scope,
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
                let epoch = memory.doc.lock().await.generation;
                let mut job = memory.folding.lock().expect("memory maintenance");
                // A pass that changed nothing retires here even when a queued
                // request asked for it: short turns leave no worker behind.
                let keep = progressed || job.requested;
                let pending = memory.work_pending(epoch);
                if keep && pending {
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
    /// Whether one more 观察 request may start now. A turn that ends below the
    /// interval spends no model call; the foreground may skip the interval
    /// because it is already out of room.
    fn observation_due(&self, epoch: u64, pressure: bool) -> bool {
        if pressure {
            return true;
        }
        // On an invalid or temporarily unreadable boundary, let maintenance
        // report the error rather than silently suppressing future work.
        self.text_generation_reaches(epoch, self.budget.observation_interval_tokens)
            .unwrap_or(true)
    }
    async fn ensure_text_reflection(&self, current: Option<&str>) -> Result<(), String> {
        self.ensure_text_reflection_with_wait(current, FOREGROUND_MAINTENANCE_BOUND)
            .await
    }

    async fn ensure_text_reflection_with_wait(
        &self,
        _current: Option<&str>,
        wait: std::time::Duration,
    ) -> Result<(), String> {
        let epoch = self.doc.lock().await.generation;
        if self.text_reflection_available(epoch).is_ok() {
            return Ok(());
        }
        // A completed candidate does not require the maintenance owner, which
        // may be blocked in an unrelated model request.
        if self.activate_text_reflection(epoch).await? {
            self.text_reflection_available(epoch)?;
            return Ok(());
        }
        let _owner = tokio::time::timeout(wait, self.maintenance.lock())
            .await
            .ok();
        // The owner may have produced a candidate while we waited.
        if self.activate_text_reflection(epoch).await? {
            return self.text_reflection_available(epoch);
        }
        if self.text_reflection_available(epoch).is_ok() {
            return Ok(());
        }
        self.recover_pending().await?;
        reflect::prepare_text(self, epoch).await?;
        self.activate_text_reflection(epoch).await?;
        self.text_reflection_available(epoch)
    }

    fn text_reflection_available(&self, epoch: u64) -> Result<(), String> {
        let state = self
            .store
            .text_observation_state(epoch)
            .map_err(|e| e.to_string())?;
        if estimate_tokens(&state.text) >= self.budget.reflection_block_after_tokens {
            return Err("text memory reflection remains over the blocking budget; retry after memory changes".into());
        }
        Ok(())
    }

    fn text_observation_reaches(&self, doc: &Document, threshold: usize) -> Result<bool, String> {
        let state = self
            .store
            .text_observation_state(doc.generation)
            .map_err(|e| e.to_string())?;
        self.text_reaches_from(doc.generation, threshold, state.boundary)
    }

    fn text_generation_reaches(&self, epoch: u64, threshold: usize) -> Result<bool, String> {
        let state = self
            .store
            .text_observation_state(epoch)
            .map_err(|e| e.to_string())?;
        let (boundary, _) = self
            .store
            .text_generation_boundary(epoch, state.boundary)
            .map_err(|e| e.to_string())?;
        self.text_reaches_from(epoch, threshold, boundary)
    }

    fn text_reaches_from(
        &self,
        epoch: u64,
        threshold: usize,
        mut boundary: Option<HistoryBoundary>,
    ) -> Result<bool, String> {
        let mut pending = 0usize;
        loop {
            let page = self
                .store
                .history_ranges(epoch, boundary, self.budget.observation_batch_tokens)
                .map_err(|e| e.to_string())?;
            for fragment in page.fragments() {
                pending = pending.saturating_add(estimate_tokens(&fragment.payload));
                if pending >= threshold {
                    return Ok(true);
                }
            }
            if page.is_end() {
                return Ok(false);
            }
            if page.fragments().is_empty() {
                return Err("history page made no progress".into());
            }
            boundary = Some(
                page.candidate_boundary()
                    .ok_or("history page made no progress")?
                    .clone(),
            );
        }
    }
    /// Whether one maintenance pass would do anything now. This is what keeps a
    /// short turn from leaving a worker spinning on a threshold it cannot reach.
    fn work_pending(&self, epoch: u64) -> bool {
        let activation = (|| {
            let state = self
                .store
                .text_observation_state(epoch)
                .map_err(|e| e.to_string())?;
            let boundaries = self
                .store
                .text_queue_boundaries(epoch, state.boundary.clone())
                .map_err(|e| e.to_string())?;
            Ok::<_, String>(if let Some((_, boundary)) = boundaries.first() {
                self.text_reaches_from(epoch, self.budget.raw_activation_tokens, state.boundary)?
                    && self.text_reaches_from(
                        epoch,
                        self.budget.retained_raw_tokens.saturating_add(1),
                        Some(boundary.clone()),
                    )?
            } else {
                false
            })
        })()
        .unwrap_or(true);
        let reflection = (|| {
            let snapshot = self
                .store
                .reflection_snapshot(epoch)
                .map_err(|e| e.to_string())?;
            let tokens = estimate_tokens(&snapshot.text);
            let prepared = self
                .store
                .text_reflection_prepared()
                .map_err(|e| e.to_string())?;
            Ok::<_, String>(
                (prepared && tokens >= self.budget.reflection_activation_tokens)
                    || (!prepared
                        && tokens >= self.budget.reflection_precompute_tokens
                        && self
                            .store
                            .text_reflection_needed(&snapshot)
                            .map_err(|e| e.to_string())?),
            )
        })()
        .unwrap_or(true);
        activation || reflection || self.observation_due(epoch, false)
    }
    /// Activate the prepared batch when the 原话 waiting for it reached the
    /// activation budget.
    /// One background or foreground maintenance pass.
    ///
    /// Returns whether it committed anything. A pass starts at most one 观察
    /// request and only once the pending 原话 reached the 观察 interval, so a
    /// short turn costs no model call. `pressure` is the foreground running out
    /// of room: it may activate a prepared batch and observe without waiting for
    /// the interval.
    async fn maintain(&self, pressure: bool, current: Option<&str>) -> Result<bool, String> {
        let _single = self.maintenance.lock().await;
        self.maintain_unlocked(pressure, current, None).await
    }

    async fn maintain_unlocked(
        &self,
        pressure: bool,
        _current: Option<&str>,
        observation_limit: Option<&HistoryBoundary>,
    ) -> Result<bool, String> {
        self.recover_pending().await?;
        let epoch = self.doc.lock().await.generation;
        let snapshot = self
            .store
            .reflection_snapshot(epoch)
            .map_err(|e| e.to_string())?;
        let reflection_tokens = estimate_tokens(&snapshot.text);
        if (reflection_tokens >= self.budget.reflection_activation_tokens
            || (pressure && reflection_tokens >= self.budget.reflection_block_after_tokens))
            && self.activate_text_reflection(epoch).await?
        {
            return Ok(true);
        }
        if pressure
            && reflection_tokens >= self.budget.reflection_block_after_tokens
            && !self
                .store
                .text_reflection_prepared()
                .map_err(|e| e.to_string())?
            && !self
                .store
                .text_reflection_needed(&snapshot)
                .map_err(|e| e.to_string())?
        {
            return Err("text memory reflection remains over the blocking budget; retry after memory changes".into());
        }
        if (reflection_tokens >= self.budget.reflection_precompute_tokens
            || (pressure
                && estimate_tokens(&snapshot.text) >= self.budget.reflection_block_after_tokens))
            && !self
                .store
                .text_reflection_prepared()
                .map_err(|e| e.to_string())?
            && self
                .store
                .text_reflection_needed(&snapshot)
                .map_err(|e| e.to_string())?
            && reflect::prepare_text(self, epoch).await?
        {
            if reflection_tokens >= self.budget.reflection_activation_tokens
                || (pressure && reflection_tokens >= self.budget.reflection_block_after_tokens)
            {
                self.activate_text_reflection(epoch).await?;
            }
            return Ok(true);
        }
        if self.activate_text_observations().await? {
            return Ok(true);
        }
        let due = {
            let epoch = self.doc.lock().await.generation;
            self.observation_due(epoch, pressure)
        };
        if !due {
            return Ok(false);
        }

        match observation_limit {
            Some(limit) => {
                self.prepare_text_observations_bounded(pressure, Some(limit))
                    .await
            }
            None => self.prepare_text_observations(pressure).await,
        }
    }

    /// Finish an unfinished 遗忘 or 档案 commit before any text is read.
    async fn recover_pending(&self) -> Result<(), String> {
        let mut doc = self.doc.lock().await;
        let _guard = self.text_commit.lock().expect("memory text");
        forget::recover(self, &mut doc)
            .and_then(|()| bootstrap_working_memory(&self.store, &doc))
            .map_err(|error| {
                format!(
                    "memory recovery could not be finished: {error}; maintenance did not read the old text"
                )
            })
    }

    async fn activate_text_reflection(&self, epoch: u64) -> Result<bool, String> {
        let jobs = self.jobs.lock().expect("jobs").clone();
        let _gate = match jobs.as_ref() {
            Some(jobs) => Some(jobs.lock_memory_commit().await),
            None => None,
        };
        if jobs
            .as_ref()
            .is_some_and(|jobs| jobs.has_incomplete_forget())
        {
            return Err("text reflection unavailable during incomplete forget".into());
        }
        let doc = self.doc.lock().await;
        if doc.generation != epoch || doc.pending_forget.is_some() || doc.forget_recovery_marker {
            return Err(
                "text reflection unavailable during incomplete forget or stale epoch".into(),
            );
        }
        self.store
            .activate_text_reflection(epoch)
            .map_err(|e| e.to_string())
    }

    async fn activate_text_observations(&self) -> Result<bool, String> {
        let jobs = self.jobs.lock().expect("jobs").clone();
        let _gate = match jobs.as_ref() {
            Some(jobs) => Some(jobs.lock_memory_commit().await),
            None => None,
        };
        if jobs
            .as_ref()
            .is_some_and(|jobs| jobs.has_incomplete_forget())
        {
            return Err("text observation unavailable during incomplete forget".into());
        }
        let epoch = {
            let doc = self.doc.lock().await;
            if doc.pending_forget.is_some() || doc.forget_recovery_marker {
                return Err("text observation unavailable during incomplete forget".into());
            }
            doc.generation
        };
        let state = self
            .store
            .text_observation_state(epoch)
            .map_err(|e| e.to_string())?;
        // Read the queue before measuring how much text is waiting. An empty
        // queue has nothing to activate, and proving `force` walks a page per
        // observation batch over the uncovered text; doing that first spent most
        // of a maintenance pass on a scan whose result could not be used.
        let boundaries = self
            .store
            .text_queue_boundaries(epoch, state.boundary.clone())
            .map_err(|e| e.to_string())?;
        if boundaries.is_empty() {
            return Ok(false);
        }
        let force = self.text_reaches_from(
            epoch,
            self.budget.observation_block_after_tokens,
            state.boundary.clone(),
        )?;
        if !force
            && !self.text_reaches_from(
                epoch,
                self.budget.raw_activation_tokens,
                state.boundary.clone(),
            )?
        {
            return Ok(false);
        }
        let mut selected = None;
        for (id, boundary) in boundaries {
            if !force
                && !self.text_reaches_from(
                    epoch,
                    self.budget.retained_raw_tokens.saturating_add(1),
                    Some(boundary),
                )?
            {
                break;
            }
            selected = Some(id);
        }
        let Some(last_id) = selected else {
            return Ok(false);
        };
        self.store
            .activate_text_queue(epoch, state.snapshot, last_id)
            .map_err(|e| e.to_string())?;
        Ok(true)
    }

    /// Generate and atomically persist one text observation against one exact
    /// history snapshot. A concurrent write leaves that range uncommitted.
    async fn prepare_text_observations(&self, continuation_hints: bool) -> Result<bool, String> {
        self.prepare_text_observations_bounded(continuation_hints, None)
            .await
    }

    async fn prepare_text_observations_bounded(
        &self,
        continuation_hints: bool,
        limit: Option<&HistoryBoundary>,
    ) -> Result<bool, String> {
        let jobs = self.jobs.lock().expect("jobs").clone();
        if jobs
            .as_ref()
            .is_some_and(|jobs| jobs.has_incomplete_forget())
        {
            return Err("text observation unavailable during incomplete forget".into());
        }
        let epoch = self.doc.lock().await.generation;
        let state = self
            .store
            .text_observation_state(epoch)
            .map_err(|e| e.to_string())?;
        let (boundary, queued) = self
            .store
            .text_generation_boundary(epoch, state.boundary.clone())
            .map_err(|e| e.to_string())?;
        if continuation_hints && queued {
            return Err(
                "prepared text observations require activation before synchronous observation"
                    .into(),
            );
        }
        // Foreground pressure retains the bounded M17 fallback until M22;
        // background generation never activates a newly generated page.
        let activate_directly = continuation_hints;
        let page = if activate_directly {
            self.store.history_observer_range(
                epoch,
                boundary.clone(),
                self.budget.observation_batch_tokens,
            )
        } else {
            self.store.history_observation_ranges(
                epoch,
                boundary.clone(),
                self.budget.observation_batch_tokens,
            )
        }
        .map_err(|e| e.to_string())?;
        if page.fragments().is_empty() {
            return Ok(false);
        }
        if let Some(limit) = limit
            && !page
                .candidate_boundary()
                .is_some_and(|candidate| limit.covers(candidate))
        {
            return Err("history changed beyond the captured foreground observation range; retry the current input".into());
        }
        let output =
            log::observe_with_hints(&self.summarize, &page, &state.text, continuation_hints)
                .await?;
        let _gate = match jobs.as_ref() {
            Some(jobs) => Some(jobs.lock_memory_commit().await),
            None => None,
        };
        if jobs
            .as_ref()
            .is_some_and(|jobs| jobs.has_incomplete_forget())
        {
            return Err("text observation unavailable during incomplete forget".into());
        }
        let doc = self.doc.lock().await;
        if doc.generation != epoch || doc.pending_forget.is_some() || doc.forget_recovery_marker {
            return Err("text observation became stale during forget".into());
        }
        if activate_directly {
            self.store
                .append_text_observation(epoch, state.snapshot, &page, &output)
        } else {
            self.store
                .queue_text_observation(epoch, state.snapshot, &boundary, &page, &output)
        }
        .map_err(|e| e.to_string())?;
        Ok(true)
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
                        if target == TextTarget::Profile {
                            match (texts.profile_token.as_ref(), self.store.checked_profile()) {
                                (Some(token), Ok(snapshot))
                                    if *token == snapshot.token
                                        && snapshot.text == staged.origin =>
                                {
                                    accepted[target.index()] = Some(staged.clone());
                                }
                                _ => conflicts.push(format!(
                                    "{} changed since completion began; retained current version",
                                    target.name()
                                )),
                            }
                            continue;
                        }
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
                if accepted_profile {
                    let token = texts.profile_token.as_ref().expect("checked profile token");
                    let refs = source_id.map(str::to_owned).into_iter().collect::<Vec<_>>();
                    match self.store.commit_profile_token_scoped(
                        &mut doc,
                        next.clone(),
                        token,
                        &refs,
                        || true,
                    ) {
                        Ok(()) => {}
                        Err(working_memory::ProfileIntentError::Stale) => {
                            next.profile_commit = None;
                            commit(&self.store, &mut doc, next)?;
                            conflicts.push(
                                "档案 changed since completion began; retained current version"
                                    .into(),
                            );
                        }
                        Err(working_memory::ProfileIntentError::Write(error)) => {
                            return Err(error.into_io());
                        }
                    }
                } else {
                    commit(&self.store, &mut doc, next)?;
                }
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
        source_id: Option<&str>,
    ) -> std::io::Result<()> {
        let _guard = self.text_commit.lock().expect("memory text");
        if self.epoch() != epoch {
            return Ok(());
        }
        for target in [TextTarget::Persona, TextTarget::Profile] {
            if let Some(staged) = texts.take(target) {
                if target == TextTarget::Profile {
                    let token = texts
                        .profile_token
                        .as_ref()
                        .ok_or_else(|| invalid("profile snapshot is unavailable"))?;
                    let refs = source_id.map(str::to_owned).into_iter().collect::<Vec<_>>();
                    self.store
                        .replace_legacy_profile_token(token, &staged.body, &refs, || true)
                        .map_err(|error| match error {
                            working_memory::WorkingMemoryError::Stale => invalid(format!(
                                "{} changed since completion began; retained current version",
                                target.name()
                            )),
                            other => invalid(other),
                        })?;
                    continue;
                }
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
    pub(crate) fn history_for(
        self: &Arc<Self>,
        source_id: Option<String>,
        epoch: u64,
    ) -> MessageHistory {
        let (legacy, probe_error) = match self.store.supports_history() {
            Ok(supported) => (!supported, None),
            Err(error) => (false, Some(error.to_string())),
        };
        let owner = Arc::downgrade(self);
        MessageHistory::from_handler(source_id.clone(), legacy, move |run, command| {
            let owner = owner.clone();
            let source_id = source_id.clone();
            let probe_error = probe_error.clone();
            Box::pin(async move {
                let memory = owner
                    .upgrade()
                    .ok_or_else(|| "message history scope is unavailable".to_string())?;
                if let Some(error) = probe_error {
                    return Err(format!("message history is unavailable: {error}"));
                }
                let (event, refs) = match command {
                    history::HistoryCommand::Read { after, limit } => {
                        return memory
                            .history_page(&json!({"after":after, "limit":limit}), Some(epoch))
                            .await;
                    }
                    history::HistoryCommand::Window(selection, exclude) => {
                        let doc = memory.doc.lock().await;
                        if doc.generation != epoch
                            || doc.pending_forget.is_some()
                            || doc.forget_recovery_marker
                            || doc.profile_commit.is_some()
                            || memory
                                .jobs
                                .lock()
                                .expect("jobs")
                                .as_ref()
                                .is_some_and(|jobs| jobs.has_incomplete_forget())
                        {
                            return Err(
                                "message history is unavailable or stale during recovery".into()
                            );
                        }
                        memory.store.retry().map_err(|e| e.to_string())?;
                        let result = memory
                            .store
                            .history_window(
                                selection,
                                epoch,
                                if exclude { source_id.as_deref() } else { None },
                            )
                            .map_err(|e| e.to_string())?;
                        return serde_json::to_value(result).map_err(|e| e.to_string());
                    }
                    history::HistoryCommand::ReadRanges(after, budget) => {
                        let doc = memory.doc.lock().await;
                        if doc.generation != epoch
                            || doc.pending_forget.is_some()
                            || doc.forget_recovery_marker
                            || doc.profile_commit.is_some()
                            || memory
                                .jobs
                                .lock()
                                .expect("jobs")
                                .as_ref()
                                .is_some_and(|jobs| jobs.has_incomplete_forget())
                        {
                            return Err(
                                "message history is unavailable or stale during recovery".into()
                            );
                        }
                        memory.store.retry().map_err(|e| e.to_string())?;
                        let page = memory
                            .store
                            .history_ranges(epoch, after, budget)
                            .map_err(|e| e.to_string())?;
                        return serde_json::to_value(page).map_err(|e| e.to_string());
                    }
                    history::HistoryCommand::ReadMessage(id, after, budget) => {
                        let doc = memory.doc.lock().await;
                        if doc.generation != epoch
                            || doc.pending_forget.is_some()
                            || doc.forget_recovery_marker
                            || doc.profile_commit.is_some()
                            || memory
                                .jobs
                                .lock()
                                .expect("jobs")
                                .as_ref()
                                .is_some_and(|jobs| jobs.has_incomplete_forget())
                        {
                            return Err(
                                "message history is unavailable or stale during recovery".into()
                            );
                        }
                        memory.store.retry().map_err(|e| e.to_string())?;
                        let page = memory
                            .store
                            .history_message(epoch, &id, after, budget)
                            .map_err(|e| e.to_string())?;
                        return serde_json::to_value(page).map_err(|e| e.to_string());
                    }
                    history::HistoryCommand::Write(event, refs) => (event, refs),
                };
                let scope = history::ToolScope {
                    source_id: source_id
                        .ok_or_else(|| "message history source scope is unavailable".to_string())?,
                    run,
                    epoch,
                };
                memory.record_tool_with_refs(&scope, event, refs).await
            })
        })
    }

    pub(crate) fn tools(
        self: &Arc<Self>,
        authority: Option<(Arc<crate::turn::TurnGate>, u64)>,
    ) -> MemoryTools {
        self.tools_with_snapshot(authority, None)
    }

    pub(crate) fn tools_with_snapshot(
        self: &Arc<Self>,
        authority: Option<(Arc<crate::turn::TurnGate>, u64)>,
        snapshot: Option<ProfileToken>,
    ) -> MemoryTools {
        let memory = Arc::clone(self);
        let profile_scope = self.checked_profile().map_err(|error| error.to_string());
        let markdown_scope = snapshot.map(Ok).unwrap_or_else(|| {
            self.store
                .read_working_memory()
                .map(|snapshot| ProfileToken {
                    resource: snapshot.resource,
                    expected: working_memory::WorkingMemoryExpectation {
                        version: snapshot.row.version,
                        epoch: snapshot.epoch,
                    },
                })
                .map_err(|error| error.to_string())
        });
        let update_memory = Arc::clone(self);
        let update_authority = authority.clone();
        let update_scope = Arc::new(Mutex::new(markdown_scope));
        let call_scope = Arc::clone(&update_scope);
        let handler: Arc<MemoryHandler> = Arc::new(move |args, current_source| {
            let memory = Arc::clone(&memory);
            let authority = authority.clone();
            let profile_scope = profile_scope.clone();
            let call_scope = Arc::clone(&call_scope);
            Box::pin(async move {
                let markdown_scope = call_scope.lock().await.clone();
                memory
                    .call_scoped(
                        args,
                        authority,
                        Some(profile_scope),
                        Some(markdown_scope),
                        current_source,
                    )
                    .await
            })
        });
        let tools = MemoryTools {
            handler,
            history: MessageHistory::default(),
            update: None,
        };
        tools.with_update(move |markdown, source| {
            let memory = Arc::clone(&update_memory);
            let authority = update_authority.clone();
            let scope = Arc::clone(&update_scope);
            Box::pin(async move {
                let (gate, generation) =
                    authority.ok_or("working memory update is not authorized")?;
                let mut scope = scope
                    .try_lock()
                    .map_err(|_| "another working memory update is in progress")?;
                let token = scope.as_ref().map_err(Clone::clone)?;
                let saved = memory
                    .replace_working_memory_scoped(
                        token.expected,
                        Some(&token.resource),
                        markdown,
                        &[source],
                        Some((&gate, generation)),
                    )
                    .await
                    .map_err(|error| error.to_string())?;
                *scope = Ok(ProfileToken {
                    resource: saved.resource,
                    expected: working_memory::WorkingMemoryExpectation {
                        version: saved.row.version,
                        epoch: saved.epoch,
                    },
                });
                Ok(json!({"ok": true}))
            })
        })
    }

    /// Test-only unscoped dispatch; production passes checked scopes through
    /// [`Self::call_scoped`].
    #[cfg(test)]
    async fn call(
        &self,
        args: Value,
        authority: Option<(Arc<crate::turn::TurnGate>, u64)>,
    ) -> Result<Value, String> {
        self.call_scoped(args, authority, None, None, None).await
    }

    async fn call_scoped(
        &self,
        args: Value,
        authority: Option<(Arc<crate::turn::TurnGate>, u64)>,
        profile_scope: Option<Result<working_memory::CheckedProfileSnapshot, String>>,
        markdown_scope: Option<Result<ProfileToken, String>>,
        current_source: Option<String>,
    ) -> Result<Value, String> {
        self.store.retry().map_err(|error| error.to_string())?;
        match args.get("action").and_then(Value::as_str) {
            Some("recall") => self.recall(&args, current_source).await,
            Some("history") => self.history_page(&args, None).await,
            Some("working_memory") => {
                let snapshot = self
                    .read_working_memory()
                    .await
                    .map_err(|e| e.to_string())?;
                Ok(
                    json!({"markdown": snapshot.row.markdown, "working_memory_version": snapshot.row.version, "memory_epoch": snapshot.epoch, "working_memory_resource": snapshot.resource}),
                )
            }
            Some("forget") => {
                self.forget_scoped(&args, authority, profile_scope, markdown_scope)
                    .await
            }
            Some("compact") => self.compact(&args).await,
            _ => Err("unknown memory action; use recall, working_memory or forget".into()),
        }
    }
    /// Internal history reader; the model's public memory tool still exposes
    /// only recall/forget. M07 selects the model-visible window separately.
    async fn history_page(
        &self,
        args: &Value,
        expected_epoch: Option<u64>,
    ) -> Result<Value, String> {
        let limit = number(args, "limit", 5, 1, 256)?;
        let after: Option<history::Cursor> = args
            .get("after")
            .filter(|value| !value.is_null())
            .map(|value| serde_json::from_value(value.clone()))
            .transpose()
            .map_err(|error| format!("invalid message history cursor: {error}"))?;
        if after.is_some_and(|position| !position.valid()) {
            return Err("invalid message history cursor".into());
        }
        let mut doc = self.doc.lock().await;
        {
            let _guard = self.text_commit.lock().expect("memory text");
            forget::recover(self, &mut doc)
                .map_err(|error| format!("memory recovery could not be finished: {error}"))?;
        }
        if doc.forget_recovery_marker
            && !self
                .store
                .profile_uses_working_memory_for_recovery()
                .map_err(|error| error.to_string())?
        {
            return Err("memory is unavailable while forget recovery is incomplete".into());
        }
        if expected_epoch.is_some_and(|epoch| epoch != doc.generation) {
            return Err("message history scope is stale".into());
        }
        // A scoped run cannot use a read to bypass paired forget admission.
        // Check Job state after releasing text_commit to retain its lock order.
        if expected_epoch.is_some()
            && self
                .jobs
                .lock()
                .expect("jobs")
                .as_ref()
                .is_some_and(|jobs| jobs.has_incomplete_forget())
        {
            return Err(
                "message history is unavailable while forget recovery is incomplete".into(),
            );
        }
        self.store.retry().map_err(|error| error.to_string())?;
        let (mut messages, snapshot) = self
            .store
            .history_page(after, limit + 1, expected_epoch)
            .map_err(|error| error.to_string())?;
        let has_more = messages.len() > limit;
        messages.truncate(limit);
        let next_after = if has_more {
            messages.last().map(|message| history::Cursor {
                position: message.position(),
                snapshot,
            })
        } else {
            None
        };
        // Legacy generated prefixes attribute old playback; they are not
        // additional heard words or model metadata. The range reader already
        // drops them, and the page must not become the other copy. Coverage
        // fingerprints still read the stored part, so they keep the field.
        let messages = messages
            .iter()
            .map(history::page_value)
            .collect::<Result<Vec<_>, String>>()?;
        let result = json!({
            "messages":messages,
            "next_after":next_after,
            "memory_epoch":doc.generation,
        });
        if estimate_tokens(&result.to_string()) > self.budget.app_input_tokens / 6 {
            return Err("message history page exceeds read budget; request fewer messages".into());
        }
        Ok(result)
    }

    async fn capture_text_observation_limit(&self) -> Result<Option<HistoryBoundary>, String> {
        let doc = self.doc.lock().await;
        if !self.text_observation_reaches(&doc, self.budget.observation_block_after_tokens)? {
            return Ok(None);
        }
        let state = self
            .store
            .text_observation_state(doc.generation)
            .map_err(|e| e.to_string())?;
        let mut boundary = state.boundary;
        loop {
            let page = self
                .store
                .history_observer_range(
                    doc.generation,
                    boundary.clone(),
                    self.budget.observation_batch_tokens,
                )
                .map_err(|e| e.to_string())?;
            if page.fragments().is_empty() {
                if page.is_end() {
                    return Ok(boundary);
                }
                return Err("history page made no progress".into());
            }
            let next = page
                .candidate_boundary()
                .ok_or("history page made no progress")?
                .clone();
            if boundary
                .as_ref()
                .is_some_and(|old| old.covers(&next) && next.covers(old))
            {
                return Err("history page made no progress".into());
            }
            boundary = Some(next);
            if page.is_end() {
                return Ok(boundary);
            }
        }
    }

    async fn compact(&self, _args: &Value) -> Result<Value, String> {
        // Every foreground read goes through the bounded path instead; the
        // unbounded tool wait belonged to the retired document maintenance.
        Err("compact is unavailable; use the bounded foreground path".into())
    }

    async fn compact_with_wait(
        &self,
        args: &Value,
        wait: std::time::Duration,
    ) -> Result<Value, String> {
        // A stalled background request may finish later; storage validates its
        // exact snapshot and boundary before accepting either result. If the
        // available queue already relieved pressure, do not wait for its owner.
        let limit = self.capture_text_observation_limit().await?;
        if limit.is_none() {
            return self.compact_inner(args, true, false, limit.as_ref()).await;
        }
        let _owner = tokio::time::timeout(wait, self.maintenance.lock())
            .await
            .ok();
        self.activate_text_observations().await?;
        self.compact_inner(args, true, _owner.is_none(), limit.as_ref())
            .await
    }

    async fn compact_inner(
        &self,
        args: &Value,
        owner_or_timed_out: bool,
        observation_only: bool,
        observation_limit: Option<&HistoryBoundary>,
    ) -> Result<Value, String> {
        let current_source_id = args.get("current_source_id").and_then(Value::as_str);
        // Observation processes only as many bounded pages as needed to get
        // below blockAfter.
        while let Some(limit) = observation_limit {
            let active = {
                let doc = self.doc.lock().await;
                self.store
                    .text_observation_state(doc.generation)
                    .map_err(|e| e.to_string())?
                    .boundary
            };
            if active
                .as_ref()
                .is_some_and(|boundary| boundary.covers(limit))
            {
                break;
            }
            let pending = {
                let mut doc = self.doc.lock().await;
                {
                    let _guard = self.text_commit.lock().expect("memory text");
                    forget::recover(self, &mut doc).map_err(|error| {
                        format!("memory recovery could not be finished: {error}; the old text is not available")
                    })?;
                }
                self.text_observation_reaches(&doc, self.budget.observation_block_after_tokens)?
            };
            if !pending {
                break;
            }
            let progressed = if observation_only {
                // A timed-out owner may itself be reflecting. Never start a
                // second reflection ladder for the same snapshot.
                self.prepare_text_observations_bounded(true, observation_limit)
                    .await?
            } else if owner_or_timed_out {
                self.maintain_unlocked(true, current_source_id, observation_limit)
                    .await?
            } else {
                let _single = self.maintenance.lock().await;
                self.maintain_unlocked(true, current_source_id, observation_limit)
                    .await?
            };
            if !progressed {
                break;
            }
        }
        let doc = self.doc.lock().await;
        if self.text_observation_reaches(&doc, self.budget.observation_block_after_tokens)? {
            return Err("memory observation remains above its synchronous threshold after bounded maintenance; retry the turn".into());
        }
        if doc.pending_forget.is_some() {
            return Err("a deletion is still pending; the old text is not available".into());
        }
        let state = self
            .store
            .text_observation_state(doc.generation)
            .map_err(|e| e.to_string())?;
        let profile = self
            .checked_contents(TextTarget::Profile)
            .map_err(|e| e.to_string())?;
        Ok(
            json!({"summary":(!state.text.is_empty()).then_some(state.text),"recent_sources":[],"unobserved_source_ids":[],"truncated_source_ids":[],"memory_epoch":doc.generation,"profile":profile}),
        )
    }
    async fn recall(&self, args: &Value, current_source: Option<String>) -> Result<Value, String> {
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
        let include_all_ids = recall_flag(args, "include_all_ids")?;
        let semantic = recall_flag(args, "semantic")?;
        if semantic && (include_all_ids || !ids.is_empty() || query.trim().is_empty()) {
            return Err(
                "semantic recall requires a query and cannot enumerate exact source IDs".into(),
            );
        }
        #[cfg(not(feature = "semantic-recall"))]
        if semantic {
            return Err("semantic recall is unavailable; use a literal query or source_ids".into());
        }
        let doc = self.recall_document().await?;
        #[cfg(feature = "semantic-recall")]
        let (doc, candidates) = if semantic {
            let epoch = doc.generation;
            let sources = doc
                .sources
                .iter()
                .map(|source| ursa_memory::semantic_recall::Source {
                    id: source.id.clone(),
                    revision: source.revision,
                    text: format!("{}\n{}", source.heard, source.reply),
                })
                .collect();
            drop(doc);
            let candidates = self
                .semantic_recall
                .search(
                    epoch,
                    sources,
                    query.to_owned(),
                    current_source,
                    MAX_RECALLED as u64,
                )
                .await?;
            let doc = self.recall_document().await?;
            if doc.generation != epoch {
                return Err("memory changed during semantic recall; retry the query".into());
            }
            (doc, candidates)
        } else {
            (doc, Vec::new())
        };
        #[cfg(not(feature = "semantic-recall"))]
        let _ = current_source;
        let sources = match (ids.is_empty(), semantic) {
            #[cfg(feature = "semantic-recall")]
            (true, true) => resolve_semantic_candidates(&doc, &candidates),
            (true, _) => search_sources(&doc, query, &HashSet::new(), usize::MAX),
            (false, _) => {
                for id in &ids {
                    if !doc.sources.iter().any(|s| &s.id == id) {
                        return Err(format!("unknown source ID {id}"));
                    }
                }
                doc.sources.iter().filter(|s| ids.contains(&s.id)).collect()
            }
        };
        let total_matches = sources.len();
        let mut values = Vec::new();
        let token_budget = self.budget.app_input_tokens / 6;
        if include_all_ids {
            let matching_source_ids: Vec<_> = sources.iter().map(|s| s.id.as_str()).collect();
            let result = json!({"matching_source_ids":matching_source_ids,"total_matches":total_matches,"next_page_offset":null,"sources":[],"observations":[]});
            if estimate_tokens(&result.to_string()) > token_budget {
                return Err("complete matching IDs exceed recall budget; narrow query and collect all pages before claiming complete deletion".into());
            }
            return Ok(result);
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
        let selected: HashSet<_> = values
            .iter()
            .filter_map(|v| v["id"].as_str().map(str::to_owned))
            .collect();
        // The current combination keeps observations as a thread text log, not
        // as per-source document entries. Return the active blocks that cover
        // the selected raw sources so recall still reaches them, within the
        // same read budget.
        let mut observations = Vec::new();
        if !selected.is_empty() {
            let ids: Vec<String> = selected.iter().cloned().collect();
            let blocks = self
                .store
                .text_observations_for_sources(&ids)
                .map_err(|e| e.to_string())?;
            for block in blocks {
                let mut candidate = observations.clone();
                candidate.push(block.clone());
                if estimate_tokens(&json!({"sources":values,"observations":candidate,"total_matches":total_matches,"next_page_offset":next_page_offset}).to_string())>token_budget {break;}
                observations.push(block);
            }
        }
        Ok(
            json!({"sources":values,"observations":observations,"total_matches":total_matches,"next_page_offset":next_page_offset}),
        )
    }
    async fn recall_document(&self) -> Result<tokio::sync::MutexGuard<'_, Document>, String> {
        let mut doc = self.doc.lock().await;
        {
            let _guard = self.text_commit.lock().expect("memory text");
            forget::recover(self, &mut doc).map_err(|error| {
                format!(
                    "memory recovery could not be finished: {error}; the old text is not available"
                )
            })?;
        }
        if doc.forget_recovery_marker
            && !self
                .store
                .profile_uses_working_memory_for_recovery()
                .map_err(|error| error.to_string())?
        {
            return Err("memory is unavailable while forget recovery is incomplete".into());
        }
        Ok(doc)
    }

    /// Test-only convenience wrapper; production forget goes through
    /// [`Self::call_scoped`] with the checked scopes.
    #[cfg(test)]
    async fn forget(
        &self,
        args: &Value,
        authority: Option<(Arc<crate::turn::TurnGate>, u64)>,
    ) -> Result<Value, String> {
        self.forget_scoped(args, authority, None, None).await
    }

    async fn forget_scoped(
        &self,
        args: &Value,
        authority: Option<(Arc<crate::turn::TurnGate>, u64)>,
        profile_scope: Option<Result<working_memory::CheckedProfileSnapshot, String>>,
        markdown_scope: Option<Result<ProfileToken, String>>,
    ) -> Result<Value, String> {
        forget::Transaction::new(self)
            .execute(args, authority, profile_scope, markdown_scope)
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
fn recall_flag(args: &Value, name: &str) -> Result<bool, String> {
    args.get(name).map_or(Ok(false), |value| {
        value
            .as_bool()
            .ok_or_else(|| format!("{name} must be boolean"))
    })
}

#[cfg(feature = "semantic-recall")]
fn resolve_semantic_candidates<'a>(
    doc: &'a Document,
    candidates: &[ursa_memory::semantic_recall::Candidate],
) -> Vec<&'a MemorySource> {
    candidates
        .iter()
        .filter_map(|candidate| {
            doc.sources
                .iter()
                .find(|source| source.id == candidate.id && source.revision == candidate.revision)
        })
        .collect()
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
/// Source identity invariants shared by the current store and the read-only
/// old-file probe. It never decides which 记忆 authority is used.
fn validate_sources(sources: &[MemorySource], next_id: u64) -> Result<(), String> {
    let ids: HashSet<_> = sources.iter().map(|s| s.id.as_str()).collect();
    let valid_counter = |id: &str| {
        id.strip_prefix("source-")
            .and_then(|suffix| suffix.parse::<u64>().ok())
            .is_some_and(|number| number > 0 && number < next_id)
    };
    if ids.len() != sources.len()
        || next_id == 0
        || sources.iter().any(|source| source.revision == 0)
        || sources.iter().any(|source| {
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
        || sources.iter().any(|source| {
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
        || sources.iter().any(|s| !valid_counter(&s.id))
    {
        return Err("invalid memory source references/counter".to_owned());
    }
    Ok(())
}

fn validate_document(doc: &Document) -> Result<(), String> {
    validate_sources(&doc.sources, doc.next_id)?;
    let ids: HashSet<_> = doc.sources.iter().map(|s| s.id.as_str()).collect();
    if doc.observed.iter().any(|id| !ids.contains(id.as_str())) || !chunk::validate(doc) {
        return Err("invalid memory source references/counter".to_owned());
    }
    Ok(())
}
fn bootstrap_working_memory(store: &Store, doc: &Document) -> std::io::Result<()> {
    if doc.forget_recovery_marker {
        return Err(invalid("working memory unavailable during forget recovery"));
    }
    match store.profile_uses_working_memory_for_recovery() {
        Ok(true) => Ok(()),
        Ok(false) => store
            .initialize_working_memory()
            .map(|_| ())
            .map_err(invalid),
        Err(error) => Err(invalid(error)),
    }
}

fn recover_profile(store: &Store, doc: &mut Document) -> std::io::Result<()> {
    store.retry()?;
    if doc.profile_commit.is_none() {
        return Ok(());
    }
    if store
        .profile_uses_working_memory_for_recovery()
        .map_err(invalid)?
    {
        store
            .apply_profile_commit(doc)
            .map_err(crate::durable::WriteFailure::into_io)?;
        return Ok(());
    }
    Err(invalid(
        "legacy profile recovery is unsupported; existing files were preserved",
    ))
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

/// Test-only: write the retired JSON document so a directory looks like the
/// legacy authority that [`Store::open`] must refuse.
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
mod buffer;
#[cfg(test)]
mod tests;
