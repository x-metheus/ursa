//! Final inputs and acknowledged replies are authoritative; observations are disposable context.
use std::collections::HashSet;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::context::{ContextBudget, estimate_tokens, validate_tokenizer};
use crate::{BoxFuture, FinishedTurn, PromptView, TextTarget};

const SCHEMA: u32 = 3;
const MAX_RECALLED: usize = 5;
const MAX_OBSERVATIONS: usize = 80;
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
        if let Some(existing) = &self.job {
            if !self.jobs.iter().any(|id| id == existing) {
                self.jobs.push(existing.clone());
            }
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
    fn tokens(&self) -> usize {
        estimate_tokens(&self.heard)
            .saturating_add(estimate_tokens(&self.reply))
            .saturating_add(100)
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

/// A 遗忘 whose 独立任务 invalidation already landed, but whose text deletion
/// has not. The two files cannot commit together, so this intent is written
/// and fsynced in memory.json before any source is removed. A restart that
/// finds it finishes the same deletion before recall or the next prompt can
/// read the old text. Absent means no deletion was authorized.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PendingForget {
    source_ids: Vec<String>,
    /// `Some` replaces 档案 once the sources are gone. `None` leaves it.
    profile: Option<String>,
    /// The 档案 bytes the replacement was checked against.
    expected_profile: String,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
    schema_version: u32,
    next_id: u64,
    generation: u64,
    sources: Vec<MemorySource>,
    observed: HashSet<String>,
    observations: Vec<Observation>,
    reflection: String,
    profile_sources: HashSet<String>,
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
            schema_version: SCHEMA,
            next_id: 1,
            generation: 0,
            sources: Vec::new(),
            observed: HashSet::new(),
            observations: Vec::new(),
            reflection: String::new(),
            profile_sources: HashSet::new(),
            profile_commit: None,
            pending_forget: None,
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

type Summarize = Arc<
    dyn Fn(Option<String>, Vec<FinishedTurn>, String, String) -> BoxFuture<Result<String, String>>
        + Send
        + Sync,
>;

/// Revoke the in-process repeated-dispatch release unless the full memory forget
/// completes. The already-persisted job invalidation is intentionally untouched.
struct ForgetReleaseGuard {
    jobs: Option<Arc<crate::jobs::JobStore>>,
    previous: HashSet<String>,
}
impl ForgetReleaseGuard {
    fn new(jobs: Option<Arc<crate::jobs::JobStore>>) -> Result<Self, String> {
        let previous = match &jobs {
            Some(jobs) => jobs.begin_forget_release_hold()?,
            None => HashSet::new(),
        };
        Ok(Self { jobs, previous })
    }

    fn commit(&mut self) -> Result<(), String> {
        if let Some(jobs) = &self.jobs {
            jobs.commit_forget_release_hold()?;
            self.jobs.take();
        }
        Ok(())
    }
}
impl Drop for ForgetReleaseGuard {
    fn drop(&mut self) {
        if let Some(jobs) = self.jobs.take() {
            jobs.rollback_forget_release_hold(std::mem::take(&mut self.previous));
        }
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
    path: PathBuf,
    file: crate::durable::DurableFile,
    doc: Mutex<Document>,
    summarize: Summarize,
    budget: ContextBudget,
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
    pub(crate) fn open(
        dir: &Path,
        summarize: Summarize,
        clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    ) -> std::io::Result<Self> {
        validate_tokenizer().map_err(invalid)?;
        let budget = ContextBudget::from_env().map_err(invalid)?;
        fs::create_dir_all(dir)?;
        let path = dir.join("memory.json");
        let file = crate::durable::DurableFile::new(path.clone(), path.with_extension("tmp"));
        let mut doc = match fs::read(&path) {
            Ok(bytes) => {
                let mut loaded = decode_document(&bytes)?;
                for source in &mut loaded.sources {
                    if source.state == SourceState::InProgress {
                        source.state = SourceState::Restarted;
                        source.revision = source
                            .revision
                            .checked_add(1)
                            .ok_or_else(|| invalid("source revision exhausted"))?;
                        loaded.observed.remove(&source.id);
                    }
                }
                // A crash after the job invalidation left the deletion unfinished.
                // Finish it before anything can recall or prompt with the old text.
                // A failed write keeps the intent, so the next open tries again.
                if loaded.pending_forget.is_some() {
                    apply_pending_forget(&file, &mut loaded)?;
                }
                save(&file, &loaded)?;
                loaded
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Document::default(),
            Err(error) => return Err(error),
        };
        recover_profile(&file, &mut doc)?;
        Ok(Self {
            path,
            file,
            epoch: AtomicU64::new(doc.generation),
            direct: crate::direct_calls::DirectCalls::new(),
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

    /// Forget uses this store to invalidate every old 独立任务 before deleting
    /// text. The two files cannot commit together, so the job write is first
    /// and a failure there leaves the 记忆 text untouched.
    pub(crate) fn attach_jobs(&self, jobs: Arc<crate::jobs::JobStore>) {
        *self.jobs.lock().expect("jobs") = Some(jobs);
    }
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
    }

    fn recover_forget(&self, doc: &mut Document) -> std::io::Result<()> {
        let result = apply_pending_forget(&self.file, doc);
        self.epoch.store(doc.generation, Ordering::Release);
        result
    }

    fn job_invalid(&self, id: &str) -> bool {
        self.jobs
            .lock()
            .expect("jobs")
            .as_ref()
            .is_some_and(|jobs| jobs.is_invalid(id))
    }
    fn recent_budget(&self) -> usize {
        self.budget.app_input_tokens / 3
    }
    fn reflection_budget(&self) -> usize {
        (self.budget.app_input_tokens / 12).min(4000)
    }
    fn text_path(&self, target: TextTarget) -> PathBuf {
        self.path.with_file_name(target.name())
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
        let mut error = self.file.retry().err().map(|error| error.to_string());
        let mut doc = self.doc.lock().await;
        {
            let _guard = self.text_commit.lock().expect("memory text");
            // A deletion whose job invalidation landed is not readable, even in
            // this process, while its final write is still unfinished. The
            // document stays as stored: clearing it here would drop the intent.
            if doc.pending_forget.is_some() {
                match self.recover_forget(&mut doc) {
                    Ok(()) => self.epoch.store(doc.generation, Ordering::Release),
                    Err(message) => error = Some(message.to_string()),
                }
            }
            if let Err(message) = recover_profile(&self.file, &mut doc) {
                error = Some(message.to_string());
            }
        }
        // While the intent is still unfinished, answer as if the old text were
        // already gone. The stored document keeps the intent for the next try.
        let readable = if doc.pending_forget.is_some() {
            let mut hidden = doc.clone();
            hidden.sources.clear();
            hidden.observations.clear();
            hidden.reflection.clear();
            hidden.observed.clear();
            hidden
        } else {
            doc.clone()
        };
        let recent_sources = select_recent(&readable, self.recent_budget())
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
                let result = memory.maintain(false).await;
                if let Err(error) = &result {
                    tracing::warn!(%error,"memory maintenance deferred; sources and observations retained");
                }
                let doc = memory.doc.lock().await;
                let mut job = memory.folding.lock().expect("memory maintenance");
                let pending = memory.pending(&doc, false);
                if pending && (result.is_ok() || job.requested) {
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
        doc.observations.len() > MAX_OBSERVATIONS
            || estimate_tokens(&json!(doc.observations).to_string()) > self.reflection_budget() * 2
    }
    fn pending(&self, doc: &Document, force: bool) -> bool {
        self.needs_reflection(doc)
            || doc.sources.iter().any(|source| {
                (force || source.state != SourceState::InProgress)
                    && !doc.observed.contains(&source.id)
            })
    }
    async fn maintain(&self, force: bool) -> Result<(), String> {
        let _single = self.maintenance.lock().await;
        let (sources, snapshots, previous, epoch, supplied_ids, reflecting) = {
            let mut doc = self.doc.lock().await;
            {
                let _guard = self.text_commit.lock().expect("memory text");
                if doc.pending_forget.is_some() {
                    self.recover_forget(&mut doc).map_err(|error| {
                        format!(
                            "a deletion is still pending and could not be finished: {error}; maintenance did not read the old text"
                        )
                    })?;
                    self.epoch.store(doc.generation, Ordering::Release);
                }
                recover_profile(&self.file, &mut doc).map_err(|e| e.to_string())?;
            }
            let reflecting = self.needs_reflection(&doc);
            let mut used = 0usize;
            let sources: Vec<_> = doc
                .sources
                .iter()
                .filter(|source| {
                    !reflecting
                        && (force || source.state != SourceState::InProgress)
                        && !doc.observed.contains(&source.id)
                })
                .take_while(|s| {
                    let fits = used == 0 || used.saturating_add(s.tokens()) <= self.recent_budget();
                    if fits {
                        used = used.saturating_add(s.tokens());
                    }
                    fits
                })
                .cloned()
                .collect();
            if sources.is_empty() && !reflecting {
                return Ok(());
            }
            let supplied_ids: HashSet<String> = sources
                .iter()
                .map(|source| source.id.clone())
                .chain(
                    doc.observations
                        .iter()
                        .flat_map(|observation| observation.source_ids.iter().cloned()),
                )
                .collect();
            let snapshots: Vec<_> = doc
                .sources
                .iter()
                .filter(|source| supplied_ids.contains(&source.id))
                .map(|source| (source.id.clone(), source.revision))
                .collect();
            let previous = json!({
                "phase": if reflecting { "reflection" } else { "observation" },
                "reflection": doc.reflection,
                "observations": doc.observations,
                "sources": sources,
                "observation_limit": MAX_OBSERVATIONS,
                "observation_token_budget": self.reflection_budget() * 2,
            })
            .to_string();
            (
                sources,
                snapshots,
                previous,
                doc.generation,
                supplied_ids,
                reflecting,
            )
        };
        let persona = read_text(&self.text_path(TextTarget::Persona)).map_err(|e| e.to_string())?;
        let profile = read_text(&self.text_path(TextTarget::Profile)).map_err(|e| e.to_string())?;
        let result = (self.summarize)(
            Some(previous),
            if reflecting {
                Vec::new()
            } else {
                sources.iter().map(MemorySource::turn).collect()
            },
            persona,
            profile.clone(),
        )
        .await?;
        let extraction = parse_extraction(&result, self.reflection_budget())?;
        let mut doc = self.doc.lock().await;
        let _guard = self.text_commit.lock().expect("memory text");
        if doc.generation != epoch
            || snapshots.iter().any(|(id, revision)| {
                doc.sources
                    .iter()
                    .find(|source| source.id == *id)
                    .is_none_or(|source| source.revision != *revision)
            })
        {
            return Ok(());
        }
        let mut next = doc.clone();
        let all_ids: HashSet<_> = next.sources.iter().map(|s| s.id.clone()).collect();
        let observation_ids: HashSet<_> = next.observations.iter().map(|o| o.id.clone()).collect();
        if reflecting {
            if extraction.profile.is_some()
                || extraction
                    .observations
                    .iter()
                    .any(|entry| !entry.supersedes.is_empty())
            {
                return Err("reflection must replace observations without editing profile or superseding IDs".into());
            }
            let replacement_sources: HashSet<_> = extraction
                .observations
                .iter()
                .flat_map(|entry| entry.source_ids.iter())
                .collect();
            if supplied_ids
                .iter()
                .any(|id| !replacement_sources.contains(id))
            {
                return Err(
                    "reflection omitted observation source references; previous log retained"
                        .into(),
                );
            }
            next.observations.clear();
        }
        for entry in extraction.observations {
            if entry.source_ids.is_empty()
                || entry
                    .source_ids
                    .iter()
                    .any(|id| !all_ids.contains(id) || !supplied_ids.contains(id))
            {
                return Err("observation has missing or unsupplied source IDs".into());
            }
            if !["fact", "story", "preference", "correction", "question"]
                .contains(&entry.kind.as_str())
            {
                return Err("unknown observation kind".into());
            }
            if entry
                .supersedes
                .iter()
                .any(|id| !observation_ids.contains(id))
            {
                return Err("correction supersedes unknown observation IDs".into());
            }
            if !entry.supersedes.is_empty() {
                next.reflection.clear();
            }
            next.observations
                .retain(|old| !entry.supersedes.contains(&old.id));
            let at_ms = entry
                .source_ids
                .iter()
                .filter_map(|id| next.sources.iter().find(|s| &s.id == id).map(|s| s.at_ms))
                .max()
                .unwrap_or(0);
            if entry
                .at_ms
                .is_some_and(|claimed| claimed != 0 && claimed != at_ms)
            {
                return Err(
                    "observation timestamp must match its latest acknowledged source".into(),
                );
            }
            let entry_sources: HashSet<_> = entry.source_ids.iter().collect();
            if next.observations.iter().any(|old| {
                old.text == entry.text
                    && old.kind == entry.kind
                    && old.source_ids.iter().collect::<HashSet<_>>() == entry_sources
            }) {
                continue;
            }
            let id = if reflecting {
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
        if reflecting {
            if self.needs_reflection(&next) {
                return Err(
                    "reflection did not fit the observation budget; previous log retained".into(),
                );
            }
            if next.observations.len() >= doc.observations.len()
                && estimate_tokens(&json!(next.observations).to_string())
                    >= estimate_tokens(&json!(doc.observations).to_string())
            {
                return Err(
                    "reflection did not reduce the observation log; previous log retained".into(),
                );
            }
            next.reflection = extraction.reflection;
        } else {
            next.observed.extend(sources.iter().map(|s| s.id.clone()));
        }
        if let Some(body) = extraction.profile {
            if body.chars().count() > crate::TEXT_CHAR_LIMIT {
                return Err("extracted profile exceeds text limit".into());
            }
            let current =
                read_text(&self.text_path(TextTarget::Profile)).map_err(|e| e.to_string())?;
            if current == profile {
                next.profile_commit = Some(TextCommit {
                    origin: profile,
                    body,
                });
                next.profile_sources
                    .extend(sources.iter().map(|s| s.id.clone()));
            }
        }
        commit(&self.file, &mut doc, next).map_err(|e| e.to_string())?;
        recover_profile(&self.file, &mut doc).map_err(|e| e.to_string())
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
        let bytes = serde_json::to_vec_pretty(&next).map_err(invalid)?;
        let saved = self.file.replace_guarded(
            &bytes,
            |tmp, path| match gate.commit_if_live(generation, || fs::rename(tmp, path)) {
                Some(result) => result.map(|()| true),
                None => Ok(false),
            },
            |_| Ok(()),
        );
        if saved
            .as_ref()
            .map_or_else(|error| error.visible(), |renamed| *renamed)
        {
            *doc = next;
        }
        if !saved.map_err(crate::durable::WriteFailure::into_io)? {
            return Ok(None);
        }
        after_save_hook(self.file.path());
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
        commit(&self.file, &mut doc, next)?;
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
        self.file.retry()?;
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
        next.observed.remove(id);
        commit(&self.file, &mut doc, next)?;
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
                            if memory
                                .finish_source(&fact.source_id, state.clone())
                                .await
                                .is_ok()
                            {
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
        self.file.retry()?;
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
        next.observed.remove(id);
        commit(&self.file, &mut doc, next)?;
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
                self.file.retry()?;
                if self.epoch() != epoch {
                    *texts = crate::StagedTexts::default();
                    return Ok(());
                }
                recover_profile(&self.file, &mut doc)?;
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
                            next.observed.remove(id);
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
                commit(&self.file, &mut doc, next)?;
                recover_profile(&self.file, &mut doc)?;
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
        self.file.retry().map_err(|error| error.to_string())?;
        match args.get("action").and_then(Value::as_str) {
            Some("recall") => self.recall(&args).await,
            Some("forget") => self.forget(&args, authority).await,
            Some("compact") => self.compact(&args).await,
            _ => Err("unknown memory action; use recall or forget".into()),
        }
    }
    async fn compact(&self, args: &Value) -> Result<Value, String> {
        let budget = number(
            args,
            "budget",
            self.recent_budget(),
            0,
            self.budget.app_input_tokens,
        )?;
        loop {
            let pending = {
                let mut doc = self.doc.lock().await;
                if doc.pending_forget.is_some() {
                    let _guard = self.text_commit.lock().expect("memory text");
                    self.recover_forget(&mut doc).map_err(|error| {
                        format!(
                            "a deletion is still pending and could not be finished: {error}; the old text is not available"
                        )
                    })?;
                    self.epoch.store(doc.generation, Ordering::Release);
                }
                self.pending(&doc, true)
            };
            if !pending {
                break;
            }
            self.maintain(true).await?;
        }
        let doc = self.doc.lock().await;
        if doc.pending_forget.is_some() {
            return Err("a deletion is still pending; the old text is not available".into());
        }
        let current_source_id = args.get("current_source_id").and_then(Value::as_str);
        let recent_sources = select_recent(&doc, budget)
            .into_iter()
            .filter(|source| Some(source.id.as_str()) != current_source_id)
            .collect::<Vec<_>>();
        let summary = if doc.observations.is_empty() && doc.reflection.is_empty() {
            None
        } else {
            Some(json!({"reflection":doc.reflection,"observations":doc.observations}).to_string())
        };
        let profile = read_text(&self.text_path(TextTarget::Profile)).map_err(|e| e.to_string())?;
        Ok(
            json!({"summary":summary,"recent_sources":recent_sources,"unobserved_source_ids":[],"memory_epoch":doc.generation,"profile":profile}),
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
        if doc.pending_forget.is_some() {
            let _guard = self.text_commit.lock().expect("memory text");
            self.recover_forget(&mut doc).map_err(|error| {
                format!(
                    "a deletion is still pending and could not be finished: {error}; the old text is not available"
                )
            })?;
            self.epoch.store(doc.generation, Ordering::Release);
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
    fn clear_forget_recovery_marker(&self, doc: &mut Document) -> std::io::Result<()> {
        if !doc.forget_recovery_marker {
            self.direct.forget_completed();
            return Ok(());
        }
        let mut next = doc.clone();
        next.forget_recovery_marker = false;
        commit(&self.file, doc, next)?;
        self.direct.forget_completed();
        Ok(())
    }

    async fn forget(
        &self,
        args: &Value,
        authority: Option<(Arc<crate::turn::TurnGate>, u64)>,
    ) -> Result<Value, String> {
        let ids = ids_arg(args, true)?;
        let jobs = { self.jobs.lock().expect("jobs").clone() };
        // Job finish holds jobs.state while committing local text. Take the same
        // gate before memory locks so forget and finish cannot form a lock cycle.
        let _memory_commit = match &jobs {
            Some(jobs) => Some(jobs.lock_memory_commit().await),
            None => None,
        };
        let mut doc = self.doc.lock().await;
        let mut apply = || {
            let _guard = self.text_commit.lock().expect("memory text");
            if doc.pending_forget.is_some() {
                self.recover_forget(&mut doc).map_err(|error| {
                format!(
                    "a previous memory forget is still pending and could not be recovered: {error}; dispatch remains paused"
                )
            })?;
                self.epoch.store(doc.generation, Ordering::Release);
                if let Some(jobs) = &jobs {
                    jobs.complete_forget_recovery().map_err(|error| {
                    format!(
                        "the previous memory forget was recovered but Job dispatch remains paused: {error}"
                    )
                })?;
                }
                self.clear_forget_recovery_marker(&mut doc).map_err(|error| {
                format!(
                    "the previous memory forget was recovered but its recovery marker could not be saved: {error}"
                )
            })?;
                return Err(
                "the previous memory forget was recovered; this request was not applied, recall the current sources before retrying".into(),
            );
            }
            let recovering_forget = doc.forget_recovery_marker;
            recover_profile(&self.file, &mut doc).map_err(|e| e.to_string())?;
            if recovering_forget {
                if let Some(jobs) = &jobs {
                    jobs.complete_forget_recovery().map_err(|error| {
                    format!(
                        "the previous forget was recovered but Job dispatch remains paused: {error}"
                    )
                })?;
                }
                self.clear_forget_recovery_marker(&mut doc).map_err(|error| {
                format!(
                    "the previous forget was recovered but its recovery marker could not be saved: {error}"
                )
            })?;
            }
            for id in &ids {
                if !doc.sources.iter().any(|s| &s.id == id) {
                    return Err(format!(
                        "unknown source ID {id}; recall exact sources before forgetting"
                    ));
                }
            }
            let current =
                read_text(&self.text_path(TextTarget::Profile)).map_err(|e| e.to_string())?;
            let replacement=match(args.get("expected_profile").and_then(Value::as_str),args.get("profile").and_then(Value::as_str)) {
            (Some(expected),Some(body)) if expected==current=>Some(body.to_owned()),
            (None,None) if current.is_empty()=>None,
            _=>return Err("forget requires profile and expected_profile matching the current 档案; preserve unrelated facts in replacement".into()),
        };
            if replacement
                .as_ref()
                .is_some_and(|s| s.chars().count() > crate::TEXT_CHAR_LIMIT)
            {
                return Err("replacement profile exceeds text limit".into());
            }
            if ids.is_empty()
                && (current.is_empty() || replacement.as_ref().is_none_or(|body| body == &current))
            {
                return Err(
                    "forget requires source IDs or removal from an existing profile".into(),
                );
            }
            let forget_fingerprint = forget_fingerprint(&ids, &current, replacement.as_deref());
            if let Some(jobs) = &jobs {
                jobs.check_forget_retry(&forget_fingerprint)?;
            }
            // Every old 独立任务 loses its result, progress and first-offering state
            // before any source text is deleted. The job file commits first, so a failed write
            // cannot be reported as a successful 遗忘 and the text stays as it was.
            // Hide the release immediately, before invalidation can publish it. A
            // concurrent start is then either reused or refused until memory commits.
            let mut forget_release = ForgetReleaseGuard::new(jobs.clone())?;
            self.direct.forget();
            let cleared = match &jobs {
                Some(jobs) => Some(jobs.invalidate_for_forget(forget_fingerprint)?),
                None => None,
            };
            #[cfg(test)]
            {
                let pause = self
                    .pause_after_job_invalidation
                    .lock()
                    .expect("memory forget pause")
                    .take();
                if let Some((entered, resume)) = pause {
                    let _ = entered.send(());
                    let _ = resume.recv_timeout(std::time::Duration::from_secs(5));
                }
            }
            // The job invalidation is already on disk and is not rolled back. Record
            // the deletion and fsync it before removing any source, so a crash here
            // still finishes the same deletion on the next open. A failed intent
            // write leaves the old text in place and is not reported as forgotten.
            let mut intent = doc.clone();
            intent.pending_forget = Some(PendingForget {
                source_ids: ids.clone(),
                profile: replacement.clone(),
                expected_profile: current.clone(),
            });
            commit(&self.file, &mut doc, intent).map_err(|error| {
            format!(
                "memory persistence failed: {error}; the old text was not deleted and the forget did not succeed. Old jobs were already invalidated and that is not undone; already happened external effects stand"
            )
        })?;
            #[cfg(test)]
            if self.pause_after_forget_intent.load(Ordering::SeqCst) == 1 {
                return Err(
                "forget paused after the deletion intent was saved; the old text is still on disk and the forget did not succeed"
                    .into(),
            );
            }
            let mut next = doc.clone();
            next.sources.retain(|s| !ids.contains(&s.id));
            next.observations.retain(|observation| {
                let removed = observation.source_ids.iter().any(|id| ids.contains(id));
                if removed {
                    for id in &observation.source_ids {
                        next.observed.remove(id);
                    }
                }
                !removed
            });
            next.observed.retain(|id| !ids.contains(id));
            next.profile_sources.retain(|id| !ids.contains(id));
            // Reflection mixes sources; discard it instead of retaining an untraceable deleted fact.
            next.reflection.clear();
            next.generation = next
                .generation
                .checked_add(1)
                .ok_or("memory generation exhausted")?;
            next.forget_recovery_marker = true;
            next.profile_commit = replacement.map(|body| TextCommit {
                origin: current,
                body,
            });
            next.pending_forget = None;
            let saved = commit(&self.file, &mut doc, next);
            self.epoch.store(doc.generation, Ordering::Release);
            if let Err(error) = saved {
                // The intent is already durable. Finish it before returning, so this
                // process cannot recall the old text either. The intent stays in
                // memory until that write lands; the tool still says the forget
                // did not succeed.
                return Err(match self.recover_forget(&mut doc) {
                    Ok(()) => {
                        self.epoch.store(doc.generation, Ordering::Release);
                        match forget_release.commit() {
                            Ok(()) => match self.clear_forget_recovery_marker(&mut doc) {
                                Ok(()) => format!(
                                    "memory persistence failed: {error}; the authorized deletion was completed by recovery. Already happened external effects stand"
                                ),
                                Err(marker_error) => format!(
                                    "memory persistence failed: {error}; the deletion was completed but its memory recovery marker could not be saved: {marker_error}"
                                ),
                            },
                            Err(release_error) => format!(
                                "memory persistence failed: {error}; the deletion completed but its Job release marker could not be cleared: {release_error}"
                            ),
                        }
                    }
                    Err(retry) => format!(
                        "memory persistence failed: {error}; a retry also failed: {retry}; the deletion is still pending and will finish before the old text can be read again. The forget did not succeed, and already happened external effects stand"
                    ),
                });
            }
            self.abort_maintenance();
            recover_profile(&self.file, &mut doc).map_err(|e| e.to_string())?;
            forget_release.commit().map_err(|error| {
            format!(
                "the memory deletion and profile recovery completed but Job dispatch remains paused: {error}"
            )
        })?;
            self.clear_forget_recovery_marker(&mut doc).map_err(|error| {
            format!(
                "the forget completed but its memory recovery marker could not be saved: {error}"
            )
        })?;
            let mut result = json!({"forgotten":ids,"memory_epoch":doc.generation});
            if let Some(cleared) = cleared {
                result["jobs"] = cleared;
            }
            Ok(result)
        };
        match authority {
            Some((gate, generation)) => gate
                .commit_if_live(generation, apply)
                .unwrap_or_else(|| Err("the old answer may not forget memory".into())),
            None => apply(),
        }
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
        if let Some(mut task) = task {
            if tokio::time::timeout(QUIESCE_BOUND, &mut task)
                .await
                .is_err()
            {
                task.abort();
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::execution::ExecutionSlots;
    use crate::jobs::JobStore;
    use std::sync::atomic::AtomicU64;

    fn clock_at(now: u64) -> Arc<dyn Fn() -> u64 + Send + Sync> {
        let now = Arc::new(AtomicU64::new(now));
        Arc::new(move || now.load(Ordering::SeqCst))
    }

    fn summarize() -> Summarize {
        Arc::new(|_, _, _, _| {
            Box::pin(async {
                Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
            })
        })
    }

    fn open_pair(name: &str) -> (PathBuf, Arc<MemoryStore>, Arc<JobStore>) {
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
        let memory =
            Arc::new(MemoryStore::open(&dir, summarize(), clock_at(9_000)).expect("memory opens"));
        let jobs = Arc::new(
            JobStore::open(&dir, clock_at(9_000), ExecutionSlots::new()).expect("jobs open"),
        );
        memory.attach_jobs(Arc::clone(&jobs));
        (dir, memory, jobs)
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
        memory.file.set_before_sync(Some(Arc::new(move |_| {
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
        let still_pending = memory.file.has_pending();
        memory.file.set_before_sync(None);
        let recovered = memory
            .finish_source(&source, SourceState::Interrupted)
            .await;
        let pending_after_recovery = memory.file.has_pending();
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
        memory.file.set_before_sync(Some(Arc::new(|_| {
            Err(std::io::Error::other("heard directory sync unavailable"))
        })));
        for _ in 0..3 {
            assert!(
                memory.record_confirmed(&fact).await.is_err(),
                "a visible identical fact is not yet durable"
            );
        }
        memory.file.set_before_sync(None);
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
        memory.file.set_before_sync(Some(Arc::new(|_| {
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
            assert!(memory.file.has_pending());
            assert!(!dir.join("人格").exists());
            assert!(!dir.join("档案").exists());
        }
        let visible: Value =
            serde_json::from_slice(&fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert_eq!(visible["sources"][0]["state"], "completed");
        memory.file.set_before_sync(None);
        memory
            .commit_playback_at(memory.epoch(), Some(&source), &mut pending.texts, None)
            .await
            .unwrap();
        assert!(!memory.file.has_pending());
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
        memory.file.set_before_sync(Some(Arc::new(|_| {
            Err(std::io::Error::other("directory sync unavailable"))
        })));
        let gate = crate::turn::TurnGate::new();
        assert!(memory.record_input("第一句原话", &gate, 0).await.is_err());
        assert!(memory.view("原话").await.error.is_some());
        memory.file.set_before_sync(None);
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
        let memory = Arc::new(
            MemoryStore::open(&dir, summarize(), clock_at(10_000)).expect("restart opens"),
        );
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
            !context.contains(HEARD)
                && !context.contains("CA1234")
                && !context.contains("上海到北京"),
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

    /// The job invalidation is durable before the memory intent is written. If
    /// that second write fails, this process must not treat the old dispatch as
    /// released while its source text remains.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failed_memory_intent_does_not_release_a_dispatch_in_the_same_turn() {
        const HEARD: &str = "帮我查明天上海到北京的航班";
        const GOAL: &str = "查询明天上海到北京的航班";
        let (dir, memory, jobs) = open_pair("forget-memory-intent-write");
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
        let (dir, memory, jobs) = open_pair("forget-intent-restart-latch");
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
        let _memory_hook_guard = MEMORY_SAVE_HOOK_TEST.lock().unwrap();
        let _job_hook_guard = crate::jobs::JOB_SAVE_HOOK_TEST.lock().unwrap();
        const HEARD: &str = "帮我查明天上海到北京的航班";
        const GOAL: &str = "查询明天上海到北京的航班";
        let (dir, memory, jobs) = open_pair("forget-job-marker-clear-restart");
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
        let _hook_guard = MEMORY_SAVE_HOOK_TEST.lock().unwrap();
        const HEARD: &str = "帮我查明天上海到北京的航班";
        const GOAL: &str = "查询明天上海到北京的航班";
        let (dir, memory, jobs) = open_pair("forget-unrelated-profile-recovery");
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
        let _hook_guard = MEMORY_SAVE_HOOK_TEST.lock().unwrap();
        const HEARD: &str = "帮我查明天上海到北京的航班";
        const GOAL: &str = "查询明天上海到北京的航班";
        let (dir, memory, jobs) = open_pair("forget-pending-delete-failure");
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
        let _hook_guard = MEMORY_SAVE_HOOK_TEST.lock().unwrap();
        const HEARD: &str = "帮我查明天上海到北京的航班";
        const GOAL: &str = "查询明天上海到北京的航班";
        let (dir, memory, jobs) = open_pair("forget-profile-recovery-failure");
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
            .expect_err(
                "profile recovery completes the prior forget but this stale source is gone",
            );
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
}

#[derive(Deserialize)]
struct Extraction {
    observations: Vec<ExtractedObservation>,
    profile: Option<String>,
    reflection: String,
}
#[derive(Deserialize)]
struct ExtractedObservation {
    text: String,
    kind: String,
    source_ids: Vec<String>,
    #[serde(default)]
    supersedes: Vec<String>,
    #[serde(default)]
    at_ms: Option<u64>,
}
fn parse_extraction(text: &str, budget: usize) -> Result<Extraction, String> {
    let value: Extraction =
        serde_json::from_str(text).map_err(|e| format!("invalid observation extraction: {e}"))?;
    if value.observations.len() > MAX_OBSERVATIONS {
        return Err("too many extracted observations".into());
    }
    if value.observations.iter().any(|o| o.text.len() > 4000) {
        return Err("observation exceeds 4000 bytes".into());
    }
    if estimate_tokens(&value.reflection) > budget {
        return Err("reflection exceeds its context budget; raw sources retained".into());
    }
    Ok(value)
}
fn forget_fingerprint(
    ids: &[String],
    expected_profile: &str,
    replacement: Option<&str>,
) -> Vec<u8> {
    let mut ids = ids.to_vec();
    ids.sort();
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"ursa-explicit-memory-forget-v1");
    let count = u64::try_from(ids.len()).expect("bounded forget source IDs");
    hasher.update(&count.to_le_bytes());
    for id in ids {
        hash_forget_part(&mut hasher, id.as_bytes());
    }
    let profile_change = replacement.filter(|body| *body != expected_profile);
    match profile_change {
        Some(body) => {
            hasher.update(&[1]);
            hash_forget_part(&mut hasher, expected_profile.as_bytes());
            hash_forget_part(&mut hasher, body.as_bytes());
        }
        None => {
            // A source-only forget may be retried while preserving a profile
            // that changed independently after the original intent-save failure.
            hasher.update(&[0]);
        }
    }
    hasher.finalize().as_bytes().to_vec()
}

fn hash_forget_part(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(
        &u64::try_from(value.len())
            .expect("bounded memory text")
            .to_le_bytes(),
    );
    hasher.update(value);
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
fn select_recent(doc: &Document, budget: usize) -> Vec<MemorySource> {
    let mut sources = Vec::new();
    let mut used = 0usize;
    let mut full = false;
    for source in doc.sources.iter().rev() {
        let pending = !doc.observed.contains(&source.id);
        if !pending && (full || used.saturating_add(source.tokens()) > budget) {
            full = true;
            continue;
        }
        used = used.saturating_add(source.tokens());
        sources.push(source.clone());
    }
    sources.reverse();
    sources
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
    let mut value: Value = serde_json::from_slice(&bytes).map_err(invalid)?;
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
        Some(version) if version == u64::from(SCHEMA) => {}
        _ => {
            return Err(invalid(
                "unsupported memory schema; restore a compatible memory.json without deleting existing data",
            ));
        }
    }
    let loaded: Document = serde_json::from_value(value).map_err(invalid)?;
    validate_document(&loaded)?;
    Ok(loaded)
}

fn validate_document(doc: &Document) -> std::io::Result<()> {
    let ids: HashSet<_> = doc.sources.iter().map(|s| s.id.as_str()).collect();
    let valid_counter = |id: &str, prefix: &str| {
        id.strip_prefix(prefix)
            .and_then(|suffix| suffix.parse::<u64>().ok())
            .is_some_and(|number| number > 0 && number < doc.next_id)
    };
    let observation_ids: HashSet<_> = doc.observations.iter().map(|o| o.id.as_str()).collect();
    if ids.len() != doc.sources.len()
        || observation_ids.len() != doc.observations.len()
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
        || doc.observed.iter().any(|id| !ids.contains(id.as_str()))
        || doc
            .profile_sources
            .iter()
            .any(|id| !ids.contains(id.as_str()))
        || doc.observations.iter().any(|o| {
            o.source_ids.is_empty() || o.source_ids.iter().any(|id| !ids.contains(id.as_str()))
        })
    {
        return Err(invalid(
            "invalid memory source references/counter; restore a valid memory.json without deleting existing data",
        ));
    }
    Ok(())
}
/// Finish a 遗忘 whose jobs were already invalidated. The intent names the
/// sources and the 档案 replacement that were confirmed before the crash, so
/// the deletion is the same one the user authorized. The intent stays until
/// this write lands; it is not cleared while the old text is still readable.
fn apply_pending_forget(
    file: &crate::durable::DurableFile,
    doc: &mut Document,
) -> std::io::Result<()> {
    let Some(pending) = doc.pending_forget.clone() else {
        return Ok(());
    };
    let ids = pending.source_ids;
    let mut next = doc.clone();
    next.sources.retain(|source| !ids.contains(&source.id));
    next.observations.retain(|observation| {
        let removed = observation.source_ids.iter().any(|id| ids.contains(id));
        if removed {
            for id in &observation.source_ids {
                next.observed.remove(id);
            }
        }
        !removed
    });
    next.observed.retain(|id| !ids.contains(id));
    next.profile_sources.retain(|id| !ids.contains(id));
    next.reflection.clear();
    next.generation = next
        .generation
        .checked_add(1)
        .ok_or_else(|| invalid("memory generation exhausted"))?;
    next.forget_recovery_marker = true;
    next.profile_commit = pending.profile.map(|body| TextCommit {
        origin: pending.expected_profile,
        body,
    });
    next.pending_forget = None;
    commit(file, doc, next)?;
    recover_profile(file, doc)
}

fn recover_profile(file: &crate::durable::DurableFile, doc: &mut Document) -> std::io::Result<()> {
    file.retry()?;
    let Some(update) = doc.profile_commit.clone() else {
        return Ok(());
    };
    let profile = file.path().with_file_name(TextTarget::Profile.name());
    let current = read_text(&profile)?;
    if current != update.body {
        if current != update.origin {
            return Err(std::io::Error::other(
                "pending memory profile update conflicts with a file edit; reconcile 档案 with memory.json profile_commit before restarting",
            ));
        }
        atomic_write(&profile, update.body.as_bytes())?;
    } else {
        fs::File::open(profile.parent().expect("profile directory"))?.sync_all()?;
    }
    let mut next = doc.clone();
    next.profile_commit = None;
    commit(file, doc, next)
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
fn save(file: &crate::durable::DurableFile, doc: &Document) -> std::io::Result<()> {
    let saved = file
        .replace(&serde_json::to_vec_pretty(doc).map_err(invalid)?)
        .map_err(crate::durable::WriteFailure::into_io);
    if saved.is_ok() {
        after_save_hook(file.path());
    }
    saved
}

fn commit(
    file: &crate::durable::DurableFile,
    doc: &mut Document,
    next: Document,
) -> std::io::Result<()> {
    let saved = file.commit(doc, next);
    if saved.is_ok() {
        after_save_hook(file.path());
    }
    saved
}

fn after_save_hook(path: &Path) {
    let hook = AFTER_SAVE.lock().expect("memory save hook").clone();
    if let Some(hook) = hook {
        hook(path);
    }
}

static AFTER_SAVE: StdMutex<Option<Arc<dyn Fn(&Path) + Send + Sync>>> = StdMutex::new(None);
#[cfg(test)]
pub(crate) static MEMORY_SAVE_HOOK_TEST: StdMutex<()> = StdMutex::new(());

/// Run after every successful 记忆 save. Tests use this to make a later write
/// fail only once the sentence it would remove is already durable. The saved
/// path is the file that just committed, so a hook installed for one store
/// ignores another test's save. The hook stays installed until cleared, and
/// production never sets one.
pub fn set_after_memory_save(hook: Option<Arc<dyn Fn(&Path) + Send + Sync>>) {
    *AFTER_SAVE.lock().expect("memory save hook") = hook;
}
fn atomic_write(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    crate::durable::DurableFile::new(path.to_path_buf(), path.with_extension("tmp"))
        .replace(bytes)
        .map_err(crate::durable::WriteFailure::into_io)
}
