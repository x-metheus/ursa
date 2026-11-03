//! Final inputs and acknowledged replies are authoritative; observations are disposable context.
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::Write;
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
    pub text: String,
    pub at_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MemorySource {
    pub id: String,
    pub at_ms: u64,
    /// The user's own 听写, empty for a 应答 that only reports a 独立任务.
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

    fn forget_job(&mut self, job: &str) -> bool {
        if !self.reports(job) {
            return false;
        }
        self.jobs.retain(|id| id != job);
        if self.job.as_deref() == Some(job) {
            self.job = self.jobs.last().cloned();
        }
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
#[derive(Default)]
struct MaintenanceJob {
    task: Option<JoinHandle<()>>,
    running: bool,
    requested: bool,
}

pub(crate) struct MemoryStore {
    path: PathBuf,
    doc: Mutex<Document>,
    summarize: Summarize,
    budget: ContextBudget,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    epoch: AtomicU64,
    maintenance: Mutex<()>,
    folding: StdMutex<MaintenanceJob>,
    text_commit: StdMutex<()>,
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
        let mut doc = match fs::read(&path) {
            Ok(bytes) => {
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
                let mut loaded: Document = serde_json::from_value(value).map_err(invalid)?;
                validate_document(&loaded)?;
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
                save(&path, &loaded)?;
                loaded
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Document::default(),
            Err(error) => return Err(error),
        };
        recover_profile(&path, &mut doc)?;
        Ok(Self {
            path,
            epoch: AtomicU64::new(doc.generation),
            doc: Mutex::new(doc),
            summarize,
            budget,
            clock,
            maintenance: Mutex::new(()),
            folding: StdMutex::new(MaintenanceJob::default()),
            text_commit: StdMutex::new(()),
        })
    }
    pub(crate) fn epoch(&self) -> u64 {
        self.epoch.load(Ordering::Acquire)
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
        let mut error = None;
        let mut doc = self.doc.lock().await;
        {
            let _guard = self.text_commit.lock().expect("memory text");
            if let Err(message) = recover_profile(&self.path, &mut doc) {
                error = Some(message.to_string());
            }
        }
        let recent_sources = select_recent(&doc, self.recent_budget())
            .into_iter()
            .filter(|source| Some(source.id.as_str()) != current_source_id)
            .collect::<Vec<_>>();
        let unobserved_source_ids = recent_sources
            .iter()
            .filter(|s| !doc.observed.contains(&s.id))
            .map(|s| s.id.clone())
            .collect();
        let mut excluded: HashSet<_> = recent_sources.iter().map(|s| s.id.as_str()).collect();
        excluded.extend(current_source_id);
        let retrieved = search_sources(&doc, heard, &excluded, MAX_RECALLED)
            .into_iter()
            .map(|s| source_value(s, 0, 1000))
            .map(|v| v.to_string())
            .collect();
        let summary = if doc.observations.is_empty() && doc.reflection.is_empty() {
            None
        } else {
            Some(json!({"reflection":doc.reflection,"observations":doc.observations}).to_string())
        };
        let mut text = |target| match read_text(&self.text_path(target)) {
            Ok(value) => value,
            Err(message) => {
                error = Some(message.to_string());
                String::new()
            }
        };
        let persona = text(TextTarget::Persona);
        let profile = text(TextTarget::Profile);
        let epoch = doc.generation;
        drop(doc);
        let memory = Arc::clone(self);
        let tools = MemoryTools::from_handler(move |args| {
            let memory = Arc::clone(&memory);
            Box::pin(async move { memory.call(args).await })
        });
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
                recover_profile(&self.path, &mut doc).map_err(|e| e.to_string())?;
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
        save(&self.path, &next).map_err(|e| e.to_string())?;
        *doc = next;
        recover_profile(&self.path, &mut doc).map_err(|e| e.to_string())
    }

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
        let tmp = self.path.with_extension("tmp");
        let mut file = File::create(&tmp)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        match gate.commit_if_live(generation, || fs::rename(&tmp, &self.path)) {
            Some(result) => result?,
            None => {
                fs::remove_file(tmp)?;
                return Ok(None);
            }
        }
        if let Some(parent) = self.path.parent() {
            File::open(parent)?.sync_all()?;
        }
        *doc = next;
        drop(doc);
        Ok(Some(id))
    }

    /// A 应答 that reports one finished 独立任务. It has no 听写: the source is
    /// attributed to the job instead, and only confirmed segments join it.
    pub(crate) async fn record_delivery(&self, job: &str) -> std::io::Result<String> {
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
        save(&self.path, &next)?;
        *doc = next;
        drop(doc);
        Ok(id)
    }

    /// The newest 应答 that reports `job`, as far as it has been confirmed.
    /// Empty when the job was named before any of its sentences were saved.
    pub(crate) async fn job_reply(&self, job: &str) -> Option<String> {
        let doc = self.doc.lock().await;
        doc.sources
            .iter()
            .rev()
            .find(|source| source.reports(job))
            .map(|source| source.reply.clone())
    }

    /// The 应答 source whose confirmed 应答片段 said a finished 独立任务's own
    /// sentence keeps that job, so the answer is 记忆 as the work's result rather
    /// than only as a chat turn. A reply that merely read the result is not
    /// attributed to it.
    pub(crate) async fn attach_source_job(
        &self,
        epoch: u64,
        id: &str,
        job: &str,
    ) -> std::io::Result<()> {
        let mut doc = self.doc.lock().await;
        if doc.generation != epoch {
            return Ok(());
        }
        let mut next = doc.clone();
        let Some(source) = next.sources.iter_mut().find(|source| source.id == id) else {
            return Ok(());
        };
        if !source.note_job(job) {
            return Ok(());
        }
        save(&self.path, &next)?;
        *doc = next;
        drop(doc);
        Ok(())
    }

    /// Drop a job attribution that was saved before the confirmed sentence
    /// itself could be. The source stays; only the unfinished attribution goes.
    pub(crate) async fn detach_source_job(
        &self,
        epoch: u64,
        id: &str,
        job: &str,
    ) -> std::io::Result<()> {
        let mut doc = self.doc.lock().await;
        if doc.generation != epoch {
            return Ok(());
        }
        let mut next = doc.clone();
        let Some(source) = next.sources.iter_mut().find(|source| source.id == id) else {
            return Ok(());
        };
        if !source.forget_job(job) {
            return Ok(());
        }
        save(&self.path, &next)?;
        *doc = next;
        drop(doc);
        Ok(())
    }

    pub(crate) async fn finish_source(
        self: &Arc<Self>,
        id: &str,
        state: SourceState,
    ) -> std::io::Result<()> {
        let mut doc = self.doc.lock().await;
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
        save(&self.path, &next)?;
        *doc = next;
        drop(doc);
        self.spawn_maintenance();
        Ok(())
    }

    pub(crate) async fn append_segment(
        self: &Arc<Self>,
        epoch: u64,
        id: &str,
        text: &str,
    ) -> std::io::Result<()> {
        self.append_source_segment(epoch, id, text, &[SourceState::InProgress])
            .await
    }

    pub(crate) async fn append_failure_notice(
        self: &Arc<Self>,
        epoch: u64,
        id: &str,
        text: &str,
    ) -> std::io::Result<()> {
        self.append_source_segment(epoch, id, text, &[SourceState::Failed])
            .await
    }

    /// A 应答片段 confirmed as heard after 打断 already ended its source: the
    /// user heard it, so the interrupted 应答 keeps it. The sentence is recorded
    /// whether the source is still in progress or was already marked interrupted.
    pub(crate) async fn append_heard_segment(
        self: &Arc<Self>,
        epoch: u64,
        id: &str,
        text: &str,
    ) -> std::io::Result<()> {
        self.append_source_segment(
            epoch,
            id,
            text,
            &[SourceState::InProgress, SourceState::Interrupted],
        )
        .await
    }

    /// Remove the sentence just recorded when the job's owed text could not be
    /// saved with it. Only that exact trailing sentence is removed.
    pub(crate) async fn retract_heard_segment(
        self: &Arc<Self>,
        epoch: u64,
        id: &str,
        text: &str,
    ) -> std::io::Result<()> {
        let mut doc = self.doc.lock().await;
        if doc.generation != epoch {
            return Ok(());
        }
        let mut next = doc.clone();
        let Some(source) = next.sources.iter_mut().find(|source| source.id == id) else {
            return Ok(());
        };
        if source.segments.last().is_none_or(|segment| segment.text != text)
            || !source.reply.ends_with(text)
        {
            return Ok(());
        }
        source.segments.pop();
        source.reply.truncate(source.reply.len() - text.len());
        source.revision = source
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("source revision exhausted"))?;
        save(&self.path, &next)?;
        *doc = next;
        drop(doc);
        Ok(())
    }

    async fn append_source_segment(
        self: &Arc<Self>,
        epoch: u64,
        id: &str,
        text: &str,
        states: &[SourceState],
    ) -> std::io::Result<()> {
        let mut doc = self.doc.lock().await;
        if doc.generation != epoch {
            return Ok(());
        }
        let mut next = doc.clone();
        let Some(source) = next.sources.iter_mut().find(|source| source.id == id) else {
            return Ok(());
        };
        if !states.contains(&source.state) {
            return Ok(());
        }
        // A confirmation retried after its progress write failed already has
        // this sentence. Recording it again would say it twice in 记忆.
        if source.segments.last().is_some_and(|segment| segment.text == text)
            && source.reply.ends_with(text)
        {
            return Ok(());
        }
        source.segments.push(MemorySegment {
            text: text.to_owned(),
            at_ms: (self.clock)(),
        });
        source.reply.push_str(text);
        source.revision = source
            .revision
            .checked_add(1)
            .ok_or_else(|| invalid("source revision exhausted"))?;
        next.observed.remove(id);
        save(&self.path, &next)?;
        *doc = next;
        drop(doc);
        if !states.contains(&SourceState::InProgress) {
            self.spawn_maintenance();
        }
        Ok(())
    }

    pub(crate) async fn commit_playback_at(
        self: &Arc<Self>,
        epoch: u64,
        source_id: Option<String>,
        _turn: Option<FinishedTurn>,
        mut texts: crate::StagedTexts,
    ) -> std::io::Result<()> {
        let result = {
            let mut doc = self.doc.lock().await;
            let _guard = self.text_commit.lock().expect("memory text");
            if self.epoch() != epoch {
                return Ok(());
            }
            recover_profile(&self.path, &mut doc)?;
            let mut errors = Vec::new();
            let mut accepted = [None, None];
            for target in [TextTarget::Persona, TextTarget::Profile] {
                if let Some(staged) = texts.take(target) {
                    match read_text(&self.text_path(target)) {
                        Ok(current) if current == staged.origin => {
                            accepted[target.index()] = Some(staged)
                        }
                        Ok(_) => errors.push(format!(
                            "{} changed since completion began; retained current version",
                            target.name()
                        )),
                        Err(error) => errors.push(format!("{}: {error}", target.name())),
                    }
                }
            }
            let previous = doc.clone();
            if let Some(id) = source_id {
                let Some(source) = doc.sources.iter_mut().find(|source| source.id == id) else {
                    return Ok(());
                };
                if source.state != SourceState::InProgress {
                    return Ok(());
                }
                source.state = SourceState::Completed;
                source.revision = source
                    .revision
                    .checked_add(1)
                    .ok_or_else(|| invalid("source revision exhausted"))?;
                doc.observed.remove(&id);
            }
            if let Some(profile) = accepted[TextTarget::Profile.index()].take() {
                doc.profile_commit = Some(TextCommit {
                    origin: profile.origin,
                    body: profile.body,
                });
            }
            if let Err(error) = save(&self.path, &doc) {
                *doc = previous;
                return Err(error);
            }
            if let Err(error) = recover_profile(&self.path, &mut doc) {
                errors.push(error.to_string());
            }
            if let Some(persona) = accepted[TextTarget::Persona.index()].take()
                && let Err(error) = atomic_write(
                    &self.text_path(TextTarget::Persona),
                    persona.body.as_bytes(),
                )
            {
                errors.push(error.to_string());
            }
            if errors.is_empty() {
                Ok(())
            } else {
                Err(std::io::Error::other(errors.join("; ")))
            }
        };
        self.spawn_maintenance();
        result
    }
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
                    return Err(std::io::Error::other(
                        "text changed since completion began; retained current version",
                    ));
                }
                atomic_write(&path, staged.body.as_bytes())?;
            }
        }
        Ok(())
    }
    async fn call(&self, args: Value) -> Result<Value, String> {
        match args.get("action").and_then(Value::as_str) {
            Some("recall") => self.recall(&args).await,
            Some("forget") => self.forget(&args).await,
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
                let doc = self.doc.lock().await;
                self.pending(&doc, true)
            };
            if !pending {
                break;
            }
            self.maintain(true).await?;
        }
        let doc = self.doc.lock().await;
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
        let doc = self.doc.lock().await;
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
    async fn forget(&self, args: &Value) -> Result<Value, String> {
        let ids = ids_arg(args, true)?;
        let mut doc = self.doc.lock().await;
        let _guard = self.text_commit.lock().expect("memory text");
        recover_profile(&self.path, &mut doc).map_err(|e| e.to_string())?;
        for id in &ids {
            if !doc.sources.iter().any(|s| &s.id == id) {
                return Err(format!(
                    "unknown source ID {id}; recall exact sources before forgetting"
                ));
            }
        }
        let current = read_text(&self.text_path(TextTarget::Profile)).map_err(|e| e.to_string())?;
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
            return Err("forget requires source IDs or removal from an existing profile".into());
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
        next.profile_commit = replacement.map(|body| TextCommit {
            origin: current,
            body,
        });
        save(&self.path, &next).map_err(|e| e.to_string())?;
        self.epoch.store(next.generation, Ordering::Release);
        *doc = next;
        self.abort_maintenance();
        recover_profile(&self.path, &mut doc).map_err(|e| e.to_string())?;
        Ok(json!({"forgotten":ids}))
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
fn recover_profile(path: &Path, doc: &mut Document) -> std::io::Result<()> {
    let Some(commit) = doc.profile_commit.clone() else {
        return Ok(());
    };
    let profile = path.with_file_name(TextTarget::Profile.name());
    let current = read_text(&profile)?;
    if current != commit.body {
        if current != commit.origin {
            return Err(std::io::Error::other(
                "pending memory profile update conflicts with a file edit; reconcile 档案 with memory.json profile_commit before restarting",
            ));
        }
        atomic_write(&profile, commit.body.as_bytes())?;
    }
    let mut next = doc.clone();
    next.profile_commit = None;
    save(path, &next)?;
    *doc = next;
    Ok(())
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
fn save(path: &Path, doc: &Document) -> std::io::Result<()> {
    let saved = atomic_write(path, &serde_json::to_vec_pretty(doc).map_err(invalid)?);
    // A test may break the next write only after this one has committed, so a
    // confirmation that records a sentence and then fails to take it back is
    // reachable from the socket. Production never installs the hook.
    if saved.is_ok() {
        after_save_hook();
    }
    saved
}

fn after_save_hook() {
    let hook = AFTER_SAVE.lock().expect("memory save hook").clone();
    if let Some(hook) = hook {
        hook();
    }
}

static AFTER_SAVE: StdMutex<Option<Arc<dyn Fn() + Send + Sync>>> = StdMutex::new(None);

/// Run after every successful 记忆 save. Tests use this to make a later write
/// fail only once the sentence it would remove is already durable. The hook
/// stays installed until cleared, and production never sets one.
pub fn set_after_memory_save(hook: Option<Arc<dyn Fn() + Send + Sync>>) {
    *AFTER_SAVE.lock().expect("memory save hook") = hook;
}
fn atomic_write(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    let mut file = File::create(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    fs::rename(&tmp, path)?;
    if let Some(parent) = path.parent() {
        File::open(parent)?.sync_all()?;
    }
    Ok(())
}
