//! Shared types, constants, and seams passed between the session loop, the
//! pipeline stages, and the transports.
//!
//! 会话 wiring lives in [`crate::bind`] and [`crate::session`]; these are the
//! values that cross between them.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use futures::Stream;

use crate::direct_calls::DirectRun;
use crate::jobs::{AskUserTools, JobTools};
use crate::memory::{MemorySource, MemoryTools};
use crate::tasks::TaskTools;
use crate::voice_samples;

/// Silence after speech that ends the utterance (停说).
///
/// Passed to Flowcat `MockVad` as `VadParams::stop_secs`. 300 ms is inside the
/// 200–400 ms range. At 20 ms frames that is 15 zero frames after speech.
pub const STOP_SILENCE: std::time::Duration = std::time::Duration::from_millis(300);

/// Speech onset that counts as 打断.
///
/// Passed to Flowcat `MockVad` as `VadParams::start_secs`. On this board the
/// 喇叭 and the 麦克风 share a cavity, so the residual the AEC leaves behind
/// still crosses the volume gate. Measured on the flashed 1.85B with the
/// uplink PCM that the server actually receives, the longest residual run was
/// 2 frames of 32 ms (64 ms). Near-end speech holds the gate for 520 ms or
/// more. 280 ms (14 frames of 20 ms) sits between them and still lands before
/// 停说 (300 ms). 60 ms was inside the residual and cleared playback after
/// about half a second of every 应答.
pub const ONSET_SPEECH: std::time::Duration = std::time::Duration::from_millis(280);

/// A future returned by a [`SessionDoubles`] cloud call.
///
/// Dropping it drops the local request. Over these HTTP APIs that cancels our
/// wait and our output, not the provider's own work or billing.
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;

/// Final 听写 selection; dropping the future cancels the local correction wait.
pub type CorrectTranscript = Arc<dyn Fn(String) -> BoxFuture<String> + Send + Sync>;

/// Test seam called after a job document has been saved.
pub type JobAfterSaveHook = Arc<dyn Fn(&std::path::Path) + Send + Sync>;

/// Test seam called before syncing the directory containing the job document.
pub type JobDirectorySyncHook = Arc<dyn Fn(&std::path::Path) -> std::io::Result<()> + Send + Sync>;

/// 听写 seam: one utterance's PCM → text, or the cloud error.
pub type Transcribe = Arc<dyn Fn(Arc<[i16]>) -> BoxFuture<Result<String, String>> + Send + Sync>;

/// 应答 seam: new 听写 and the prompt view → the streamed 应答 chunks.
pub type Complete = Arc<dyn Fn(String, PromptView) -> CompletionStream + Send + Sync>;

/// 合成 seam: one 应答 sentence, the 听写 it answers, and the turn number → PCM,
/// or the cloud error.
pub type Synthesize =
    Arc<dyn Fn(String, String, u64) -> BoxFuture<Result<Vec<i16>, String>> + Send + Sync>;

/// Chunked 合成 results, in order, as 16 kHz mono PCM (the socket rate).
///
/// A chunk may be any length. Concatenating every chunk of one sentence is the
/// audio a normal EOF makes playable. `Err` means that sentence will not finish
/// and no item follows it; normal EOF appears only when the provider reported
/// completion, so a transport cut short must yield `Err` instead.
pub type SynthesisStream = Pin<Box<dyn Stream<Item = Result<Vec<i16>, String>> + Send>>;

/// 合成 seam, chunked: one 应答 sentence, the 听写 it answers, and the turn
/// number → PCM chunks in order. Dropping the stream cancels the local wait.
pub type StreamingSynthesize = Arc<dyn Fn(String, String, u64) -> SynthesisStream + Send + Sync>;

/// The extraction half of the 记忆 maintenance seam: the previous envelope, the
/// acknowledged turns, current 人格 and 档案 → the structured observation and
/// profile extraction.
pub type SummarizeExtract = Arc<
    dyn Fn(Option<String>, Vec<FinishedTurn>, String, String) -> BoxFuture<Result<String, String>>
        + Send
        + Sync,
>;

/// The admission half of the 记忆 maintenance seam: the previous envelope and
/// 档案 → whether the adapter would dispatch the request they build.
pub type MaintenanceFits = Arc<dyn Fn(&str, &str) -> bool + Send + Sync>;

/// 记忆 maintenance seam, together with the adapter's own admission test.
///
/// The adapter that dispatches a maintenance request sizes it, so 记忆 asks
/// [`Summarize::fits`] whether one observation request would be admitted instead
/// of guessing the preamble and framing it adds.
#[derive(Clone)]
pub struct Summarize {
    extract: SummarizeExtract,
    /// The previous envelope and 档案 → whether the resulting request fits.
    fits: MaintenanceFits,
}

impl Summarize {
    /// An adapter double that cannot size its requests: only the store's own
    /// envelope estimate bounds a fragment.
    pub fn unmeasured(extract: SummarizeExtract) -> Self {
        Self {
            extract,
            fits: Arc::new(|_, _| true),
        }
    }

    pub fn measured(extract: SummarizeExtract, fits: MaintenanceFits) -> Self {
        Self { extract, fits }
    }

    /// Would the adapter dispatch a maintenance request carrying this envelope?
    pub fn fits(&self, previous: &str, profile: &str) -> bool {
        (self.fits)(previous, profile)
    }

    pub fn extract(
        &self,
        previous: Option<String>,
        turns: Vec<FinishedTurn>,
        persona: String,
        profile: String,
    ) -> BoxFuture<Result<String, String>> {
        (self.extract)(previous, turns, persona, profile)
    }
}

/// 人格 or 档案 seam: the target and the whole new text → what became of it.
pub type TextWrite = Arc<dyn Fn(TextTarget, &str) -> WriteOutcome + Send + Sync>;

/// 档案 seam: the staged 人格 or 档案 text → the refreshed 档案.
pub type ProfileRefresh = Arc<dyn Fn(&str, &str) -> Result<(), String> + Send + Sync>;

/// Startup-only optional processing. 记忆 is always the current combination
/// (MessageHistory + Working Memory + thread OM); there is no other mode.
#[derive(Clone)]
pub struct SessionOptions {
    pub correct: Option<CorrectTranscript>,
    pub voice_samples: Option<Arc<voice_samples::VoiceSamples>>,
    /// Holds a queued job before its running face is published. Production
    /// leaves it unset.
    pub before_job_start: Option<Arc<(tokio::sync::Notify, std::sync::atomic::AtomicBool)>>,
    /// Scoped storage fault seam for WebSocket tests; unset in production.
    pub after_job_save: Option<JobAfterSaveHook>,
    pub before_job_dir_sync: Option<JobDirectorySyncHook>,
    /// Transient retries for 听写 and 合成. Unset keeps [`crate::retry::MAX_RETRIES`].
    pub max_retries: Option<usize>,
    /// Chunked 合成 for 应答 sentences. Unset runs the buffered
    /// [`SessionDoubles::synthesize`] as a one-chunk stream through the same
    /// speaker, so no caller needs a second delivery path.
    pub synthesize_streaming: Option<StreamingSynthesize>,
    /// 记忆 thresholds resolved by the startup entry. Unset keeps the defaults,
    /// for callers that do not read the production configuration.
    pub memory_budget: Option<crate::MemoryBudget>,
}

impl Default for SessionOptions {
    /// MessageHistory, the nine-field Markdown Working Memory and the
    /// thread-scoped text observation log. The only 记忆 combination.
    fn default() -> Self {
        Self {
            correct: None,
            voice_samples: None,
            before_job_start: None,
            after_job_save: None,
            before_job_dir_sync: None,
            max_retries: None,
            synthesize_streaming: None,
            memory_budget: None,
        }
    }
}

impl SessionOptions {
    pub fn before_job_start(
        mut self,
    ) -> (
        Self,
        Arc<(tokio::sync::Notify, std::sync::atomic::AtomicBool)>,
    ) {
        let pause = Arc::new((
            tokio::sync::Notify::new(),
            std::sync::atomic::AtomicBool::new(false),
        ));
        self.before_job_start = Some(Arc::clone(&pause));
        (self, pause)
    }
}

/// Ordered model text and execution facts; only text is spoken or remembered.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CompletionEvent {
    Text(String),
    Boundary,
    ToolStarted { id: String },
    ToolFinished { id: String },
    Retrying,
}

impl From<String> for CompletionEvent {
    fn from(text: String) -> Self {
        Self::Text(text)
    }
}

impl From<&str> for CompletionEvent {
    fn from(text: &str) -> Self {
        Self::Text(text.to_string())
    }
}

pub type CompletionStream = Pin<Box<dyn Stream<Item = Result<CompletionEvent, String>> + Send>>;

/// One 听写 and the 应答 that followed it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FinishedTurn {
    pub heard: String,
    pub reply: String,
}

/// 人格 and 档案, in characters. A longer tool call does not write.
pub const TEXT_CHAR_LIMIT: usize = 1000;

/// Which text a tool call replaces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TextTarget {
    Persona,
    Profile,
}

const TEXT_FILES: [(TextTarget, &str); 2] =
    [(TextTarget::Persona, "人格"), (TextTarget::Profile, "档案")];

impl TextTarget {
    pub fn name(self) -> &'static str {
        TEXT_FILES
            .iter()
            .find(|(target, _)| *target == self)
            .map(|(_, name)| *name)
            .expect("文本")
    }

    pub fn parse(name: &str) -> Option<Self> {
        TEXT_FILES
            .iter()
            .find(|(_, known)| *known == name)
            .map(|(target, _)| *target)
    }

    pub(crate) fn index(self) -> usize {
        TEXT_FILES
            .iter()
            .position(|(target, _)| *target == self)
            .expect("文本")
    }
}

/// What a tool call did with one whole-text replace.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum WriteOutcome {
    /// Held until the client reports that 应答 played out.
    Staged,
    /// The completion predates an explicit forget and may no longer stage writes.
    Stale,
    /// Longer than the limit. `current` is the text still in effect.
    OverLimit { current: String },
}

/// Handle the 应答 tool uses to replace 人格 or 档案.
#[derive(Clone)]
pub struct TextWriter {
    write: TextWrite,
    refresh_profile: ProfileRefresh,
}

impl Default for TextWriter {
    fn default() -> Self {
        Self {
            write: Arc::new(|_target, _body| WriteOutcome::Staged),
            refresh_profile: Arc::new(|_, _| Ok(())),
        }
    }
}

impl std::fmt::Debug for TextWriter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("TextWriter")
    }
}

impl PartialEq for TextWriter {
    fn eq(&self, _other: &Self) -> bool {
        true
    }
}

impl Eq for TextWriter {}

impl TextWriter {
    pub fn write(&self, target: TextTarget, body: &str) -> WriteOutcome {
        (self.write)(target, body)
    }

    /// Adopt a profile snapshot produced by foreground memory compaction.
    pub fn refresh_profile(&self, previous: &str, current: &str) -> Result<(), String> {
        (self.refresh_profile)(previous, current)
    }
}

/// Why a completion runs outside the 语音轮: it is not synthesized or played,
/// and it never answers the current user speech.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackgroundRun {
    /// The saved 定时任务 command that came due.
    Scheduled,
    /// The goal the 对话 agent accepted through the `jobs` tool.
    Job,
}

/// What the text model sees besides the new 听写.
#[derive(Clone, Debug, Default)]
pub struct PromptView {
    pub summary: Option<String>,
    /// Continuation hints from the active observation, when still applicable.
    pub observation_continuation: Option<String>,
    pub recent: Vec<FinishedTurn>,
    pub retrieved: Vec<String>,
    pub recent_sources: Vec<MemorySource>,
    pub unobserved_source_ids: Vec<String>,
    /// Pending sources only partly included in `recent`. Their stored original
    /// stays whole and is read through paginated `recall`.
    pub truncated_source_ids: Vec<String>,
    /// The independently stored current input, excluded from recent history.
    pub current_source_id: Option<String>,
    /// A durable read or required compaction failed; do not claim memory is empty.
    pub error: Option<String>,
    pub(crate) memory_epoch: u64,
    pub(crate) memory: MemoryTools,
    /// 人格 text, or empty when that file is missing.
    pub persona: String,
    /// 档案 text, or empty when that file is missing.
    pub profile: String,
    /// Reliable Working Memory snapshot selected for this model run.
    pub working_memory: Option<String>,
    pub(crate) working_memory_scope: Option<crate::memory::ProfileToken>,
    /// `Some` when this completion runs outside the 语音轮; `None` for an
    /// ordinary 应答.
    pub background: Option<BackgroundRun>,
    pub(crate) tasks: TaskTools,
    pub(crate) jobs: JobTools,
    pub(crate) ask: AskUserTools,
    pub(crate) writer: TextWriter,
    pub(crate) direct: Option<DirectRun>,
    /// Current process-local returned tool facts, never user instructions.
    pub(crate) direct_results: Option<serde_json::Value>,
}

impl PromptView {
    /// Default Markdown structure used by the Working Memory owner.
    pub fn working_memory_template() -> &'static str {
        crate::memory::working_memory_template()
    }

    /// Tell the model which pending sources are incomplete instead of
    /// presenting a truncated fragment as the whole 听写.
    pub fn pending_notice(&self) -> Option<String> {
        if self.truncated_source_ids.is_empty() {
            return None;
        }
        Some(format!(
            "Incomplete pending sources: {}. Only part of each is included here; the full original text is stored. Use the memory recall action with the source id and offset before claiming what was said.",
            self.truncated_source_ids.join(", ")
        ))
    }
}

/// In-process doubles for 听写, completion, 合成, and observation extraction. They do not
/// open sockets. 记忆 is the server's, loaded from the directory passed to [`crate::bind`].
///
/// Every call is a future: the pipeline awaits it inside a 打断-aware `select!`,
/// so dropping the future is how a 打断 cancels the wait.
#[derive(Clone)]
pub struct SessionDoubles {
    /// PCM of one utterance → 听写 text, or the cloud error. Does not stop the process.
    pub transcribe: Transcribe,
    /// New 听写 and the loaded 记忆 → streamed 应答. Does not write 记忆.
    /// A chunk `Err` is a cloud failure.
    pub complete: Complete,
    /// One sentence of the 应答, and the 听写 it answers, → 16 kHz mono PCM,
    /// or the cloud error. Does not stop the process. The 听写 is not spoken;
    /// a 火山引擎 合成 request sends it as `context_texts`. The `u64` is the
    /// turn number, sent as `section_id` so the sentences of one 应答 stay together.
    pub synthesize: Synthesize,
    /// Previous structured observations/source envelope, newly acknowledged
    /// turns, current 人格 and 档案 -> structured observation/profile extraction.
    /// Background failure retains raw sources for a later retry.
    pub summarize: Summarize,
}

impl PromptView {
    /// Replace 人格 or 档案. The server keeps the new text until the client
    /// reports that playback finished.
    pub fn write(&self, target: TextTarget, body: &str) -> WriteOutcome {
        self.writer.write(target, body)
    }

    pub fn writer(&self) -> TextWriter {
        self.writer.clone()
    }

    pub fn tasks(&self) -> TaskTools {
        self.tasks.clone()
    }

    /// 独立任务 dispatch and reads for this completion.
    pub fn jobs(&self) -> JobTools {
        self.jobs.clone()
    }

    /// Asking the user for information only they can supply, from a 独立任务 run.
    pub fn ask(&self) -> AskUserTools {
        self.ask.clone()
    }

    pub fn memory(&self) -> MemoryTools {
        self.memory.clone()
    }

    pub fn memory_epoch(&self) -> u64 {
        self.memory_epoch
    }

    /// The actual direct-tool dispatch capability for this foreground answer.
    pub fn direct(&self) -> Option<DirectRun> {
        self.direct.clone()
    }

    pub fn direct_results(&self) -> Option<&serde_json::Value> {
        self.direct_results.as_ref()
    }

    pub(crate) fn with_tasks(mut self, tasks: TaskTools) -> Self {
        self.tasks = tasks;
        self
    }

    pub(crate) fn with_jobs(mut self, jobs: JobTools) -> Self {
        self.jobs = jobs;
        self
    }

    pub(crate) fn with_ask(mut self, ask: AskUserTools) -> Self {
        self.ask = ask;
        self
    }

    pub(crate) fn with_writer(
        mut self,
        writer: TextWrite,
        refresh_profile: ProfileRefresh,
    ) -> Self {
        self.writer = TextWriter {
            write: writer,
            refresh_profile,
        };
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn production_options_select_the_current_memory_combination() {
        let template = PromptView::working_memory_template();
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
            assert!(
                template.contains(&format!("**{field}**:")),
                "working memory template is missing {field}"
            );
        }
    }
}
