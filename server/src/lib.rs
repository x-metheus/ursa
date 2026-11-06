//! 服务端 for one WebSocket 会话.
//!
//! Uplink binary frames are 20 ms PCM. Flowcat's `MockVad` (volume gate, no ONNX)
//! plus `VadProcessor` marks 停说 after [`STOP_SILENCE`] of silence. The utterance
//! is then 听写, completed, split into sentences, and 合成 back down the same socket.
//!
//! Every cloud stage is a future the pipeline awaits inside a `select!` on
//! [`turn::TurnGate`], so 打断 drops the wait instead of waiting for the provider
//! to answer or to send its next chunk. Frames carry the generation they were
//! produced under, so a result already queued cannot reach the next 应答.
//!
//! Final 听写 is persisted independently; each confirmed `segment_end` saves
//! spoken text. The final `audio_end` confirmation commits staged tool changes
//! only after normal completion and all preceding segments are confirmed.
//!
//! A finished 独立任务's result is said on the newest idle 连接 as an ordinary
//! 应答: its sentences go through the same 合成, `segment_end` and `played` path,
//! so 打断 stops only that answer and the job keeps its result. When any 连接
//! observes a speech onset or a press, another 连接 saying that answer stops.

pub mod audio;
mod connections;
pub mod context;
mod direct_calls;
mod durable;
mod execution;
pub use direct_calls::{DirectCallAction, DirectRun};
mod job_action;
pub mod jobs;
mod memory;
mod playback;
mod processors;
mod prompt_view;
mod response;
pub mod retry;
mod schedule;
pub mod tasks;
mod turn;
pub use job_action::JobAction;
pub use jobs::{AskUserTools, JobTools};
pub use memory::set_after_memory_save;
pub use memory::{MemorySegment, MemorySource, MemoryTools, SourceState};
use playback::{ActiveDelivery, Confirmations, FailurePlayback, UnackedSegment};
pub use tasks::TaskTools;
pub mod voice_samples;
pub mod volcengine;

use std::future::Future;
use std::net::SocketAddr;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;

use flowcat_core::audio::{MockVad, VadProcessor};
use flowcat_core::pipeline::{Pipeline, PipelineTaskParams};
use flowcat_core::processor::FrameProcessor;
use flowcat_core::processor::frame::{AudioFrame, Frame, VadParams};
use futures::{SinkExt, Stream, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use connections::{ConnectionId, Connections};
use turn::TurnGate;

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

/// A source-write failure must not retire an open 连接. The finished answer stays
/// owed in the job and is tried again at this interval while the 连接 is idle.
const DELIVERY_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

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

/// Startup-only optional processing. Existing session callers stay disabled.
#[derive(Clone, Default)]
pub struct SessionOptions {
    pub correct: Option<CorrectTranscript>,
    pub voice_samples: Option<Arc<voice_samples::VoiceSamples>>,
    /// Holds a queued job before its running face is published. Production
    /// leaves it unset.
    pub before_job_start: Option<Arc<(tokio::sync::Notify, std::sync::atomic::AtomicBool)>>,
    /// Scoped storage fault seam for WebSocket tests; unset in production.
    pub after_job_save: Option<JobAfterSaveHook>,
    pub before_job_dir_sync: Option<JobDirectorySyncHook>,
    /// Transient retries for 听写 and 合成. Unset keeps [`retry::MAX_RETRIES`].
    pub max_retries: Option<usize>,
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
    write: Arc<dyn Fn(TextTarget, &str) -> WriteOutcome + Send + Sync>,
    refresh_profile: Arc<dyn Fn(&str, &str) -> Result<(), String> + Send + Sync>,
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
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PromptView {
    pub summary: Option<String>,
    pub recent: Vec<FinishedTurn>,
    pub retrieved: Vec<String>,
    pub recent_sources: Vec<MemorySource>,
    pub unobserved_source_ids: Vec<String>,
    /// The independently stored current input, excluded from recent history.
    pub current_source_id: Option<String>,
    /// A durable read or required compaction failed; do not claim memory is empty.
    pub error: Option<String>,
    memory_epoch: u64,
    memory: MemoryTools,
    /// 人格 text, or empty when that file is missing.
    pub persona: String,
    /// 档案 text, or empty when that file is missing.
    pub profile: String,
    /// `Some` when this completion runs outside the 语音轮; `None` for an
    /// ordinary 应答.
    pub background: Option<BackgroundRun>,
    tasks: TaskTools,
    jobs: JobTools,
    ask: AskUserTools,
    writer: TextWriter,
    direct: Option<DirectRun>,
}

/// In-process doubles for 听写, completion, 合成, and observation extraction. They do not
/// open sockets. 记忆 is the server's, loaded from the directory passed to [`bind`].
///
/// Every call is a future: the pipeline awaits it inside a 打断-aware `select!`,
/// so dropping the future is how a 打断 cancels the wait.
#[derive(Clone)]
pub struct SessionDoubles {
    /// PCM of one utterance → 听写 text, or the cloud error. Does not stop the process.
    pub transcribe: Arc<dyn Fn(Arc<[i16]>) -> BoxFuture<Result<String, String>> + Send + Sync>,
    /// New 听写 and the loaded 记忆 → streamed 应答. Does not write 记忆.
    /// A chunk `Err` is a cloud failure.
    pub complete: Arc<dyn Fn(String, PromptView) -> CompletionStream + Send + Sync>,
    /// One sentence of the 应答, and the 听写 it answers, → 16 kHz mono PCM,
    /// or the cloud error. Does not stop the process. The 听写 is not spoken;
    /// a 火山引擎 合成 request sends it as `context_texts`. The `u64` is the
    /// turn number, sent as `section_id` so the sentences of one 应答 stay together.
    pub synthesize:
        Arc<dyn Fn(String, String, u64) -> BoxFuture<Result<Vec<i16>, String>> + Send + Sync>,
    /// Previous structured observations/source envelope, newly acknowledged
    /// turns, current 人格 and 档案 -> structured observation/profile extraction.
    /// Background failure retains raw sources for a later retry.
    pub summarize: Arc<
        dyn Fn(
                Option<String>,
                Vec<FinishedTurn>,
                String,
                String,
            ) -> BoxFuture<Result<String, String>>
            + Send
            + Sync,
    >,
}

/// A future that is already finished, so a test double stays one line.
pub fn ready<T: Send + 'static>(value: T) -> BoxFuture<T> {
    Box::pin(std::future::ready(value))
}

/// [`ready`] behind a one-argument double that answers at once.
///
/// The field type is still the async contract; this only spares fixtures from
/// writing `Box::pin(async move { .. })`. A fixture that keeps a provider
/// unanswered writes the async closure out.
pub fn sync1<A, R>(
    answer: impl Fn(A) -> R + Send + Sync + 'static,
) -> Arc<dyn Fn(A) -> BoxFuture<R> + Send + Sync>
where
    A: Send + 'static,
    R: Send + 'static,
{
    Arc::new(move |input| ready(answer(input)))
}
/// [`sync1`] for 合成, which takes the sentence, the 听写, and the turn number.
pub fn sync3<A, B, C, R>(
    answer: impl Fn(A, B, C) -> R + Send + Sync + 'static,
) -> Arc<dyn Fn(A, B, C) -> BoxFuture<R> + Send + Sync>
where
    A: Send + 'static,
    B: Send + 'static,
    C: Send + 'static,
    R: Send + 'static,
{
    Arc::new(move |a, b, c| ready(answer(a, b, c)))
}

/// [`sync1`] for the 摘要 double, which takes four arguments.
pub fn sync4<A, B, C, D, R>(
    answer: impl Fn(A, B, C, D) -> R + Send + Sync + 'static,
) -> Arc<dyn Fn(A, B, C, D) -> BoxFuture<R> + Send + Sync>
where
    A: Send + 'static,
    B: Send + 'static,
    C: Send + 'static,
    D: Send + 'static,
    R: Send + 'static,
{
    Arc::new(move |a, b, c, d| ready(answer(a, b, c, d)))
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
        writer: Arc<dyn Fn(TextTarget, &str) -> WriteOutcome + Send + Sync>,
        refresh_profile: Arc<dyn Fn(&str, &str) -> Result<(), String> + Send + Sync>,
    ) -> Self {
        self.writer = TextWriter {
            write: writer,
            refresh_profile,
        };
        self
    }
}

/// The 应答 in flight on one connection: the finished turn and the text writes
/// held until the client reports that 应答 played out.
pub(crate) struct TurnSlot {
    inner: Mutex<TurnInner>,
}

struct TurnInner {
    /// The 应答 these staged writes belong to. A late writer from an older
    /// provider task cannot touch the current turn.
    owner: Option<u64>,
    state: TurnState,
    texts: StagedTexts,
    tasks: tasks::StagedTasks,
    /// File contents when this 应答 started, so a later edit is kept.
    origins: [String; 2],
    memory_epoch: u64,
    source: Option<(u64, String)>,
    /// Finished 独立任务 answers this 应答 reports, with the turn that reports
    /// them. A played reply settles them; a turn that stops speaking first gives
    /// them back, so nobody hears the result twice and nobody loses it.
    deliveries: Vec<(u64, String)>,
}

enum TurnState {
    Idle,
    Staged(FinishedTurn),
}

/// 人格 and 档案 writes held for one 应答.
#[derive(Default)]
pub(crate) struct StagedTexts {
    slots: [Option<StagedText>; 2],
}

impl StagedTexts {
    pub(crate) fn take(&mut self, target: TextTarget) -> Option<StagedText> {
        self.slots[target.index()].take()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.slots.iter().all(Option::is_none)
    }

    pub(crate) fn targets(&self) -> Vec<&'static str> {
        [TextTarget::Persona, TextTarget::Profile]
            .into_iter()
            .filter(|target| self.slots[target.index()].is_some())
            .map(TextTarget::name)
            .collect()
    }
}

#[derive(Clone)]
pub(crate) struct StagedText {
    pub(crate) body: String,
    pub(crate) origin: String,
}

/// A finished 应答, if it said anything, plus the text writes that commit with it.
pub(crate) struct PendingPlayback {
    pub(crate) turn: Option<FinishedTurn>,
    pub(crate) texts: StagedTexts,
    pub(crate) tasks: tasks::StagedTasks,
    pub(crate) memory_epoch: u64,
    pub(crate) source_id: Option<String>,
}

impl PendingPlayback {
    pub(crate) fn local_commit_types(&self) -> Vec<String> {
        let mut types: Vec<String> = self
            .texts
            .targets()
            .into_iter()
            .map(str::to_owned)
            .collect();
        if !self.tasks.is_empty() {
            types.push("定时任务".into());
        }
        types
    }

    /// Commit the 人格, 档案 and 定时 changes a 独立任务 or 定时执行 staged, once
    /// that run has succeeded outside the 语音轮. A file or task that changed
    /// since the run began keeps what it has now. A failure names the changes
    /// that already took effect, so a partial commit is never reported as a
    /// rollback and never silently disappears.
    pub(crate) fn commit_background(
        &mut self,
        memory: &memory::MemoryStore,
        tasks: &tasks::TaskStore,
    ) -> Result<(), String> {
        if self.memory_epoch != memory.epoch() {
            return Err("memory changed during the run; staged changes discarded".into());
        }
        let staged_text = !self.texts.is_empty();
        memory
            .commit_texts_at(self.memory_epoch, std::mem::take(&mut self.texts))
            .map_err(|error| {
                if staged_text {
                    format!("text commit failed: {error}; changes may be partially committed")
                } else {
                    format!("text commit failed: {error}")
                }
            })?;
        tasks
            .commit(std::mem::take(&mut self.tasks))
            .map_err(|error| {
                if staged_text {
                    format!("{error}; the 人格/档案 changes this run staged were committed first")
                } else {
                    error
                }
            })
    }
}

impl TurnSlot {
    pub(crate) fn new() -> Self {
        Self {
            inner: Mutex::new(TurnInner {
                owner: None,
                state: TurnState::Idle,
                texts: StagedTexts::default(),
                tasks: tasks::StagedTasks::default(),
                origins: [String::new(), String::new()],
                memory_epoch: 0,
                source: None,
                deliveries: Vec::new(),
            }),
        }
    }

    /// Start this run's staging and give tools generation/epoch-scoped handles.
    /// Callers never coordinate snapshots, late writers or profile refreshes.
    pub(crate) fn prepare(
        self: &Arc<Self>,
        generation: u64,
        view: PromptView,
        memory: Arc<memory::MemoryStore>,
        tasks: Arc<tasks::TaskStore>,
    ) -> PromptView {
        let memory_epoch = view.memory_epoch();
        self.begin(
            generation,
            view.persona.clone(),
            view.profile.clone(),
            tasks.snapshot(),
            memory_epoch,
        );
        let task_turns = Arc::clone(self);
        let task_memory = Arc::clone(&memory);
        let view = view.with_tasks(TaskTools::new(move |args| {
            if task_memory.epoch() != memory_epoch {
                return Err(
                    "memory changed during this completion; task operation discarded".into(),
                );
            }
            task_turns.task_call(generation, &tasks, args)
        }));
        let turns = Arc::clone(self);
        let refresh_turns = Arc::clone(self);
        let refresh_memory = Arc::clone(&memory);
        view.with_writer(
            Arc::new(move |target, body| {
                if memory.epoch() != memory_epoch {
                    return WriteOutcome::Stale;
                }
                if body.chars().count() > TEXT_CHAR_LIMIT {
                    let current = turns
                        .staged_body(generation, target)
                        .unwrap_or_else(|| memory.contents(target));
                    return WriteOutcome::OverLimit { current };
                }
                turns.stage_text(generation, target, body.to_string());
                WriteOutcome::Staged
            }),
            Arc::new(move |previous, current| {
                if refresh_memory.epoch() != memory_epoch {
                    return Err("memory changed during context preparation".into());
                }
                refresh_turns.refresh_profile_origin(generation, previous, current)
            }),
        )
    }

    pub(crate) fn set_source(&self, generation: u64, id: String) {
        self.inner.lock().expect("记忆").source = Some((generation, id));
    }

    /// This 应答 reports the finished answer of `job`. False when the turn it was
    /// read in already ended, so nothing of that 应答 may be said now.
    pub(crate) fn claim_delivery(&self, generation: u64, job: &str) -> bool {
        let mut inner = self.inner.lock().expect("记忆");
        if inner.owner != Some(generation) {
            return false;
        }
        if !inner
            .deliveries
            .iter()
            .any(|(claimed, claimed_job)| *claimed == generation && claimed_job == job)
        {
            inner.deliveries.push((generation, job.to_string()));
        }
        true
    }

    /// Whether this live 应答 already claimed the result of `job`.
    pub(crate) fn owns_delivery(&self, generation: u64, job: &str) -> bool {
        let inner = self.inner.lock().expect("记忆");
        inner.owner == Some(generation)
            && inner
                .deliveries
                .iter()
                .any(|(claimed, claimed_job)| *claimed == generation && claimed_job == job)
    }

    /// Take the finished-result identities reported by this reply.
    pub(crate) fn take_deliveries(&self, generation: u64) -> Vec<String> {
        self.take_deliveries_where(|claimed| claimed == generation)
    }

    /// The finished results this 应答 reports, so a confirmed 应答片段 of it can
    /// account for what the user actually heard.
    pub(crate) fn deliveries_of(&self, generation: u64) -> Vec<String> {
        let inner = self.inner.lock().expect("记忆");
        inner
            .deliveries
            .iter()
            .filter(|(claimed, _)| *claimed == generation)
            .map(|(_, job)| job.clone())
            .collect()
    }

    /// The finished results the turns older than `live` report. A 应答 the user
    /// interrupted keeps its claims readable until the client's late confirmation
    /// has had its chance to account for what was heard.
    pub(crate) fn deliveries_older_than(&self, live: u64) -> Vec<String> {
        let inner = self.inner.lock().expect("记忆");
        inner
            .deliveries
            .iter()
            .filter(|(claimed, _)| *claimed < live)
            .map(|(_, job)| job.clone())
            .collect()
    }

    /// Release old connection claims after the ordered late-ACK window ends.
    pub(crate) fn take_deliveries_older_than(&self, live: u64) -> Vec<String> {
        self.take_deliveries_where(|claimed| claimed < live)
    }

    fn take_deliveries_where(&self, drop_claim: impl Fn(u64) -> bool) -> Vec<String> {
        let mut inner = self.inner.lock().expect("记忆");
        let mut taken = Vec::new();
        inner.deliveries.retain(|(generation, job)| {
            if drop_claim(*generation) {
                taken.push(job.clone());
                false
            } else {
                true
            }
        });
        taken
    }

    pub(crate) fn source(&self, generation: u64) -> Option<String> {
        self.inner
            .lock()
            .expect("记忆")
            .source
            .as_ref()
            .filter(|(owner, _)| *owner == generation)
            .map(|(_, id)| id.clone())
    }

    pub(crate) fn source_epoch(&self, generation: u64) -> Option<u64> {
        let inner = self.inner.lock().expect("记忆");
        inner
            .source
            .as_ref()
            .filter(|(owner, _)| *owner == generation)
            .map(|_| inner.memory_epoch)
    }

    pub(crate) fn take_source_older_than(&self, live: u64) -> Option<String> {
        let mut inner = self.inner.lock().expect("记忆");
        if inner
            .source
            .as_ref()
            .is_some_and(|(owner, _)| *owner < live)
        {
            inner.source.take().map(|(_, id)| id)
        } else {
            None
        }
    }

    /// Start staging for `generation`. Anything left from an older 应答 is
    /// dropped here, so a failed or interrupted turn cannot commit later.
    pub(crate) fn begin(
        &self,
        generation: u64,
        persona: String,
        profile: String,
        tasks: tasks::StagedTasks,
        memory_epoch: u64,
    ) {
        let mut inner = self.inner.lock().expect("文本");
        inner.owner = Some(generation);
        inner.state = TurnState::Idle;
        inner.texts = StagedTexts::default();
        inner.tasks = tasks;
        inner.origins = [persona, profile];
        inner.memory_epoch = memory_epoch;
    }

    /// Start staging for a 应答 that reports a finished 独立任务. It has no
    /// 听写 and runs no tools, so it stages no 人格 or 档案 write either.
    pub(crate) fn begin_delivery(&self, generation: u64, memory_epoch: u64) {
        self.begin(
            generation,
            String::new(),
            String::new(),
            tasks::StagedTasks::default(),
            memory_epoch,
        );
    }

    pub(crate) fn stage(&self, generation: u64, turn: FinishedTurn) {
        let mut inner = self.inner.lock().expect("记忆");
        if inner.owner == Some(generation) {
            inner.state = TurnState::Staged(turn);
        }
    }

    /// Last successful write for `target` this turn replaces the body.
    /// The origin stays the file from [`begin`](Self::begin).
    pub(crate) fn stage_text(&self, generation: u64, target: TextTarget, body: String) {
        let mut inner = self.inner.lock().expect("文本");
        if inner.owner != Some(generation) {
            return;
        }
        let origin = inner.origins[target.index()].clone();
        match &mut inner.texts.slots[target.index()] {
            Some(existing) => existing.body = body,
            empty => *empty = Some(StagedText { body, origin }),
        }
    }

    fn refresh_profile_origin(
        &self,
        generation: u64,
        previous: &str,
        current: &str,
    ) -> Result<(), String> {
        let mut inner = self.inner.lock().expect("文本");
        if inner.owner != Some(generation) {
            return Err("completion is no longer active; profile refresh discarded".into());
        }
        let index = TextTarget::Profile.index();
        if inner.origins[index] != previous || inner.texts.slots[index].is_some() {
            return Err("profile snapshot changed or already has a staged write".into());
        }
        inner.origins[index] = current.to_owned();
        Ok(())
    }

    fn task_call(
        &self,
        generation: u64,
        store: &tasks::TaskStore,
        args: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        let mut inner = self.inner.lock().expect("tasks");
        if inner.owner != Some(generation) {
            return Err("completion is no longer active; task operation discarded".into());
        }
        store.call(&mut inner.tasks, args)
    }

    /// Body staged this turn, if a write already succeeded.
    pub(crate) fn staged_body(&self, generation: u64, target: TextTarget) -> Option<String> {
        let inner = self.inner.lock().expect("文本");
        if inner.owner != Some(generation) {
            return None;
        }
        inner.texts.slots[target.index()]
            .as_ref()
            .map(|text| text.body.clone())
    }

    /// The 应答 text has ended. The caller holds it until the client acks.
    /// A write still commits when the spoken 应答 was empty.
    pub(crate) fn take(&self, generation: u64) -> Option<PendingPlayback> {
        let mut inner = self.inner.lock().expect("记忆");
        if inner.owner != Some(generation) {
            return None;
        }
        inner.owner = None;
        let texts = std::mem::take(&mut inner.texts);
        let tasks = std::mem::take(&mut inner.tasks);
        let turn = match std::mem::replace(&mut inner.state, TurnState::Idle) {
            TurnState::Staged(turn) => Some(turn),
            TurnState::Idle => None,
        };
        let wrote = !texts.is_empty() || !tasks.is_empty();
        if turn.is_none() && !wrote {
            None
        } else {
            Some(PendingPlayback {
                turn,
                texts,
                tasks,
                memory_epoch: inner.memory_epoch,
                source_id: inner
                    .source
                    .as_ref()
                    .filter(|(owner, _)| *owner == generation)
                    .map(|(_, id)| id.clone()),
            })
        }
    }

    /// Drop staged work strictly older than the cancellation snapshot.
    pub(crate) fn cancel_older_than(&self, live: u64) {
        let mut inner = self.inner.lock().expect("记忆");
        if inner.owner.is_some_and(|owner| owner >= live) {
            return;
        }
        inner.owner = None;
        inner.state = TurnState::Idle;
        inner.texts = StagedTexts::default();
        inner.tasks = tasks::StagedTasks::default();
    }
}

/// Server bound on the address passed to [`bind`].
pub struct BoundSession {
    pub local_addr: SocketAddr,
    cancel: CancellationToken,
    join: Option<JoinHandle<()>>,
    memory: Arc<memory::MemoryStore>,
    tasks_job: Option<JoinHandle<()>>,
    jobs_job: Option<JoinHandle<()>>,
    /// The live connection's turn gate, so a test can hold its next idle
    /// presentation and start a foreground turn inside that window.
    gates: Arc<std::sync::Mutex<Vec<std::sync::Weak<TurnGate>>>>,
}

impl BoundSession {
    /// Hold the open connection's next idle job presentation, after it has
    /// seen an idle gate and before that face is sent.
    pub fn hold_next_idle_present(
        &self,
    ) -> Arc<(tokio::sync::Notify, std::sync::atomic::AtomicBool)> {
        let pause = Arc::new((
            tokio::sync::Notify::new(),
            std::sync::atomic::AtomicBool::new(false),
        ));
        let gates = self.gates.lock().expect("gates");
        let gate = gates
            .iter()
            .find_map(std::sync::Weak::upgrade)
            .expect("an open connection");
        gate.arm_before_idle_present(pause.clone());
        pause
    }

    /// Start a foreground turn on the open connection. Used only to enter the
    /// window an idle job edge is already holding.
    pub fn begin_foreground_turn(&self) -> u64 {
        let gates = self.gates.lock().expect("gates");
        let gate = gates
            .iter()
            .find_map(std::sync::Weak::upgrade)
            .expect("an open connection");
        gate.begin_turn()
    }

    /// Stop accepting connections and close open sessions, then wait for the
    /// 摘要 and index work an ack already started.
    pub async fn shutdown(mut self) {
        self.cancel.cancel();
        if let Some(join) = self.join.take() {
            let _ = join.await;
        }
        if let Some(job) = self.tasks_job.take() {
            let _ = job.await;
        }
        if let Some(job) = self.jobs_job.take() {
            let _ = job.await;
        }
        self.memory.direct.shutdown().await;
        self.memory.quiesce().await;
    }
}

impl Drop for BoundSession {
    fn drop(&mut self) {
        self.cancel.cancel();
        if let Some(join) = self.join.take() {
            join.abort();
        }
        if let Some(job) = self.tasks_job.take() {
            job.abort();
        }
        if let Some(job) = self.jobs_job.take() {
            job.abort();
        }
        // Background folds hold their own `Arc` of the store, so dropping the
        // session would otherwise leave them writing to the same files.
        self.memory.direct.close();
        self.memory.abort_recordings();
        self.memory.abort_maintenance();
    }
}

/// Bind the session server and return its local address plus a shutdown handle.
///
/// `memory_dir` is created if needed. 记忆 is read and written there.
/// `bind_addr` is the numeric `ip:port` to listen on. Port `0` is ephemeral.
pub async fn bind(
    doubles: SessionDoubles,
    memory_dir: impl AsRef<Path>,
    bind_addr: &str,
) -> std::io::Result<BoundSession> {
    bind_with_clock(doubles, memory_dir, bind_addr, Arc::new(tasks::system_now)).await
}

/// Bind the production service with a supplied Unix-millisecond clock.
pub async fn bind_with_clock(
    doubles: SessionDoubles,
    memory_dir: impl AsRef<Path>,
    bind_addr: &str,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
) -> std::io::Result<BoundSession> {
    bind_configured(
        doubles,
        memory_dir.as_ref(),
        bind_addr,
        clock,
        SessionOptions::default(),
    )
    .await
}

/// Bind with the production correction and explicitly enabled sample window.
pub async fn bind_with_options(
    doubles: SessionDoubles,
    memory_dir: impl AsRef<Path>,
    bind_addr: &str,
    options: SessionOptions,
) -> std::io::Result<BoundSession> {
    bind_configured(
        doubles,
        memory_dir.as_ref(),
        bind_addr,
        Arc::new(tasks::system_now),
        options,
    )
    .await
}

async fn bind_configured(
    doubles: SessionDoubles,
    memory_dir: &Path,
    bind_addr: &str,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    options: SessionOptions,
) -> std::io::Result<BoundSession> {
    jobs::validate_legacy_presentations(memory_dir)?;
    let memory = Arc::new(memory::MemoryStore::open(
        memory_dir,
        Arc::clone(&doubles.summarize),
        Arc::clone(&clock),
    )?);
    let executions = execution::ExecutionSlots::new();
    let tasks = Arc::new(tasks::TaskStore::open(
        memory_dir,
        Arc::clone(&clock),
        Arc::clone(&executions),
    )?);
    let mut jobs = jobs::JobStore::open(memory_dir, clock, executions)?;
    jobs.set_after_save(options.after_job_save.clone());
    jobs.set_before_dir_sync(options.before_job_dir_sync.clone());
    let jobs = Arc::new(jobs);
    // 遗忘 invalidates every old 独立任务 in this store before it deletes the
    // source text. The handle is installed before any 连接 can call memory.
    memory.attach_jobs(Arc::clone(&jobs));
    if let Some(pause) = options.before_job_start.clone() {
        jobs.arm_before_start(pause);
    }
    let connections = Arc::new(Connections::new());
    let gates = Arc::new(std::sync::Mutex::new(Vec::new()));
    let connection_gates = Arc::clone(&gates);
    let bound_memory = Arc::clone(&memory);
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;
    let cancel = CancellationToken::new();
    let cancel_loop = cancel.clone();
    let tasks_job = tokio::spawn(tasks::run(
        tasks.clone(),
        memory.clone(),
        doubles.clone(),
        cancel.clone(),
    ));
    let jobs_job = tokio::spawn(jobs::run(
        jobs.clone(),
        tasks.clone(),
        memory.clone(),
        doubles.clone(),
        cancel.clone(),
    ));
    let stores = Stores {
        memory: Arc::clone(&bound_memory),
        tasks: tasks.clone(),
        jobs: Arc::clone(&jobs),
        connections,
    };
    let join = tokio::spawn(async move {
        let mut sessions = tokio::task::JoinSet::new();
        loop {
            tokio::select! {
                _ = cancel_loop.cancelled() => break,
                _ = sessions.join_next(), if !sessions.is_empty() => {},
                accepted = listener.accept() => {
                    let Ok((socket, _)) = accepted else { break };
                    let doubles = doubles.clone();
                    let stores = stores.clone();
                    let cancel = cancel_loop.clone();
                    let options = options.clone();
                    let gates = connection_gates.clone();
                    sessions.spawn(async move {
                        session(socket, doubles, stores, cancel, options, gates).await;
                    });
                }
            }
        }
        while sessions.join_next().await.is_some() {}
    });
    Ok(BoundSession {
        local_addr,
        cancel,
        join: Some(join),
        memory: bound_memory,
        tasks_job: Some(tasks_job),
        jobs_job: Some(jobs_job),
        gates,
    })
}

fn pipeline_params() -> PipelineTaskParams {
    PipelineTaskParams {
        audio_in_sample_rate: protocol::SAMPLE_RATE_HZ,
        audio_out_sample_rate: protocol::SAMPLE_RATE_HZ,
        idle_timeout: None,
        cancel_on_idle: false,
        ..PipelineTaskParams::default()
    }
}

/// Server-owned state every 连接 shares.
#[derive(Clone)]
struct Stores {
    memory: Arc<memory::MemoryStore>,
    tasks: Arc<tasks::TaskStore>,
    jobs: Arc<jobs::JobStore>,
    connections: Arc<Connections>,
}

/// Build one connection's pipeline.
fn build_pipeline(
    doubles: SessionDoubles,
    stores: &Stores,
    downlink: mpsc::UnboundedSender<processors::DownlinkMessage>,
    user_turns: mpsc::UnboundedSender<()>,
    gate: Arc<TurnGate>,
    turns: Arc<TurnSlot>,
    options: SessionOptions,
) -> Pipeline {
    let mut vad_params = VadParams::default();
    vad_params.start_secs = ONSET_SPEECH.as_secs_f32();
    vad_params.stop_secs = STOP_SILENCE.as_secs_f32();
    // Amplitude 8000 is speech; a window of zeros is silence.
    vad_params.min_volume = 0.5;
    let vad = MockVad::with_params(
        protocol::SAMPLE_RATE_HZ,
        protocol::SAMPLES_PER_FRAME,
        vad_params,
    );
    let max_retries = options.max_retries.unwrap_or(retry::MAX_RETRIES);
    let processors: Vec<Box<dyn FrameProcessor>> = vec![
        Box::new(VadProcessor::new(vad, protocol::SAMPLES_PER_FRAME)),
        processors::utterance_gate(Arc::clone(&gate), user_turns),
        processors::listen(
            Arc::clone(&doubles.transcribe),
            Arc::clone(&gate),
            Arc::clone(&stores.memory),
            Arc::clone(&turns),
            Arc::clone(&doubles.synthesize),
            downlink.clone(),
            options,
        ),
        processors::answer(
            Arc::clone(&doubles.complete),
            stores,
            Arc::clone(&turns),
            Arc::clone(&gate),
        ),
        processors::speak_sentences(
            Arc::clone(&doubles.synthesize),
            Arc::clone(&gate),
            max_retries,
        ),
        processors::downlink(
            downlink,
            gate,
            turns,
            Arc::clone(&stores.memory),
            Arc::clone(&doubles.synthesize),
        ),
    ];
    Pipeline::new(processors)
}

fn protocol_frame(samples: &[i16]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(samples.len() * 2);
    for sample in samples {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

fn decode_frame(bytes: &[u8]) -> Option<Vec<i16>> {
    if bytes.len() != protocol::FRAME_BYTES {
        return None;
    }
    Some(
        bytes
            .chunks_exact(2)
            .map(|chunk| i16::from_le_bytes([chunk[0], chunk[1]]))
            .collect(),
    )
}

/// The next socket message. One put back by a confirmation scan comes first,
/// still in the order it arrived; otherwise the socket itself is read.
async fn next_incoming(
    held: &mut std::collections::VecDeque<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    read: &mut futures::stream::SplitStream<tokio_tungstenite::WebSocketStream<TcpStream>>,
) -> Option<Result<Message, tokio_tungstenite::tungstenite::Error>> {
    if let Some(message) = held.pop_front() {
        return Some(message);
    }
    read.next().await
}

/// `played` messages already sitting in this socket's read buffer. Anything
/// still on the network, or still inside the client, is not here: a later read
/// can keep it only while this 应答 is still claimed. The whole prefix is put
/// back when it is not confirmations all the way through, so a binary frame or
/// another text keeps its place ahead of those confirmations.
fn played_already_read(
    held: &mut std::collections::VecDeque<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    read: &mut futures::stream::SplitStream<tokio_tungstenite::WebSocketStream<TcpStream>>,
) -> Vec<u64> {
    let waker = futures::task::noop_waker();
    let mut context = std::task::Context::from_waker(&waker);
    let mut taken = Vec::new();
    let mut played = Vec::new();
    let mut clean = true;
    loop {
        match std::pin::Pin::new(&mut *read).poll_next(&mut context) {
            std::task::Poll::Ready(Some(Ok(Message::Text(text)))) => {
                if let Some(id) = protocol::parse_played(text.trim()) {
                    played.push(id);
                } else {
                    clean = false;
                }
                taken.push(Ok(Message::Text(text)));
                if !clean {
                    break;
                }
            }
            std::task::Poll::Ready(Some(other)) => {
                taken.push(other);
                clean = false;
                break;
            }
            std::task::Poll::Ready(None) | std::task::Poll::Pending => break,
        }
    }
    if !clean {
        for message in taken.into_iter().rev() {
            held.push_front(message);
        }
        return Vec::new();
    }
    played
}

async fn send_presentation(
    write: &mut futures::stream::SplitSink<tokio_tungstenite::WebSocketStream<TcpStream>, Message>,
    gate: &TurnGate,
    presentation: &mut tokio::sync::mpsc::UnboundedReceiver<turn::Presentation>,
    first: Option<turn::Presentation>,
    sent: &mut Option<turn::Presentation>,
) -> Result<(), tokio_tungstenite::tungstenite::Error> {
    let queued = std::iter::from_fn(|| presentation.try_recv().ok());
    for current in first.into_iter().chain(queued) {
        if current.generation != gate.generation() || *sent == Some(current) {
            continue;
        }
        // An Error is a temporary face over the idle baseline. Send Error
        // first. The client has not entered Error yet, so a baseline ahead of
        // it would be a visible Working or Listening and would start the error
        // timer only on the following frame. The baseline follows, and an
        // already-shown Error keeps it as the fallback without restarting.
        write
            .send(Message::Text(
                protocol::state_text(current.generation, current.state, current.active).into(),
            ))
            .await?;
        if let (protocol::BusinessState::Error, false, Some(baseline)) =
            (current.state, current.active, current.error_baseline)
            && baseline != current.state
        {
            write
                .send(Message::Text(
                    protocol::state_text(current.generation, baseline, false).into(),
                ))
                .await?;
        }
        *sent = Some(current);
    }
    Ok(())
}

async fn session(
    socket: TcpStream,
    doubles: SessionDoubles,
    stores: Stores,
    cancel: CancellationToken,
    options: SessionOptions,
    gates: Arc<std::sync::Mutex<Vec<std::sync::Weak<TurnGate>>>>,
) {
    let memory = Arc::clone(&stores.memory);
    let peer = socket.peer_addr().ok();
    let ws = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        result = tokio_tungstenite::accept_async(socket) => match result {
            Ok(ws) => ws,
            Err(_) => { tracing::warn!(?peer, "会话握手失败"); return; }
        },
    };
    tracing::info!(?peer, "会话接入");
    let (down_tx, mut down_rx) = mpsc::unbounded_channel();
    let (user_tx, mut user_rx) = mpsc::unbounded_channel();
    let gate = Arc::new(TurnGate::new());
    let connection = stores.connections.register(Arc::clone(&gate));
    struct ConnectionGuard(Arc<Connections>, ConnectionId);
    impl Drop for ConnectionGuard {
        fn drop(&mut self) {
            self.0.unregister(self.1);
        }
    }
    let _connection_guard = ConnectionGuard(Arc::clone(&stores.connections), connection);
    gates.lock().expect("gates").push(Arc::downgrade(&gate));
    let mut execution_rx = stores.jobs.execution();
    gate.set_background(stores.jobs.is_executing()).await;
    let turns = Arc::new(TurnSlot::new());
    let mut confirmations = Confirmations::new(&stores, Arc::clone(&turns));
    let pipeline = build_pipeline(
        doubles,
        &stores,
        down_tx,
        user_tx,
        Arc::clone(&gate),
        Arc::clone(&turns),
        options,
    );
    let (run, queue) = response::ConnectionRun::start(
        pipeline,
        Arc::clone(&gate),
        Arc::clone(&turns),
        Arc::clone(&memory),
    );

    let (mut write, mut read) = ws.split();
    // Messages a cancel scan put back. They are read before the socket, in the
    // order they arrived, so a confirmation scan cannot drop a later frame.
    let mut held: std::collections::VecDeque<
        Result<Message, tokio_tungstenite::tungstenite::Error>,
    > = std::collections::VecDeque::new();
    let mut cancel_rx = gate.cancelled();
    let mut presentation_rx = gate.presentation();
    let mut sent_presentation: Option<turn::Presentation> = None;
    let mut bot_playback = false;
    let mut hearing = false;
    let mut next_id = 0u64;
    let mut failure_playback: Option<FailurePlayback> = None;
    // 记忆 could not name a delivery reply; this 连接 tries again after a
    // short wait rather than retiring while it is still open.
    let mut delivery_retry_at: Option<tokio::time::Instant> = None;
    let mut finished_jobs = stores.jobs.delivery_ready();
    // The generation the client has been told to clear. A newer one must not
    // send PCM before its `clear`, even if the wake is still queued.
    let mut cleared = gate.generation();
    loop {
        if confirmations.retry(&gate, connection).await && bot_playback {
            bot_playback = false;
            stores.connections.end_playback(connection);
            let _ = queue.send(Frame::BotStoppedSpeaking);
        }
        confirmations.settle_idle(
            &gate,
            failure_playback.is_none() && !bot_playback,
            connection,
        );
        if confirmations.invalidate(&gate) {
            failure_playback = None;
            if bot_playback {
                bot_playback = false;
                stores.connections.end_playback(connection);
            }
            if write
                .send(Message::Text(protocol::clear_text().into()))
                .await
                .is_err()
            {
                break;
            }
            cleared = gate.generation();
            sent_presentation = None;
        }
        // A finished job result is said as an ordinary 应答 once nothing else is
        // in flight, so it never talks over the user or joins an older reply.
        // 连接 arbitration picks the newest 连接 that has shown the user, so two
        // clients cannot say the same result at once.
        if confirmations.can_offer()
            && delivery_retry_at.is_none()
            && failure_playback.is_none()
            && !bot_playback
            && gate.is_idle()
            // A speech onset is already user priority even before VAD ends the
            // capture and starts the turn. Nothing may start saying a result
            // into the user's own utterance.
            && !hearing
            && stores.connections.begin_delivery(connection)
        {
            match stores.jobs.claim_delivery() {
                None => stores.connections.end_delivery(connection),
                Some(claim) => {
                    let sentences = processors::delivery_sentences(&claim.text);
                    // 遗忘 already dropped this answer. Finishing the claim keeps
                    // a played ack or a restart from saying the old text.
                    if sentences.is_empty() || stores.jobs.is_invalid(&claim.job) {
                        stores.jobs.finish_delivery(&claim.job);
                        stores.connections.end_delivery(connection);
                    } else {
                        let generation = gate.begin_turn();
                        gate.begin_reply(generation);
                        // The user may have shown up on another 连接 between
                        // claiming and starting this turn; that input wins.
                        if stores.connections.take_remote_cancel(connection) {
                            gate.cancel();
                            stores.jobs.release_delivery(&claim.job);
                            stores.connections.end_delivery(connection);
                            continue;
                        }
                        turns.begin_delivery(generation, memory.epoch());
                        match memory.record_delivery(&claim.job).await {
                            Ok(source_id) => {
                                turns.set_source(generation, source_id.clone());
                                if generation != gate.generation()
                                    || stores.connections.take_remote_cancel(connection)
                                {
                                    // The user spoke while the source was being
                                    // saved. The answer stays owed and nothing of
                                    // it was said yet.
                                    turns.cancel_older_than(generation + 1);
                                    if let Some(id) = turns.take_source_older_than(generation + 1)
                                        && let Err(error) = memory
                                            .finish_source(&id, SourceState::Interrupted)
                                            .await
                                    {
                                        tracing::error!(%error, "打断状态保存失败");
                                    }
                                    gate.end_turn(generation);
                                    stores.jobs.release_delivery(&claim.job);
                                    stores.connections.end_delivery(connection);
                                    continue;
                                }
                                if !turns.claim_delivery(generation, &claim.job) {
                                    // Track the original source for this result's heard fragments.
                                    tracing::warn!(job = %claim.job, "独立任务结果交付已失去轮次归属");
                                    turns.cancel_older_than(generation + 1);
                                    if let Some(id) = turns.take_source_older_than(generation + 1)
                                        && let Err(error) = memory
                                            .finish_source(&id, SourceState::Interrupted)
                                            .await
                                    {
                                        tracing::error!(%error, "打断状态保存失败");
                                    }
                                    gate.end_turn(generation);
                                    stores.jobs.release_delivery(&claim.job);
                                    stores.connections.end_delivery(connection);
                                    continue;
                                }
                                if !stores.jobs.begin_presentation(&claim.job) {
                                    turns.cancel_older_than(generation + 1);
                                    gate.end_turn(generation);
                                    stores.jobs.release_delivery(&claim.job);
                                    stores.connections.end_delivery(connection);
                                    delivery_retry_at =
                                        Some(tokio::time::Instant::now() + DELIVERY_RETRY);
                                    continue;
                                }
                                tracing::info!(job = %claim.job, "交付独立任务结果");
                                for sentence in &sentences {
                                    let _ =
                                        queue.send(processors::delivery_text(generation, sentence));
                                }
                                let _ = queue
                                    .send(processors::delivery_end(generation, sentences.join("")));
                                confirmations.begin_delivery(ActiveDelivery {
                                    generation,
                                    job: claim.job,
                                    sentences,
                                    announced: Vec::new(),
                                    played: 0,
                                    source_id,
                                    memory_epoch: memory.epoch(),
                                    interrupted: false,
                                    interrupted_generation: generation,
                                    new_turn_seen: true,
                                });
                            }
                            Err(error) => {
                                // A reply the 记忆 cannot name is not spoken at
                                // all; it stays in the job, and another 连接 may
                                // try to say it.
                                tracing::error!(
                                    %error,
                                    job = %claim.job,
                                    "独立任务结果来源保存失败"
                                );
                                delivery_retry_at =
                                    Some(tokio::time::Instant::now() + DELIVERY_RETRY);
                                turns.cancel_older_than(generation + 1);
                                gate.end_turn(generation);
                                stores.jobs.release_delivery(&claim.job);
                                stores.connections.end_delivery(connection);
                            }
                        }
                    }
                }
            }
        }
        // A test holds user-speech onset before the turn is marked. Apply a
        // job edge that is already waiting before that turn can own the gate,
        // instead of leaving the edge behind a full audio select arm.
        tokio::select! {
            _ = cancel.cancelled() => break,
            changed = finished_jobs.changed() => {
                if changed.is_err() { break; }
            }
            _ = stores.connections.changed() => {}
            Some(()) = user_rx.recv() => {
                // The pipeline took a speech onset or button press as a new
                // 语音轮. This 连接 is now the newest place to say a result, and
                // any other 连接 saying one stops.
                stores.connections.observed_user(connection);
            }
            _ = tokio::time::sleep_until(confirmations.retry_at().unwrap_or_else(tokio::time::Instant::now)), if confirmations.retry_at().is_some() => {
                confirmations.retry_woke();
            }
            _ = tokio::time::sleep_until(delivery_retry_at.unwrap_or_else(tokio::time::Instant::now)), if delivery_retry_at.is_some() => {
                // Retry only at an idle moment; a turn in progress keeps the
                // answer owed without writing 记忆 mid-utterance.
                delivery_retry_at = if gate.is_idle() {
                    None
                } else {
                    Some(tokio::time::Instant::now() + DELIVERY_RETRY)
                };
            }
            _ = std::future::ready(()), if failure_playback.is_some() => {
                let notice = failure_playback.as_mut().expect("失败播报");
                if notice.segment.generation != gate.generation() {
                    failure_playback = None;
                    continue;
                }
                if notice.offset < notice.pcm.len() {
                    let end = (notice.offset + protocol::SAMPLES_PER_FRAME).min(notice.pcm.len());
                    let samples = &notice.pcm[notice.offset..end];
                    let bytes = if samples.len() == protocol::SAMPLES_PER_FRAME {
                        protocol_frame(samples)
                    } else {
                        let mut frame = [0; protocol::SAMPLES_PER_FRAME];
                        frame[..samples.len()].copy_from_slice(samples);
                        protocol_frame(&frame)
                    };
                    notice.offset = end;
                    if write.send(Message::Binary(bytes.into())).await.is_err() { break; }
                } else {
                    let mut segment = failure_playback.take().expect("失败播报").segment;
                    next_id += 1;
                    segment.id = next_id;
                    confirmations.announce(segment);
                    if write.send(Message::Text(protocol::segment_end_text(next_id).into())).await.is_err() { break; }
                }
            }
            incoming = presentation_rx.recv() => {
                let Some(current) = incoming else { break; };
                if send_presentation(&mut write, &gate, &mut presentation_rx, Some(current), &mut sent_presentation).await.is_err() { break; }
            }
            changed = execution_rx.changed() => {
                if changed.is_err() { break; }
                let executing = *execution_rx.borrow_and_update();
                gate.set_background(executing).await;
            }
            changed = cancel_rx.changed() => {
                if changed.is_err() {
                    break;
                }
                // 打断. Nothing from the old 应答 may commit or keep playing.
                tracing::info!(?peer, "清空播放");
                // The user may have shown up on another 连接. There is no local
                // turn to wait for here. A `played` already in the read buffer
                // still names a sentence heard from this 应答. Preserve its
                // attribution while ending the speaking attempt; releasing
                // the claim cannot queue any part of this answer again.
                let remote_cancel = stores.connections.take_remote_cancel(connection);
                // Dedicated and foreground replies share the same heard-fact
                // rule for confirmations already readable before remote clear.
                let already_read = if remote_cancel && (confirmations.has_delivery() || confirmations.has_segments())
                {
                    played_already_read(&mut held, &mut read)
                } else {
                    Vec::new()
                };
                cleared = gate.generation();
                confirmations.cleared(&gate, cleared, remote_cancel, already_read).await;
                failure_playback = None;
                if bot_playback {
                    bot_playback = false;
                    stores.connections.end_playback(connection);
                    let _ = queue.send(Frame::BotStoppedSpeaking);
                }
                if write
                    .send(Message::Text(protocol::clear_text().into()))
                    .await
                    .is_err()
                {
                    break;
                }
                sent_presentation = None;
                if send_presentation(&mut write, &gate, &mut presentation_rx, None, &mut sent_presentation).await.is_err() { break; }
            }
            incoming = next_incoming(&mut held, &mut read) => {
                match incoming {
                    Some(Ok(Message::Binary(payload))) => {
                        let Some(pcm) = decode_frame(&payload) else {
                            tracing::warn!(bytes = payload.len(), "上行帧长度不对");
                            continue;
                        };
                        let speech = pcm.iter().any(|sample| sample.unsigned_abs() > 800);
                        if speech && !hearing {
                            tracing::info!(?peer, "收到语音");
                        }
                        hearing = speech;
                        let frame = Frame::InputAudio(Arc::new(AudioFrame::mono(
                            pcm,
                            protocol::SAMPLE_RATE_HZ,
                        )));
                        if queue.send(frame).is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Ping(payload))) => {
                        if write.send(Message::Pong(payload)).await.is_err() {
                            break;
                        }
                    }
                    Some(Ok(Message::Text(text))) => {
                        let trimmed = text.trim();
                        if trimmed == protocol::FINISH_TEXT {
                            if queue
                                .send(processors::utterance_wake(processors::UtteranceControl::Finish))
                                .is_err()
                            {
                                break;
                            }
                        } else if trimmed == protocol::INTERRUPT_TEXT {
                            gate.cancel();
                            // Ahead of the PCM this press starts, so that audio
                            // is collected under the new turn.
                            if queue
                                .send(processors::utterance_press(
                                    processors::UtteranceControl::Interrupt,
                                ))
                                .is_err()
                            {
                                break;
                            }
                        } else if let Some(id) = protocol::parse_played(trimmed) {
                            if confirmations.played_event(id, &gate, connection).await && bot_playback {
                                bot_playback = false;
                                stores.connections.end_playback(connection);
                                let _ = queue.send(Frame::BotStoppedSpeaking);
                            }
                        } else {
                            tracing::debug!(%text, "忽略上行文本");
                        }
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    Some(Ok(other)) => {
                        tracing::debug!(?other, "忽略上行消息");
                    }
                    Some(Err(err)) => {
                        tracing::warn!(%err, "上行读取失败");
                        break;
                    }
                }
            }
            outgoing = down_rx.recv() => {
                match outgoing {
                    Some(processors::DownlinkMessage::Pcm { generation, bytes }) => {
                        if generation != gate.generation() {
                            continue;
                        }
                        // Old audio was playing or awaited an ack, and a new turn
                        // is speaking: the client must drop it before this one.
                        // Nothing to clear at the start of a turn that never sent
                        // audio, so a fresh connection does not clear first.
                        if generation != cleared && (bot_playback || confirmations.has_reply()) {
                            confirmations.superseded(generation, &gate).await;
                            if bot_playback {
                                bot_playback = false;
                                stores.connections.end_playback(connection);
                                let _ = queue.send(Frame::BotStoppedSpeaking);
                            }
                            if write
                                .send(Message::Text(protocol::clear_text().into()))
                                .await
                                .is_err()
                            {
                                break;
                            }
                            sent_presentation = None;
                        }
                        cleared = generation;
                        if send_presentation(&mut write, &gate, &mut presentation_rx, None, &mut sent_presentation).await.is_err() { break; }
                        if !bot_playback {
                            bot_playback = true;
                            stores.connections.begin_playback(connection);
                            tracing::info!(?peer, "开始播放");
                            // Arm Vad's barge-in gate before the client can answer
                            // this frame with speech. The head queue is ordered, so
                            // this lands before that speech.
                            if queue.send(Frame::BotStartedSpeaking).is_err() {
                                break;
                            }
                        }
                        if write.send(Message::Binary(bytes.into())).await.is_err() {
                            break;
                        }
                    }
                    Some(processors::DownlinkMessage::SegmentEnded { generation, text }) => {
                        if generation != gate.generation() { continue; }
                        if send_presentation(&mut write, &gate, &mut presentation_rx, None, &mut sent_presentation).await.is_err() { break; }
                        let Some(source_id) = turns.source(generation) else { continue; };
                        next_id += 1;
                        let Some(memory_epoch) = turns.source_epoch(generation) else { continue; };
                        confirmations.announce(UnackedSegment { id: next_id, generation, source_id: Some(source_id), memory_epoch, text, failure_notice: false });
                        if write.send(Message::Text(protocol::segment_end_text(next_id).into())).await.is_err() { break; }

                    }
                    Some(processors::DownlinkMessage::FailureNotice { generation, pcm, text, source_id, memory_epoch }) => {
                        if generation != gate.generation() || pcm.is_empty() { continue; }
                        // Consume the failure cancel here too: select may deliver the notice before its clear wake.
                        cancel_rx.borrow_and_update();
                        if generation != gate.generation() { continue; }
                        if cleared != generation {
                            confirmations.superseded(generation, &gate).await;
                            if bot_playback {
                                bot_playback = false;
                                stores.connections.end_playback(connection);
                                let _ = queue.send(Frame::BotStoppedSpeaking);
                            }
                            if write.send(Message::Text(protocol::clear_text().into())).await.is_err() { break; }
                            cleared = generation;
                            sent_presentation = None;
                        }
                        if generation != gate.generation() { continue; }
                        if send_presentation(&mut write, &gate, &mut presentation_rx, None, &mut sent_presentation).await.is_err() { break; }
                        if !bot_playback {
                            stores.connections.begin_playback(connection);
                        }
                        bot_playback = true;
                        if queue.send(Frame::BotStartedSpeaking).is_err() { break; }
                        failure_playback = Some(FailurePlayback {
                            pcm,
                            offset: 0,
                            segment: UnackedSegment { id: 0, generation, source_id, memory_epoch, text, failure_notice: true },
                        });
                    }
                    Some(processors::DownlinkMessage::AudioEnded { generation, pending }) => {
                        if generation != gate.generation() {
                            continue;
                        }
                        if send_presentation(&mut write, &gate, &mut presentation_rx, None, &mut sent_presentation).await.is_err() { break; }
                        // `audio_end` means the bytes were sent, not that the
                        // device finished playing them. This 连接 stays an answer
                        // another 连接 can stop until the client confirms `played`.
                        next_id += 1;
                        let id = next_id;
                        tracing::info!(?peer, id, "应答已交付，等播放确认");
                        confirmations.audio_ended(id, generation, pending);
                        if write
                            .send(Message::Text(protocol::audio_end_text(id).into()))
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                    Some(processors::DownlinkMessage::Aborted { generation }) => {
                        if generation != gate.generation() {
                            continue;
                        }
                        // No `audio_end`: there is no complete 应答 to ack.
                        tracing::info!(?peer, "应答没有交付，不提交记忆");
                        confirmations.aborted(generation, connection);
                        if bot_playback {
                            bot_playback = false;
                            stores.connections.end_playback(connection);
                            let _ = queue.send(Frame::BotStoppedSpeaking);
                        }
                    }
                    None => break,
                }
            }
        }
    }

    tracing::info!(?peer, "会话结束");
    run.disconnect(&mut confirmations, connection).await;
}

#[cfg(test)]
mod delivery_stop_tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::jobs::JobStore;
    use super::memory::{MEMORY_SAVE_HOOK_TEST as MEMORY_HOOK_TEST, MemoryStore};
    use super::tasks::system_now;

    #[tokio::test]
    async fn heard_recording_does_not_write_job_progress() {
        cumulative_played_recovers_after_write_failure("jobs.json.tmp", false).await;
    }

    #[tokio::test]
    async fn cumulative_played_keeps_every_heard_sentence_after_memory_retry() {
        cumulative_played_recovers_after_write_failure("memory.tmp", false).await;
    }

    #[tokio::test]
    async fn forgetting_a_pending_cumulative_confirmation_never_restores_its_text() {
        cumulative_played_recovers_after_write_failure("memory.tmp", true).await;
    }

    async fn cumulative_played_recovers_after_write_failure(blocked_file: &str, forget: bool) {
        let dir = std::env::temp_dir().join(format!(
            "ursa-proof-cumulative-{}-{}-{}-{}",
            blocked_file,
            forget,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let slots = super::execution::ExecutionSlots::new();
        let jobs = Arc::new(JobStore::open(&dir, Arc::clone(&clock), Arc::clone(&slots)).unwrap());
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                Arc::new(|_, _, _, _| noop_summary()),
                Arc::clone(&clock),
            )
            .unwrap(),
        );
        memory.attach_jobs(Arc::clone(&jobs));
        let tasks = Arc::new(super::tasks::TaskStore::open(&dir, clock, slots).unwrap());
        let accepted = jobs.start_for_test("查三个已确认事项");
        let id = accepted["id"].as_str().unwrap().to_owned();
        const ANSWER: &str = "第一句。第二句。第三句。";
        jobs.finish_for_test(&id, ANSWER);
        let claim = jobs.claim_delivery().unwrap();
        assert_eq!(claim.job, id);
        let source = memory.record_delivery(&id).await.unwrap();
        assert!(jobs.begin_presentation(&id));
        let turns = Arc::new(super::TurnSlot::new());
        turns.begin_delivery(1, memory.epoch());
        turns.set_source(1, source.clone());
        assert!(turns.claim_delivery(1, &id));
        let stores = super::Stores {
            memory: Arc::clone(&memory),
            tasks,
            jobs: Arc::clone(&jobs),
            connections: Arc::new(super::Connections::new()),
        };
        let mut active = super::ActiveDelivery {
            generation: 1,
            job: id.clone(),
            sentences: vec!["第一句。".into(), "第二句。".into(), "第三句。".into()],
            announced: vec![1, 2, 3],
            played: 0,
            source_id: source.clone(),
            memory_epoch: memory.epoch(),
            interrupted: true,
            interrupted_generation: 2,
            new_turn_seen: true,
        };
        let blocked = dir.join(blocked_file);
        std::fs::create_dir(&blocked).unwrap();
        let mut pending = Vec::new();
        let through = active.newly_heard(3, None).unwrap();
        let saved = super::playback::record_delivery_heard(
            &stores,
            &turns,
            &mut active,
            through,
            &mut pending,
        )
        .await;
        if blocked_file == "jobs.json.tmp" {
            assert!(
                saved,
                "heard-memory recording is independent of the Job file"
            );
            assert!(pending.is_empty());
        } else {
            assert!(!saved);
            assert_eq!(
                pending.len(),
                3,
                "the complete cumulative range waits for recording"
            );
        }
        let mut active = Some(active);
        let mut segments = std::collections::VecDeque::new();
        super::playback::retry_heard_segments(
            &memory,
            &jobs,
            &turns,
            &mut pending,
            &mut segments,
            &mut active,
        )
        .await;
        if blocked_file == "memory.tmp" {
            assert!(
                !pending.is_empty(),
                "retry waits for the failed memory write"
            );
        }
        std::fs::remove_dir(blocked).unwrap();
        if forget {
            let source = active.as_ref().unwrap().source_id.clone();
            memory
                .view("请忘掉这个任务")
                .await
                .memory()
                .call(json!({
                    "action":"forget", "source_ids":[source],
                }))
                .await
                .expect("the user-authorized forget completes before retry");
        }
        super::playback::retry_heard_segments(
            &memory,
            &jobs,
            &turns,
            &mut pending,
            &mut segments,
            &mut active,
        )
        .await;
        assert!(pending.is_empty(), "the disk recovered");
        let recalled = memory
            .view("查询记忆")
            .await
            .memory()
            .call(json!({
                "action":"recall", "source_ids":[source]
            }))
            .await;
        if forget {
            assert!(jobs.is_invalid(&id));
            assert!(recalled.is_err(), "forgotten source cannot be recalled");
        } else {
            let recalled = recalled.unwrap();
            assert_eq!(recalled["sources"][0]["reply"], ANSWER);
            assert_eq!(
                recalled["sources"][0]["segments"].as_array().unwrap().len(),
                3
            );
            assert_eq!(jobs.list_for_test()[0]["result"], ANSWER);
        }
        jobs.release_delivery(&id);
        assert!(
            jobs.claim_delivery().is_none(),
            "recording cannot restart ended speech"
        );
        memory.quiesce().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    fn noop_summary() -> super::BoxFuture<Result<String, String>> {
        Box::pin(async { Ok(String::new()) })
    }

    #[tokio::test]
    async fn one_final_websocket_played_records_two_job_sources_and_commits_once_without_job_writes()
     {
        use futures::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;

        let dir = std::env::temp_dir().join(format!(
            "ursa-websocket-final-retry-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let executions = super::execution::ExecutionSlots::new();
        let tasks = Arc::new(
            super::tasks::TaskStore::open(&dir, Arc::clone(&clock), Arc::clone(&executions))
                .unwrap(),
        );
        let jobs = Arc::new(JobStore::open(&dir, Arc::clone(&clock), executions).unwrap());
        let job1 = jobs.start_for_test("查甲")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let job2 = jobs.start_for_test("查乙")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let completion_started = Arc::new(tokio::sync::Notify::new());
        let resume_completion = Arc::new(tokio::sync::Notify::new());
        let memory = Arc::new(
            MemoryStore::open(&dir, Arc::new(|_, _, _, _| noop_summary()), clock).unwrap(),
        );
        memory.attach_jobs(Arc::clone(&jobs));
        let stores = super::Stores {
            memory: Arc::clone(&memory),
            tasks,
            jobs: Arc::clone(&jobs),
            connections: Arc::new(super::Connections::new()),
        };
        let completion_started_for_model = Arc::clone(&completion_started);
        let resume_completion_for_model = Arc::clone(&resume_completion);
        let doubles = super::SessionDoubles {
            transcribe: super::sync1(|_: Arc<[i16]>| Ok("两个任务结果怎么样？".to_owned())),
            complete: Arc::new(move |_, view| {
                let completion_started = Arc::clone(&completion_started_for_model);
                let resume_completion = Arc::clone(&resume_completion_for_model);
                Box::pin(futures::stream::once(async move {
                    completion_started.notify_one();
                    resume_completion.notified().await;
                    let job_tools = view.jobs();
                    let first = job_tools
                        .call(serde_json::json!({"action":"get","id":"job-1"}))
                        .await?;
                    let second = job_tools
                        .call(serde_json::json!({"action":"get","id":"job-2"}))
                        .await?;
                    assert!(first.to_string().contains("succeeded"), "{first}");
                    assert!(second.to_string().contains("succeeded"), "{second}");
                    assert_eq!(
                        view.write(super::TextTarget::Profile, "确认后的人格"),
                        super::WriteOutcome::Staged
                    );
                    Ok(super::CompletionEvent::Text("查到了。".to_owned()))
                }))
            }),
            synthesize: super::sync3(|_: String, _: String, _: u64| {
                Ok(vec![4000i16; protocol::SAMPLES_PER_FRAME])
            }),
            summarize: super::sync4(
                |_: Option<String>, _: Vec<super::FinishedTurn>, _: String, _: String| {
                    Ok(serde_json::json!({
                        "observations": [],
                        "profile": null,
                        "reflection": ""
                    })
                    .to_string())
                },
            ),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let cancel = tokio_util::sync::CancellationToken::new();
        let session_cancel = cancel.clone();
        let gates = Arc::new(std::sync::Mutex::new(Vec::new()));
        let session_gates = Arc::clone(&gates);
        let session_task = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            super::session(
                socket,
                doubles,
                stores,
                session_cancel,
                super::SessionOptions::default(),
                session_gates,
            )
            .await;
        });
        let (mut socket, _) = tokio_tungstenite::connect_async(format!("ws://{addr}"))
            .await
            .unwrap();
        for (sample, count) in [
            (8000i16, super::ONSET_SPEECH.as_millis() / 20),
            (0i16, super::STOP_SILENCE.as_millis() / 20),
        ] {
            let bytes: Vec<u8> = (0..protocol::SAMPLES_PER_FRAME)
                .flat_map(|_| sample.to_le_bytes())
                .collect();
            for _ in 0..count {
                socket
                    .send(Message::Binary(bytes.clone().into()))
                    .await
                    .unwrap();
            }
        }
        tokio::time::timeout(
            std::time::Duration::from_secs(3),
            completion_started.notified(),
        )
        .await
        .expect("foreground completion did not start");
        jobs.finish_for_test(&job1, "查到了。甲还没说。");
        jobs.finish_for_test(&job2, "查到了。乙还没说。");
        resume_completion.notify_one();
        let (segment_id, final_id) =
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                let mut segment_id = None;
                loop {
                    let message = socket.next().await.expect("session closed").unwrap();
                    if let Message::Text(text) = message {
                        if let Some(id) = protocol::parse_segment_end(&text) {
                            segment_id = Some(id);
                        }
                        if let Some(id) = protocol::parse_audio_end(&text) {
                            break (segment_id.expect("segment_end precedes audio_end"), id);
                        }
                    }
                }
            })
            .await
            .expect("the answer did not finish synthesis");
        assert!(final_id > segment_id);
        assert!(memory.contents(super::TextTarget::Profile).is_empty());

        let blocked = dir.join("jobs.json.tmp");
        std::fs::create_dir(&blocked).unwrap();
        socket
            .send(Message::Text(protocol::played_text(segment_id).into()))
            .await
            .unwrap();
        socket.send(Message::Ping(vec![1].into())).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
        })
        .await
        .unwrap();
        assert!(
            memory.contents(super::TextTarget::Profile).is_empty(),
            "segment ACK cannot commit staged writes"
        );
        socket
            .send(Message::Text(protocol::played_text(final_id).into()))
            .await
            .unwrap();
        socket
            .send(Message::Text(protocol::played_text(final_id).into()))
            .await
            .unwrap();
        socket
            .send(Message::Text(protocol::played_text(segment_id).into()))
            .await
            .unwrap();
        socket.send(Message::Ping(vec![2].into())).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while !matches!(socket.next().await.unwrap().unwrap(), Message::Pong(_)) {}
        })
        .await
        .unwrap();
        assert_eq!(memory.contents(super::TextTarget::Profile), "确认后的人格");
        let recalled = memory
            .view("查询记忆")
            .await
            .memory()
            .call(json!({
                "action":"recall", "source_ids":["source-1"]
            }))
            .await
            .unwrap();
        let source = &recalled["sources"][0];
        assert_eq!(source["state"], "completed");
        assert_eq!(source["reply"], "查到了。");
        assert_eq!(source["segments"].as_array().unwrap().len(), 1);
        assert_eq!(source["jobs"], json!(["job-1", "job-2"]));
        assert_eq!(jobs.list_for_test()[0]["result"], "查到了。甲还没说。");
        assert_eq!(jobs.list_for_test()[1]["result"], "查到了。乙还没说。");
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(300), async {
                loop {
                    match socket.next().await.unwrap().unwrap() {
                        Message::Binary(_) => return,
                        Message::Text(text) if protocol::parse_audio_end(&text).is_some() => return,
                        _ => {}
                    }
                }
            })
            .await
            .is_err(),
            "a confirmation never creates a second presentation"
        );
        std::fs::remove_dir(blocked).unwrap();
        cancel.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(3), session_task)
            .await
            .unwrap()
            .unwrap();
        memory.quiesce().await;
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn normal_played_commits_result_attribution_with_the_confirmed_sentence() {
        let _hook_guard = MEMORY_HOOK_TEST.lock().unwrap();
        let dir = std::env::temp_dir().join(format!(
            "ursa-normal-result-{}-{}",
            std::process::id(),
            system_now()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let memory = Arc::new(
            MemoryStore::open(&dir, Arc::new(|_, _, _, _| noop_summary()), clock).unwrap(),
        );
        let source = memory.record_delivery("job-1").await.unwrap();
        let epoch = memory.epoch();
        let path = dir.join("memory.json");
        let saved_path = path.clone();
        super::set_after_memory_save(Some(Arc::new(move |saved: &std::path::Path| {
            if saved != saved_path {
                return;
            }
            let saved: serde_json::Value =
                serde_json::from_slice(&std::fs::read(saved).unwrap()).unwrap();
            let segment = &saved["sources"][0]["segments"][0];
            if segment["text"] == "查到了。" {
                assert_eq!(
                    segment["jobs"],
                    json!(["job-1", "job-2"]),
                    "one durable confirmation includes every Job"
                );
                panic!("process exits after memory save, before jobs progress save");
            }
        })));
        let memory_for_played = Arc::clone(&memory);
        let played = tokio::spawn(async move {
            memory_for_played
                .append_result_segment(
                    epoch,
                    &source,
                    "查到了。",
                    &["job-1".into(), "job-2".into()],
                )
                .await
                .unwrap();
        })
        .await;
        super::set_after_memory_save(None);
        assert!(
            played.is_err(),
            "the save hook simulates the crash boundary"
        );
        let persisted: serde_json::Value =
            serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        assert_eq!(
            persisted["sources"][0]["segments"][0]["jobs"],
            json!(["job-1", "job-2"])
        );
        std::fs::remove_dir_all(dir).ok();
    }
}

#[cfg(test)]
mod turn_slot_tests {
    use super::*;

    #[test]
    fn delayed_cancellation_preserves_a_newer_turn_and_its_staged_write() {
        let turns = TurnSlot::new();
        turns.begin(
            3,
            String::new(),
            String::new(),
            tasks::StagedTasks::default(),
            0,
        );
        turns.set_source(3, "new-input".into());
        turns.stage_text(3, TextTarget::Persona, "new persona".into());
        turns.cancel_older_than(2);
        assert_eq!(turns.take_source_older_than(2), None);
        assert_eq!(turns.source(3).as_deref(), Some("new-input"));
        assert_eq!(
            turns.staged_body(3, TextTarget::Persona).as_deref(),
            Some("new persona")
        );
        turns.cancel_older_than(4);
        assert_eq!(
            turns.take_source_older_than(4).as_deref(),
            Some("new-input")
        );
        assert_eq!(turns.staged_body(3, TextTarget::Persona), None);
    }
}
