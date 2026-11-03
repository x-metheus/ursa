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
mod execution;
pub mod jobs;
mod memory;
mod processors;
pub mod retry;
mod schedule;
pub mod tasks;
mod turn;
pub use jobs::{AskUserTools, JobTools};
pub use memory::set_after_memory_save;
pub use memory::{MemorySegment, MemorySource, MemoryTools, SourceState};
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
use flowcat_core::pipeline::{Pipeline, PipelineTask, PipelineTaskParams};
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

    /// The reply was played in full: the finished results it reported are not
    /// owed again.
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

    /// Turns older than `live` stopped speaking: the finished results they
    /// reported are owed again.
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

    pub(crate) fn refresh_profile_origin(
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

    pub(crate) fn task_call(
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
    #[cfg(test)]
    job_store: Arc<jobs::JobStore>,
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
    // A stopped server may have saved a confirmed 应答片段 without narrowing the
    // result still owed for it; settle that before a 连接 can say it again.
    jobs.reconcile_deliveries(&memory).await?;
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
        #[cfg(test)]
        job_store: Arc::clone(&jobs),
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
            Arc::clone(&stores.memory),
            Arc::clone(&turns),
            Arc::clone(&gate),
            Arc::clone(&stores.tasks),
            Arc::clone(&stores.jobs),
        ),
        processors::speak_sentences(Arc::clone(&doubles.synthesize), Arc::clone(&gate)),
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

/// A 应答 the socket has announced and is waiting to have acknowledged.
struct Unacked {
    id: u64,
    generation: u64,
    pending: PendingPlayback,
}

#[derive(Clone)]
struct UnackedSegment {
    id: u64,
    generation: u64,
    source_id: Option<String>,
    memory_epoch: u64,
    text: String,
    failure_notice: bool,
}

/// A `played` whose sentence is already in 记忆, while the job file still owes
/// the whole answer. The two files could not be made to agree, so the sentence
/// stays where it is and this confirmation is applied again once the job file
/// can be written. Until then the full answer is not said.
struct PendingHeard {
    segment: UnackedSegment,
    /// Set when 打断 had already cleared playback, so the sentence belongs in
    /// the interrupted 应答 rather than the live one.
    after_clear: bool,
    /// Whether this confirmation's memory segment is already durable.
    memory_kept: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum HeardProgress {
    Settled,
    Pending,
}

struct FailurePlayback {
    pcm: Vec<i16>,
    offset: usize,
    segment: UnackedSegment,
}

/// Finished results a voice 应答 read but the client never confirmed. They go
/// back to the job once nothing is speaking, so a later ordinary 应答 says them
/// instead of talking over the turn the user started. The claims stay on the
/// turn until then, so a `played` already on the wire can still account for the
/// sentence the user heard.
struct UnsaidDelivery {
    /// The generation left behind when the 应答 stopped.
    since: u64,
    /// A turn has begun since, so the results may go back at the next idle.
    turn_seen: bool,
}

/// A 应答 stopped before the client confirmed the result it read: the results go
/// back when nothing is speaking, so they are said later instead of lost.
fn unsay(unsaid: &mut Option<UnsaidDelivery>, turns: &TurnSlot, before: u64, idle: bool) {
    if turns.deliveries_older_than(before).is_empty() {
        return;
    }
    let entry = unsaid.get_or_insert_with(|| UnsaidDelivery {
        since: before,
        turn_seen: !idle,
    });
    entry.turn_seen |= !idle;
}

/// A finished result this confirmed 应答片段 actually said is heard now: the
/// stored answer no longer owes that sentence, and the 记忆 source keeps the job
/// it reported. A fragment that does not say it leaves the whole answer owed.
async fn account_result_segments(
    memory: &Arc<memory::MemoryStore>,
    jobs: &jobs::JobStore,
    turns: &TurnSlot,
    segment: &UnackedSegment,
) -> HeardProgress {
    if segment.source_id.is_none() {
        return HeardProgress::Settled;
    }
    let mut durable = true;
    // Jobs this fragment accounted for. Another withheld answer must not
    // keep an unrelated fragment pending.
    let mut accounted = Vec::new();
    let mut narrowed = Vec::new();
    let mut already_narrowed = Vec::new();
    for job in turns.deliveries_of(segment.generation) {
        // The owed text shrinks only after 记忆 names this sentence. If a
        // later write fails, restore any earlier narrowed Job or withhold it
        // until the two files can be reconciled.
        let Some(tail) = jobs.preview_heard_tail(&job, &segment.text) else {
            // A previous partial write may already have narrowed this withheld
            // Job. Count its durable tail as protected, but release it only
            // after every other relevant Job has caught up too.
            if jobs
                .withheld_delivery_matches_heard(memory, &job, &segment.text)
                .await
            {
                accounted.push(job.clone());
                already_narrowed.push(job);
            }
            continue;
        };
        accounted.push(job.clone());
        if jobs.update_delivery_remaining(&job, &tail) {
            narrowed.push(job);
            continue;
        }
        // The sentence was confirmed in 记忆 before either progress write.
        // Restore every earlier Job's prefix before this confirmation can be
        // handed out again. If an undo fails, 记忆 still proves it was heard;
        // withholding all affected answers lets retry or restart reconcile
        // their disk text without repeating the sentence.
        tracing::error!(%job, "已听结果进度保存失败");
        // Keep the durable memory fact even if this Job write is the first
        // cross-file progress failure. Roll back earlier Job tails, then
        // withhold every Job this segment attributed until retry/restart can
        // reconcile them from the persisted source.
        let _ = restore_result_prefixes(jobs, &narrowed, &segment.text);
        for affected in turns.deliveries_of(segment.generation) {
            if jobs.preview_heard_tail(&affected, &segment.text).is_some()
                || narrowed.contains(&affected)
                || already_narrowed.contains(&affected)
            {
                jobs.withhold_delivery(&affected);
            }
        }
        durable = false;
        break;
    }
    // Release affected withheld answers together only after every relevant Job
    // is already at its exact tail and the heard sentence still survives in 记忆.
    // An unrelated withheld answer does not hold this fragment.
    if durable {
        for job in &accounted {
            let _ = jobs
                .release_withheld_if_heard(memory, job, &segment.text)
                .await;
        }
    }
    if durable && !accounted.iter().any(|job| jobs.delivery_withheld_job(job)) {
        HeardProgress::Settled
    } else {
        HeardProgress::Pending
    }
}

fn restore_result_prefixes(jobs: &jobs::JobStore, narrowed: &[String], text: &str) -> Vec<String> {
    narrowed
        .iter()
        .filter(|job| !jobs.restore_heard_prefix(job, text))
        .cloned()
        .collect()
}

/// The client confirmed, after 打断 cleared playback, one 应答片段 of the turn
/// that stopped. When the fragment said a finished result the turn reported, that
/// sentence is heard: it is kept in the interrupted source and the answer stops
/// owing it, so the result is not said again. Other fragments keep the 打断 rule
/// and stay unconfirmed. True when the fragment said such a result.
async fn record_heard_result_segment(
    memory: &Arc<memory::MemoryStore>,
    jobs: &jobs::JobStore,
    turns: &TurnSlot,
    segment: &UnackedSegment,
) -> HeardRecord {
    let Some(source_id) = segment.source_id.as_deref() else {
        return HeardRecord::Unrelated;
    };
    let mut pending = Vec::new();
    for job in turns.deliveries_of(segment.generation) {
        let Some(tail) = jobs.preview_heard_tail(&job, &segment.text) else {
            // Already narrowed to the tail after this sentence: the withheld
            // answer agrees with 记忆. A sentence that is not this answer's
            // head does not release it.
            let _ = jobs
                .release_withheld_if_heard(memory, &job, &segment.text)
                .await;
            continue;
        };
        pending.push((job, tail));
    }
    if pending.is_empty() {
        return HeardRecord::Unrelated;
    }
    let reported: Vec<String> = pending.iter().map(|(job, _)| job.clone()).collect();
    let result_prefixes: Vec<String> = pending
        .iter()
        .map(|(job, _)| {
            jobs.preview_heard_prefix(job, &segment.text)
                .unwrap_or_else(|| segment.text.clone())
        })
        .collect();
    match memory
        .append_heard_segment(
            segment.memory_epoch,
            source_id,
            &segment.text,
            &reported,
            &result_prefixes,
        )
        .await
    {
        Ok(()) => {
            let mut heard = false;
            let mut durable = true;
            for (job, tail) in &pending {
                if jobs.update_delivery_remaining(job, tail) {
                    heard = true;
                    continue;
                }
                tracing::error!(%job, "已听结果进度保存失败");
                // Keep the persisted sentence and its Job attribution across a
                // crash. Undo earlier partial Job writes, then withhold all
                // Jobs this segment reported until retry/restart reconciles them.
                let narrowed: Vec<String> = pending
                    .iter()
                    .take_while(|(saved, _)| saved != job)
                    .map(|(saved, _)| saved.clone())
                    .collect();
                let _ = restore_result_prefixes(jobs, &narrowed, &segment.text);
                for (affected, _) in &pending {
                    jobs.withhold_delivery(affected);
                }
                durable = false;
                heard = true;
                break;
            }
            if !durable
                || pending
                    .iter()
                    .any(|(job, _)| jobs.delivery_withheld_job(job))
            {
                // A job this confirmation withheld still disagrees with what
                // 记忆 holds, even when another job in it saved its tail. The
                // confirmation stays pending so the 200 ms retry can match the
                // last withheld answer instead of dropping it. A withheld job
                // this fragment did not account for does not hold it.
                HeardRecord::Kept
            } else if heard {
                HeardRecord::Accounted
            } else {
                HeardRecord::Unrelated
            }
        }
        Err(error) => {
            tracing::error!(%error, "打断后的应答片段保存失败");
            HeardRecord::Unrelated
        }
    }
}

/// What one confirmed 应答片段 did to a finished result.
enum HeardRecord {
    /// The fragment did not say a result this turn reported.
    Unrelated,
    /// The heard sentence and the text still owed were both saved.
    Accounted,
    /// The sentence is in 记忆, but the owed text could not be narrowed and
    /// could not be taken back either. The confirmation has to be retried, and
    /// the full answer stays withheld.
    Kept,
}

/// The announced 应答片段 of the turn 打断 stopped that this `played` names. They
/// left the live queue before the confirmation arrived, so they are taken from
/// the interrupted ones instead.
fn heard_interrupted(interrupted: &mut Vec<UnackedSegment>, id: u64) -> Vec<UnackedSegment> {
    let mut heard = Vec::new();
    let mut kept = Vec::new();
    for segment in std::mem::take(interrupted) {
        if segment.id <= id {
            heard.push(segment);
        } else {
            kept.push(segment);
        }
    }
    *interrupted = kept;
    heard
}

/// A stale `played` has no generation on the wire. Filter its interrupted
/// prefix by each segment's full key so a pending prefix does not hide a later
/// unpending segment in the same confirmation.
fn take_interrupted_confirmation(
    interrupted: &mut Vec<UnackedSegment>,
    pending_heard: &[PendingHeard],
    id: u64,
) -> Option<Vec<UnackedSegment>> {
    let mut heard = heard_interrupted(interrupted, id);
    if heard.is_empty() {
        return Some(heard);
    }
    heard.retain(|segment| {
        !pending_heard.iter().any(|pending| {
            pending.segment.id == segment.id && pending.segment.generation == segment.generation
        })
    });
    (!heard.is_empty()).then_some(heard)
}

/// A finished 独立任务's result this 连接 is saying as an ordinary 应答.
struct ActiveDelivery {
    generation: u64,
    job: String,
    /// One sentence per 应答片段. Only the sentences the client confirms leave
    /// this list; a later delivery says the rest.
    sentences: Vec<String>,
    /// Segment ids announced for `sentences`, in order. A `played` already on
    /// the wire when 打断 cleared playback still names one of these.
    announced: Vec<u64>,
    /// Sentences confirmed played, in order.
    played: usize,
    /// The 记忆 source this 应答 reports the result in, so a 应答片段 confirmed
    /// after 打断 is still recorded as heard.
    source_id: String,
    memory_epoch: u64,
    /// 打断 stopped this 应答. The tail goes back to the job only after a
    /// confirmation that was already on the wire has had its chance to name a
    /// heard sentence.
    interrupted: bool,
    /// Generation when 打断 cleared playback. Until the turn 打断 started has
    /// begun, a confirmation the client had already sent may still be read.
    interrupted_generation: u64,
    /// The turn 打断 started has begun, so a confirmation already on the wire
    /// has been read. Only then may the unheard tail go back.
    new_turn_seen: bool,
}

impl ActiveDelivery {
    /// The answer nobody has confirmed hearing yet.
    fn remaining(&self) -> String {
        self.sentences[self.played.min(self.sentences.len())..].join("")
    }

    /// The index of the newest 应答片段 a `played` confirms, when this answer has
    /// announced that `id` and has not counted it yet.
    fn newly_heard(&self, id: u64) -> Option<usize> {
        let index = self
            .announced
            .iter()
            .position(|announced| *announced == id)?;
        (index >= self.played).then_some(index)
    }
}

/// A `played` this 连接 has already read. Saving it keeps the old 应答's source
/// and drops that sentence from what is still owed.
async fn keep_heard(
    memory: &Arc<memory::MemoryStore>,
    jobs: &jobs::JobStore,
    active: &mut ActiveDelivery,
    index: usize,
) -> bool {
    let heard = active.sentences[active.played..=index].to_vec();
    for text in &heard {
        if let Err(error) = memory
            .append_heard_segment(
                active.memory_epoch,
                &active.source_id,
                text,
                std::slice::from_ref(&active.job),
                std::slice::from_ref(text),
            )
            .await
        {
            tracing::error!(%error, job = %active.job, "打断后的应答片段保存失败");
            return false;
        }
    }
    active.played = index + 1;
    // The user heard it; keep it out of the tail even if this 连接 drops
    // before the interrupted 应答 settles.
    jobs.update_delivery_remaining(&active.job, &active.remaining());
    true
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

struct PlayedSegments {
    saved: bool,
    notice_played: bool,
    owed_unresolved: bool,
}

/// Apply a `played` to the live segment queue, retaining a confirmed sentence
/// until its result progress can be reconciled with 记忆.
async fn record_played_segments(
    memory: &Arc<memory::MemoryStore>,
    jobs: &jobs::JobStore,
    turns: &TurnSlot,
    segments: &mut std::collections::VecDeque<UnackedSegment>,
    pending_heard: &mut Vec<PendingHeard>,
    delivery: &mut Option<ActiveDelivery>,
    id: u64,
    current: u64,
) -> PlayedSegments {
    let mut saved = true;
    let mut notice_played = false;
    let mut confirmed = 0usize;
    let mut owed_unresolved = false;
    while segments
        .front()
        .is_some_and(|segment| segment.id <= id && segment.generation == current)
    {
        let segment = segments.front().expect("片段");
        if pending_heard.iter().any(|pending| {
            pending.segment.id == segment.id && pending.segment.generation == segment.generation
        }) {
            // Only the pending confirmation's retry may reconcile its memory
            // record with the owed answers. A second played is not a new
            // sentence and must not re-append or retract it.
            owed_unresolved = true;
            break;
        }
        let result_matches: Vec<(String, String)> = if segment.failure_notice {
            Vec::new()
        } else {
            let mut matches: Vec<(String, String)> = turns
                .deliveries_of(segment.generation)
                .into_iter()
                .filter_map(|job| {
                    jobs.preview_heard_prefix(&job, &segment.text)
                        .map(|prefix| (job, prefix))
                })
                .collect();
            if let Some(active) = delivery.as_ref()
                && active.generation == segment.generation
                && active
                    .sentences
                    .get(active.played + confirmed)
                    .is_some_and(|sentence| sentence == &segment.text)
                && !matches.iter().any(|(job, _)| job == &active.job)
            {
                matches.push((active.job.clone(), segment.text.clone()));
            }
            matches
        };
        let (result_jobs, result_prefixes): (Vec<_>, Vec<_>) = result_matches.into_iter().unzip();
        let result = match segment.source_id.as_deref() {
            Some(source_id) if segment.failure_notice => {
                memory
                    .append_failure_notice(segment.memory_epoch, source_id, &segment.text)
                    .await
            }
            Some(source_id) if !result_jobs.is_empty() => {
                memory
                    .append_result_segment(
                        segment.memory_epoch,
                        source_id,
                        &segment.text,
                        &result_jobs,
                        &result_prefixes,
                    )
                    .await
            }
            Some(source_id) => {
                memory
                    .append_segment(segment.memory_epoch, source_id, &segment.text)
                    .await
            }
            None => Ok(()),
        };
        if let Err(error) = result {
            tracing::error!(%error, "片段记录保存失败");
            saved = false;
            break;
        }
        notice_played |= segment.failure_notice;
        let progress = account_result_segments(memory, jobs, turns, segment).await;
        if progress != HeardProgress::Settled {
            // The queued sentence remains unconfirmed until its
            // memory record and all owed results agree.
            pending_heard.retain(|pending| {
                pending.segment.id != segment.id || pending.segment.generation != segment.generation
            });
            pending_heard.push(PendingHeard {
                segment: segment.clone(),
                after_clear: false,
                memory_kept: true,
            });
            owed_unresolved = true;
            break;
        }
        pending_heard.retain(|pending| {
            pending.segment.id != segment.id || pending.segment.generation != segment.generation
        });
        segments.pop_front();
        confirmed += 1;
    }
    if let Some(active) = delivery.as_mut()
        && active.generation == current
        && !jobs.is_invalid(&active.job)
    {
        active.played += confirmed;
    }
    PlayedSegments {
        saved,
        notice_played,
        owed_unresolved,
    }
}

async fn retry_heard_segments(
    memory: &Arc<memory::MemoryStore>,
    jobs: &jobs::JobStore,
    turns: &TurnSlot,
    pending_heard: &mut Vec<PendingHeard>,
    segments: &mut std::collections::VecDeque<UnackedSegment>,
    delivery: &mut Option<ActiveDelivery>,
) {
    let retrying = std::mem::take(pending_heard);
    for mut pending in retrying {
        if pending.segment.memory_epoch != memory.epoch()
            || !turns
                .deliveries_of(pending.segment.generation)
                .iter()
                .any(|job| !jobs.is_invalid(job))
        {
            continue;
        }
        let at_front = segments.front().is_some_and(|segment| {
            segment.id == pending.segment.id && segment.generation == pending.segment.generation
        });
        if pending.after_clear || !at_front {
            // The socket already read this confirmation. Once 打断 removes its
            // segment, save it against the interrupted source and reconcile
            // the original turn's Jobs, never the new generation's queue.
            if !pending.memory_kept {
                let Some(source_id) = pending.segment.source_id.as_deref() else {
                    continue;
                };
                let reported: Vec<String> = turns
                    .deliveries_of(pending.segment.generation)
                    .into_iter()
                    .filter(|job| {
                        jobs.preview_heard_tail(job, &pending.segment.text)
                            .is_some()
                    })
                    .collect();
                let prefixes: Vec<String> = reported
                    .iter()
                    .map(|job| {
                        jobs.preview_heard_prefix(job, &pending.segment.text)
                            .unwrap_or_else(|| pending.segment.text.clone())
                    })
                    .collect();
                if reported.is_empty() {
                    let still_claimed = turns
                        .deliveries_of(pending.segment.generation)
                        .iter()
                        .any(|job| !jobs.is_invalid(job));
                    if pending.segment.memory_epoch == memory.epoch() && still_claimed {
                        // A live claim whose current tail no longer matches is
                        // unresolved, not proof that the played was irrelevant.
                        pending_heard.push(pending);
                    }
                    continue;
                }
                if memory
                    .append_heard_segment(
                        pending.segment.memory_epoch,
                        source_id,
                        &pending.segment.text,
                        &reported,
                        &prefixes,
                    )
                    .await
                    .is_err()
                {
                    if pending.segment.memory_epoch == memory.epoch()
                        && reported.iter().any(|job| !jobs.is_invalid(job))
                    {
                        pending_heard.push(pending);
                    }
                    continue;
                }
                pending.memory_kept = true;
            }
            pending.after_clear = true;
            match account_result_segments(memory, jobs, turns, &pending.segment).await {
                HeardProgress::Settled => {
                    if let Some(active) = delivery.as_mut()
                        && active.generation == pending.segment.generation
                        && !jobs.is_invalid(&active.job)
                        && let Some(index) = active.newly_heard(pending.segment.id)
                    {
                        active.played = index + 1;
                    }
                }
                HeardProgress::Pending => pending_heard.push(pending),
            }
            continue;
        }
        if !pending.memory_kept {
            // The memory append did not persist. Replay the exact confirmation
            // before narrowing the Job tail; a failed memory write keeps it pending.
            let result = record_played_segments(
                memory,
                jobs,
                turns,
                segments,
                pending_heard,
                delivery,
                pending.segment.id,
                pending.segment.generation,
            )
            .await;
            if !result.saved && pending.segment.memory_epoch == memory.epoch() {
                pending_heard.push(pending);
            }
            continue;
        }
        match account_result_segments(memory, jobs, turns, &pending.segment).await {
            HeardProgress::Pending => pending_heard.push(pending),
            HeardProgress::Settled if at_front => {
                segments.pop_front();
                if let Some(active) = delivery.as_mut()
                    && active.generation == pending.segment.generation
                    && !jobs.is_invalid(&active.job)
                {
                    active.played += 1;
                }
            }
            HeardProgress::Settled => {}
        }
    }
}

/// Consume a final played only after every sentence it covered has been
/// reconciled. Both the socket path and the retry path use this same commit.
async fn finish_confirmed_playback(
    memory: &Arc<memory::MemoryStore>,
    stores: &Stores,
    turns: &TurnSlot,
    gate: &TurnGate,
    unacked: &mut Option<Unacked>,
    segments: &std::collections::VecDeque<UnackedSegment>,
    pending_heard: &[PendingHeard],
    final_played: &mut Option<(u64, u64)>,
    interrupted: &mut Vec<UnackedSegment>,
    delivery: &mut Option<ActiveDelivery>,
    connection: connections::ConnectionId,
) -> bool {
    let Some((id, generation)) = *final_played else {
        return false;
    };
    if gate.generation() != generation || !gate.interruptible() {
        *final_played = None;
        return false;
    }
    if unacked
        .as_ref()
        .is_none_or(|waiting| waiting.id != id || waiting.generation != generation)
        || pending_heard
            .iter()
            .any(|pending| pending.segment.generation == generation && pending.segment.id <= id)
        || segments
            .iter()
            .any(|segment| segment.generation == generation && segment.id <= id)
    {
        return false;
    }
    *final_played = None;
    interrupted.clear();
    let waiting = unacked.take().expect("应答");
    gate.end_turn(generation);
    tracing::info!(id, "播放完成");
    let pending = waiting.pending;
    let committed = match memory
        .commit_playback_at(
            pending.memory_epoch,
            pending.source_id,
            pending.turn,
            pending.texts,
        )
        .await
    {
        Ok(()) => true,
        Err(error) => {
            tracing::error!(%error, "播放记录或文本提交失败");
            false
        }
    };
    if committed
        && pending.memory_epoch == memory.epoch()
        && let Err(error) = stores.tasks.commit(pending.tasks)
    {
        tracing::error!(%error, "定时任务变更未提交");
    }
    for job in turns.take_deliveries(generation) {
        stores.jobs.settle_claimed_delivery(&job);
    }
    if delivery.as_ref().is_some_and(|active| {
        active.generation == generation && !stores.jobs.is_invalid(&active.job)
    }) && let Some(active) = delivery.take()
    {
        stores.jobs.finish_delivery(&active.job);
        stores.connections.end_delivery(connection);
    }
    true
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
    let pipeline = build_pipeline(
        doubles,
        &stores,
        down_tx,
        user_tx,
        Arc::clone(&gate),
        Arc::clone(&turns),
        options,
    );
    let task = PipelineTask::new(pipeline, pipeline_params(), vec![]);
    let queue = task.queue_sender();
    let pipe_cancel = task.cancel_token();
    let pipe = tokio::spawn(async move {
        if let Err(err) = task.run().await {
            tracing::error!(%err, "voice pipeline");
        }
    });
    // A session can be aborted by the owning JoinSet before reaching its tail.
    struct PipelineGuard(tokio::task::AbortHandle);
    impl Drop for PipelineGuard {
        fn drop(&mut self) {
            self.0.abort();
        }
    }
    let _pipeline_guard = PipelineGuard(pipe.abort_handle());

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
    let mut unacked: Option<Unacked> = None;
    let mut segments = std::collections::VecDeque::<UnackedSegment>::new();
    let mut failure_playback: Option<FailurePlayback> = None;
    // A finished 独立任务's answer this 连接 is speaking right now.
    let mut delivery: Option<ActiveDelivery> = None;
    // 记忆 could not name a delivery reply; this 连接 tries again after a
    // short wait rather than retiring while it is still open.
    let mut delivery_retry_at: Option<tokio::time::Instant> = None;
    let mut finished_jobs = stores.jobs.delivery_ready();
    // The generation the client has been told to clear. A newer one must not
    // send PCM before its `clear`, even if the wake is still queued.
    let mut cleared = gate.generation();
    // Results a voice 应答 read but the client never confirmed.
    let mut unsaid: Option<UnsaidDelivery> = None;
    // Announced 应答片段 of the turn 打断 just stopped. A `played` already on the
    // wire still names them, so they stay readable after playback was cleared.
    let mut interrupted: Vec<UnackedSegment> = Vec::new();
    // Confirmations whose sentence is in 记忆 but whose owed text could not be
    // narrowed. They are retried once the job file can be written; until then
    // the full answer is withheld.
    let mut pending_heard: Vec<PendingHeard> = Vec::new();
    // A final audio_end confirmation may be waiting on a Job progress write.
    let mut final_played: Option<(u64, u64)> = None;
    let mut heard_retry_at: Option<tokio::time::Instant> = None;
    loop {
        if !pending_heard.is_empty()
            && stores.jobs.confirmation_retry_ready()
            && heard_retry_at.is_none_or(|at| tokio::time::Instant::now() >= at)
        {
            retry_heard_segments(
                &memory,
                &stores.jobs,
                &turns,
                &mut pending_heard,
                &mut segments,
                &mut delivery,
            )
            .await;
            if let Some((id, generation)) = final_played
                && pending_heard.is_empty()
                && generation == gate.generation()
            {
                let outcome = record_played_segments(
                    &memory,
                    &stores.jobs,
                    &turns,
                    &mut segments,
                    &mut pending_heard,
                    &mut delivery,
                    id,
                    generation,
                )
                .await;
                if !outcome.saved {
                    final_played = None;
                    if let Some(source_id) = turns.source(generation)
                        && let Err(error) =
                            memory.finish_source(&source_id, SourceState::Failed).await
                    {
                        tracing::error!(%error, "失败状态保存失败");
                    }
                    for job in turns.take_deliveries(generation) {
                        stores.jobs.unclaim_delivery(&job);
                    }
                    gate.fail(generation);
                } else if finish_confirmed_playback(
                    &memory,
                    &stores,
                    &turns,
                    &gate,
                    &mut unacked,
                    &segments,
                    &pending_heard,
                    &mut final_played,
                    &mut interrupted,
                    &mut delivery,
                    connection,
                )
                .await
                {
                    if bot_playback {
                        bot_playback = false;
                        stores.connections.end_playback(connection);
                        let _ = queue.send(Frame::BotStoppedSpeaking);
                    }
                }
            }
            if !pending_heard.is_empty() {
                // The confirmation did not settle. Wait for the next wake
                // instead of applying it again on every poll, including while
                // a withheld answer still keeps the store stopped.
                heard_retry_at =
                    Some(tokio::time::Instant::now() + std::time::Duration::from_millis(200));
            }
        }
        // 打断 hands back only what the user did not confirm. A confirmation the
        // client had already put on the wire may arrive after `clear`, so the
        // interrupted 应答 stays claimed until the turn 打断 started has begun
        // and ended, and that confirmation has had its chance to name a heard
        // sentence.
        if let Some(active) = delivery.as_mut()
            && active.interrupted
            && !active.new_turn_seen
            && (gate.generation() != active.interrupted_generation || !gate.is_idle())
        {
            active.new_turn_seen = true;
        }
        let settle_interrupted = delivery
            .as_ref()
            .is_some_and(|active| active.interrupted && active.new_turn_seen)
            && unacked.is_none()
            && failure_playback.is_none()
            && !bot_playback
            && segments.is_empty()
            && pending_heard.iter().all(|pending| {
                delivery
                    .as_ref()
                    .is_none_or(|active| pending.segment.generation != active.generation)
            })
            && gate.is_idle();
        if settle_interrupted && let Some(active) = delivery.take() {
            stores
                .jobs
                .release_delivery(&active.job, &active.remaining());
            stores.connections.end_delivery(connection);
        }
        // 遗忘 invalidates a result this 连接 was already saying. The turn is
        // cancelled here, before another sentence can be synthesized, and a
        // played ack for the dropped audio cannot put the text back.
        if delivery
            .as_ref()
            .is_some_and(|active| stores.jobs.is_invalid(&active.job))
        {
            let active = delivery.take().expect("forgotten delivery");
            gate.fail(active.generation);
            unacked = None;
            final_played = None;
            segments.clear();
            failure_playback = None;
            if bot_playback {
                bot_playback = false;
                stores.connections.end_playback(connection);
            }
            stores.jobs.release_delivery(&active.job, "");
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
        // A 应答 that read a finished result and was stopped before the client
        // confirmed it gives the answer back once the turn that stopped it has
        // ended, so a later ordinary 应答 says it instead of talking over the user.
        if let Some(entry) = unsaid.as_mut()
            && !entry.turn_seen
            && (gate.generation() != entry.since || !gate.is_idle())
        {
            entry.turn_seen = true;
        }
        let release_unsaid = unsaid.as_ref().is_some_and(|entry| {
            entry.turn_seen
                && gate.is_idle()
                && unacked.is_none()
                && failure_playback.is_none()
                && !bot_playback
                && segments.is_empty()
                && pending_heard
                    .iter()
                    .all(|pending| pending.segment.generation >= entry.since)
        });
        if release_unsaid {
            let entry = unsaid.take().expect("未确认的结果");
            for job in turns.take_deliveries_older_than(entry.since) {
                stores.jobs.unclaim_delivery(&job);
            }
        }
        // A finished job result is said as an ordinary 应答 once nothing else is
        // in flight, so it never talks over the user or joins an older reply.
        // 连接 arbitration picks the newest 连接 that has shown the user, so two
        // clients cannot say the same result at once.
        if delivery.is_none()
            && delivery_retry_at.is_none()
            && unacked.is_none()
            && failure_playback.is_none()
            && !bot_playback
            && segments.is_empty()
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
                    let sentences = processors::delivery_sentences(&claim.remaining);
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
                            stores.jobs.release_delivery(&claim.job, &claim.remaining);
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
                                    stores.jobs.release_delivery(&claim.job, &claim.remaining);
                                    stores.connections.end_delivery(connection);
                                    continue;
                                }
                                if !turns.claim_delivery(generation, &claim.job) {
                                    // Track this result alongside ordinary reply claims so a
                                    // played segment can reconcile its Job progress.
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
                                    stores.jobs.release_delivery(&claim.job, &claim.remaining);
                                    stores.connections.end_delivery(connection);
                                    continue;
                                }
                                tracing::info!(job = %claim.job, "交付独立任务结果");
                                for sentence in &sentences {
                                    let _ =
                                        queue.send(processors::delivery_text(generation, sentence));
                                }
                                let _ = queue
                                    .send(processors::delivery_end(generation, sentences.join("")));
                                delivery = Some(ActiveDelivery {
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
                                stores.jobs.release_delivery(&claim.job, &claim.remaining);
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
            _ = tokio::time::sleep_until(heard_retry_at.unwrap_or_else(tokio::time::Instant::now)), if heard_retry_at.is_some() => {
                heard_retry_at = None;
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
                    segments.push_back(segment);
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
                // still names a sentence of this 应答, so it is kept before the
                // tail is given back. A confirmation that has not reached the
                // buffer yet is a different arrival: keeping this 应答 claimed
                // until the next read is its chance, and one that never arrives
                // cannot hold the tail forever.
                let remote_cancel = stores.connections.take_remote_cancel(connection);
                // A finished-result delivery and a foreground reply both leave
                // `played` in this read buffer. Either one names a sentence the
                // user already heard, so it is kept before the tail is judged.
                let already_read = if remote_cancel && (delivery.is_some() || !segments.is_empty())
                {
                    played_already_read(&mut held, &mut read)
                } else {
                    Vec::new()
                };
                cleared = gate.generation();
                unacked = None;
                final_played = None;
                // What this 应答 already announced can still be named by a
                // confirmation the client had on the wire; the delivery's own
                // 应答片段 are handled with it below.
                let delivery_generation = delivery.as_ref().map(|active| active.generation);
                // One `played` confirms every announced 应答片段 up to that id,
                // the same rule as a live confirmation. A later id therefore
                // keeps its preface too.
                let heard_through = already_read.iter().copied().max();
                let mut kept_buffered: Vec<UnackedSegment> = Vec::new();
                interrupted = segments
                    .drain(..)
                    .filter(|segment| {
                        if Some(segment.generation) == delivery_generation {
                            return false;
                        }
                        if remote_cancel
                            && !segment.failure_notice
                            && heard_through.is_some_and(|heard| segment.id <= heard)
                        {
                            kept_buffered.push(segment.clone());
                            return false;
                        }
                        true
                    })
                    .collect();
                failure_playback = None;
                if remote_cancel {
                    for segment in kept_buffered
                        .iter()
                        .filter(|segment| !segment.failure_notice)
                    {
                        // A result sentence uses the same confirmation as one
                        // that arrives after `clear`: 记忆 keeps it, and a job
                        // write that cannot narrow the tail stays pending for
                        // the ordinary retry instead of being dropped here.
                        match record_heard_result_segment(
                            &memory,
                            &stores.jobs,
                            &turns,
                            segment,
                        )
                        .await
                        {
                            HeardRecord::Unrelated => {
                                let Some(source_id) = segment.source_id.as_deref() else {
                                    continue;
                                };
                                if let Err(error) = memory
                                    .append_segment(
                                        segment.memory_epoch,
                                        source_id,
                                        &segment.text,
                                    )
                                    .await
                                {
                                    tracing::error!(%error, "远端打断时已读到的播放确认保存失败");
                                }
                            }
                            HeardRecord::Accounted => {}
                            HeardRecord::Kept => pending_heard.push(PendingHeard {
                                segment: segment.clone(),
                                after_clear: true,
                                memory_kept: true,
                            }),
                        }
                    }
                }
                if let Some(active) = delivery.as_mut() {
                    // 打断 stops this 应答, not the job. What nobody confirmed is
                    // still owed; a confirmed sentence is not said again. The
                    // remaining tail is settled after the turn this 打断 starts
                    // has begun, so a confirmation already on the wire is read
                    // first.
                    active.interrupted = true;
                    active.interrupted_generation = gate.generation();
                    active.new_turn_seen = remote_cancel || !gate.is_idle();
                    for id in already_read {
                        if let Some(index) = active.newly_heard(id)
                            && keep_heard(&memory, &stores.jobs, active, index).await
                        {
                            tracing::info!(?peer, id, "远端打断时已读到的播放确认仍算已听到");
                        }
                    }
                }
                turns.cancel_older_than(cleared);
                // A result this 应答 read is not owed as an extra answer: 打断
                // stopped the reply, so it goes back for a later ordinary 应答.
                // A remote 打断 has no following turn on this 连接, so the claim
                // is ready to release at the next idle check. A local 打断 waits
                // until the turn it started has been seen.
                unsay(
                    &mut unsaid,
                    &turns,
                    cleared,
                    gate.is_idle() && !remote_cancel,
                );
                if let Some(id) = turns.take_source_older_than(cleared)
                    && let Err(error) = memory.finish_source(&id, SourceState::Interrupted).await {
                    tracing::error!(%error, "打断状态保存失败");
                }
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
                            let current = gate.generation();
                            let final_match = unacked.as_ref().is_some_and(|waiting| waiting.id == id && waiting.generation == current);
                            let segment_match = segments.iter().any(|segment| segment.id == id && segment.generation == current);
                            if !final_match && !segment_match {
                                // A confirmation already readable when 打断 cleared
                                // playback still names what the user heard in the
                                // interrupted 应答: record those 应答片段 and account
                                // the finished result they report.
                                let Some(heard) = take_interrupted_confirmation(
                                    &mut interrupted,
                                    &pending_heard,
                                    id,
                                ) else {
                                    tracing::info!(?peer, id, "忽略已等待重试的播放确认");
                                    continue;
                                };
                                let mut said_result = false;
                                let mut kept_confirmation = false;
                                for segment in &heard {
                                    match record_heard_result_segment(
                                        &memory,
                                        &stores.jobs,
                                        &turns,
                                        segment,
                                    )
                                    .await
                                    {
                                        HeardRecord::Accounted => said_result = true,
                                        HeardRecord::Kept => {
                                            said_result = true;
                                            kept_confirmation = true;
                                            pending_heard.push(PendingHeard {
                                                segment: segment.clone(),
                                                after_clear: true,
                                                memory_kept: true,
                                            });
                                        }
                                        HeardRecord::Unrelated => {}
                                    }
                                }
                                if kept_confirmation {
                                    for segment in heard.into_iter().filter(|segment| {
                                        !pending_heard.iter().any(|pending| {
                                            pending.segment.id == segment.id
                                                && pending.segment.generation == segment.generation
                                        })
                                    }) {
                                        interrupted.push(segment);
                                    }
                                }
                                if said_result {
                                    tracing::info!(?peer, id, "打断前后的播放确认仍算已听到");
                                    continue;
                                }
                                // A confirmation already readable when 打断 cleared
                                // playback still names a sentence the user heard.
                                // Whether this loop applied the 打断 before or after
                                // reading it, the 应答片段 counts before the tail goes
                                // back, and the interrupted 应答 keeps it.
                                if let Some(active) = delivery.as_mut()
                                    && current != active.generation
                                    && !stores.jobs.is_invalid(&active.job)
                                {
                                    if pending_heard.iter().any(|pending| {
                                        pending.segment.generation == active.generation
                                            && pending.segment.id == id
                                    }) {
                                        tracing::info!(?peer, id, "打断后的播放确认已交给重试");
                                        continue;
                                    }
                                    if let Some(index) = active.newly_heard(id) {
                                        if keep_heard(&memory, &stores.jobs, active, index).await {
                                            tracing::info!(?peer, id, "打断前后的播放确认仍算已听到");
                                        }
                                        // The stale copy can never be counted by the
                                        // live path; drop it so it does not stand in
                                        // front of a later 应答片段.
                                        segments.retain(|segment| {
                                            !(segment.id <= id && segment.generation != current)
                                        });
                                        continue;
                                    }
                                }
                                tracing::info!(?peer, id, "忽略过期或重复的播放确认");
                                continue;
                            }
                            let final_active_claims = if final_match
                                && delivery
                                    .as_ref()
                                    .is_some_and(|active| active.generation == current)
                                && pending_heard
                                    .iter()
                                    .all(|pending| pending.segment.generation != current)
                            {
                                // A completed active Job reply commits its heard segments
                                // as one final fact; failed Job-file progress is reconciled
                                // from that committed source after restart.
                                turns.take_deliveries(current)
                            } else {
                                Vec::new()
                            };
                            let PlayedSegments { saved, notice_played, owed_unresolved } = record_played_segments(
                                &memory, &stores.jobs, &turns, &mut segments, &mut pending_heard,
                                &mut delivery, id, current,
                            ).await;
                            for job in final_active_claims {
                                let _ = turns.claim_delivery(current, &job);
                            }
                            if final_match {
                                final_played = Some((id, current));
                            }
                            if owed_unresolved {
                                // The 应答 is still speaking this result. Settling
                                // it here would both finish the turn and leave
                                // the full answer free to be said again.
                                continue;
                            }
                            if !saved {
                                final_played = None;
                                if let Some(source_id) = turns.source(current)
                                    && let Err(error) = memory.finish_source(&source_id, SourceState::Failed).await {
                                    tracing::error!(%error, "失败状态保存失败");
                                }
                                // A failed 应答 said nothing it can own: the results
                                // it read are owed again.
                                for job in turns.take_deliveries(current) {
                                    stores.jobs.unclaim_delivery(&job);
                                }
                                gate.fail(current);
                                continue;
                            }
                            if final_match {
                                if finish_confirmed_playback(
                                    &memory, &stores, &turns, &gate, &mut unacked, &segments,
                                    &pending_heard, &mut final_played, &mut interrupted, &mut delivery, connection,
                                ).await && bot_playback {
                                    bot_playback = false;
                                    stores.connections.end_playback(connection);
                                    let _ = queue.send(Frame::BotStoppedSpeaking);
                                }
                            }
                            if notice_played {
                                gate.end_turn(current);
                                if bot_playback {
                                    bot_playback = false;
                                    stores.connections.end_playback(connection);
                                    let _ = queue.send(Frame::BotStoppedSpeaking);
                                }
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
                        if generation != cleared && (bot_playback || unacked.is_some()) {
                            unacked = None;
                            final_played = None;
                            segments.clear();
                            turns.cancel_older_than(generation);
                            unsay(&mut unsaid, &turns, generation, gate.is_idle());
                            if let Some(id) = turns.take_source_older_than(generation)
                                && let Err(error) = memory.finish_source(&id, SourceState::Interrupted).await {
                                tracing::error!(%error, "打断状态保存失败");
                            }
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
                        segments.push_back(UnackedSegment { id: next_id, generation, source_id: Some(source_id), memory_epoch, text, failure_notice: false });
                        if write.send(Message::Text(protocol::segment_end_text(next_id).into())).await.is_err() { break; }
                        if let Some(active) = delivery.as_mut()
                            && active.generation == generation {
                            active.announced.push(next_id);
                        }
                    }
                    Some(processors::DownlinkMessage::FailureNotice { generation, pcm, text, source_id, memory_epoch }) => {
                        if generation != gate.generation() || pcm.is_empty() { continue; }
                        // Consume the failure cancel here too: select may deliver the notice before its clear wake.
                        cancel_rx.borrow_and_update();
                        if generation != gate.generation() { continue; }
                        if cleared != generation {
                            unacked = None;
                            final_played = None;
                            segments.clear();
                            turns.cancel_older_than(generation);
                            unsay(&mut unsaid, &turns, generation, gate.is_idle());
                            if let Some(id) = turns.take_source_older_than(generation)
                                && let Err(error) = memory.finish_source(&id, SourceState::Interrupted).await {
                                tracing::error!(%error, "打断状态保存失败");
                            }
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
                        unacked = Some(Unacked { id, generation, pending });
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
                        if delivery.as_ref().is_some_and(|active| active.generation == generation)
                            && let Some(active) = delivery.take()
                        {
                            // A result that could not be spoken is still owed, and
                            // still answerable through `jobs get`.
                            stores.jobs.release_delivery(&active.job, &active.remaining());
                            stores.connections.end_delivery(connection);
                        }
                        // A result this failed 应答 read is owed again; nobody is
                        // speaking, so the idle 连接 may say it in a later 应答.
                        for job in turns.take_deliveries_older_than(generation) {
                            stores.jobs.unclaim_delivery(&job);
                        }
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

    gate.cancel();
    turns.cancel_older_than(u64::MAX);
    tracing::info!(?peer, "会话结束");
    if let Some(active) = delivery.take() {
        // The connection went away mid-answer. Only what nobody heard is owed,
        // and the next suitable 连接 may say it.
        stores
            .jobs
            .release_delivery(&active.job, &active.remaining());
        stores.connections.end_delivery(connection);
    }
    for job in turns.take_deliveries_older_than(u64::MAX) {
        // Nobody is left to hear this 应答; the result is owed to the next one.
        stores.jobs.unclaim_delivery(&job);
    }
    pipe_cancel.cancel();
    pipe.abort();
    let _ = pipe.await;
    if let Some(id) = turns.take_source_older_than(u64::MAX)
        && let Err(error) = memory.finish_source(&id, SourceState::Disconnected).await
    {
        tracing::error!(%error, "断线状态保存失败");
    }
}

#[cfg(test)]
mod delivery_stop_tests {
    use std::sync::Arc;

    use serde_json::json;

    use super::jobs::{JOB_SAVE_HOOK_TEST as JOB_HOOK_TEST, JobStore};
    use super::memory::{MEMORY_SAVE_HOOK_TEST as MEMORY_HOOK_TEST, MemoryStore};
    use super::tasks::system_now;

    fn noop_summary() -> super::BoxFuture<Result<String, String>> {
        Box::pin(async { Ok(String::new()) })
    }

    /// One confirmation said the first sentence of two finished answers. The
    /// first progress write landed and the second did not; putting the first
    /// sentence back also failed, so both answers are withheld and the store is
    /// stopped. The later successful write of one of those answers must not make
    /// the other answer sayable again, and must not drop the stop while that
    /// other answer is still withheld.
    #[tokio::test]
    async fn a_withheld_jobs_own_write_does_not_release_another_withheld_answer() {
        let dir = std::env::temp_dir().join(format!(
            "ursa-delivery-stop-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let jobs = JobStore::open(
            &dir,
            Arc::clone(&clock),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        let memory = Arc::new(
            MemoryStore::open(&dir, Arc::new(|_, _, _, _| noop_summary()), clock).unwrap(),
        );
        let epoch = memory.epoch();
        let source = memory.record_delivery("job-1").await.unwrap();
        // The source can name one job. The confirmation attributed it to both
        // answers in turn; what matters here is that both sentences are durable
        // and both owed texts are withheld.
        memory
            .attach_source_job(epoch, &source, "job-2")
            .await
            .unwrap();

        // `start` spends ids from the file. Plant the two owed answers directly
        // so the test names the jobs the confirmation accounted for.
        drop(jobs);
        {
            let persisted = std::fs::read_to_string(dir.join("jobs.json")).unwrap();
            let mut doc: serde_json::Value = serde_json::from_str(&persisted).unwrap();
            doc["next_id"] = json!(2);
            doc["jobs"] = json!([
                {
                    "id": "job-1",
                    "goal": "查甲",
                    "status": "succeeded",
                    "created_at": 1,
                    "started_at": 1,
                    "finished_at": 2,
                    "result": "查到了甲。甲的后半还在。",
                    "error": null,
                    "replaces": null,
                    "replaced_by": null
                },
                {
                    "id": "job-2",
                    "goal": "查乙",
                    "status": "succeeded",
                    "created_at": 1,
                    "started_at": 1,
                    "finished_at": 2,
                    "result": "查到了乙。乙的后半还在。",
                    "error": null,
                    "replaces": null,
                    "replaced_by": null
                }
            ]);
            doc["deliveries"] = json!([
                {"job": "job-1", "remaining": "查到了甲。甲的后半还在。"},
                {"job": "job-2", "remaining": "查到了乙。乙的后半还在。"}
            ]);
            std::fs::write(
                dir.join("jobs.json"),
                serde_json::to_vec_pretty(&doc).unwrap(),
            )
            .unwrap();
        }
        let jobs = JobStore::open(
            &dir,
            Arc::new(system_now),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();

        // job-1's progress is the one that landed before the file broke.
        assert!(jobs.update_delivery_remaining("job-1", "甲的后半还在。"));
        // The file then refuses the rest of this confirmation: job-2 cannot
        // shrink, and the sentence already taken off job-1 cannot be put back.
        let blocked = dir.join("jobs.json.tmp");
        std::fs::create_dir(&blocked).unwrap();
        assert!(!jobs.update_delivery_remaining("job-2", "乙的后半还在。"));
        assert!(!jobs.restore_heard_prefix("job-1", "查到了甲。"));
        // Both answers stay in 记忆 and neither may be handed out in full.
        jobs.withhold_delivery("job-1");
        jobs.withhold_delivery("job-2");
        assert!(!jobs.delivery_writable());
        assert!(jobs.claim_delivery().is_none());

        // A job this confirmation did not withhold cannot write while stopped,
        // so an unrelated success is not what clears the stop. Only a withheld
        // job's own later write is admitted, and it is the one under test.
        std::fs::remove_dir(&blocked).unwrap();
        assert!(
            jobs.update_delivery_remaining("job-2", "乙的后半还在。"),
            "the withheld job whose disk text is catching up to 记忆 may write"
        );

        let persisted: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(
            persisted["deliveries"][0]["remaining"], "甲的后半还在。",
            "job-1's heard prefix stays off the owed text: {persisted}"
        );
        assert_eq!(
            persisted["deliveries"][1]["remaining"], "乙的后半还在。",
            "job-2's own later write keeps only its tail: {persisted}"
        );
        assert!(
            !jobs.delivery_writable(),
            "job-2 agreeing with 记忆 must not lift the stop while job-1 is still withheld"
        );
        assert!(
            jobs.claim_delivery().is_none(),
            "the still-withheld answer must not be said from its shortened disk text"
        );

        // job-2's tail was written, but that success must not release it:
        // only a write that finds the owed text already matching does. Until
        // job-1, still the other withheld answer, matches too, nothing is sayable.
        assert!(!jobs.delivery_writable());
        assert!(jobs.update_delivery_remaining("job-2", "乙的后半还在。"));
        assert!(
            !jobs.delivery_writable(),
            "job-2 matching does not lift the stop while job-1 is still withheld"
        );
        assert!(jobs.claim_delivery().is_none());
        // job-1's disk text is already the tail 记忆 owes after the heard
        // sentence. Finding that match is the last withheld answer catching up.
        assert!(jobs.update_delivery_remaining("job-1", "甲的后半还在。"));
        assert!(
            jobs.delivery_writable(),
            "the stop lifts once the last withheld answer's owed text matches"
        );
        // Both tails are owed again, in the order they were stored. Neither
        // heard sentence is in them.
        let first = jobs.claim_delivery().expect("a caught-up tail may be said");
        assert_eq!(first.job, "job-1");
        assert_eq!(first.remaining, "甲的后半还在。");
        let second = jobs.claim_delivery().expect("the other tail may be said");
        assert_eq!(second.job, "job-2");
        assert_eq!(second.remaining, "乙的后半还在。");

        // A failed write of a withheld answer must not clear the stop either.
        // The text has to differ, so the store actually tries to commit it.
        jobs.withhold_delivery("job-1");
        jobs.withhold_delivery("job-2");
        let blocked = dir.join("jobs.json.tmp");
        std::fs::create_dir(&blocked).unwrap();
        assert!(!jobs.update_delivery_remaining("job-1", "甲的后半还在。再补一句。"));
        assert!(
            !jobs.delivery_writable(),
            "a failed withheld write keeps the stop"
        );
        let persisted: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(
            persisted["deliveries"][0]["remaining"], "甲的后半还在。",
            "the failed write leaves the owed text where it was: {persisted}"
        );
        std::fs::remove_dir(&blocked).unwrap();

        std::fs::remove_dir_all(&dir).ok();
    }

    /// The same confirmation accounts for two jobs. The first progress write
    /// lands, the file then breaks, and putting that prefix back fails. The
    /// heard sentence must stay in 记忆: the second job is withheld with the
    /// first instead of the confirmation taking the sentence back once the
    /// first job can no longer be restored.
    #[tokio::test]
    async fn a_partial_rollback_keeps_the_heard_sentence_for_every_withheld_job() {
        let _hook_guard = JOB_HOOK_TEST.lock().unwrap();
        let dir = std::env::temp_dir().join(format!(
            "ursa-partial-rollback-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let jobs = JobStore::open(
            &dir,
            Arc::clone(&clock),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                Arc::new(|_, _, _, _| noop_summary()),
                Arc::clone(&clock),
            )
            .unwrap(),
        );
        drop(jobs);
        let doc = json!({
            "next_id": 2,
            "jobs": [
                {
                    "id": "job-1",
                    "goal": "查甲",
                    "status": "succeeded",
                    "created_at": 1,
                    "started_at": 1,
                    "finished_at": 2,
                    "result": "查到了。甲的后半还在。",
                    "error": null,
                    "replaces": null,
                    "replaced_by": null
                },
                {
                    "id": "job-2",
                    "goal": "查乙",
                    "status": "succeeded",
                    "created_at": 1,
                    "started_at": 1,
                    "finished_at": 2,
                    "result": "查到了。乙的后半还在。",
                    "error": null,
                    "replaces": null,
                    "replaced_by": null
                }
            ],
            "deliveries": [
                {"job": "job-1", "remaining": "查到了。甲的后半还在。"},
                {"job": "job-2", "remaining": "查到了。乙的后半还在。"}
            ]
        });
        std::fs::write(
            dir.join("jobs.json"),
            serde_json::to_vec_pretty(&doc).unwrap(),
        )
        .unwrap();
        let jobs = JobStore::open(&dir, clock, super::execution::ExecutionSlots::new()).unwrap();
        let turns = super::TurnSlot::new();
        turns.begin(
            1,
            String::new(),
            String::new(),
            Default::default(),
            memory.epoch(),
        );
        let source = memory.record_delivery("job-1").await.unwrap();
        memory
            .finish_source(&source, super::memory::SourceState::Interrupted)
            .await
            .unwrap();
        assert!(turns.claim_delivery(1, "job-1"));
        assert!(turns.claim_delivery(1, "job-2"));
        turns.set_source(1, source.clone());

        // The first progress write of this confirmation commits. The hook
        // then occupies the temp file, so the second job and the undo of the
        // first both fail inside the same confirmation.
        let blocked = dir.join("jobs.json.tmp");
        let saves = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let saves_for_hook = Arc::clone(&saves);
        let jobs_path = dir.join("jobs.json");
        super::jobs::set_after_job_save(Some(Arc::new(move |path: &std::path::Path| {
            if path == jobs_path
                && saves_for_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0
            {
                let _ = std::fs::create_dir(path.with_extension("json.tmp"));
            }
        })));

        let segment = super::UnackedSegment {
            id: 1,
            generation: 1,
            source_id: Some(source.clone()),
            memory_epoch: memory.epoch(),
            text: "查到了。".into(),
            failure_notice: false,
        };
        let record = super::record_heard_result_segment(&memory, &jobs, &turns, &segment).await;
        super::jobs::set_after_job_save(None);
        let persisted = std::fs::read_to_string(dir.join("jobs.json")).unwrap_or_default();
        let recorded = std::fs::read_to_string(dir.join("memory.json")).unwrap_or_default();
        assert!(
            matches!(record, super::HeardRecord::Kept),
            "the confirmation stays pending while a withheld prefix is unrestored: saves={} jobs={persisted} memory={recorded}",
            saves.load(std::sync::atomic::Ordering::SeqCst)
        );
        let recorded: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("memory.json")).unwrap())
                .unwrap();
        let reply = recorded["sources"][0]["reply"].as_str().unwrap_or_default();
        assert!(
            reply.contains("查到了。"),
            "the heard sentence stays while job-1's prefix could not be restored: {recorded}"
        );
        assert!(!jobs.delivery_writable());
        assert!(jobs.claim_delivery().is_none());

        // 200 ms later the file is writable again, but job-1 is still withheld.
        // The retry must not run, and must not take the sentence back, until
        // that withheld answer is caught up. Releasing the file and writing
        // only job-2 is the reachable success: it does not lift the stop.
        std::fs::remove_dir(&blocked).unwrap();
        // The kept confirmation is what the 200 ms retry applies. The file can
        // be written, but job-1's prefix is still missing, so the retry must
        // not take the heard sentence back and must not lift the stop after
        // job-2's own tail is saved.
        let retried = super::record_heard_result_segment(&memory, &jobs, &turns, &segment).await;
        let owed_now = std::fs::read_to_string(dir.join("jobs.json")).unwrap_or_default();
        let memory_now = std::fs::read_to_string(dir.join("memory.json")).unwrap_or_default();
        assert!(
            matches!(retried, super::HeardRecord::Kept),
            "the retry stays pending while job-1's prefix is unrestored: kept={} jobs={owed_now} memory={memory_now}",
            matches!(retried, super::HeardRecord::Kept)
        );
        assert!(!jobs.delivery_writable());
        let recorded: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("memory.json")).unwrap())
                .unwrap();
        let reply = recorded["sources"][0]["reply"].as_str().unwrap_or_default();
        assert!(
            reply.contains("查到了。"),
            "the retry does not take the heard sentence back: {recorded}"
        );
        let owed: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(owed["deliveries"][0]["remaining"], "甲的后半还在。");
        assert_eq!(owed["deliveries"][1]["remaining"], "乙的后半还在。");
        assert!(jobs.claim_delivery().is_none());

        // The last withheld answer matches only once its owed text is already
        // the tail. A restart before that still sees the unrestored prefix and
        // does not say the heard sentence again.
        drop(jobs);
        let restarted = JobStore::open(
            &dir,
            Arc::new(system_now),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        restarted.reconcile_deliveries(&memory).await.unwrap();
        let owed: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(
            owed["deliveries"][0]["remaining"], "甲的后半还在。",
            "restart narrows job-1 to the unheard tail: {owed}"
        );
        assert_eq!(owed["deliveries"][1]["remaining"], "乙的后半还在。");
        let claim = restarted
            .claim_delivery()
            .expect("the tail is sayable after restart");
        assert_eq!(claim.remaining, "甲的后半还在。");
        assert!(!claim.remaining.contains("查到了。"));
        drop(restarted);

        // Back in the process that kept the confirmation: the tails are already
        // what 记忆 owes. The retry finds that match, lifts the stop because it
        // was the last withheld answer, and does not take the sentence back.
        let jobs = JobStore::open(
            &dir,
            Arc::new(system_now),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        jobs.withhold_delivery("job-1");
        jobs.withhold_delivery("job-2");
        // Re-stop the store the way the failed undo did. The current tail does
        // not start with the heard sentence, so the undo is a real write; it
        // fails, and the tail on disk is left as the restart narrowed it.
        let blocked = dir.join("jobs.json.tmp");
        std::fs::create_dir(&blocked).unwrap();
        assert!(!jobs.restore_heard_prefix("job-1", "没听到的句子。"));
        std::fs::remove_dir(&blocked).unwrap();
        assert!(!jobs.delivery_writable());
        let settled = super::record_heard_result_segment(&memory, &jobs, &turns, &segment).await;
        let after = std::fs::read_to_string(dir.join("jobs.json")).unwrap_or_default();
        assert!(
            !matches!(settled, super::HeardRecord::Kept),
            "the retry settles once every withheld answer already matches its tail: writable={} withheld1={} jobs={after}",
            jobs.delivery_writable(),
            jobs.delivery_withheld_job("job-1")
        );
        assert!(jobs.delivery_writable());
        assert!(!jobs.delivery_withheld_job("job-1"));
        assert!(!jobs.delivery_withheld_job("job-2"));
        let recorded: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("memory.json")).unwrap())
                .unwrap();
        assert!(
            recorded["sources"][0]["reply"]
                .as_str()
                .unwrap_or_default()
                .contains("查到了。"),
            "settling does not retract the heard sentence: {recorded}"
        );

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn repeated_interrupted_played_leaves_partial_two_job_confirmation_to_retry() {
        let _hook_guard = JOB_HOOK_TEST.lock().unwrap();
        let dir = std::env::temp_dir().join(format!(
            "ursa-interrupted-repeat-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let jobs = Arc::new(
            JobStore::open(
                &dir,
                Arc::clone(&clock),
                super::execution::ExecutionSlots::new(),
            )
            .unwrap(),
        );
        let job1 = jobs.start_for_test("查甲")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let job2 = jobs.start_for_test("查乙")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let job3 = jobs.start_for_test("查丙")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        jobs.finish_for_test(&job1, "查到了。第二句。甲的后半还在。");
        jobs.finish_for_test(&job2, "查到了。第二句。乙的后半还在。");
        jobs.finish_for_test(&job3, "另一个结果。丙的后半还在。");
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                Arc::new(|_, _, _, _| noop_summary()),
                Arc::clone(&clock),
            )
            .unwrap(),
        );
        let source = memory.record_delivery(&job1).await.unwrap();
        memory
            .finish_source(&source, super::memory::SourceState::Interrupted)
            .await
            .unwrap();
        let turns = super::TurnSlot::new();
        turns.begin(
            1,
            String::new(),
            String::new(),
            Default::default(),
            memory.epoch(),
        );
        assert!(turns.claim_delivery(1, &job1));
        assert!(turns.claim_delivery(1, &job2));
        turns.set_source(1, source.clone());

        assert!(turns.claim_delivery(1, &job3));
        let segment = super::UnackedSegment {
            id: 1,
            generation: 1,
            source_id: Some(source.clone()),
            memory_epoch: memory.epoch(),
            text: "查到了。".into(),
            failure_notice: false,
        };
        let second_segment = super::UnackedSegment {
            id: 2,
            generation: 1,
            source_id: Some(source.clone()),
            memory_epoch: memory.epoch(),
            text: "另一个结果。".into(),
            failure_notice: false,
        };
        let mut interrupted = vec![segment.clone()];
        let mut pending_heard = Vec::new();
        let blocked = dir.join("jobs.json.tmp");
        let saves = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let saves_for_hook = Arc::clone(&saves);
        let jobs_path = dir.join("jobs.json");
        super::jobs::set_after_job_save(Some(Arc::new(move |path: &std::path::Path| {
            if path == jobs_path
                && saves_for_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0
            {
                let _ = std::fs::create_dir(path.with_extension("json.tmp"));
            }
        })));

        let heard =
            super::take_interrupted_confirmation(&mut interrupted, &pending_heard, segment.id)
                .expect("the first played is new");
        assert_eq!(heard.len(), 1);
        let mut kept_confirmation = false;
        for heard_segment in &heard {
            if matches!(
                super::record_heard_result_segment(&memory, &jobs, &turns, heard_segment).await,
                super::HeardRecord::Kept
            ) {
                kept_confirmation = true;
                pending_heard.push(super::PendingHeard {
                    segment: heard_segment.clone(),
                    after_clear: true,
                    memory_kept: true,
                });
            }
        }
        if kept_confirmation {
            for heard_segment in heard.into_iter().filter(|heard_segment| {
                !pending_heard.iter().any(|pending| {
                    pending.segment.id == heard_segment.id
                        && pending.segment.generation == heard_segment.generation
                })
            }) {
                interrupted.push(heard_segment);
            }
        }
        super::jobs::set_after_job_save(None);

        assert_eq!(saves.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(interrupted.is_empty());
        assert_eq!(pending_heard.len(), 1);
        assert_eq!(pending_heard[0].segment.id, segment.id);
        assert_eq!(pending_heard[0].segment.generation, segment.generation);
        assert_eq!(
            pending_heard[0].segment.source_id.as_deref(),
            Some(source.as_str())
        );
        assert!(pending_heard[0].after_clear);
        assert!(pending_heard[0].memory_kept);
        assert_eq!(
            turns.deliveries_of(1),
            vec![job1.clone(), job2.clone(), job3.clone()]
        );
        assert!(!jobs.delivery_writable());
        let partial_jobs: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(
            partial_jobs["deliveries"][0]["remaining"],
            "第二句。甲的后半还在。"
        );
        assert_eq!(
            partial_jobs["deliveries"][1]["remaining"],
            "查到了。第二句。乙的后半还在。"
        );
        let memory_before_duplicate = std::fs::read(dir.join("memory.json")).unwrap();
        let jobs_before_duplicate = std::fs::read(dir.join("jobs.json")).unwrap();

        let mut repeated_prefix = vec![segment.clone(), second_segment.clone()];
        assert!(
            super::take_interrupted_confirmation(&mut repeated_prefix, &pending_heard, segment.id,)
                .is_none(),
            "a prefix consisting only of an already-pending confirmation is ignored"
        );
        assert_eq!(repeated_prefix.len(), 1);
        assert_eq!(repeated_prefix[0].id, second_segment.id);

        let other_generation_pending = super::PendingHeard {
            segment: super::UnackedSegment {
                generation: 9,
                ..second_segment.clone()
            },
            after_clear: true,
            memory_kept: true,
        };
        let mut different_generation = vec![second_segment.clone()];
        let heard = super::take_interrupted_confirmation(
            &mut different_generation,
            &[other_generation_pending],
            second_segment.id,
        )
        .expect("a different generation cannot claim the same id");
        assert_eq!(heard.len(), 1);
        assert_eq!(heard[0].generation, second_segment.generation);

        interrupted = vec![segment.clone(), second_segment.clone()];
        std::fs::remove_dir(&blocked).unwrap();
        // The store stopped on the two-job prefix. The independent suffix is
        // withheld too so its valid confirmation can write during recovery.
        jobs.withhold_delivery(&job3);
        let heard = super::take_interrupted_confirmation(
            &mut interrupted,
            &pending_heard,
            second_segment.id,
        )
        .expect("the larger played still owns its unpending suffix");
        assert_eq!(heard.len(), 1, "pending id 1 is filtered from the prefix");
        assert_eq!(heard[0].id, second_segment.id);
        assert!(interrupted.is_empty());
        assert_eq!(pending_heard.len(), 1);
        assert_eq!(pending_heard[0].segment.id, segment.id);
        assert_eq!(
            std::fs::read(dir.join("memory.json")).unwrap(),
            memory_before_duplicate,
            "selecting the played prefix has no memory side effects"
        );
        assert_eq!(
            std::fs::read(dir.join("jobs.json")).unwrap(),
            jobs_before_duplicate
        );

        for heard_segment in &heard {
            match super::record_heard_result_segment(&memory, &jobs, &turns, heard_segment).await {
                super::HeardRecord::Accounted => {}
                super::HeardRecord::Kept => pending_heard.push(super::PendingHeard {
                    segment: heard_segment.clone(),
                    after_clear: true,
                    memory_kept: true,
                }),
                super::HeardRecord::Unrelated => panic!("the unpending suffix is a Job result"),
            }
        }
        assert_eq!(pending_heard.len(), 2);
        assert_eq!(pending_heard[0].segment.id, segment.id);
        assert_eq!(pending_heard[1].segment.id, second_segment.id);
        let memory_after_second_played = std::fs::read(dir.join("memory.json")).unwrap();
        let after_second_played: serde_json::Value =
            serde_json::from_slice(&memory_after_second_played).unwrap();
        let source_segments = after_second_played["sources"][0]["segments"]
            .as_array()
            .unwrap();
        assert_eq!(source_segments.len(), 2);
        assert_eq!(source_segments[0]["text"], "查到了。");
        assert_eq!(source_segments[0]["jobs"], json!([job1, job2]));
        assert_eq!(source_segments[1]["text"], "另一个结果。");
        assert_eq!(source_segments[1]["jobs"], json!([job3]));

        let mut segments = std::collections::VecDeque::new();
        let mut delivery = None;
        super::retry_heard_segments(
            &memory,
            &jobs,
            &turns,
            &mut pending_heard,
            &mut segments,
            &mut delivery,
        )
        .await;
        assert!(pending_heard.is_empty());
        assert!(jobs.delivery_writable());
        assert_eq!(
            std::fs::read(dir.join("memory.json")).unwrap(),
            memory_after_second_played,
            "the grouped retry reconciles both jobs without appending either segment again"
        );

        drop(jobs);
        drop(memory);
        let recovered_memory = Arc::new(
            MemoryStore::open(
                &dir,
                Arc::new(|_, _, _, _| noop_summary()),
                Arc::new(system_now),
            )
            .unwrap(),
        );
        let recovered_jobs = Arc::new(
            JobStore::open(
                &dir,
                Arc::new(system_now),
                super::execution::ExecutionSlots::new(),
            )
            .unwrap(),
        );
        recovered_jobs
            .reconcile_deliveries(&recovered_memory)
            .await
            .unwrap();
        let recorded: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        let heard_segments = recorded["sources"][0]["segments"].as_array().unwrap();
        assert_eq!(heard_segments.len(), 2);
        assert_eq!(heard_segments[0]["text"], "查到了。");
        assert_eq!(heard_segments[0]["jobs"], json!([job1, job2]));
        assert_eq!(
            heard_segments[0]["result_prefixes"],
            json!(["查到了。", "查到了。"])
        );
        assert_eq!(heard_segments[1]["text"], "另一个结果。");
        assert_eq!(heard_segments[1]["jobs"], json!([job3]));
        assert_eq!(
            heard_segments[1]["result_prefixes"],
            json!(["另一个结果。"])
        );
        assert_eq!(recorded["sources"][0]["state"], "interrupted");
        assert_eq!(recorded["sources"][0]["reply"], "查到了。另一个结果。");
        let owed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(owed["deliveries"][0]["remaining"], "第二句。甲的后半还在。");
        assert_eq!(owed["deliveries"][1]["remaining"], "第二句。乙的后半还在。");
        assert_eq!(owed["deliveries"][2]["remaining"], "丙的后半还在。");
        assert_eq!(owed["jobs"][0]["status"], "succeeded");
        assert_eq!(owed["jobs"][1]["status"], "succeeded");
        assert_eq!(owed["jobs"][2]["status"], "succeeded");

        recovered_memory.attach_jobs(Arc::clone(&recovered_jobs));
        let tools = recovered_memory.view("").await.memory();
        tools
            .call(json!({"action":"forget","source_ids":[source]}))
            .await
            .unwrap();
        let mut forgotten = vec![super::PendingHeard {
            segment,
            after_clear: true,
            memory_kept: true,
        }];
        super::retry_heard_segments(
            &recovered_memory,
            &recovered_jobs,
            &turns,
            &mut forgotten,
            &mut segments,
            &mut delivery,
        )
        .await;
        assert!(
            forgotten.is_empty(),
            "forget drops the old-epoch confirmation"
        );
        let forgotten_memory: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert!(forgotten_memory["sources"].as_array().unwrap().is_empty());

        std::fs::remove_dir_all(&dir).ok();
    }

    /// Both jobs are attached, then the heard sentence is saved, and the process
    /// exits before either owed text is narrowed. The sentence is already
    /// durable, so a restart must not say it again for either job. A source that
    /// only kept the last job cannot narrow the one it overwrote.
    #[tokio::test]
    async fn a_heard_sentence_names_every_job_it_accounted_for_after_restart() {
        let _hook_guard = MEMORY_HOOK_TEST.lock().unwrap();
        let dir = std::env::temp_dir().join(format!(
            "ursa-source-jobs-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                Arc::new(|_, _, _, _| noop_summary()),
                Arc::clone(&clock),
            )
            .unwrap(),
        );
        let doc = json!({
            "next_id": 2,
            "jobs": [
                {
                    "id": "job-1",
                    "goal": "查甲",
                    "status": "succeeded",
                    "created_at": 1,
                    "started_at": 1,
                    "finished_at": 2,
                    "result": "查到了。甲的后半还在。",
                    "error": null,
                    "replaces": null,
                    "replaced_by": null
                },
                {
                    "id": "job-2",
                    "goal": "查乙",
                    "status": "succeeded",
                    "created_at": 1,
                    "started_at": 1,
                    "finished_at": 2,
                    "result": "查到了。乙的后半还在。",
                    "error": null,
                    "replaces": null,
                    "replaced_by": null
                }
            ],
            "deliveries": [
                {"job": "job-1", "remaining": "查到了。甲的后半还在。"},
                {"job": "job-2", "remaining": "查到了。乙的后半还在。"}
            ]
        });
        std::fs::write(
            dir.join("jobs.json"),
            serde_json::to_vec_pretty(&doc).unwrap(),
        )
        .unwrap();
        let jobs = JobStore::open(
            &dir,
            Arc::clone(&clock),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        let gate = super::turn::TurnGate::new();
        let source = memory
            .record_input("帮我查一下", &gate, gate.generation())
            .await
            .unwrap()
            .unwrap();
        memory
            .finish_source(&source, super::memory::SourceState::Interrupted)
            .await
            .unwrap();
        let turns = super::TurnSlot::new();
        turns.begin(
            1,
            String::new(),
            String::new(),
            Default::default(),
            memory.epoch(),
        );
        assert!(turns.claim_delivery(1, "job-1"));
        assert!(turns.claim_delivery(1, "job-2"));
        turns.set_source(1, source.clone());
        let segment = super::UnackedSegment {
            id: 1,
            generation: 1,
            source_id: Some(source),
            memory_epoch: memory.epoch(),
            text: "查到了。".into(),
            failure_notice: false,
        };
        let memory_path = dir.join("memory.json");
        let path_for_hook = memory_path.clone();
        super::set_after_memory_save(Some(Arc::new(move |path: &std::path::Path| {
            if path != path_for_hook {
                return;
            }
            let saved = std::fs::read_to_string(path).unwrap_or_default();
            if saved.contains("查到了。") {
                panic!("exit after the heard sentence is durable and before job progress");
            }
        })));
        let recorded = tokio::spawn(async move {
            super::record_heard_result_segment(&memory, &jobs, &turns, &segment).await
        })
        .await;
        super::set_after_memory_save(None);
        assert!(
            recorded.is_err(),
            "the process exits after the sentence is saved and before either progress write"
        );
        let durable = std::fs::read_to_string(&memory_path).unwrap();
        assert!(
            durable.contains("查到了。"),
            "the heard sentence is durable before the progress writes: {durable}"
        );
        let owed = std::fs::read_to_string(dir.join("jobs.json")).unwrap();
        assert!(
            owed.matches("查到了。").count() >= 2,
            "neither owed text was narrowed before the exit: {owed}"
        );

        let memory = MemoryStore::open(
            &dir,
            Arc::new(|_, _, _, _| noop_summary()),
            Arc::clone(&clock),
        )
        .unwrap();
        let jobs = JobStore::open(&dir, clock, super::execution::ExecutionSlots::new()).unwrap();
        assert!(
            memory
                .confirmed_result_for_job("job-1")
                .await
                .unwrap_or_default()
                .contains("查到了。"),
            "the restarted source still attributes the heard sentence to job-1"
        );
        assert!(
            memory
                .confirmed_result_for_job("job-2")
                .await
                .unwrap_or_default()
                .contains("查到了。")
        );
        jobs.reconcile_deliveries(&memory).await.unwrap();
        let owed: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("jobs.json")).unwrap()).unwrap();
        for delivery in owed["deliveries"].as_array().unwrap() {
            let remaining = delivery["remaining"].as_str().unwrap();
            assert!(
                !remaining.contains("查到了。"),
                "restart owes only the unheard tail for {}: {remaining}",
                delivery["job"]
            );
        }
        while let Some(claim) = jobs.claim_delivery() {
            assert!(
                !claim.remaining.contains("查到了。"),
                "a restarted delivery does not say the heard sentence: {}",
                claim.remaining
            );
        }

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn played_progress_failure_keeps_memory_fact_for_retry() {
        let dir = std::env::temp_dir().join(format!(
            "ursa-kept-progress-retry-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let jobs = JobStore::open(
            &dir,
            Arc::clone(&clock),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        let job = jobs.start_for_test("查甲")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        jobs.finish_for_test(&job, "查到了。甲还没说。");
        let memory = Arc::new(
            MemoryStore::open(&dir, Arc::new(|_, _, _, _| noop_summary()), clock).unwrap(),
        );
        let source = memory.record_delivery(&job).await.unwrap();
        let turns = super::TurnSlot::new();
        turns.begin(
            1,
            String::new(),
            String::new(),
            Default::default(),
            memory.epoch(),
        );
        assert!(turns.claim_delivery(1, &job));
        turns.set_source(1, source.clone());
        let mut segments = std::collections::VecDeque::from([super::UnackedSegment {
            id: 1,
            generation: 1,
            source_id: Some(source),
            memory_epoch: memory.epoch(),
            text: "查到了。".into(),
            failure_notice: false,
        }]);
        let mut pending = Vec::new();
        let mut delivery = None;
        let blocked = dir.join("jobs.json.tmp");
        std::fs::create_dir(&blocked).unwrap();
        assert!(
            super::record_played_segments(
                &memory,
                &jobs,
                &turns,
                &mut segments,
                &mut pending,
                &mut delivery,
                1,
                1
            )
            .await
            .owed_unresolved
        );
        assert_eq!(pending.len(), 1);
        assert!(pending[0].memory_kept);
        let before: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert_eq!(before["sources"][0]["reply"], "查到了。");
        assert_eq!(
            before["sources"][0]["segments"].as_array().unwrap().len(),
            1
        );
        // Recovery only needs to reconcile Job progress; the heard segment is
        // already durable and must not be appended a second time.
        std::fs::remove_dir(&blocked).unwrap();
        super::retry_heard_segments(
            &memory,
            &jobs,
            &turns,
            &mut pending,
            &mut segments,
            &mut delivery,
        )
        .await;
        assert!(pending.is_empty());
        assert!(segments.is_empty());
        assert_eq!(
            memory.confirmed_result_for_job(&job).await.as_deref(),
            Some("查到了。")
        );
        let after: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert_eq!(after["sources"][0]["reply"], "查到了。");
        let owed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(owed["deliveries"][0]["remaining"], "甲还没说。");
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn cleared_played_progress_failure_recovers_in_interrupted_source() {
        let dir = std::env::temp_dir().join(format!(
            "ursa-cleared-kept-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let jobs = JobStore::open(
            &dir,
            Arc::clone(&clock),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        let job = jobs.start_for_test("查甲")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        jobs.finish_for_test(&job, "查到了。甲还没说。");
        let memory = Arc::new(
            MemoryStore::open(&dir, Arc::new(|_, _, _, _| noop_summary()), clock).unwrap(),
        );
        let source = memory.record_delivery(&job).await.unwrap();
        let turns = super::TurnSlot::new();
        turns.begin(
            1,
            String::new(),
            String::new(),
            Default::default(),
            memory.epoch(),
        );
        assert!(turns.claim_delivery(1, &job));
        turns.set_source(1, source.clone());
        let mut segments = std::collections::VecDeque::from([super::UnackedSegment {
            id: 1,
            generation: 1,
            source_id: Some(source.clone()),
            memory_epoch: memory.epoch(),
            text: "查到了。".into(),
            failure_notice: false,
        }]);
        let mut pending = Vec::new();
        let mut delivery = None;
        let blocked = dir.join("jobs.json.tmp");
        std::fs::create_dir(&blocked).unwrap();
        assert!(
            super::record_played_segments(
                &memory,
                &jobs,
                &turns,
                &mut segments,
                &mut pending,
                &mut delivery,
                1,
                1
            )
            .await
            .owed_unresolved
        );
        assert_eq!(pending.len(), 1);
        assert!(pending[0].memory_kept);
        let durable_before_clear: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert_eq!(durable_before_clear["sources"][0]["reply"], "查到了。");
        assert_eq!(
            durable_before_clear["sources"][0]["segments"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        // 打断 clears playback and finishes the old source. The original
        // already-read played remains owned by generation 1.
        segments.clear();
        memory
            .finish_source(&source, super::memory::SourceState::Interrupted)
            .await
            .unwrap();
        let memory_before_retry = std::fs::read(dir.join("memory.json")).unwrap();
        super::retry_heard_segments(
            &memory,
            &jobs,
            &turns,
            &mut pending,
            &mut segments,
            &mut delivery,
        )
        .await;
        assert_eq!(pending.len(), 1, "failed Job progress retains played");
        assert!(pending[0].memory_kept);
        assert_eq!(
            std::fs::read(dir.join("memory.json")).unwrap(),
            memory_before_retry
        );
        std::fs::remove_dir(&blocked).unwrap();
        for _ in 0..3 {
            super::retry_heard_segments(
                &memory,
                &jobs,
                &turns,
                &mut pending,
                &mut segments,
                &mut delivery,
            )
            .await;
            if pending.is_empty() {
                break;
            }
        }
        assert!(pending.is_empty());
        assert!(
            segments.is_empty(),
            "old audio never enters a new generation"
        );
        assert_eq!(
            memory.confirmed_result_for_job(&job).await.as_deref(),
            Some("查到了。")
        );
        let persisted: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert_eq!(persisted["sources"][0]["state"], "interrupted");
        assert_eq!(persisted["sources"][0]["reply"], "查到了。");
        let owed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(owed["deliveries"][0]["remaining"], "甲还没说。");
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn interrupted_unmatched_played_stays_pending_while_its_job_claim_is_valid() {
        let dir = std::env::temp_dir().join(format!(
            "ursa-unmatched-interrupted-played-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let jobs = JobStore::open(
            &dir,
            Arc::clone(&clock),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        let job = jobs.start_for_test("查甲")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        jobs.finish_for_test(&job, "查到了。甲还没说。");
        let memory = Arc::new(
            MemoryStore::open(&dir, Arc::new(|_, _, _, _| noop_summary()), clock).unwrap(),
        );
        let source = memory.record_delivery(&job).await.unwrap();
        memory
            .finish_source(&source, super::memory::SourceState::Interrupted)
            .await
            .unwrap();
        let turns = super::TurnSlot::new();
        turns.begin(
            1,
            String::new(),
            String::new(),
            Default::default(),
            memory.epoch(),
        );
        assert!(turns.claim_delivery(1, &job));
        let mut pending = vec![super::PendingHeard {
            segment: super::UnackedSegment {
                id: 1,
                generation: 1,
                source_id: Some(source.clone()),
                memory_epoch: memory.epoch(),
                text: "查到了。".into(),
                failure_notice: false,
            },
            after_clear: true,
            memory_kept: false,
        }];
        let mut segments = std::collections::VecDeque::new();
        let mut delivery = None;

        // The claim is still live, but its current tail no longer recognizes
        // this prefix. Do not mistake the missing preview for a stale ack.
        assert!(jobs.update_delivery_remaining(&job, "另一段结果。"));
        super::retry_heard_segments(
            &memory,
            &jobs,
            &turns,
            &mut pending,
            &mut segments,
            &mut delivery,
        )
        .await;
        assert_eq!(pending.len(), 1, "a live claimed played is not dropped");
        assert!(!pending[0].memory_kept);
        assert_eq!(
            memory.confirmed_result_for_job(&job).await.as_deref(),
            Some(""),
            "an unmatched prefix does not add a heard segment to the Job source"
        );
        let persisted: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert!(
            persisted["sources"][0]["segments"]
                .as_array()
                .unwrap()
                .is_empty()
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn final_played_retried_after_two_job_progress_finishes_once() {
        let _hook_guard = JOB_HOOK_TEST.lock().unwrap();
        let dir = std::env::temp_dir().join(format!(
            "ursa-final-retry-{}-{}",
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
        jobs.finish_for_test(&job1, "查到了。甲还没说。");
        jobs.finish_for_test(&job2, "查到了。乙还没说。");
        let memory = Arc::new(
            MemoryStore::open(&dir, Arc::new(|_, _, _, _| noop_summary()), clock).unwrap(),
        );
        let source = memory.record_delivery(&job1).await.unwrap();
        let turns = super::TurnSlot::new();
        let gate = Arc::new(super::turn::TurnGate::new());
        let generation = gate.begin_turn();
        gate.begin_reply(generation);
        turns.begin(
            generation,
            String::new(),
            String::new(),
            Default::default(),
            memory.epoch(),
        );
        assert!(turns.claim_delivery(generation, &job1));
        assert!(turns.claim_delivery(generation, &job2));
        turns.set_source(generation, source.clone());
        let stores = super::Stores {
            memory: Arc::clone(&memory),
            tasks,
            jobs: Arc::clone(&jobs),
            connections: Arc::new(super::Connections::new()),
        };
        let connection = stores.connections.register(Arc::clone(&gate));
        let mut segments = std::collections::VecDeque::from([super::UnackedSegment {
            id: 1,
            generation,
            source_id: Some(source.clone()),
            memory_epoch: memory.epoch(),
            text: "查到了。".into(),
            failure_notice: false,
        }]);
        let mut staged = super::StagedTexts::default();
        staged.slots[super::TextTarget::Persona.index()] = Some(super::StagedText {
            body: "确认后的人格".into(),
            origin: String::new(),
        });
        let mut unacked = Some(super::Unacked {
            id: 2,
            generation,
            pending: super::PendingPlayback {
                turn: None,
                texts: staged,
                tasks: Default::default(),
                memory_epoch: memory.epoch(),
                source_id: Some(source),
            },
        });
        let mut pending = Vec::new();
        let mut delivery = None;
        let mut interrupted = Vec::new();
        let saves = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let saves_for_hook = Arc::clone(&saves);
        let jobs_path = dir.join("jobs.json");
        super::jobs::set_after_job_save(Some(Arc::new(move |path| {
            if path == jobs_path
                && saves_for_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0
            {
                std::fs::create_dir(path.with_extension("json.tmp")).unwrap();
            }
        })));
        // The only played in this test is the final audio_end id. It covers
        // the one segment and cannot be sent again after the retry.
        let first = super::record_played_segments(
            &memory,
            &jobs,
            &turns,
            &mut segments,
            &mut pending,
            &mut delivery,
            2,
            generation,
        )
        .await;
        super::jobs::set_after_job_save(None);
        assert!(first.owed_unresolved);
        let mut final_played = Some((2, generation));
        assert!(
            !super::finish_confirmed_playback(
                &memory,
                &stores,
                &turns,
                &gate,
                &mut unacked,
                &segments,
                &pending,
                &mut final_played,
                &mut interrupted,
                &mut delivery,
                connection,
            )
            .await
        );
        assert!(!gate.is_idle());
        assert!(memory.contents(super::TextTarget::Persona).is_empty());
        std::fs::remove_dir(dir.join("jobs.json.tmp")).unwrap();
        for _ in 0..3 {
            super::retry_heard_segments(
                &memory,
                &jobs,
                &turns,
                &mut pending,
                &mut segments,
                &mut delivery,
            )
            .await;
            if pending.is_empty() {
                break;
            }
        }
        assert!(pending.is_empty());
        assert!(segments.is_empty());
        assert!(
            super::finish_confirmed_playback(
                &memory,
                &stores,
                &turns,
                &gate,
                &mut unacked,
                &segments,
                &pending,
                &mut final_played,
                &mut interrupted,
                &mut delivery,
                connection,
            )
            .await
        );
        assert!(gate.is_idle());
        assert_eq!(memory.contents(super::TextTarget::Persona), "确认后的人格");
        assert!(unacked.is_none());
        assert!(final_played.is_none());
        assert!(turns.deliveries_of(generation).is_empty());
        let recorded: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert_eq!(recorded["sources"][0]["state"], "completed");
        assert_eq!(recorded["sources"][0]["reply"], "查到了。");
        assert!(
            !super::finish_confirmed_playback(
                &memory,
                &stores,
                &turns,
                &gate,
                &mut unacked,
                &segments,
                &pending,
                &mut final_played,
                &mut interrupted,
                &mut delivery,
                connection,
            )
            .await
        );
        let owed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(owed["deliveries"][0]["remaining"], "甲还没说。");
        assert_eq!(owed["deliveries"][1]["remaining"], "乙还没说。");
        // A final played queued before 打断 cannot commit its staged text
        // once the gate has invalidated that generation.
        let stale_generation = gate.begin_turn();
        gate.begin_reply(stale_generation);
        let mut stale_texts = super::StagedTexts::default();
        stale_texts.slots[super::TextTarget::Persona.index()] = Some(super::StagedText {
            body: "过期的人格".into(),
            origin: "确认后的人格".into(),
        });
        unacked = Some(super::Unacked {
            id: 3,
            generation: stale_generation,
            pending: super::PendingPlayback {
                turn: None,
                texts: stale_texts,
                tasks: Default::default(),
                memory_epoch: memory.epoch(),
                source_id: None,
            },
        });
        final_played = Some((3, stale_generation));
        gate.cancel();
        assert!(
            !super::finish_confirmed_playback(
                &memory,
                &stores,
                &turns,
                &gate,
                &mut unacked,
                &segments,
                &pending,
                &mut final_played,
                &mut interrupted,
                &mut delivery,
                connection,
            )
            .await
        );
        assert!(final_played.is_none());
        assert_eq!(memory.contents(super::TextTarget::Persona), "确认后的人格");
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn one_final_websocket_played_retries_two_job_progress_and_commits_once() {
        use futures::{SinkExt, StreamExt};
        use tokio_tungstenite::tungstenite::Message;

        let _hook_guard = JOB_HOOK_TEST.lock().unwrap();
        struct ResetJobSaveHook;
        impl Drop for ResetJobSaveHook {
            fn drop(&mut self) {
                super::jobs::set_after_job_save(None);
            }
        }
        let _hook_reset = ResetJobSaveHook;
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

        let saves = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let saves_for_hook = Arc::clone(&saves);
        let jobs_path = dir.join("jobs.json");
        super::jobs::set_after_job_save(Some(Arc::new(move |path| {
            if path == jobs_path
                && saves_for_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0
            {
                std::fs::create_dir(path.with_extension("json.tmp")).unwrap();
            }
        })));
        let progress_attempts_before_played = jobs.delivery_progress_attempts();
        socket
            .send(Message::Text(protocol::played_text(final_id).into()))
            .await
            .unwrap();
        let blocked = dir.join("jobs.json.tmp");
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while saves.load(std::sync::atomic::Ordering::SeqCst) == 0
                || !blocked.is_dir()
                || !jobs.delivery_withheld_job(&job1)
                || !jobs.delivery_withheld_job(&job2)
            {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the first Job progress save did not reach its fault hook");
        super::jobs::set_after_job_save(None);
        let partial: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(partial["deliveries"][0]["remaining"], "甲还没说。");
        assert_eq!(partial["deliveries"][1]["remaining"], "查到了。乙还没说。");
        let memory_during_failure: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert!(
            memory_during_failure["sources"]
                .as_array()
                .unwrap()
                .iter()
                .any(|source| {
                    source["segments"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .any(|segment| {
                            segment["text"] == "查到了。"
                                && segment["jobs"][0] == job1
                                && segment["jobs"][1] == job2
                        })
                }),
            "the heard segment must be durable with both claimed jobs: {memory_during_failure}"
        );
        assert!(!jobs.delivery_writable());
        assert!(memory.contents(super::TextTarget::Profile).is_empty());

        // Observe a third progress attempt: two belong to the initial Job writes,
        // and this one proves the real session timer retried while still blocked.
        // The prior Job's exact tail must remain protected; that retry must not
        // retract the heard sentence or lift either withholding claim.
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            while jobs.delivery_progress_attempts() < progress_attempts_before_played + 3 {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the session did not retry Job progress while the file stayed blocked");
        let memory_after_blocked_retry: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert_eq!(
            memory_after_blocked_retry["sources"][0], memory_during_failure["sources"][0],
            "a failed background reconciliation keeps the durable heard source unchanged"
        );
        assert!(jobs.delivery_withheld_job(&job1));
        assert!(jobs.delivery_withheld_job(&job2));
        assert!(!jobs.delivery_writable());

        std::fs::remove_dir(&blocked).unwrap();
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(4);
        loop {
            let recorded: serde_json::Value =
                serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
            let settled_source = recorded["sources"]
                .as_array()
                .unwrap()
                .iter()
                .any(|source| {
                    source["state"] == "completed"
                        && source["reply"]
                            .as_str()
                            .unwrap_or_default()
                            .contains("查到了。")
                });
            let owed: serde_json::Value =
                serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
            let tails_saved = owed["deliveries"][0]["remaining"] == "甲还没说。"
                && owed["deliveries"][1]["remaining"] == "乙还没说。";
            if settled_source
                && tails_saved
                && memory.contents(super::TextTarget::Profile) == "确认后的人格"
            {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the single final played was not completed by retry: memory={recorded}, jobs={owed}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }

        // The next idle delivery can start without another confirmation of the
        // already-consumed final id, showing the foreground gate was released.
        let next_final_id = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let message = socket.next().await.expect("session closed").unwrap();
                if let Message::Text(text) = message
                    && let Some(id) = protocol::parse_audio_end(&text)
                {
                    break id;
                }
            }
        })
        .await
        .expect("the completed turn did not release the gate for the owed tails");
        assert!(next_final_id > final_id);
        cancel.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(3), session_task)
            .await
            .expect("session did not stop")
            .unwrap();
        memory.quiesce().await;
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn retried_played_sentence_leaves_live_queue_before_next_played() {
        let _hook_guard = JOB_HOOK_TEST.lock().unwrap();
        let dir = std::env::temp_dir().join(format!(
            "ursa-played-retry-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let jobs = JobStore::open(
            &dir,
            Arc::clone(&clock),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        let job1 = jobs.start_for_test("查甲")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let job2 = jobs.start_for_test("查乙")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        jobs.finish_for_test(&job1, "查到了。甲还没说。");
        jobs.finish_for_test(&job2, "查到了。乙还没说。");
        let memory = Arc::new(
            MemoryStore::open(&dir, Arc::new(|_, _, _, _| noop_summary()), clock).unwrap(),
        );
        let source = memory.record_delivery(&job1).await.unwrap();
        let turns = super::TurnSlot::new();
        turns.begin(
            1,
            String::new(),
            String::new(),
            Default::default(),
            memory.epoch(),
        );
        assert!(turns.claim_delivery(1, &job1));
        assert!(turns.claim_delivery(1, &job2));
        turns.set_source(1, source.clone());
        let mut segments = std::collections::VecDeque::from([
            super::UnackedSegment {
                id: 1,
                generation: 1,
                source_id: Some(source.clone()),
                memory_epoch: memory.epoch(),
                text: "查到了。".into(),
                failure_notice: false,
            },
            super::UnackedSegment {
                id: 2,
                generation: 1,
                source_id: Some(source.clone()),
                memory_epoch: memory.epoch(),
                text: "甲还没说。".into(),
                failure_notice: false,
            },
        ]);
        let mut delivery = Some(super::ActiveDelivery {
            generation: 1,
            job: job1.clone(),
            sentences: vec!["查到了。".into(), "甲还没说。".into()],
            announced: vec![1, 2],
            played: 0,
            source_id: source.clone(),
            memory_epoch: memory.epoch(),
            interrupted: false,
            interrupted_generation: 0,
            new_turn_seen: false,
        });
        let mut pending = Vec::new();
        let saves = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let saves_for_hook = Arc::clone(&saves);
        let jobs_path = dir.join("jobs.json");
        super::jobs::set_after_job_save(Some(Arc::new(move |path| {
            if path == jobs_path
                && saves_for_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0
            {
                std::fs::create_dir(path.with_extension("json.tmp")).unwrap();
            }
        })));
        let first = super::record_played_segments(
            &memory,
            &jobs,
            &turns,
            &mut segments,
            &mut pending,
            &mut delivery,
            1,
            1,
        )
        .await;
        super::jobs::set_after_job_save(None);
        assert!(first.owed_unresolved);
        assert_eq!(segments.front().unwrap().id, 1);
        assert_eq!(pending.len(), 1);
        assert!(jobs.claim_delivery().is_none());
        let repeated = super::record_played_segments(
            &memory,
            &jobs,
            &turns,
            &mut segments,
            &mut pending,
            &mut delivery,
            1,
            1,
        )
        .await;
        assert!(repeated.owed_unresolved);
        let recorded: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert_eq!(
            recorded["sources"][0]["segments"].as_array().unwrap().len(),
            1
        );
        assert_eq!(pending.len(), 1);
        std::fs::remove_dir(dir.join("jobs.json.tmp")).unwrap();
        // The background pass makes both owed answers agree with the recorded
        // first sentence while the announced segment still heads the queue.
        for _ in 0..3 {
            super::retry_heard_segments(
                &memory,
                &jobs,
                &turns,
                &mut pending,
                &mut segments,
                &mut delivery,
            )
            .await;
            if pending.is_empty() {
                break;
            }
        }
        assert!(pending.is_empty());
        assert_eq!(segments.front().map(|segment| segment.id), Some(2));
        assert_eq!(delivery.as_ref().unwrap().played, 1);
        let first_tail = jobs.claim_delivery().unwrap();
        let second_tail = jobs.claim_delivery().unwrap();
        assert_eq!(
            (first_tail.job.as_str(), first_tail.remaining.as_str()),
            (job1.as_str(), "甲还没说。")
        );
        assert_eq!(
            (second_tail.job.as_str(), second_tail.remaining.as_str()),
            (job2.as_str(), "乙还没说。")
        );
        assert!(jobs.claim_delivery().is_none());
        let next = super::record_played_segments(
            &memory,
            &jobs,
            &turns,
            &mut segments,
            &mut pending,
            &mut delivery,
            2,
            1,
        )
        .await;
        assert!(next.saved && !next.owed_unresolved);
        assert!(segments.is_empty());
        assert_eq!(delivery.as_ref().unwrap().played, 2);
        // The final audio_end can now commit the reply; neither Job ran again
        // and the other Job still owes only its unheard tail.
        memory
            .commit_playback_at(memory.epoch(), Some(source), None, Default::default())
            .await
            .unwrap();
        let persisted: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        let reply = persisted["sources"][0]["reply"].as_str().unwrap();
        assert_eq!(reply.matches("查到了。").count(), 1, "{persisted}");
        let owed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(owed["deliveries"][0]["job"], job2);
        assert_eq!(owed["deliveries"][0]["remaining"], "乙还没说。");
        let status = jobs.list_for_test();
        assert_eq!(status[0]["status"], "succeeded");
        assert_eq!(status[1]["status"], "succeeded");
        std::fs::remove_dir_all(dir).ok();
    }

    #[tokio::test]
    async fn normal_played_keeps_two_jobs_heard_when_second_progress_and_undo_fail() {
        let _hook_guard = JOB_HOOK_TEST.lock().unwrap();
        let dir = std::env::temp_dir().join(format!(
            "ursa-normal-partial-rollback-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let jobs = JobStore::open(
            &dir,
            Arc::clone(&clock),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        let job1 = jobs.start_for_test("查甲")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let job2 = jobs.start_for_test("查乙")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        jobs.finish_for_test(&job1, "查到了。甲还没说。");
        jobs.finish_for_test(&job2, "查到了。乙还没说。");
        let memory = Arc::new(
            MemoryStore::open(&dir, Arc::new(|_, _, _, _| noop_summary()), clock).unwrap(),
        );
        let source = memory.record_delivery(&job1).await.unwrap();
        let turns = super::TurnSlot::new();
        turns.begin(
            1,
            String::new(),
            String::new(),
            Default::default(),
            memory.epoch(),
        );
        assert!(turns.claim_delivery(1, &job1));
        assert!(turns.claim_delivery(1, &job2));
        turns.set_source(1, source.clone());
        let segment = super::UnackedSegment {
            id: 1,
            generation: 1,
            source_id: Some(source),
            memory_epoch: memory.epoch(),
            text: "查到了。".into(),
            failure_notice: false,
        };
        memory
            .append_result_segment(
                segment.memory_epoch,
                segment.source_id.as_deref().unwrap(),
                &segment.text,
                &[job1.clone(), job2.clone()],
                &[segment.text.clone(), segment.text.clone()],
            )
            .await
            .unwrap();

        let blocked = dir.join("jobs.json.tmp");
        let saves = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let saves_for_hook = Arc::clone(&saves);
        let jobs_path = dir.join("jobs.json");
        super::jobs::set_after_job_save(Some(Arc::new(move |path| {
            if path == jobs_path
                && saves_for_hook.fetch_add(1, std::sync::atomic::Ordering::SeqCst) == 0
            {
                std::fs::create_dir(path.with_extension("json.tmp")).unwrap();
            }
        })));
        let settled = super::account_result_segments(&memory, &jobs, &turns, &segment).await;
        super::jobs::set_after_job_save(None);
        assert_eq!(
            settled,
            super::HeardProgress::Pending,
            "the confirmation must remain pending"
        );
        assert_eq!(saves.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(!jobs.delivery_writable());
        assert!(jobs.delivery_withheld_job(&job1));
        assert!(jobs.delivery_withheld_job(&job2));
        assert!(jobs.claim_delivery().is_none());
        for job in [&job1, &job2] {
            assert_eq!(
                memory.confirmed_result_for_job(job).await.as_deref(),
                Some("查到了。")
            );
        }
        let owed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(owed["deliveries"][0]["remaining"], "甲还没说。");
        assert_eq!(owed["deliveries"][1]["remaining"], "查到了。乙还没说。");

        std::fs::remove_dir(&blocked).unwrap();
        // A crash at the failure boundary reloads the same durable memory and
        // both Job results. Reconciliation must retire the heard clause once
        // for each Job, without executing either one again.
        let recovered_memory = MemoryStore::open(
            &dir,
            Arc::new(|_, _, _, _| noop_summary()),
            Arc::new(system_now),
        )
        .unwrap();
        let recovered = JobStore::open(
            &dir,
            Arc::new(system_now),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        recovered
            .reconcile_deliveries(&recovered_memory)
            .await
            .unwrap();
        let restarted_jobs = recovered.list_for_test();
        assert_eq!(restarted_jobs[0]["status"], "succeeded");
        assert_eq!(restarted_jobs[1]["status"], "succeeded");
        let first = recovered.claim_delivery().unwrap();
        let second = recovered.claim_delivery().unwrap();
        assert_eq!(
            (first.job.as_str(), first.remaining.as_str()),
            (job1.as_str(), "甲还没说。")
        );
        assert_eq!(
            (second.job.as_str(), second.remaining.as_str()),
            (job2.as_str(), "乙还没说。")
        );
        assert!(recovered.claim_delivery().is_none());
        drop(recovered);

        // Once the file is writable again, a successful undo must not erase
        // the sentence the client already confirmed. It remains withheld until
        // the original confirmation has narrowed both answers again.
        assert!(jobs.restore_heard_prefix(&job1, &segment.text));
        assert_eq!(
            memory.confirmed_result_for_job(&job1).await.as_deref(),
            Some("查到了。")
        );
        assert!(!jobs.delivery_writable());
        assert!(jobs.claim_delivery().is_none());
        assert_eq!(
            super::account_result_segments(&memory, &jobs, &turns, &segment).await,
            super::HeardProgress::Settled,
            "once both Job tails match the kept sentence, release them together"
        );
        assert_eq!(
            memory.confirmed_result_for_job(&job1).await.as_deref(),
            Some("查到了。")
        );
        assert!(jobs.delivery_writable());
        let owed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(owed["deliveries"][0]["remaining"], "甲还没说。");
        assert_eq!(owed["deliveries"][1]["remaining"], "乙还没说。");

        drop(jobs);
        let reopened_memory = MemoryStore::open(
            &dir,
            Arc::new(|_, _, _, _| noop_summary()),
            Arc::new(system_now),
        )
        .unwrap();
        let reopened = JobStore::open(
            &dir,
            Arc::new(system_now),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        reopened
            .reconcile_deliveries(&reopened_memory)
            .await
            .unwrap();
        for job in [&job1, &job2] {
            assert_eq!(
                reopened_memory
                    .confirmed_result_for_job(job)
                    .await
                    .as_deref(),
                Some("查到了。")
            );
        }
        let first = reopened.claim_delivery().unwrap();
        let second = reopened.claim_delivery().unwrap();
        assert_eq!(
            (first.job.as_str(), first.remaining.as_str()),
            (job1.as_str(), "甲还没说。")
        );
        assert_eq!(
            (second.job.as_str(), second.remaining.as_str()),
            (job2.as_str(), "乙还没说。")
        );
        assert!(reopened.claim_delivery().is_none());
        std::fs::remove_dir_all(dir).ok();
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
                    &["查到了。".into(), "查到了。".into()],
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

    #[tokio::test]
    async fn a_preface_or_unconfirmed_attribution_does_not_shrink_a_job_result() {
        let dir = std::env::temp_dir().join(format!(
            "ursa-preface-{}-{}",
            std::process::id(),
            system_now()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                Arc::new(|_, _, _, _| noop_summary()),
                Arc::clone(&clock),
            )
            .unwrap(),
        );
        let source = memory.record_delivery("job-1").await.unwrap();
        let epoch = memory.epoch();
        memory
            .append_segment(epoch, &source, "查到了。")
            .await
            .unwrap();
        let jobs_file = json!({
            "next_id": 1,
            "jobs": [{"id":"job-1", "goal":"查", "status":"succeeded", "created_at":1,
                "started_at":1, "finished_at":2, "result":"查到了。后半句。",
                "error":null, "replaces":null, "replaced_by":null}],
            "deliveries":[{"job":"job-1", "remaining":"查到了。后半句。"}]
        });
        std::fs::write(
            dir.join("jobs.json"),
            serde_json::to_vec(&jobs_file).unwrap(),
        )
        .unwrap();
        let jobs = JobStore::open(
            &dir,
            Arc::clone(&clock),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        jobs.reconcile_deliveries(&memory).await.unwrap();
        let owed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(
            owed["deliveries"][0]["remaining"], "查到了。后半句。",
            "source attribution alone cannot prove the preface was a result"
        );
        memory
            .append_result_segment(
                epoch,
                &source,
                "查到了。",
                &["job-1".into()],
                &["查到了。".into()],
            )
            .await
            .unwrap();
        jobs.reconcile_deliveries(&memory).await.unwrap();
        let owed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(owed["deliveries"][0]["remaining"], "后半句。");
        assert_eq!(
            jobs.preview_heard_prefix("job-1", "补充一下，后半句。")
                .as_deref(),
            Some("后半句。")
        );
        memory
            .append_result_segment(
                epoch,
                &source,
                "补充一下，后半句。",
                &["job-1".into()],
                &["后半句。".into()],
            )
            .await
            .unwrap();
        jobs.reconcile_deliveries(&memory).await.unwrap();
        let owed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(
            owed["deliveries"],
            json!([]),
            "restart retires the second confirmed sentence even when the first sentence was already accounted for"
        );
        std::fs::remove_dir_all(dir).ok();
    }

    /// A memory file written before a source could name more than one job still
    /// opens, and the single `job` field is still enough to narrow that answer.
    #[tokio::test]
    async fn an_old_memory_file_with_one_job_still_narrows_that_answer() {
        let dir = std::env::temp_dir().join(format!(
            "ursa-old-memory-job-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let memory = json!({
            "schema_version": 3,
            "next_id": 2,
            "generation": 0,
            "sources": [{
                "id": "source-1",
                "at_ms": 1,
                "heard": "",
                "reply": "查到了。",
                "revision": 2,
                "state": "interrupted",
                "segments": [{"text": "查到了。", "at_ms": 1}],
                "job": "job-1"
            }],
            "observed": [],
            "observations": [],
            "reflection": "",
            "profile_sources": [],
            "profile_commit": null
        });
        std::fs::write(
            dir.join("memory.json"),
            serde_json::to_vec_pretty(&memory).unwrap(),
        )
        .unwrap();
        let jobs = json!({
            "next_id": 1,
            "jobs": [{
                "id": "job-1",
                "goal": "查甲",
                "status": "succeeded",
                "created_at": 1,
                "started_at": 1,
                "finished_at": 2,
                "result": "查到了。甲的后半还在。",
                "error": null,
                "replaces": null,
                "replaced_by": null
            }],
            "deliveries": [{"job": "job-1", "remaining": "查到了。甲的后半还在。"}]
        });
        std::fs::write(
            dir.join("jobs.json"),
            serde_json::to_vec_pretty(&jobs).unwrap(),
        )
        .unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let memory = MemoryStore::open(
            &dir,
            Arc::new(|_, _, _, _| noop_summary()),
            Arc::clone(&clock),
        )
        .expect("an old memory file with only job opens");
        let jobs = JobStore::open(&dir, clock, super::execution::ExecutionSlots::new()).unwrap();
        assert!(
            memory
                .confirmed_result_for_job("job-1")
                .await
                .unwrap_or_default()
                .contains("查到了。")
        );
        jobs.reconcile_deliveries(&memory).await.unwrap();
        let owed: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(owed["deliveries"][0]["remaining"], "甲的后半还在。");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn active_played_progress_failure_survives_restart_before_retry() {
        use futures::{SinkExt, StreamExt};
        use tokio::time::{Duration, timeout};
        use tokio_tungstenite::tungstenite::Message;

        let dir = std::env::temp_dir().join(format!(
            "ursa-active-restart-before-retry-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let seeded = JobStore::open(
            &dir,
            Arc::clone(&clock),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        let job = seeded.start_for_test("重启后只说尾段")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        seeded.finish_for_test(&job, "已听句。未听尾段。");
        drop(seeded);

        let doubles = super::SessionDoubles {
            transcribe: super::sync1(|_: Arc<[i16]>| Ok(String::new())),
            complete: Arc::new(|_, _| {
                Box::pin(futures::stream::empty::<
                    Result<super::CompletionEvent, String>,
                >()) as super::CompletionStream
            }),
            synthesize: super::sync3(|text: String, _: String, _: u64| {
                let sample = match text.as_str() {
                    "已听句。" => 0x1111,
                    "未听尾段。" => 0x2222,
                    other => panic!("unexpected synthesized text: {other}"),
                };
                Ok(vec![sample; protocol::SAMPLES_PER_FRAME])
            }),
            summarize: super::sync4(|_, _, _, _| {
                Ok(
                    serde_json::json!({"observations":[],"profile":null,"reflection":""})
                        .to_string(),
                )
            }),
        };
        let bound = super::bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
        let (mut socket, _) =
            tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
                .await
                .unwrap();
        let expected_frame = |sample: i16| {
            let mut bytes = Vec::with_capacity(protocol::FRAME_BYTES);
            for _ in 0..protocol::SAMPLES_PER_FRAME {
                bytes.extend_from_slice(&sample.to_le_bytes());
            }
            bytes
        };
        let mut segment_ids = Vec::new();
        let mut audio_end = None;
        let mut first_audio = None;
        timeout(Duration::from_secs(3), async {
            while audio_end.is_none() {
                let message = socket
                    .next()
                    .await
                    .expect("session closed before active answer")
                    .unwrap();
                match message {
                    Message::Binary(bytes) => {
                        first_audio.get_or_insert_with(|| bytes.to_vec());
                    }
                    Message::Text(text) => {
                        if let Some(id) = protocol::parse_segment_end(&text) {
                            segment_ids.push(id);
                        }
                        if let Some(id) = protocol::parse_audio_end(&text) {
                            audio_end = Some(id);
                        }
                    }
                    Message::Close(_) => panic!("session closed before active answer end"),
                    _ => {}
                }
            }
        })
        .await
        .expect("timed out waiting for active Job result");
        assert_eq!(segment_ids, [1, 2]);
        assert_eq!(
            first_audio.as_deref(),
            Some(expected_frame(0x1111).as_slice())
        );

        let blocked = dir.join("jobs.json.tmp");
        std::fs::create_dir(&blocked).unwrap();
        let attempts_before = bound.job_store.delivery_progress_attempts();
        socket
            .send(Message::Text(protocol::played_text(segment_ids[0]).into()))
            .await
            .unwrap();
        socket.send(Message::Ping(vec![4].into())).await.unwrap();
        timeout(Duration::from_secs(3), async {
            loop {
                if matches!(
                    socket
                        .next()
                        .await
                        .expect("session closed before played barrier")
                        .unwrap(),
                    Message::Pong(payload) if payload == vec![4]
                ) {
                    break;
                }
            }
        })
        .await
        .expect("timed out waiting for played barrier");
        timeout(Duration::from_secs(1), async {
            while bound.job_store.delivery_progress_attempts() < attempts_before + 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("failed active progress and immediate retry must be consumed");
        // Keep the Job store blocked until the process has stopped. Reopening
        // it only afterward guarantees startup reconciliation sees the full
        // owed text, regardless of when the delayed retry would have fired.
        bound.cancel.cancel();
        bound.shutdown().await;
        socket.close(None).await.unwrap();
        std::fs::remove_dir(&blocked).unwrap();

        let reopened_memory = Arc::new(
            MemoryStore::open(
                &dir,
                Arc::new(|_, _, _, _| noop_summary()),
                Arc::new(system_now),
            )
            .unwrap(),
        );
        let reopened_jobs = JobStore::open(
            &dir,
            Arc::new(system_now),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        reopened_jobs
            .reconcile_deliveries(&reopened_memory)
            .await
            .unwrap();
        let recorded: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        let source = recorded["sources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|source| source["id"] == "source-1")
            .expect("the active delivery source survives restart");
        assert_eq!(source["reply"], "已听句。");
        assert_eq!(source["segments"].as_array().unwrap().len(), 1);
        assert_eq!(source["segments"][0]["text"], "已听句。");
        assert_eq!(source["segments"][0]["jobs"], json!([job]));
        let owed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(owed["deliveries"].as_array().unwrap().len(), 1);
        assert_eq!(owed["deliveries"][0]["remaining"], "未听尾段。");
        let claim = reopened_jobs
            .claim_delivery()
            .expect("only the unheard tail is claimable after restart");
        assert_eq!(claim.remaining, "未听尾段。");
        assert!(!claim.remaining.contains("已听句。"));
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn interrupted_result_progress_failure_survives_restart() {
        let dir = std::env::temp_dir().join(format!(
            "ursa-interrupted-result-restart-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let jobs = JobStore::open(
            &dir,
            Arc::clone(&clock),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        let job1 = jobs.start_for_test("查甲")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        let job2 = jobs.start_for_test("查乙")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        jobs.finish_for_test(&job1, "查到了。甲尾段。");
        jobs.finish_for_test(&job2, "查到了。乙尾段。");
        let memory = Arc::new(
            MemoryStore::open(
                &dir,
                Arc::new(|_, _, _, _| noop_summary()),
                Arc::clone(&clock),
            )
            .unwrap(),
        );
        let source = memory.record_delivery(&job1).await.unwrap();
        memory
            .finish_source(&source, super::memory::SourceState::Interrupted)
            .await
            .unwrap();
        let turns = super::TurnSlot::new();
        turns.begin(
            1,
            String::new(),
            String::new(),
            Default::default(),
            memory.epoch(),
        );
        assert!(turns.claim_delivery(1, &job1));
        assert!(turns.claim_delivery(1, &job2));
        let segment = super::UnackedSegment {
            id: 1,
            generation: 1,
            source_id: Some(source),
            memory_epoch: memory.epoch(),
            text: "查到了。".into(),
            failure_notice: false,
        };
        let blocked = dir.join("jobs.json.tmp");
        std::fs::create_dir(&blocked).unwrap();
        let record = super::record_heard_result_segment(&memory, &jobs, &turns, &segment).await;
        assert!(matches!(record, super::HeardRecord::Kept));
        let before_restart: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert_eq!(
            before_restart["sources"][0]["segments"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            before_restart["sources"][0]["segments"][0]["jobs"],
            json!([job1, job2])
        );
        drop(jobs);
        drop(memory);
        std::fs::remove_dir(&blocked).unwrap();

        let recovered_memory = Arc::new(
            MemoryStore::open(
                &dir,
                Arc::new(|_, _, _, _| noop_summary()),
                Arc::new(system_now),
            )
            .unwrap(),
        );
        let recovered_jobs = JobStore::open(
            &dir,
            Arc::new(system_now),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        recovered_jobs
            .reconcile_deliveries(&recovered_memory)
            .await
            .unwrap();
        let recovered: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert_eq!(recovered["sources"][0]["reply"], "查到了。");
        assert_eq!(
            recovered["sources"][0]["segments"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            recovered["sources"][0]["segments"][0]["jobs"],
            json!([job1, job2])
        );
        let owed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(owed["deliveries"][0]["remaining"], "甲尾段。");
        assert_eq!(owed["deliveries"][1]["remaining"], "乙尾段。");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn active_delivery_played_records_job_attribution_and_exact_tail() {
        use futures::{SinkExt, StreamExt};
        use tokio::time::{Duration, timeout};
        use tokio_tungstenite::tungstenite::Message;

        let dir = std::env::temp_dir().join(format!(
            "ursa-active-delivery-claim-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let seeded = JobStore::open(
            &dir,
            Arc::clone(&clock),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        let job = seeded.start_for_test("正常交付")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        seeded.finish_for_test(&job, "确认首句。保留尾句。");
        drop(seeded);
        let doubles = super::SessionDoubles {
            transcribe: super::sync1(|_: Arc<[i16]>| Ok(String::new())),
            complete: Arc::new(|_, _| {
                Box::pin(futures::stream::empty::<
                    Result<super::CompletionEvent, String>,
                >()) as super::CompletionStream
            }),
            synthesize: super::sync3(|text: String, _: String, _: u64| {
                let sample = match text.as_str() {
                    "确认首句。" => 0x4444,
                    "保留尾句。" => 0x5555,
                    other => panic!("unexpected synthesized text: {other}"),
                };
                Ok(vec![sample; protocol::SAMPLES_PER_FRAME])
            }),
            summarize: super::sync4(|_, _, _, _| {
                Ok(
                    serde_json::json!({"observations":[],"profile":null,"reflection":""})
                        .to_string(),
                )
            }),
        };
        let bound = super::bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
        let (mut socket, _) =
            tokio_tungstenite::connect_async(format!("ws://{}", bound.local_addr))
                .await
                .unwrap();
        let pcm = |sample: i16| {
            let mut bytes = Vec::with_capacity(protocol::FRAME_BYTES);
            for _ in 0..protocol::SAMPLES_PER_FRAME {
                bytes.extend_from_slice(&sample.to_le_bytes());
            }
            bytes
        };
        let mut segment_ids = Vec::new();
        let mut audio = Vec::new();
        let audio_end = timeout(Duration::from_secs(3), async {
            loop {
                let message = socket
                    .next()
                    .await
                    .expect("session closed before job audio_end")
                    .unwrap();
                match message {
                    Message::Binary(bytes) => audio.push(bytes.to_vec()),
                    Message::Text(text) => {
                        if let Some(id) = protocol::parse_segment_end(&text) {
                            segment_ids.push(id);
                        }
                        if let Some(id) = protocol::parse_audio_end(&text) {
                            break id;
                        }
                    }
                    Message::Close(_) => panic!("session closed before job audio_end"),
                    _ => {}
                }
            }
        })
        .await
        .expect("timed out waiting for active Job answer");
        assert_eq!(segment_ids, [1, 2]);
        assert_eq!(audio, [pcm(0x4444), pcm(0x5555)]);

        socket
            .send(Message::Text(protocol::played_text(segment_ids[0]).into()))
            .await
            .unwrap();
        socket.send(Message::Ping(vec![7].into())).await.unwrap();
        timeout(Duration::from_secs(3), async {
            loop {
                if matches!(
                    socket
                        .next()
                        .await
                        .expect("session closed before active Job progress")
                        .unwrap(),
                    Message::Pong(payload) if payload == vec![7]
                ) {
                    break;
                }
            }
        })
        .await
        .expect("timed out waiting for played confirmation barrier");
        let owed: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(owed["deliveries"][0]["remaining"], "保留尾句。");
        let memory: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert_eq!(memory["sources"][0]["reply"], "确认首句。");
        assert_eq!(memory["sources"][0]["segments"][0]["jobs"], json!([job]));

        socket
            .send(Message::Text(protocol::played_text(audio_end).into()))
            .await
            .unwrap();
        bound.shutdown().await;
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn repeated_active_played_pending_retries_before_releasing_exact_tail() {
        use futures::{SinkExt, StreamExt};
        use tokio::time::{Duration, timeout};
        use tokio_tungstenite::tungstenite::Message;

        let dir = std::env::temp_dir().join(format!(
            "ursa-active-pending-session-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("clock")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let clock: Arc<dyn Fn() -> u64 + Send + Sync> = Arc::new(system_now);
        let seeded = JobStore::open(
            &dir,
            Arc::clone(&clock),
            super::execution::ExecutionSlots::new(),
        )
        .unwrap();
        let job = seeded.start_for_test("查询结果")["id"]
            .as_str()
            .unwrap()
            .to_owned();
        seeded.finish_for_test(&job, "已听句。未听尾段。");
        drop(seeded);

        let doubles = super::SessionDoubles {
            transcribe: super::sync1(|pcm: Arc<[i16]>| {
                if pcm.iter().any(|sample| *sample == 8_000) {
                    Ok("追问".to_string())
                } else {
                    Ok(String::new())
                }
            }),
            complete: Arc::new(|_, _| {
                Box::pin(futures::stream::iter(std::iter::once(Ok("新轮回答。"
                    .to_string()
                    .into())))) as super::CompletionStream
            }),
            synthesize: super::sync3(|text: String, _: String, _: u64| {
                let sample = match text.as_str() {
                    "已听句。" => 0x1111,
                    "未听尾段。" => 0x2222,
                    "新轮回答。" => 0x3333,
                    other => panic!("unexpected synthesized text: {other}"),
                };
                Ok(vec![sample; protocol::SAMPLES_PER_FRAME])
            }),
            summarize: super::sync4(|_, _, _, _| {
                Ok(
                    serde_json::json!({"observations":[],"profile":null,"reflection":""})
                        .to_string(),
                )
            }),
        };
        let bound = super::bind(doubles, &dir, "127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", bound.local_addr);
        let (mut socket, _) = tokio_tungstenite::connect_async(url).await.unwrap();
        let frame = |sample: i16| {
            let mut bytes = Vec::with_capacity(protocol::FRAME_BYTES);
            for _ in 0..protocol::SAMPLES_PER_FRAME {
                bytes.extend_from_slice(&sample.to_le_bytes());
            }
            bytes
        };
        let mut pcm = Vec::new();
        let mut segment_ids = Vec::new();
        let initial_audio_end = timeout(Duration::from_secs(3), async {
            loop {
                let message = socket
                    .next()
                    .await
                    .expect("session closed before initial job delivery")
                    .unwrap();
                match message {
                    Message::Binary(bytes) => pcm.push(bytes.to_vec()),
                    Message::Text(text) => {
                        if let Some(id) = protocol::parse_segment_end(&text) {
                            segment_ids.push(id);
                        }
                        if let Some(id) = protocol::parse_audio_end(&text) {
                            break id;
                        }
                    }
                    Message::Close(_) => panic!("session closed before initial audio_end"),
                    _ => {}
                }
            }
        })
        .await
        .expect("timed out waiting for initial job audio_end");
        let expected_frame = |sample: i16| {
            let mut bytes = Vec::with_capacity(protocol::FRAME_BYTES);
            for _ in 0..protocol::SAMPLES_PER_FRAME {
                bytes.extend_from_slice(&sample.to_le_bytes());
            }
            bytes
        };
        assert_eq!(segment_ids, [1, 2]);
        assert_eq!(initial_audio_end, 3);
        assert_eq!(pcm, [expected_frame(0x1111), expected_frame(0x2222)]);
        let mut audio_end_ids = vec![initial_audio_end];

        let blocked = dir.join("jobs.json.tmp");
        std::fs::create_dir(&blocked).unwrap();
        let progress_attempts_before = bound.job_store.delivery_progress_attempts();
        socket
            .send(Message::Text(protocol::played_text(segment_ids[0]).into()))
            .await
            .unwrap();
        socket.send(Message::Ping(vec![9].into())).await.unwrap();
        timeout(Duration::from_secs(3), async {
            loop {
                if matches!(
                    socket
                        .next()
                        .await
                        .expect("session closed before played barrier")
                        .unwrap(),
                    Message::Pong(payload) if payload == vec![9]
                ) {
                    break;
                }
            }
        })
        .await
        .expect("timed out waiting for first played barrier");
        timeout(Duration::from_secs(1), async {
            while bound.job_store.delivery_progress_attempts() < progress_attempts_before + 2 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the failed active played is pending before its delayed retry");
        let failed_memory: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        assert_eq!(failed_memory["sources"][0]["reply"], "已听句。");
        assert_eq!(
            failed_memory["sources"][0]["segments"]
                .as_array()
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            failed_memory["sources"][0]["segments"][0]["jobs"],
            json!([job])
        );
        let failed_jobs: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(
            failed_jobs["deliveries"][0]["remaining"],
            "已听句。未听尾段。"
        );
        socket
            .send(Message::Text(protocol::INTERRUPT_TEXT.into()))
            .await
            .unwrap();
        timeout(Duration::from_secs(3), async {
            loop {
                let message = socket
                    .next()
                    .await
                    .expect("session closed before clear")
                    .unwrap();
                if let Message::Text(text) = &message
                    && let Some(id) = protocol::parse_audio_end(text)
                {
                    audio_end_ids.push(id);
                }
                if matches!(&message, Message::Text(text) if text.as_str() == protocol::clear_text()) {
                    break;
                }
            }
        })
        .await
        .expect("timed out waiting for interrupt clear");
        std::fs::remove_dir(&blocked).unwrap();
        socket
            .send(Message::Text(protocol::played_text(segment_ids[0]).into()))
            .await
            .unwrap();

        for _ in 0..20 {
            socket
                .send(Message::Binary(frame(8_000).into()))
                .await
                .unwrap();
        }
        socket.send(Message::Binary(frame(0).into())).await.unwrap();
        socket
            .send(Message::Text(protocol::FINISH_TEXT.into()))
            .await
            .unwrap();
        let (followup_audio_end, followup_pcm) = timeout(Duration::from_secs(3), async {
            let mut audio = Vec::new();
            loop {
                let message = socket
                    .next()
                    .await
                    .expect("session closed before follow-up audio_end")
                    .unwrap();
                match message {
                    Message::Binary(bytes) => audio.push(bytes.to_vec()),
                    Message::Text(text) => {
                        if let Some(id) = protocol::parse_audio_end(&text) {
                            break (id, audio);
                        }
                    }
                    Message::Close(_) => panic!("session closed before follow-up audio_end"),
                    _ => {}
                }
            }
        })
        .await
        .expect("timed out waiting for follow-up audio_end");
        assert_eq!(followup_pcm, [expected_frame(0x3333)]);
        audio_end_ids.push(followup_audio_end);
        socket
            .send(Message::Text(
                protocol::played_text(followup_audio_end).into(),
            ))
            .await
            .unwrap();
        socket.send(Message::Ping(vec![2].into())).await.unwrap();
        timeout(Duration::from_secs(3), async {
            loop {
                if matches!(
                    socket
                        .next()
                        .await
                        .expect("session closed before follow-up played barrier")
                        .unwrap(),
                    Message::Pong(payload) if payload == vec![2]
                ) {
                    break;
                }
            }
        })
        .await
        .expect("timed out waiting for follow-up played barrier");
        timeout(Duration::from_secs(2), async {
            while !bound.job_store.delivery_writable()
                || bound.job_store.delivery_withheld_job(&job)
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("retry must clear the pending confirmation and withheld Job");

        let (tail_segment_id, tail_audio_end_id, heard_tail) =
            timeout(Duration::from_secs(3), async {
                let mut heard_tail = false;
                let mut segment = None;
                loop {
                    let message = socket
                        .next()
                        .await
                        .expect("session closed before owed tail delivery")
                        .unwrap();
                    match message {
                        Message::Binary(bytes) => {
                            let bytes = bytes.to_vec();
                            assert_ne!(
                                bytes,
                                expected_frame(0x1111),
                                "the already-heard prefix was released again"
                            );
                            heard_tail |= bytes == expected_frame(0x2222);
                        }
                        Message::Text(text) => {
                            if let Some(id) = protocol::parse_segment_end(&text) {
                                segment = Some(id);
                            }
                            if let Some(id) = protocol::parse_audio_end(&text) {
                                break (
                                    segment.expect("tail segment_end precedes audio_end"),
                                    id,
                                    heard_tail,
                                );
                            }
                        }
                        Message::Close(_) => panic!("session closed before owed tail delivery"),
                        _ => {}
                    }
                }
            })
            .await
            .expect("pending old played must retry and release the exact tail");
        assert!(heard_tail, "the owed tail was actually played");
        assert!(tail_segment_id > followup_audio_end);
        let persisted_jobs: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert_eq!(persisted_jobs["deliveries"][0]["remaining"], "未听尾段。");

        let persisted_memory: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("memory.json")).unwrap()).unwrap();
        let first_source = persisted_memory["sources"]
            .as_array()
            .unwrap()
            .iter()
            .find(|source| source["id"] == "source-1")
            .expect("the original delivery source remains");
        let first_segments = first_source["segments"].as_array().unwrap();
        assert_eq!(first_segments.len(), 1, "the prefix is persisted only once");
        assert_eq!(first_segments[0]["text"], "已听句。");
        assert_eq!(first_segments[0]["jobs"], serde_json::json!([job]));

        audio_end_ids.push(tail_audio_end_id);
        audio_end_ids.sort_unstable();
        assert!(audio_end_ids.windows(2).all(|pair| pair[0] < pair[1]));
        socket
            .send(Message::Text(
                protocol::played_text(tail_audio_end_id).into(),
            ))
            .await
            .unwrap();
        socket.send(Message::Ping(vec![1].into())).await.unwrap();
        timeout(Duration::from_secs(3), async {
            loop {
                match socket
                    .next()
                    .await
                    .expect("session closed before ping response")
                    .unwrap()
                {
                    Message::Pong(_) => break,
                    Message::Text(text) => assert!(
                        protocol::parse_audio_end(&text).is_none(),
                        "audio_end must not be emitted twice: {text}"
                    ),
                    _ => {}
                }
            }
        })
        .await
        .expect("timed out waiting for ping response");
        let finished_jobs: serde_json::Value =
            serde_json::from_slice(&std::fs::read(dir.join("jobs.json")).unwrap()).unwrap();
        assert!(finished_jobs["deliveries"].as_array().unwrap().is_empty());

        socket.close(None).await.unwrap();
        bound.shutdown().await;
        std::fs::remove_dir_all(&dir).ok();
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
