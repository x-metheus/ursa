//! Binding the session server, and one connection's pipeline of processors.

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;

use flowcat_core::audio::{MockVad, VadProcessor};
use flowcat_core::pipeline::{Pipeline, PipelineTaskParams};
use flowcat_core::processor::FrameProcessor;
use flowcat_core::processor::frame::VadParams;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

use crate::connections::Connections;
use crate::execution;
use crate::processors;
use crate::retry;
use crate::session;
use crate::turn::TurnGate;
use crate::turn_state::TurnSlot;
use crate::{ONSET_SPEECH, STOP_SILENCE, SessionDoubles, SessionOptions, jobs, memory, tasks};

/// Server bound on the address passed to [`bind`].
pub struct BoundSession {
    pub local_addr: SocketAddr,
    cancel: CancellationToken,
    join: Option<JoinHandle<()>>,
    memory: Arc<memory::MemoryStore>,
    tasks_job: Option<JoinHandle<()>>,
    jobs_job: Option<JoinHandle<()>>,
    /// Existing presentation-test controls use the actual effective owner.
    connections: Arc<Connections>,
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
        let gate = self.connections.gate().expect("an open connection");
        gate.arm_before_idle_present(pause.clone());
        pause
    }

    /// Start a foreground turn on the open connection. Used only to enter the
    /// window an idle job edge is already holding.
    pub fn begin_foreground_turn(&self) -> u64 {
        let gate = self.connections.gate().expect("an open connection");
        gate.begin_turn().expect("an effective connection")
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

/// Bind with explicit options and a supplied Unix-millisecond clock.
pub async fn bind_with_options_and_clock(
    doubles: SessionDoubles,
    memory_dir: impl AsRef<Path>,
    bind_addr: &str,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    options: SessionOptions,
) -> std::io::Result<BoundSession> {
    bind_configured(doubles, memory_dir.as_ref(), bind_addr, clock, options).await
}

async fn bind_configured(
    doubles: SessionDoubles,
    memory_dir: &Path,
    bind_addr: &str,
    clock: Arc<dyn Fn() -> u64 + Send + Sync>,
    options: SessionOptions,
) -> std::io::Result<BoundSession> {
    jobs::validate_legacy_presentations(memory_dir)?;
    let memory_budget = options.memory_budget.unwrap_or_default();
    let memory = Arc::new(memory::MemoryStore::open_with_budget(
        memory_dir,
        doubles.summarize.clone(),
        Arc::clone(&clock),
        memory_budget,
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
    // A `scheduled_tasks` read records the prompt source and the real latest
    // execution source. Forgetting a source only removes that read copy; it
    // never cancels or edits the saved task.
    memory.attach_tasks(Arc::clone(&tasks));
    if let Err(error) = memory.recover_attached_forget().await {
        tracing::warn!(%error, "paired forget recovery remains incomplete");
    }
    if let Some(pause) = options.before_job_start.clone() {
        jobs.arm_before_start(pause);
    }
    let connections = Arc::new(Connections::new());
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
        connections: Arc::clone(&connections),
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
                    sessions.spawn(async move {
                        session(socket, doubles, stores, cancel, options).await;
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
        connections,
    })
}

pub(crate) fn pipeline_params() -> PipelineTaskParams {
    PipelineTaskParams {
        audio_in_sample_rate: protocol::SAMPLE_RATE_HZ,
        audio_out_sample_rate: protocol::SAMPLE_RATE_HZ,
        idle_timeout: None,
        cancel_on_idle: false,
        ..PipelineTaskParams::default()
    }
}

/// Session-owned state retained across connection replacement.
#[derive(Clone)]
pub(crate) struct Stores {
    pub(crate) memory: Arc<memory::MemoryStore>,
    pub(crate) tasks: Arc<tasks::TaskStore>,
    pub(crate) jobs: Arc<jobs::JobStore>,
    pub(crate) connections: Arc<Connections>,
}

/// Build one connection's pipeline.
pub(crate) fn build_pipeline(
    doubles: SessionDoubles,
    stores: &Stores,
    downlink: mpsc::UnboundedSender<processors::DownlinkMessage>,
    gate: Arc<TurnGate>,
    turns: Arc<TurnSlot>,
    options: SessionOptions,
) -> Pipeline {
    // Amplitude 8000 is speech; a window of zeros is silence.
    let vad_params = VadParams {
        start_secs: ONSET_SPEECH.as_secs_f32(),
        stop_secs: STOP_SILENCE.as_secs_f32(),
        min_volume: 0.5,
        ..Default::default()
    };
    let vad = MockVad::with_params(
        protocol::SAMPLE_RATE_HZ,
        protocol::SAMPLES_PER_FRAME,
        vad_params,
    );
    let max_retries = options.max_retries.unwrap_or(retry::MAX_RETRIES);
    // One 合成 seam for 应答 sentences: the configured chunked producer, or the
    // buffered double adapted to a one-chunk stream. `listen` and `downlink`
    // keep the buffered seam for their short atomic failure notices.
    let synthesize_streaming = processors::synthesize_seam(
        options.synthesize_streaming.clone(),
        Arc::clone(&doubles.synthesize),
    );
    let processors: Vec<Box<dyn FrameProcessor>> = vec![
        // 打断 is a generation advance owned by the turn gate. flowcat's VAD
        // default also broadcasts `Interruption` on barge-in; that second copy
        // arrives while the words that caused it are still queued downstream,
        // and the drain it triggers drops them (speech with no reply at all).
        Box::new(
            VadProcessor::new(vad, protocol::SAMPLES_PER_FRAME).without_barge_in_interruption(),
        ),
        processors::utterance_gate(Arc::clone(&gate)),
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
        processors::speak_sentences(synthesize_streaming, Arc::clone(&gate), max_retries),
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

pub(crate) fn protocol_frame(samples: &[i16]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(samples.len() * 2);
    for sample in samples {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

pub(crate) fn decode_frame(bytes: &[u8]) -> Option<Vec<i16>> {
    if bytes.len() != protocol::FRAME_BYTES {
        return None;
    }
    Some(
        bytes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|chunk| i16::from_le_bytes([chunk[0], chunk[1]]))
            .collect(),
    )
}
