//! Which 应答 is still valid on this 连接.
//!
//! Two counters, because two different questions get asked:
//!
//! - **generation** is a turn's identity. It changes when a turn starts and when
//!   a turn is cancelled. A stage tags its work with the number it started
//!   under and drops it when that number is no longer live, so nothing from a
//!   cancelled 应答 can be mistaken for the next one — and two consecutive turns
//!   nobody interrupted still have distinct numbers.
//! - **cancel epoch** changes only on 打断. The socket watches it to send
//!   `clear` exactly once per 打断, without a new turn looking like a cancel.
//!
//! The active mark spans one whole turn: from speech onset (or button press)
//! through 听写, the text, every 合成, delivery, and the client's playback ack.
//! Only then is there nothing left to cancel.
//!
//! Dropping the local future cancels our wait and our output; it does not tell
//! the provider to stop (these HTTP APIs have no remote cancellation).

use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use tokio::sync::{mpsc, watch};

mod latency;
pub(crate) use latency::Stage as LatencyStage;
static NEXT_CONNECTION: AtomicU64 = AtomicU64::new(1);

/// `active` when no turn is being worked on.
const IDLE: u64 = u64::MAX;

/// One state the client should present, tagged with the turn it belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Presentation {
    pub(crate) generation: u64,
    pub(crate) state: protocol::BusinessState,
    pub(crate) active: bool,
    /// The empty baseline the client falls back to when an Error is dismissed.
    pub(crate) error_baseline: Option<protocol::BusinessState>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Authority {
    Live(u64),
    Retired,
}

pub(crate) struct TurnGate {
    connection: u64,
    latency: Mutex<latency::Latency>,
    generation: watch::Sender<Authority>,
    cancel_epoch: watch::Sender<u64>,
    /// Generation of the turn in progress, or [`IDLE`]. Set at onset, cleared
    /// when that turn is confirmed played or abandoned.
    active: AtomicU64,
    /// The active turn has its 听写 and is producing a 应答. Speech before that
    /// is the same utterance still being captured, not 打断.
    replying: AtomicBool,
    working: AtomicBool,
    /// A 独立任务 is executing. It never owns the foreground; it only supplies
    /// the idle baseline and never keeps the screen awake.
    background: AtomicBool,
    presentation: mpsc::UnboundedSender<Presentation>,
    presentation_rx: Mutex<Option<mpsc::UnboundedReceiver<Presentation>>>,
    shown: Mutex<protocol::BusinessState>,
    /// Orders an idle baseline decision with a foreground turn starting or ending.
    /// The idle check and the present that follows it hold this lock, so a turn
    /// cannot begin in between and then be covered by that stale decision.
    decision: Mutex<()>,
    /// Pauses after an idle job edge is accepted and before it is presented.
    /// Production leaves it unset. The flag is set for the whole wait.
    before_idle_present:
        Mutex<Option<std::sync::Arc<(tokio::sync::Notify, std::sync::atomic::AtomicBool)>>>,
}

impl TurnGate {
    pub(crate) fn new() -> Self {
        let (generation, _) = watch::channel(Authority::Live(0));
        let (cancel_epoch, _) = watch::channel(0);
        let (presentation, presentation_rx) = mpsc::unbounded_channel();
        Self {
            connection: NEXT_CONNECTION.fetch_add(1, Ordering::Relaxed),
            latency: Mutex::new(latency::Latency::default()),
            generation,
            cancel_epoch,
            active: AtomicU64::new(IDLE),
            replying: AtomicBool::new(false),
            working: AtomicBool::new(false),
            background: AtomicBool::new(false),
            presentation,
            presentation_rx: Mutex::new(Some(presentation_rx)),
            shown: Mutex::new(protocol::BusinessState::Listening),
            decision: Mutex::new(()),
            before_idle_present: Mutex::new(None),
        }
    }

    /// Hold the next idle job presentation. The session task sets the flag,
    /// then waits; a test starts a foreground turn before releasing it.
    pub(crate) fn arm_before_idle_present(
        &self,
        pause: std::sync::Arc<(tokio::sync::Notify, std::sync::atomic::AtomicBool)>,
    ) {
        *self.before_idle_present.lock().expect("presentation") = Some(pause);
    }

    pub(crate) fn connection_id(&self) -> u64 {
        self.connection
    }

    pub(crate) fn milestone(&self, generation: u64, stage: LatencyStage) {
        if generation != self.generation() {
            return;
        }
        if let Some((since_release_ms, since_transcript_ms)) = self
            .latency
            .lock()
            .expect("turn latency")
            .mark(generation, stage, std::time::Instant::now())
        {
            tracing::info!(
                event = "voice_milestone",
                connection_id = self.connection,
                generation,
                stage = stage.name(),
                since_release_ms,
                since_transcript_ms,
                "服务端语音阶段耗时"
            );
        }
    }

    pub(crate) fn generation(&self) -> u64 {
        match *self.generation.borrow() {
            Authority::Live(generation) => generation,
            Authority::Retired => IDLE,
        }
    }

    /// Permanent connection revocation, ordered with turn start and every
    /// guarded commit. Unlike cancel, queued input cannot open another turn.
    pub(crate) fn retire(&self) {
        let _decision = self.decision.lock().expect("presentation");
        self.generation.send_replace(Authority::Retired);
        self.active.store(IDLE, Ordering::SeqCst);
        self.replying.store(false, Ordering::SeqCst);
    }

    pub(crate) async fn retired(&self) {
        let mut authority = self.generation.subscribe();
        let _ = authority.wait_for(|now| *now == Authority::Retired).await;
    }

    /// No turn is being captured, answered or played. A finished 独立任务 result
    /// may be said now without talking over the user.
    pub(crate) fn is_idle(&self) -> bool {
        self.active.load(Ordering::SeqCst) == IDLE
    }

    /// Order one synchronous commit (file rename or issued-tool registration)
    /// with cancellation's generation change. Never hold this across an await.
    pub(crate) fn commit_if_live<T>(
        &self,
        generation: u64,
        commit: impl FnOnce() -> T,
    ) -> Option<T> {
        let live = self.generation.borrow();
        if *live != Authority::Live(generation) {
            return None;
        }
        let result = commit();
        drop(live);
        Some(result)
    }

    pub(crate) fn present(&self, generation: u64, state: protocol::BusinessState, active: bool) {
        let live = self.generation.borrow();
        if *live != Authority::Live(generation) {
            return;
        }
        *self.shown.lock().expect("presentation") = state;
        let error_baseline =
            (state == protocol::BusinessState::Error && !active).then(|| self.idle_state());
        let _ = self.presentation.send(Presentation {
            generation,
            state,
            active,
            error_baseline,
        });
    }

    /// The presentation messages this 连接 should send, oldest first.
    pub(crate) fn presentation(&self) -> mpsc::UnboundedReceiver<Presentation> {
        self.presentation_rx
            .lock()
            .expect("presentation")
            .take()
            .expect("presentation receiver is taken once")
    }

    /// Background execution supplies the idle baseline. It never overwrites a
    /// turn that owns the foreground, and it never asks the screen to stay
    /// awake: both background states are `active=false`.
    pub(crate) async fn set_background(&self, executing: bool) {
        if self.background.load(Ordering::SeqCst) == executing {
            return;
        }
        // A test may open the idle window here. The decision lock below is what
        // closes it: a foreground turn taken during the wait is visible, and
        // this edge then only updates the baseline.
        if self.is_idle() {
            let pause = self
                .before_idle_present
                .lock()
                .expect("presentation")
                .clone();
            if let Some(pause) = pause {
                pause.1.store(true, Ordering::SeqCst);
                pause.0.notified().await;
                pause.1.store(false, Ordering::SeqCst);
                self.before_idle_present
                    .lock()
                    .expect("presentation")
                    .take();
            }
        }
        let _decision = self.decision.lock().expect("presentation");
        if self.background.swap(executing, Ordering::SeqCst) == executing {
            return;
        }
        // The idle decision is stale once a foreground turn owns the gate. Keep
        // the baseline for when that turn ends, and do not present over it.
        if !self.is_idle() {
            return;
        }
        let shown = *self.shown.lock().expect("presentation");
        let generation = self.generation();
        if shown == protocol::BusinessState::Error {
            // Keep the Error on screen, but update the baseline it falls back to
            // when the client's error display ends.
            self.present(generation, protocol::BusinessState::Error, false);
        } else {
            self.present(generation, self.idle_state(), false);
        }
    }

    fn idle_state(&self) -> protocol::BusinessState {
        if self.background.load(Ordering::SeqCst) {
            protocol::BusinessState::Working
        } else {
            protocol::BusinessState::Listening
        }
    }

    pub(crate) fn set_working(&self, generation: u64, working: bool) {
        if generation == self.generation() {
            self.working.store(working, Ordering::SeqCst);
            self.resume_processing(generation);
        }
    }

    pub(crate) fn resume_processing(&self, generation: u64) {
        let state = if self.working.load(Ordering::SeqCst) {
            protocol::BusinessState::Working
        } else {
            protocol::BusinessState::Thinking
        };
        self.present(generation, state, true);
    }

    /// 打断. Returns false when no turn was in progress, so the caller does not
    /// send a second `clear` for the same onset.
    pub(crate) fn cancel(&self) -> bool {
        let _decision = self.decision.lock().expect("presentation");
        self.replying.store(false, Ordering::SeqCst);
        if self.active.swap(IDLE, Ordering::SeqCst) == IDLE {
            return false;
        }
        self.advance();
        self.cancel_epoch.send_modify(|epoch| *epoch += 1);
        self.present(self.generation(), self.idle_state(), false);
        true
    }

    /// This turn failed: no complete 应答 can be delivered, so cancel its
    /// producer and make everything it still emits stale. Unlike [`cancel`],
    /// this also invalidates a turn that had not started replying yet.
    ///
    /// Only the live generation can fail the connection; a failure reported
    /// again for a turn already replaced does nothing, so it cannot clear the
    /// playback of the turn that followed it.
    pub(crate) fn fail(&self, generation: u64) {
        // Idle mark and Error share this lock with a background edge, a new
        // turn, and cancel. The edge cannot see idle and present Working
        // before Error is queued, and a newer turn cannot be covered by an
        // older failure that was waiting on the lock.
        let _decision = self.decision.lock().expect("presentation");
        if self.generation() != generation {
            return;
        }
        self.replying.store(false, Ordering::SeqCst);
        self.active.store(IDLE, Ordering::SeqCst);
        self.advance();
        self.cancel_epoch.send_modify(|epoch| *epoch += 1);
        self.present(self.generation(), protocol::BusinessState::Error, false);
    }

    pub(crate) fn begin_failure_notice(&self, generation: u64) -> bool {
        // Same lock as a background edge and a new turn. The active Error is
        // queued before either of those can present over this generation.
        let _decision = self.decision.lock().expect("presentation");
        if generation != self.generation() {
            return false;
        }
        self.active.store(generation, Ordering::SeqCst);
        self.replying.store(true, Ordering::SeqCst);
        self.present(generation, protocol::BusinessState::Error, true);
        true
    }

    fn advance(&self) {
        self.generation.send_modify(|live| {
            if let Authority::Live(generation) = live {
                *generation += 1;
            }
        });
    }

    /// Start a new turn, unless this connection was permanently retired.
    pub(crate) fn begin_turn(&self) -> Option<u64> {
        let _decision = self.decision.lock().expect("presentation");
        if *self.generation.borrow() == Authority::Retired {
            return None;
        }
        self.replying.store(false, Ordering::SeqCst);
        self.working.store(false, Ordering::SeqCst);
        self.advance();
        let generation = self.generation();
        self.active.store(generation, Ordering::SeqCst);
        self.latency.lock().expect("turn latency").reset(generation);
        self.present(generation, protocol::BusinessState::Listening, true);
        Some(generation)
    }

    /// This turn has its 听写: from here on its own speech is 打断.
    pub(crate) fn begin_reply(&self, generation: u64) {
        if self.active.load(Ordering::SeqCst) == generation {
            self.replying.store(true, Ordering::SeqCst);
            self.present(generation, protocol::BusinessState::Thinking, true);
        }
    }

    /// True while a turn is producing a 应答, or while a delivered 应答 has not
    /// been acknowledged. Speech then is 打断.
    pub(crate) fn interruptible(&self) -> bool {
        self.replying.load(Ordering::SeqCst) && self.active.load(Ordering::SeqCst) != IDLE
    }

    /// That turn is over: played and confirmed, empty, or failed. A newer turn
    /// keeps its own mark.
    pub(crate) fn end_turn(&self, generation: u64) {
        let _decision = self.decision.lock().expect("presentation");
        if self
            .active
            .compare_exchange(generation, IDLE, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.present(generation, self.idle_state(), false);
        }
    }

    /// For the socket task: wakes on every 打断.
    pub(crate) fn cancelled(&self) -> watch::Receiver<u64> {
        self.cancel_epoch.subscribe()
    }

    /// Resolves once `generation` is no longer live.
    pub(crate) async fn stale(&self, generation: u64) {
        let mut live = self.generation.subscribe();
        let _ = live
            .wait_for(|now| *now != Authority::Live(generation))
            .await;
    }
}
