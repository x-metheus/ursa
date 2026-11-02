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

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use tokio::sync::watch;

/// `active` when no turn is being worked on.
const IDLE: u64 = u64::MAX;

pub(crate) struct TurnGate {
    generation: watch::Sender<u64>,
    cancel_epoch: watch::Sender<u64>,
    /// Generation of the turn in progress, or [`IDLE`]. Set at onset, cleared
    /// when that turn is confirmed played or abandoned.
    active: AtomicU64,
    /// The active turn has its 听写 and is producing a 应答. Speech before that
    /// is the same utterance still being captured, not 打断.
    replying: AtomicBool,
    working: AtomicBool,
    presentation: watch::Sender<(u64, protocol::BusinessState, bool)>,
}

impl TurnGate {
    pub(crate) fn new() -> Self {
        let (generation, _) = watch::channel(0);
        let (cancel_epoch, _) = watch::channel(0);
        let (presentation, _) = watch::channel((0, protocol::BusinessState::Listening, false));
        Self {
            generation,
            cancel_epoch,
            active: AtomicU64::new(IDLE),
            replying: AtomicBool::new(false),
            working: AtomicBool::new(false),
            presentation,
        }
    }

    pub(crate) fn generation(&self) -> u64 {
        *self.generation.borrow()
    }

    /// No turn is being captured, answered or played. A finished 独立任务 result
    /// may be said now without talking over the user.
    pub(crate) fn is_idle(&self) -> bool {
        self.active.load(Ordering::SeqCst) == IDLE
    }

    /// Hold the generation read lock only across the atomic file rename.
    /// Cancellation's generation change and a successful commit have one order.
    pub(crate) fn commit_if_live<T>(&self, generation: u64, commit: impl FnOnce() -> T) -> Option<T> {
        let live = self.generation.borrow();
        if *live != generation {
            return None;
        }
        let result = commit();
        drop(live);
        Some(result)
    }

    pub(crate) fn present(&self, generation: u64, state: protocol::BusinessState, active: bool) {
        if generation == self.generation() {
            self.presentation.send_replace((generation, state, active));
        }
    }

    pub(crate) fn presentation(&self) -> watch::Receiver<(u64, protocol::BusinessState, bool)> {
        self.presentation.subscribe()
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
        self.replying.store(false, Ordering::SeqCst);
        if self.active.swap(IDLE, Ordering::SeqCst) == IDLE {
            return false;
        }
        self.generation.send_modify(|live| *live += 1);
        self.cancel_epoch.send_modify(|epoch| *epoch += 1);
        self.present(self.generation(), protocol::BusinessState::Listening, false);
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
        if self.generation() != generation {
            return;
        }
        self.replying.store(false, Ordering::SeqCst);
        self.active.store(IDLE, Ordering::SeqCst);
        self.generation.send_modify(|live| *live += 1);
        self.cancel_epoch.send_modify(|epoch| *epoch += 1);
        self.present(self.generation(), protocol::BusinessState::Error, false);
    }

    pub(crate) fn begin_failure_notice(&self, generation: u64) -> bool {
        if generation != self.generation() {
            return false;
        }
        self.active.store(generation, Ordering::SeqCst);
        self.replying.store(true, Ordering::SeqCst);
        self.present(generation, protocol::BusinessState::Error, true);
        true
    }

    /// Start a new turn and return its number.
    pub(crate) fn begin_turn(&self) -> u64 {
        self.replying.store(false, Ordering::SeqCst);
        self.working.store(false, Ordering::SeqCst);
        self.generation.send_modify(|live| *live += 1);
        let generation = self.generation();
        self.active.store(generation, Ordering::SeqCst);
        self.present(generation, protocol::BusinessState::Listening, true);
        generation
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
        if self
            .active
            .compare_exchange(generation, IDLE, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            self.present(generation, protocol::BusinessState::Listening, false);
        }
    }

    /// For the socket task: wakes on every 打断.
    pub(crate) fn cancelled(&self) -> watch::Receiver<u64> {
        self.cancel_epoch.subscribe()
    }

    /// Resolves once `generation` is no longer live.
    pub(crate) async fn stale(&self, generation: u64) {
        let mut live = self.generation.subscribe();
        let _ = live.wait_for(|now| *now != generation).await;
    }
}
