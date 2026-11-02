//! 受限后台执行资源, shared by 独立任务 (jobs) and 定时执行.
//!
//! One background execution runs at a time. A job and a due 定时任务 both take
//! their share from here, so a saved plan waits instead of running beside a job.
//! 语音聊天, 听写, 合成 and queries never take it. The store that records an
//! execution as running takes the share under its own lock, and the share goes
//! back when that record ends, so a cancelled job frees it at the moment of the
//! cancel instead of when its task unwinds.

use std::sync::{Arc, Mutex};
use tokio::sync::watch;

/// Background executions that may run at once.
const EXECUTIONS: usize = 1;

pub(crate) struct ExecutionSlots {
    free: Mutex<usize>,
    /// Bumped when a share goes back, so a queued job or a waiting trigger starts.
    released: watch::Sender<u64>,
}

impl ExecutionSlots {
    pub(crate) fn new() -> Arc<Self> {
        Arc::new(Self {
            free: Mutex::new(EXECUTIONS),
            released: watch::channel(0).0,
        })
    }

    /// One share of the resource, or nothing while it is all in use.
    pub(crate) fn take(self: &Arc<Self>) -> Option<ExecutionSlot> {
        let mut free = self.free.lock().expect("execution slots");
        if *free == 0 {
            return None;
        }
        *free -= 1;
        Some(ExecutionSlot(Arc::clone(self)))
    }

    /// Wakes when a running execution gives its share back.
    pub(crate) fn released(&self) -> watch::Receiver<u64> {
        self.released.subscribe()
    }
}

/// One running background execution's share. Dropping it frees the share.
pub(crate) struct ExecutionSlot(Arc<ExecutionSlots>);

impl Drop for ExecutionSlot {
    fn drop(&mut self) {
        *self.0.free.lock().expect("execution slots") += 1;
        self.0.released.send_modify(|version| *version += 1);
    }
}
