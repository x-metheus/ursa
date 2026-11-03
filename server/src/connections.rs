//! Which 连接 may say a finished 独立任务 result, and what another 连接's user
//! input does to the answer already being said.
//!
//! The newest 连接 that has shown the user owns the next result: opening the
//! client counts, and so does a speech onset or a button press. That 连接 says
//! the answer only when it has no turn in progress; an older 连接 still working
//! does not block it. When any 连接 observes the user, every other 连接 that is
//! saying an answer stops, whether that answer is a foreground reply or a
//! finished result, so the user is heard first. This is arbitration over
//! connection activity, not a user identity.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use tokio::sync::Notify;

use crate::turn::TurnGate;

/// One live 连接 in this server process. It goes away with the socket.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ConnectionId(u64);

struct Entry {
    /// Activity order: opening the socket or the user speaking/pressing on it.
    seen: u64,
    gate: Arc<TurnGate>,
    /// This 连接 owns the right to say a finished result right now.
    delivering: bool,
    /// This 连接 is saying an answer the user can hear: a foreground reply or
    /// a result delivery, from the first playback byte until that answer ends.
    /// Idle capture is not this. Another 连接's user stops only a playing one.
    playing: bool,
    /// Another 连接 observed the user while this one was speaking. Its socket
    /// task must settle the interrupted answer instead of waiting for a local
    /// turn that will never start.
    remote_cancel: bool,
}

struct State {
    next_id: u64,
    tick: u64,
    entries: BTreeMap<u64, Entry>,
}

pub(crate) struct Connections {
    state: Mutex<State>,
    changed: Notify,
}

impl Connections {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::new(State {
                next_id: 1,
                tick: 0,
                entries: BTreeMap::new(),
            }),
            changed: Notify::new(),
        }
    }

    /// A new 连接 is online and is the newest place to say a result, even if the
    /// user has not spoken on it yet.
    pub(crate) fn register(&self, gate: Arc<TurnGate>) -> ConnectionId {
        let mut state = self.state.lock().expect("连接");
        let id = state.next_id;
        state.next_id += 1;
        state.tick += 1;
        let seen = state.tick;
        state.entries.insert(
            id,
            Entry {
                seen,
                gate,
                delivering: false,
                playing: false,
                remote_cancel: false,
            },
        );
        ConnectionId(id)
    }

    pub(crate) fn unregister(&self, id: ConnectionId) {
        self.state.lock().expect("连接").entries.remove(&id.0);
        // Every waiting 连接 hears that the newest one changed. Waking one of
        // them can pick a 连接 that is no longer allowed to speak, and the one
        // that is would stay asleep. The claim itself still happens under the
        // lock, so only one of them takes the result.
        self.changed.notify_waiters();
    }

    /// The user is present on this 连接: speech onset or a button press. It
    /// becomes the newest 连接, and any other 连接 already saying an answer stops.
    /// A 连接 that is only capturing, or idle, is not saying an answer, so it
    /// is not cleared.
    pub(crate) fn observed_user(&self, id: ConnectionId) {
        let mut state = self.state.lock().expect("连接");
        state.tick += 1;
        let seen = state.tick;
        if let Some(entry) = state.entries.get_mut(&id.0) {
            entry.seen = seen;
        }
        for (other, entry) in state.entries.iter_mut() {
            // A claimed result stops before its first byte, so two 连接 cannot
            // both start it. Audio already on the way stops too, including a
            // foreground reply that has no delivery claim. A turn that is only
            // being captured, or whose playback has ended while a confirmation
            // is still open, is not an answer the user is hearing.
            if *other == id.0 || (!entry.delivering && !entry.playing) {
                continue;
            }
            // The answer is already on this 连接, including one whose turn has
            // ended and is only waiting for `played`. `cancel` wakes the socket
            // only while a turn is still live; a false return is not a reason
            // to drop the remote stop.
            entry.remote_cancel = true;
            entry.playing = false;
            entry.gate.cancel();
        }
        drop(state);
        // Same as a disconnect: every idle 连接 looks again, and the lock lets
        // only the newest idle one take what is owed.
        self.changed.notify_waiters();
    }

    /// Claim the right to say the next finished result. Only the newest 连接 may
    /// do it, and only while it has no turn in progress. The choice and the
    /// claim are one lock, so two 连接 cannot both win the same result. A busy
    /// newest 连接 keeps the result owed instead of letting an older one say it.
    pub(crate) fn begin_delivery(&self, id: ConnectionId) -> bool {
        let mut state = self.state.lock().expect("连接");
        let newest = state
            .entries
            .iter()
            .max_by_key(|(_, entry)| entry.seen)
            .map(|(id, _)| *id);
        if newest != Some(id.0) {
            return false;
        }
        let entry = state.entries.get_mut(&id.0).expect("registered 连接");
        if entry.delivering || !entry.gate.is_idle() {
            return false;
        }
        entry.delivering = true;
        true
    }

    /// This 连接 is no longer saying a result, so the next suitable one may.
    /// Releasing does not notify: the store wakes the newest 连接 when text is
    /// owed, and waking from here would let a 连接 with nothing to say spin.
    pub(crate) fn end_delivery(&self, id: ConnectionId) {
        if let Some(entry) = self.state.lock().expect("连接").entries.get_mut(&id.0) {
            entry.delivering = false;
        }
    }

    /// Playback of this 连接's current answer has started. From here another
    /// 连接's speech onset or press stops it. Called when the first byte is
    /// sent, so a reply that has not reached the client yet is not cleared.
    pub(crate) fn begin_playback(&self, id: ConnectionId) {
        if let Some(entry) = self.state.lock().expect("连接").entries.get_mut(&id.0) {
            entry.playing = true;
        }
    }

    /// This 连接 is no longer saying an answer: playback ended, was cleared,
    /// or never left the client. A later user on another 连接 does not clear it.
    pub(crate) fn end_playback(&self, id: ConnectionId) {
        if let Some(entry) = self.state.lock().expect("连接").entries.get_mut(&id.0) {
            entry.playing = false;
        }
    }

    /// Whether the user showed up on another 连接 while this one was speaking.
    pub(crate) fn take_remote_cancel(&self, id: ConnectionId) -> bool {
        self.state
            .lock()
            .expect("连接")
            .entries
            .get_mut(&id.0)
            .is_some_and(|entry| std::mem::take(&mut entry.remote_cancel))
    }

    /// Wakes every 连接 when the newest 连接 or the delivery ownership changes.
    /// One of them takes the result; the others look and wait again.
    pub(crate) async fn changed(&self) {
        self.changed.notified().await;
    }
}
