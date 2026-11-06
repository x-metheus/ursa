//! The session's sole effective input and delivery owner.
//!
//! Registration follows a successful WebSocket handshake. Replacing the owner
//! permanently retires its turn authority before installing the new one. Socket
//! teardown and delivery release compare identity; an old task cannot release
//! the replacement. Work belongs to the session, not this transport owner.

use std::sync::{Arc, Mutex};

use crate::turn::TurnGate;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ConnectionId(u64);

struct Owner {
    id: ConnectionId,
    gate: Arc<TurnGate>,
    delivering: bool,
}

#[derive(Default)]
struct State {
    next_id: u64,
    owner: Option<Owner>,
}

pub(crate) struct Connections {
    state: Mutex<State>,
}

/// The current presentation's transport reservation. Retirement may replace
/// its owner, so release always compares connection identity.
pub(crate) struct DeliveryOwner {
    connections: Arc<Connections>,
    id: ConnectionId,
}

impl Drop for DeliveryOwner {
    fn drop(&mut self) {
        self.connections.end_delivery(self.id);
    }
}

impl Connections {
    pub(crate) fn new() -> Self {
        Self {
            state: Mutex::default(),
        }
    }

    pub(crate) fn register(&self, gate: Arc<TurnGate>) -> ConnectionId {
        let mut state = self.state.lock().expect("连接");
        if let Some(old) = state.owner.take() {
            old.gate.retire();
        }
        state.next_id += 1;
        let id = ConnectionId(state.next_id);
        state.owner = Some(Owner {
            id,
            gate,
            delivering: false,
        });
        id
    }

    pub(crate) fn unregister(&self, id: ConnectionId) {
        let mut state = self.state.lock().expect("连接");
        if state.owner.as_ref().is_some_and(|owner| owner.id == id)
            && let Some(owner) = state.owner.take()
        {
            owner.gate.retire();
        }
    }

    /// Existing presentation-test controls always address the effective gate.
    pub(crate) fn gate(&self) -> Option<Arc<TurnGate>> {
        self.state
            .lock()
            .expect("连接")
            .owner
            .as_ref()
            .map(|owner| Arc::clone(&owner.gate))
    }

    /// Reserve first-offering delivery only while the effective owner is idle.
    pub(crate) fn begin_delivery(self: &Arc<Self>, id: ConnectionId) -> Option<DeliveryOwner> {
        let mut state = self.state.lock().expect("连接");
        let owner = state.owner.as_mut().filter(|owner| owner.id == id)?;
        if owner.delivering || !owner.gate.is_idle() {
            return None;
        }
        owner.delivering = true;
        Some(DeliveryOwner {
            connections: Arc::clone(self),
            id,
        })
    }

    fn end_delivery(&self, id: ConnectionId) {
        if let Some(owner) = self.state.lock().expect("连接").owner.as_mut()
            && owner.id == id
        {
            owner.delivering = false;
        }
    }
}
