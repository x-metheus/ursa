//! Orders observed speech and tool exchanges for each Conversation.

use std::{
    collections::{HashMap, VecDeque},
    path::PathBuf,
    sync::{
        Arc, LazyLock, Mutex, MutexGuard, Weak,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use rig::completion::Message;
use tokio::{
    sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard},
    task::spawn_blocking,
    time,
};

use super::{
    AgentError, BackgroundResultId, ConversationId, SourceRef,
    background_results::BackgroundWriteback, conversations::Sessions,
    observations::ObservationMaintenance,
};

/// A spoken reply is identified by its saved input and its ordinal within that turn.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ReplySource {
    pub(super) input: SourceRef,
    pub(super) ordinal: usize,
}

impl ReplySource {
    pub(super) fn first(input: SourceRef) -> Self {
        Self { input, ordinal: 1 }
    }

    pub(super) fn advance(&mut self) {
        self.ordinal += 1;
    }
}

/// The caller waits this long for earlier settlements before failing a new User turn.
pub(super) const WAIT_BUDGET: Duration = Duration::from_secs(2);
const FIRST_RETRY: Duration = Duration::from_millis(25);
const MAX_RETRY: Duration = Duration::from_millis(500);

#[derive(Clone, Debug, Eq, PartialEq)]
pub(super) enum SettlementId {
    Speech(ReplySource),
    Tools {
        input: SourceRef,
        batch: usize,
    },
    Background {
        input: SourceRef,
        result: BackgroundResultId,
        reservation: u64,
    },
}

impl SettlementId {
    pub(super) fn input(&self) -> &SourceRef {
        match self {
            Self::Speech(source) => &source.input,
            Self::Tools { input, .. } | Self::Background { input, .. } => input,
        }
    }
}

/// One unresolved place in Message History, owned by the segment until it is played or dropped.
pub struct PlaybackSettlement {
    writeback: HistoryWriteback,
    id: Option<SettlementId>,
}

impl PlaybackSettlement {
    /// Transfer the text supported by playback evidence to the Conversation synchronously.
    pub(crate) fn accept(self, played_text: String) {
        self.accept_playback(played_text, None);
    }

    pub(super) fn accept_background(self, played_text: String, background: BackgroundWriteback) {
        self.accept_playback(played_text, Some(background));
    }

    fn accept_playback(mut self, played_text: String, background: Option<BackgroundWriteback>) {
        let id = self.id.take().expect("playback has one settlement");
        self.writeback.resolve(
            &id,
            State::Ready {
                messages: [Message::assistant(played_text)].into(),
                background,
            },
        );
    }
}

impl Drop for PlaybackSettlement {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            self.writeback.resolve(&id, State::Omitted);
        }
    }
}

#[derive(Clone)]
pub(super) struct HistoryWriteback {
    store: Arc<Writeback>,
    observations: Arc<ObservationMaintenance>,
}

struct Writeback {
    sessions: Sessions,
    admissions: Mutex<HashMap<ConversationId, Weak<AsyncMutex<()>>>>,
    queues: Mutex<HashMap<ConversationId, VecDeque<Settlement>>>,
    changed: Notify,
    next_reservation: AtomicU64,
}

static STORES: LazyLock<Mutex<HashMap<PathBuf, Weak<Writeback>>>> = LazyLock::new(Mutex::default);

struct Settlement {
    id: SettlementId,
    state: State,
    observations: Arc<ObservationMaintenance>,
}

enum State {
    PendingPlayback,
    Ready {
        messages: Arc<[Message]>,
        background: Option<BackgroundWriteback>,
    },
    Omitted,
}

impl HistoryWriteback {
    pub(super) fn new(sessions: Sessions, observations: Arc<ObservationMaintenance>) -> Self {
        let mut stores = STORES.lock().expect("Message History store registry");
        stores.retain(|_, store| store.strong_count() != 0);
        let registration = stores.entry(sessions.root().to_path_buf()).or_default();
        let store = registration.upgrade().unwrap_or_else(|| {
            let store = Arc::new(Writeback {
                sessions,
                admissions: Mutex::default(),
                queues: Mutex::default(),
                changed: Notify::new(),
                next_reservation: AtomicU64::default(),
            });
            *registration = Arc::downgrade(&store);
            store
        });
        Self {
            store,
            observations,
        }
    }

    /// Serialize Agent turns through the point where they finish reserving and recording history.
    /// Then the next turn can wait for those settlements before taking the file writer lock.
    pub(super) async fn admit(&self, conversation: &ConversationId) -> OwnedMutexGuard<()> {
        let lock = {
            let mut admissions = self
                .store
                .admissions
                .lock()
                .expect("Conversation admission registry");
            admissions.retain(|_, lock| lock.strong_count() != 0);
            let registration = admissions.entry(conversation.clone()).or_default();
            registration.upgrade().unwrap_or_else(|| {
                let lock = Arc::new(AsyncMutex::new(()));
                *registration = Arc::downgrade(&lock);
                lock
            })
        };
        let admission = lock.lock_owned().await;
        self.drained(conversation).await;
        admission
    }

    pub(super) fn sessions(&self) -> &Sessions {
        &self.store.sessions
    }

    pub(super) fn expect_playback(&self, source: ReplySource) -> PlaybackSettlement {
        self.reserve(SettlementId::Speech(source))
    }

    pub(super) fn expect_background(
        &self,
        input: SourceRef,
        result: BackgroundResultId,
    ) -> PlaybackSettlement {
        self.reserve(SettlementId::Background {
            input,
            result,
            // An omitted attempt can still occupy a queue slot when playback retries.
            reservation: self.store.next_reservation.fetch_add(1, Ordering::Relaxed),
        })
    }

    fn reserve(&self, id: SettlementId) -> PlaybackSettlement {
        self.enqueue(id.clone(), State::PendingPlayback);
        PlaybackSettlement {
            writeback: self.clone(),
            id: Some(id),
        }
    }

    pub(super) fn record_tools(&self, input: &SourceRef, batch: usize, messages: Vec<Message>) {
        if !messages.is_empty() {
            self.enqueue(
                SettlementId::Tools {
                    input: input.clone(),
                    batch,
                },
                State::Ready {
                    messages: messages.into(),
                    background: None,
                },
            );
        }
    }

    /// Existing entries stay in the queue until the Conversation writer releases its lock.
    async fn drained(&self, conversation: &ConversationId) {
        loop {
            let changed = self.store.changed.notified();
            if !self.queues().contains_key(conversation) {
                return;
            }
            changed.await;
        }
    }

    fn queues(&self) -> MutexGuard<'_, HashMap<ConversationId, VecDeque<Settlement>>> {
        self.store
            .queues
            .lock()
            .expect("Conversation settlement queue")
    }

    fn enqueue(&self, id: SettlementId, state: State) {
        let conversation = id.input().conversation.clone();
        let mut queues = self.queues();
        let queue = queues.entry(conversation.clone()).or_default();
        let start = queue.is_empty();
        queue.push_back(Settlement {
            id,
            state,
            observations: Arc::clone(&self.observations),
        });
        drop(queues);
        if start {
            let writeback = self.clone();
            tokio::spawn(async move { writeback.write(conversation).await });
        }
    }

    fn resolve(&self, id: &SettlementId, state: State) {
        let mut queues = self.queues();
        let slot = queues
            .get_mut(&id.input().conversation)
            .and_then(|queue| queue.iter_mut().find(|entry| &entry.id == id))
            .expect("playback settlement is reserved before publication");
        debug_assert!(matches!(slot.state, State::PendingPlayback));
        slot.state = state;
        drop(queues);
        self.store.changed.notify_waiters();
    }

    async fn write(&self, conversation: ConversationId) {
        let mut retry = FIRST_RETRY;
        loop {
            let changed = self.store.changed.notified();
            let ready = {
                let mut queues = self.queues();
                let queue = queues
                    .get_mut(&conversation)
                    .expect("active Conversation queue");
                while matches!(
                    queue.front().map(|entry| &entry.state),
                    Some(State::Omitted)
                ) {
                    queue.pop_front();
                }
                match queue.front() {
                    None => {
                        queues.remove(&conversation);
                        self.store.changed.notify_waiters();
                        return;
                    }
                    Some(Settlement {
                        state: State::Ready { messages, .. },
                        id,
                        observations,
                    }) => Some((id.clone(), Arc::clone(messages), Arc::clone(observations))),
                    Some(_) => None,
                }
            };
            let Some((id, messages, observations)) = ready else {
                changed.await;
                continue;
            };
            let result = self.persist(id.clone(), messages).await;
            match result {
                Ok(appended) => {
                    if appended {
                        observations.schedule(&conversation);
                    }
                    let written = {
                        let mut queues = self.queues();
                        let queue = queues
                            .get_mut(&conversation)
                            .expect("active Conversation queue");
                        // Only this worker removes the head. Keep it until the next iteration.
                        let head = queue.front_mut().expect("settlement being written");
                        std::mem::replace(&mut head.state, State::Omitted)
                    };
                    // A missing source or already saved result also retires the settlement.
                    // Finish outside the queue lock, since playback acquires the outbox first.
                    if let State::Ready {
                        background: Some(background),
                        ..
                    } = written
                    {
                        background.finish();
                    }
                    retry = FIRST_RETRY;
                }
                Err(error) => {
                    tracing::warn!(%error, %conversation, ?id, "Message History writeback failed");
                    time::sleep(retry).await;
                    retry = (retry * 2).min(MAX_RETRY);
                }
            }
        }
    }

    async fn persist(
        &self,
        id: SettlementId,
        messages: Arc<[Message]>,
    ) -> Result<bool, AgentError> {
        let sessions = self.store.sessions.clone();
        spawn_blocking(move || {
            let mut writer = sessions.writer(id.input().conversation.clone())?;
            writer.save_settlement(&id, &messages)
        })
        .await?
    }
}
