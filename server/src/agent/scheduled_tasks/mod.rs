//! Agent-owned scheduling and durable Scheduled Execution results.

use std::{
    collections::HashMap,
    fs,
    future::pending,
    io,
    path::{Path, PathBuf},
    sync::{Arc, LazyLock, Mutex, Weak},
    time::Duration,
};

use chrono::{DateTime, Utc};
use futures::future::BoxFuture;
use rig::{AgentBuilder, DynModel, operation, tool::rmcp::McpConnection};
use serde::{Deserialize, Serialize};
use tokio::{
    sync::{Notify, broadcast},
    task::{JoinHandle, JoinSet},
};

use super::{background_results::ResultOutbox, conversations::SourceRef};

mod execution;
mod rule;
mod store;
mod tools;

#[cfg(test)]
mod tests;

use rule::Rule;
use store::{Claim, Store};
pub(crate) use tools::AnnouncementRequest;
use tools::Management;

/// Scheduler time and wakeup source. Waking early is safe; claims recheck the time.
pub trait ScheduleClock: Send + Sync + 'static {
    fn now(&self) -> DateTime<Utc>;
    fn wait_until(&self, deadline: DateTime<Utc>) -> BoxFuture<'_, ()>;
}

pub(crate) struct SystemClock;

impl ScheduleClock for SystemClock {
    fn now(&self) -> DateTime<Utc> {
        Utc::now()
    }

    fn wait_until(&self, deadline: DateTime<Utc>) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            while let Ok(remaining) = (deadline - self.now()).to_std() {
                if remaining.is_zero() {
                    break;
                }
                // Recheck UTC periodically in case the wall clock changes.
                tokio::time::sleep(remaining.min(Duration::from_secs(30))).await;
            }
        })
    }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskType {
    #[default]
    RecordOnly,
    Announce,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct AnnouncementOrigin {
    pub turn: SourceRef,
}

/// The delivery identity and goal captured when an occurrence is claimed.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct Announcement {
    pub origin: AnnouncementOrigin,
    pub goal: String,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Outcome {
    Succeeded { summary: String },
    Failed { summary: String },
    Unknown { summary: String },
}

/// Emitted once after the live occurrence's result has committed. Durable lookup
/// remains available if a receiver is absent or falls behind. Recovery does not re-emit results.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub struct CompletedOccurrence {
    pub id: i64,
    pub task_id: i64,
    pub task_type: TaskType,
    pub scheduled_at: DateTime<Utc>,
    pub completed_at: DateTime<Utc>,
    pub outcome: Outcome,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub announcement: Option<Announcement>,
}

pub(crate) struct ScheduleRuntime {
    database: Database,
    management: Management,
    worker: JoinHandle<()>,
    completed: broadcast::Sender<CompletedOccurrence>,
}

type Database = Arc<Mutex<Option<Store>>>;
type Owners = Mutex<HashMap<PathBuf, Weak<ScheduleRuntime>>>;

// Independent Agent handles can share a data directory within one process.
// The store's file lease fences other processes, including during recovery.
static OWNERS: LazyLock<Owners> = LazyLock::new(Owners::default);

async fn access<T: Send + 'static>(
    database: &Database,
    operation: impl FnOnce(&mut Store) -> io::Result<T> + Send + 'static,
) -> io::Result<T> {
    let database = database.clone();
    tokio::task::spawn_blocking(move || {
        let mut slot = database
            .lock()
            .map_err(|_| io::Error::other("Scheduled Task store lock poisoned"))?;
        let store = slot
            .as_mut()
            .ok_or_else(|| io::Error::other("Scheduler is stopped"))?;
        operation(store)
    })
    .await?
}

impl ScheduleRuntime {
    pub(super) fn start(
        data_dir: &Path,
        clock: Arc<dyn ScheduleClock>,
        model: DynModel<operation::Completion>,
        mcp: Option<McpConnection>,
        outbox: ResultOutbox,
    ) -> io::Result<Arc<Self>> {
        fs::create_dir_all(data_dir)?;
        let data_dir = fs::canonicalize(data_dir)?;
        let mut owners = OWNERS
            .lock()
            .map_err(|_| io::Error::other("Scheduler owner lock poisoned"))?;
        if let Some(owner) = owners.get(&data_dir).and_then(Weak::upgrade) {
            return Ok(owner);
        }
        owners.retain(|_, owner| owner.strong_count() > 0);
        let database = Arc::new(Mutex::new(Some(Store::open(&data_dir, clock.now())?)));
        let changed = Arc::new(Notify::new());
        let (completed, _) = broadcast::channel(32);
        let management = Management::new(
            Arc::downgrade(&database),
            clock.clone(),
            changed.clone(),
            AgentBuilder::new(model.clone()).build(),
        );
        let worker = tokio::spawn(run(
            database.clone(),
            changed,
            clock,
            model,
            mcp,
            outbox,
            completed.clone(),
        ));
        let owner = Arc::new(Self {
            database,
            management,
            worker,
            completed,
        });
        owners.insert(data_dir, Arc::downgrade(&owner));
        Ok(owner)
    }

    pub(crate) fn management(&self) -> Management {
        self.management.clone()
    }

    pub(crate) fn subscribe(&self) -> broadcast::Receiver<CompletedOccurrence> {
        self.completed.subscribe()
    }
}

impl Drop for ScheduleRuntime {
    fn drop(&mut self) {
        self.worker.abort();
        // An immediate Agent restart can open the directory as soon as Drop
        // returns. A storage operation already in progress gets to finish.
        self.database
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .take();
    }
}

const MAX_RUNNING: usize = 4;
const STORE_RETRY: Duration = Duration::from_secs(1);

async fn run(
    database: Database,
    changed: Arc<Notify>,
    clock: Arc<dyn ScheduleClock>,
    model: DynModel<operation::Completion>,
    mcp: Option<McpConnection>,
    outbox: ResultOutbox,
    completed: broadcast::Sender<CompletedOccurrence>,
) {
    let mut running = JoinSet::new();
    let mut pending_result = None;
    loop {
        // Retry the result write with the same occurrence ID, without replaying effects.
        if let Some((claim, outcome, finished)) = pending_result.take() {
            match persist_result(&database, &claim, &outcome, finished).await {
                Ok(Some(event)) => {
                    outbox.offer_execution(event.clone());
                    let _ = completed.send(event);
                }
                Ok(None) => {}
                Err(error) => {
                    tracing::warn!(%error, occurrence = claim.id, "Scheduled result write failed");
                    pending_result = Some((claim, outcome, finished));
                    tokio::time::sleep(STORE_RETRY).await;
                    continue;
                }
            }
        }
        let trigger = if running.len() < MAX_RUNNING {
            match access(&database, |store| store.next()).await {
                Ok(next) => next,
                Err(error) => {
                    tracing::warn!(%error, "Could not read next Scheduled Task");
                    tokio::time::sleep(STORE_RETRY).await;
                    continue;
                }
            }
        } else {
            None
        };
        tokio::select! {
            biased;
            result = running.join_next(), if !running.is_empty() => {
                match result.expect("running occurrence") {
                    Ok(result) => pending_result = Some(result),
                    Err(error) => tracing::error!(%error, "Scheduled occurrence worker stopped"),
                }
            }
            _ = changed.notified() => {}
            due = async {
                match trigger {
                    Some(due) => {
                        clock.wait_until(due.at).await;
                        due
                    }
                    None => pending().await,
                }
            } => {
                let claim_clock = clock.clone();
                match access(&database, move |store| store.claim(due, claim_clock.now())).await {
                    Ok(Some(claim)) => {
                        let model = model.clone();
                        let mcp = mcp.clone();
                        let clock = clock.clone();
                        running.spawn(async move {
                            let outcome = execution::execute(&claim.instruction, model, mcp).await;
                            (claim, outcome, clock.now())
                        });
                    }
                    Ok(None) => {}
                    Err(error) => {
                        tracing::warn!(%error, "Scheduled occurrence claim failed");
                        tokio::time::sleep(STORE_RETRY).await;
                    }
                }
            }
        }
    }
}

async fn persist_result(
    database: &Database,
    claim: &Claim,
    outcome: &Outcome,
    finished: DateTime<Utc>,
) -> io::Result<Option<CompletedOccurrence>> {
    let claim = claim.clone();
    let outcome = outcome.clone();
    access(database, move |store| {
        store.finish(&claim, &outcome, finished)
    })
    .await
}
