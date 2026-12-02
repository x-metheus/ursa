//! Bounded foreground context snapshots keyed by their persisted versions.
//!
//! A foreground turn reads three stored inputs: the Conversation's Message
//! History, its Observational Memory and the user's Working Memory. Each has
//! its own cache with its own capacity:
//!
//! - Message History is keyed by store root and Conversation, and validated by
//!   the Rig log's version stamp, which changes whenever the log changes and so
//!   subsumes the loaded Conversation's lineage and revision.
//! - Observational Memory is keyed the same way and validated by its own file
//!   stamp plus the Message History version it was validated against, so a
//!   background Observation write or an append both retire it.
//! - Working Memory is user-scoped and validated by its own file stamp and the
//!   serialized Persona, so an automatic update with an unchanged
//!   `explicit_revision` still retires it.
//!
//! Every cache entry is published only after a fresh read of the same stamp,
//! and a stale entry is dropped rather than kept, so capacity always bounds
//! live entries. Counters record storage reads, Observation source hashes, hits,
//! misses and evictions for tests to assert that a warm turn neither reads nor
//! re-hashes the same bytes.

use std::{
    collections::VecDeque,
    fs, io,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::SystemTime,
};

use rig::conversation::{Conversation, Lineage};
use rig_memory::SessionError;

use super::{
    AgentError, Persona,
    conversations::{ConversationId, Sessions},
    observations::{self, Observations, ValidatedObservations},
    working_memory::{ProfilePrompt, WorkingMemory},
};

const HISTORY_CAPACITY: usize = 8;
const OBSERVATION_CAPACITY: usize = 16;

/// Foreground context cache activity for one Agent, shared by clones of that Agent.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
#[must_use]
pub struct TurnCacheStats {
    /// Loads of persisted Message History, excluding Rig's save-time checks.
    pub history_reads: u64,
    /// Loads of persisted Observational Memory, including checks for a missing file.
    pub observation_reads: u64,
    /// Loads of persisted Working Memory, including checks for a missing file.
    pub working_memory_reads: u64,
    /// Original messages hashed during foreground Observation source validation.
    pub observation_hashes: u64,
    /// Cache lookups served by a matching version across all three caches.
    pub hits: u64,
    /// Cache lookups that fell back to storage across all three caches.
    pub misses: u64,
    /// Conversation entries evicted because their cache reached capacity.
    pub evictions: u64,
    /// Timings from the most recent turn that completed model preparation.
    pub latest_timings: Option<TurnPreparationTimings>,
}

/// Elapsed foreground preparation stages in microseconds, rounded down.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
#[non_exhaustive]
#[must_use]
pub struct TurnPreparationTimings {
    /// Loading Message History and committing the new input under the turn locks.
    pub input_persistence_us: u128,
    /// Projecting Observational Memory and pairing tool calls with results.
    pub context_projection_us: u128,
    /// Assembling the model preamble from static, saved, and per-turn context.
    pub model_preparation_us: u128,
}

pub(super) struct TurnCache {
    persona: Arc<str>,
    entries: Mutex<Entries>,
    history_reads: AtomicU64,
    observation_reads: AtomicU64,
    working_memory_reads: AtomicU64,
    observation_hashes: AtomicU64,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
}

struct Entries {
    history: Lru<ConversationKey, CachedHistory>,
    observations: Lru<ConversationKey, CachedObservations>,
    working_memory: Option<CachedWorkingMemory>,
    latest_timings: Option<TurnPreparationTimings>,
}

type ConversationKey = (PathBuf, ConversationId);

#[derive(Default)]
pub(super) struct HistorySnapshot {
    pub(super) conversation: Conversation,
    version: Option<HistoryVersion>,
}

struct CachedHistory {
    version: HistoryVersion,
    conversation: Arc<Conversation>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct HistoryVersion {
    file: FileVersion,
    lineage: Lineage,
    revision: u64,
}

impl HistoryVersion {
    fn new(file: FileVersion, conversation: &Conversation) -> Self {
        Self {
            file,
            lineage: conversation.lineage(),
            revision: conversation.revision(),
        }
    }
}

struct CachedObservations {
    file: FileVersion,
    history: HistoryVersion,
    validated: Arc<ValidatedObservations>,
}

struct CachedWorkingMemory {
    path: PathBuf,
    file: FileVersion,
    persona: Arc<str>,
    prompt: Arc<ProfilePrompt>,
}

impl TurnCache {
    pub(super) fn new(persona: &Persona) -> serde_json::Result<Self> {
        Ok(Self::with_capacity(
            serde_json::to_string(persona)?.into(),
            HISTORY_CAPACITY,
            OBSERVATION_CAPACITY,
        ))
    }

    fn with_capacity(persona: Arc<str>, history: usize, observations: usize) -> Self {
        Self {
            persona,
            entries: Mutex::new(Entries {
                history: Lru::new(history),
                observations: Lru::new(observations),
                working_memory: None,
                latest_timings: None,
            }),
            history_reads: AtomicU64::default(),
            observation_reads: AtomicU64::default(),
            working_memory_reads: AtomicU64::default(),
            observation_hashes: AtomicU64::default(),
            hits: AtomicU64::default(),
            misses: AtomicU64::default(),
            evictions: AtomicU64::default(),
        }
    }

    pub(super) fn stats(&self) -> TurnCacheStats {
        TurnCacheStats {
            history_reads: self.history_reads.load(Relaxed),
            observation_reads: self.observation_reads.load(Relaxed),
            working_memory_reads: self.working_memory_reads.load(Relaxed),
            observation_hashes: self.observation_hashes.load(Relaxed),
            hits: self.hits.load(Relaxed),
            misses: self.misses.load(Relaxed),
            evictions: self.evictions.load(Relaxed),
            latest_timings: self.entries().latest_timings,
        }
    }

    pub(super) fn record_timings(&self, timings: TurnPreparationTimings) {
        self.entries().latest_timings = Some(timings);
    }

    /// Load under the turn and deletion visibility locks. Publication follows a successful save.
    pub(super) fn history(
        &self,
        sessions: &Sessions,
        id: &ConversationId,
    ) -> Result<HistorySnapshot, SessionError> {
        let path = sessions.log_path(id);
        let file = FileVersion::read(&path).ok();
        let key = conversation_key(sessions, id);
        let cached = self
            .entries()
            .history
            .get(&key, |entry| Some(entry.version.file) == file)
            .map(|entry| (entry.version, Arc::clone(&entry.conversation)));
        if let Some((version, conversation)) = cached {
            self.hits.fetch_add(1, Relaxed);
            return Ok(HistorySnapshot {
                conversation: (*conversation).clone(),
                version: Some(version),
            });
        }
        self.misses.fetch_add(1, Relaxed);
        self.history_reads.fetch_add(1, Relaxed);
        let conversation = sessions.load(id)?;
        let version =
            unchanged_file(&path, file).map(|file| HistoryVersion::new(file, &conversation));
        Ok(HistorySnapshot {
            conversation,
            version,
        })
    }

    /// Publish a saved append while both locks still protect this version of Message History.
    pub(super) fn history_appended(
        &self,
        sessions: &Sessions,
        id: &ConversationId,
        history: &mut HistorySnapshot,
    ) {
        let file = FileVersion::read(&sessions.log_path(id)).ok();
        let previous = history.version;
        history.version = file.map(|file| HistoryVersion::new(file, &history.conversation));
        let Some(version) = history.version else {
            return;
        };
        let key = conversation_key(sessions, id);
        let conversation = Arc::new(history.conversation.clone());
        let mut entries = self.entries();
        // Only locally saved appends can extend an existing validation. Reloads must
        // validate their sources again, even if the new log reports the same lineage.
        if let Some(previous) = previous
            && previous.lineage == version.lineage
            && let Some(observations) = entries.observations.find_mut(&key)
            && observations.history == previous
            && observations.validated.reusable_after_append
        {
            observations.history = version;
        }
        if entries.history.insert(
            key,
            CachedHistory {
                version,
                conversation,
            },
        ) {
            self.evictions.fetch_add(1, Relaxed);
        }
    }

    pub(super) fn observations(
        &self,
        sessions: &Sessions,
        id: &ConversationId,
        history: &HistorySnapshot,
    ) -> Result<Arc<ValidatedObservations>, AgentError> {
        let path = sessions.file_path(&observations::file(id));
        let file = FileVersion::read(&path).ok();
        let key = conversation_key(sessions, id);
        let cached = self
            .entries()
            .observations
            .get(&key, |entry| {
                Some(entry.file) == file && Some(entry.history) == history.version
            })
            .map(|entry| Arc::clone(&entry.validated));
        if let Some(cached) = cached {
            self.hits.fetch_add(1, Relaxed);
            return Ok(cached);
        }
        self.misses.fetch_add(1, Relaxed);
        self.observation_reads.fetch_add(1, Relaxed);
        let mut hashes = 0;
        let validated =
            Observations::load_validated(sessions, id, &history.conversation, || hashes += 1)?;
        self.observation_hashes.fetch_add(hashes, Relaxed);
        let validated = Arc::new(validated);
        // The maintenance worker can publish a new file while foreground validation runs.
        if let Some(history) = history.version
            && let Some(file) = unchanged_file(&path, file)
            && self.entries().observations.insert(
                key,
                CachedObservations {
                    file,
                    history,
                    validated: Arc::clone(&validated),
                },
            )
        {
            self.evictions.fetch_add(1, Relaxed);
        }
        Ok(validated)
    }

    pub(super) fn working_memory(&self, memory: &WorkingMemory) -> io::Result<Arc<ProfilePrompt>> {
        let path = memory.path();
        let file = FileVersion::read(path).ok();
        let cached = self
            .entries()
            .working_memory
            .as_ref()
            .filter(|entry| {
                entry.path == path && Some(entry.file) == file && entry.persona == self.persona
            })
            .map(|entry| Arc::clone(&entry.prompt));
        if let Some(cached) = cached {
            self.hits.fetch_add(1, Relaxed);
            return Ok(cached);
        }
        self.misses.fetch_add(1, Relaxed);
        self.working_memory_reads.fetch_add(1, Relaxed);
        let prompt = Arc::new(memory.prompt_context(&self.persona)?);
        if prompt.explicit_revision.is_some()
            && let Some(file) = unchanged_file(path, file)
        {
            self.entries().working_memory = Some(CachedWorkingMemory {
                path: path.to_owned(),
                file,
                persona: Arc::clone(&self.persona),
                prompt: Arc::clone(&prompt),
            });
        }
        Ok(prompt)
    }

    fn entries(&self) -> MutexGuard<'_, Entries> {
        self.entries.lock().expect("foreground turn cache poisoned")
    }
}

fn conversation_key(sessions: &Sessions, id: &ConversationId) -> ConversationKey {
    (sessions.root().to_owned(), id.clone())
}

fn unchanged_file(path: &Path, before: Option<FileVersion>) -> Option<FileVersion> {
    before.filter(|version| FileVersion::read(path).ok() == Some(*version))
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum FileVersion {
    Missing,
    Present {
        len: u64,
        modified: SystemTime,
        #[cfg(unix)]
        identity: (u64, u64, i64, i64),
    },
}

impl FileVersion {
    fn read(path: &Path) -> io::Result<Self> {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;

        match fs::metadata(path) {
            Ok(metadata) => Ok(Self::Present {
                len: metadata.len(),
                modified: metadata.modified()?,
                #[cfg(unix)]
                identity: (
                    metadata.dev(),
                    metadata.ino(),
                    metadata.ctime(),
                    metadata.ctime_nsec(),
                ),
            }),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(Self::Missing),
            Err(error) => Err(error),
        }
    }
}

// At these capacities, linear lookup keeps the recency order in one bounded collection.
struct Lru<K, V> {
    entries: VecDeque<(K, V)>,
    capacity: usize,
}

impl<K: Eq, V> Lru<K, V> {
    fn new(capacity: usize) -> Self {
        Self {
            entries: VecDeque::with_capacity(capacity),
            capacity,
        }
    }

    fn get(&mut self, key: &K, valid: impl FnOnce(&V) -> bool) -> Option<&V> {
        let index = self.entries.iter().position(|(stored, _)| stored == key)?;
        if !valid(&self.entries[index].1) {
            // A stale entry can never validate again, so it must not hold capacity.
            self.entries.remove(index);
            return None;
        }
        let entry = self.entries.remove(index)?;
        self.entries.push_back(entry);
        self.entries.back().map(|(_, value)| value)
    }

    fn find_mut(&mut self, key: &K) -> Option<&mut V> {
        self.entries
            .iter_mut()
            .find_map(|(stored, entry)| (stored == key).then_some(entry))
    }

    fn insert(&mut self, key: K, value: V) -> bool {
        if self.capacity == 0 {
            return false;
        }
        self.entries.retain(|(stored, _)| *stored != key);
        let evicted = self.entries.len() == self.capacity;
        if evicted {
            self.entries.pop_front();
        }
        self.entries.push_back((key, value));
        evicted
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.entries.len()
    }
}

#[cfg(test)]
impl Entries {
    fn cached_histories(&self) -> usize {
        self.history.len()
    }

    fn cached_observations(&self) -> usize {
        self.observations.len()
    }
}

#[cfg(test)]
mod tests {
    use rig::completion::Message;

    use super::*;

    fn conversation_id(name: &str) -> ConversationId {
        name.parse().expect("a conversation ID")
    }

    #[test]
    fn lru_evicts_the_least_recently_used_entry() {
        let mut lru = Lru::new(2);
        assert!(!lru.insert("a", 1));
        assert!(!lru.insert("b", 2));
        assert_eq!(lru.get(&"a", |_| true), Some(&1));

        assert!(lru.insert("c", 3), "only the oldest entry is dropped");
        assert_eq!(lru.get(&"b", |_| true), None);
        assert_eq!(lru.get(&"a", |_| true), Some(&1));
        assert_eq!(lru.get(&"c", |_| true), Some(&3));
        assert_eq!(lru.len(), 2);
    }

    #[test]
    fn lru_replaces_a_repeated_key_without_evicting() {
        let mut lru = Lru::new(2);
        lru.insert("a", 1);
        lru.insert("b", 2);

        assert!(!lru.insert("a", 3));
        assert_eq!(lru.len(), 2);
        assert_eq!(lru.get(&"a", |_| true), Some(&3));
        assert_eq!(lru.get(&"b", |_| true), Some(&2));
    }

    #[test]
    fn lru_drops_a_stale_entry_instead_of_holding_its_capacity() {
        let mut lru = Lru::new(2);
        lru.insert("a", 1);
        lru.insert("b", 2);

        assert_eq!(lru.get(&"a", |_| false), None);
        assert_eq!(lru.len(), 1);
        assert!(!lru.insert("c", 3), "the stale entry freed its capacity");
        assert_eq!(lru.len(), 2);
        assert_eq!(lru.get(&"b", |_| true), Some(&2));
        assert_eq!(lru.get(&"c", |_| true), Some(&3));
    }

    #[test]
    fn zero_capacity_never_retains_an_entry() {
        let mut lru = Lru::new(0);

        assert!(!lru.insert("a", 1));
        assert_eq!(lru.len(), 0);
        assert_eq!(lru.get(&"a", |_| true), None);
    }

    #[test]
    fn caches_keep_only_their_capacity_of_conversations() {
        let dir = tempfile::tempdir().expect("a temporary data directory");
        let sessions = Sessions::open(dir.path()).expect("the sessions store");
        let cache = TurnCache::with_capacity("{}".into(), 1, 1);

        for name in ["first", "second"] {
            let id = conversation_id(name);
            let mut history = Conversation::new();
            history.push(Message::user("question"));
            sessions.save(&id, &mut history).expect("a saved history");
            let mut snapshot = cache.history(&sessions, &id).expect("a loaded history");
            cache.history_appended(&sessions, &id, &mut snapshot);
            cache
                .observations(&sessions, &id, &snapshot)
                .expect("loaded observations");
        }

        assert_eq!(cache.entries().cached_histories(), 1);
        assert_eq!(cache.entries().cached_observations(), 1);
        assert_eq!(cache.stats().evictions, 2);
        assert_eq!(cache.stats().history_reads, 2);
        assert_eq!(cache.stats().observation_reads, 2);
    }

    #[test]
    fn a_warm_history_is_served_without_reading_the_log_again() {
        let dir = tempfile::tempdir().expect("a temporary data directory");
        let sessions = Sessions::open(dir.path()).expect("the sessions store");
        let cache = TurnCache::with_capacity("{}".into(), 4, 4);
        let id = conversation_id("warm");
        let mut history = Conversation::new();
        history.push(Message::user("question"));
        sessions.save(&id, &mut history).expect("a saved history");

        let mut cold = cache.history(&sessions, &id).expect("a loaded history");
        cold.conversation.push(Message::user("second question"));
        sessions
            .save(&id, &mut cold.conversation)
            .expect("a saved history");
        cache.history_appended(&sessions, &id, &mut cold);

        let warm = cache.history(&sessions, &id).expect("a cached history");
        assert_eq!(warm.conversation.messages().len(), 2);
        assert_eq!(cache.stats().history_reads, 1);
        assert_eq!(cache.stats().hits, 1);
    }

    #[test]
    fn an_external_append_invalidates_the_cached_history() {
        let dir = tempfile::tempdir().expect("a temporary data directory");
        let sessions = Sessions::open(dir.path()).expect("the sessions store");
        let cache = TurnCache::with_capacity("{}".into(), 4, 4);
        let id = conversation_id("shared");
        let mut history = Conversation::new();
        history.push(Message::user("question"));
        sessions.save(&id, &mut history).expect("a saved history");
        let mut snapshot = cache.history(&sessions, &id).expect("a loaded history");
        cache.history_appended(&sessions, &id, &mut snapshot);

        let mut external = sessions.load(&id).expect("another Agent's history");
        external.push(Message::assistant("external reply"));
        sessions
            .save(&id, &mut external)
            .expect("another Agent's save");

        let reloaded = cache.history(&sessions, &id).expect("a reloaded history");
        assert_eq!(reloaded.conversation.messages().len(), 2);
        assert_eq!(cache.stats().history_reads, 2);
        assert_eq!(cache.stats().misses, 2);
    }
}
