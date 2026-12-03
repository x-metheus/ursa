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

#[cfg(test)]
use std::sync::mpsc;

use rig::conversation::{Conversation, Lineage};

use super::{
    AgentError, Persona,
    conversations::{ConversationId, Sessions},
    observations::{self, Observations, ValidatedObservations},
    working_memory::{ProfilePrompt, prompt_context_at},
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
    /// Read-only candidate snapshots captured while a device was recording.
    pub preheat_candidates: u64,
    /// Captured candidates a submitted turn reused because the Message History version matched.
    pub preheat_reuses: u64,
    /// Captured candidates a submitted turn rejected because the Message History version changed.
    pub preheat_discards: u64,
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
    preheat_candidates: AtomicU64,
    preheat_reuses: AtomicU64,
    preheat_discards: AtomicU64,
    #[cfg(test)]
    latch: Mutex<Option<Arc<CandidateLatch>>>,
}

#[cfg(test)]
pub(crate) struct CandidateLatch {
    stage: &'static str,
    reached: mpsc::Sender<()>,
    released: Mutex<mpsc::Receiver<()>>,
}

#[cfg(test)]
impl CandidateLatch {
    pub(crate) fn pair(stage: &'static str) -> (Arc<Self>, mpsc::Receiver<()>, mpsc::Sender<()>) {
        let (reached, wait_reached) = mpsc::channel();
        let (release, released) = mpsc::channel();
        let latch = Arc::new(Self {
            stage,
            reached,
            released: Mutex::new(released),
        });
        (latch, wait_reached, release)
    }

    fn pause(&self) {
        if self.reached.send(()).is_ok() {
            let _ = self.released.lock().expect("candidate latch").recv();
        }
    }
}

struct Entries {
    history: Lru<ConversationKey, CachedHistory>,
    observations: Lru<ConversationKey, CachedObservations>,
    working_memory: Option<CachedWorkingMemory>,
    latest_timings: Option<TurnPreparationTimings>,
}

type ConversationKey = (PathBuf, ConversationId);

pub(super) struct HistorySnapshot {
    pub(super) conversation: Conversation,
    pub(super) version: Option<HistoryVersion>,
}

struct CachedHistory {
    version: HistoryVersion,
    conversation: Arc<Conversation>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) struct HistoryVersion {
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

/// A discardable snapshot read while a device records a voice turn.
pub(super) struct TurnCandidate {
    store: PathBuf,
    conversation: ConversationId,
    history: HistorySnapshot,
    observations: Option<CachedObservations>,
    working_memory: Option<CachedWorkingMemory>,
}

impl TurnCandidate {
    pub(super) fn belongs_to(&self, sessions: &Sessions, id: &ConversationId) -> bool {
        self.store == sessions.root() && self.conversation == *id
    }

    /// Whether this candidate was read at exactly `history`'s current version.
    pub(super) fn recorded_at(&self, version: Option<HistoryVersion>) -> bool {
        self.history.version.is_some() && self.history.version == version
    }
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
            preheat_candidates: AtomicU64::default(),
            preheat_reuses: AtomicU64::default(),
            preheat_discards: AtomicU64::default(),
            #[cfg(test)]
            latch: Mutex::default(),
        }
    }

    #[cfg(test)]
    pub(super) fn latch(&self, latch: Arc<CandidateLatch>) {
        *self.latch.lock().expect("candidate latch") = Some(latch);
    }

    #[cfg(test)]
    fn pause_candidate_at(&self, stage: &str) -> Option<Arc<CandidateLatch>> {
        let latch = self
            .latch
            .lock()
            .expect("candidate latch")
            .take_if(|latch| latch.stage == stage)?;
        latch.pause();
        Some(latch)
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
            preheat_candidates: self.preheat_candidates.load(Relaxed),
            preheat_reuses: self.preheat_reuses.load(Relaxed),
            preheat_discards: self.preheat_discards.load(Relaxed),
            latest_timings: self.entries().latest_timings,
        }
    }

    pub(super) fn record_timings(&self, timings: TurnPreparationTimings) {
        self.entries().latest_timings = Some(timings);
    }

    /// Capture the inputs for a recording turn without taking the turn or visibility lock.
    ///
    /// Lookups can reuse matching cache entries. Storage reads stay local to the candidate,
    /// and each part keeps its version for revalidation on submission.
    pub(super) fn candidate(
        &self,
        sessions: &Sessions,
        id: &ConversationId,
        profile: &Path,
    ) -> Result<TurnCandidate, AgentError> {
        let path = sessions.log_path(id);
        let file = FileVersion::read(&path).ok();
        let history = match self.peek_history(sessions, id, file) {
            Some((version, conversation)) => HistorySnapshot {
                conversation: (*conversation).clone(),
                version: Some(version),
            },
            None => self.read_history(sessions, id, &path, file)?,
        };
        // Keep the reached channel open until the capture has finished its remaining reads.
        #[cfg(test)]
        let _capture_latch = self.pause_candidate_at("capture");
        let observations = (|| {
            let path = sessions.file_path(&observations::file(id));
            let before = FileVersion::read(&path).ok();
            let (file, validated) = match self.peek_observations(sessions, id, before, &history) {
                Some(validated) => (before?, validated),
                None => {
                    let validated = self
                        .read_observations(sessions, id, &history.conversation)
                        .ok()?;
                    (unchanged_file(&path, before)?, validated)
                }
            };
            Some(CachedObservations {
                file,
                history: history.version?,
                validated,
            })
        })();
        let working_memory = (|| {
            let before = FileVersion::read(profile).ok();
            let (file, prompt) = match self.cached_profile(profile, before) {
                Some(prompt) => (before?, prompt),
                None => {
                    let prompt = self.read_profile(profile).ok()?;
                    prompt.explicit_revision?;
                    (unchanged_file(profile, before)?, prompt)
                }
            };
            Some(CachedWorkingMemory {
                path: profile.to_owned(),
                file,
                persona: Arc::clone(&self.persona),
                prompt,
            })
        })();
        self.preheat_candidates.fetch_add(1, Relaxed);
        Ok(TurnCandidate {
            store: sessions.root().to_owned(),
            conversation: id.clone(),
            history,
            observations,
            working_memory,
        })
    }

    /// Re-read the log version under the turn and visibility locks before using a candidate.
    /// Publication follows a successful save.
    pub(super) fn history(
        &self,
        sessions: &Sessions,
        id: &ConversationId,
        candidate: Option<&TurnCandidate>,
    ) -> Result<HistorySnapshot, AgentError> {
        let path = sessions.log_path(id);
        let file = FileVersion::read(&path).ok();
        if let Some((version, conversation)) = self.cached_history(sessions, id, file) {
            return Ok(HistorySnapshot {
                conversation: (*conversation).clone(),
                version: Some(version),
            });
        }
        if let Some(candidate) = candidate {
            if let Some(version) = candidate.history.version.filter(|v| Some(v.file) == file) {
                self.preheat_reuses.fetch_add(1, Relaxed);
                return Ok(HistorySnapshot {
                    conversation: candidate.history.conversation.clone(),
                    version: Some(version),
                });
            }
            self.preheat_discards.fetch_add(1, Relaxed);
        }
        self.read_history(sessions, id, &path, file)
    }

    fn peek_history(
        &self,
        sessions: &Sessions,
        id: &ConversationId,
        file: Option<FileVersion>,
    ) -> Option<(HistoryVersion, Arc<Conversation>)> {
        let key = conversation_key(sessions, id);
        let cached = self
            .entries()
            .history
            .peek(&key, |entry| Some(entry.version.file) == file)
            .map(|entry| (entry.version, Arc::clone(&entry.conversation)))?;
        self.hits.fetch_add(1, Relaxed);
        Some(cached)
    }

    fn cached_history(
        &self,
        sessions: &Sessions,
        id: &ConversationId,
        file: Option<FileVersion>,
    ) -> Option<(HistoryVersion, Arc<Conversation>)> {
        let key = conversation_key(sessions, id);
        let cached = self
            .entries()
            .history
            .get(&key, |entry| Some(entry.version.file) == file)
            .map(|entry| (entry.version, Arc::clone(&entry.conversation)))?;
        self.hits.fetch_add(1, Relaxed);
        Some(cached)
    }

    fn read_history(
        &self,
        sessions: &Sessions,
        id: &ConversationId,
        path: &Path,
        file: Option<FileVersion>,
    ) -> Result<HistorySnapshot, AgentError> {
        self.misses.fetch_add(1, Relaxed);
        self.history_reads.fetch_add(1, Relaxed);
        let conversation = sessions.load(id)?;
        let version =
            unchanged_file(path, file).map(|file| HistoryVersion::new(file, &conversation));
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
        history: &Conversation,
        previous: Option<HistoryVersion>,
    ) -> Option<HistoryVersion> {
        let file = FileVersion::read(&sessions.log_path(id)).ok()?;
        let version = HistoryVersion::new(file, history);
        let key = conversation_key(sessions, id);
        let conversation = Arc::new(history.clone());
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
        Some(version)
    }

    /// Use candidate observations only after two matching file stamp checks under both
    /// locks. A detected change discards the candidate and reloads from storage. The
    /// candidate's source validation must also remain valid after the turn's append.
    pub(super) fn observations(
        &self,
        sessions: &Sessions,
        id: &ConversationId,
        history: &Conversation,
        version: Option<HistoryVersion>,
        candidate: Option<&TurnCandidate>,
    ) -> Result<Arc<ValidatedObservations>, AgentError> {
        let path = sessions.file_path(&observations::file(id));
        let file = FileVersion::read(&path).ok();
        if let Some(cached) = self.cached_observations(sessions, id, file, version) {
            return Ok(cached);
        }
        let recorded = candidate
            .and_then(|candidate| candidate.observations.as_ref())
            .filter(|entry| {
                Some(entry.file) == file
                    && entry.validated.reusable_after_append
                    && Some(entry.history.lineage) == version.map(|version| version.lineage)
            })
            .and_then(|entry| {
                #[cfg(test)]
                let _latch = self.pause_candidate_at("observations");
                unchanged_file(&path, file).map(|file| (file, Arc::clone(&entry.validated)))
            });
        let (verified, validated) = match recorded {
            Some((file, validated)) => (Some(file), validated),
            None => {
                let validated = self.read_observations(sessions, id, history)?;
                let verified = version.and_then(|_| unchanged_file(&path, file));
                (verified, validated)
            }
        };
        if let Some(history) = version
            && let Some(file) = verified
            && self.entries().observations.insert(
                conversation_key(sessions, id),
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

    fn peek_observations(
        &self,
        sessions: &Sessions,
        id: &ConversationId,
        file: Option<FileVersion>,
        history: &HistorySnapshot,
    ) -> Option<Arc<ValidatedObservations>> {
        let key = conversation_key(sessions, id);
        let cached = self
            .entries()
            .observations
            .peek(&key, |entry| {
                Some(entry.file) == file && Some(entry.history) == history.version
            })
            .map(|entry| Arc::clone(&entry.validated))?;
        self.hits.fetch_add(1, Relaxed);
        Some(cached)
    }

    fn cached_observations(
        &self,
        sessions: &Sessions,
        id: &ConversationId,
        file: Option<FileVersion>,
        version: Option<HistoryVersion>,
    ) -> Option<Arc<ValidatedObservations>> {
        let key = conversation_key(sessions, id);
        let cached = self
            .entries()
            .observations
            .get(&key, |entry| {
                Some(entry.file) == file && Some(entry.history) == version
            })
            .map(|entry| Arc::clone(&entry.validated))?;
        self.hits.fetch_add(1, Relaxed);
        Some(cached)
    }

    fn read_observations(
        &self,
        sessions: &Sessions,
        id: &ConversationId,
        history: &Conversation,
    ) -> Result<Arc<ValidatedObservations>, AgentError> {
        self.misses.fetch_add(1, Relaxed);
        self.observation_reads.fetch_add(1, Relaxed);
        let mut hashes = 0;
        let validated = Observations::load_validated(sessions, id, history, || hashes += 1)?;
        self.observation_hashes.fetch_add(hashes, Relaxed);
        Ok(Arc::new(validated))
    }

    /// Use a candidate profile only after two matching file stamp checks under the turn
    /// and visibility locks. A detected change discards the candidate and reloads from storage.
    pub(super) fn working_memory(
        &self,
        path: &Path,
        candidate: Option<&TurnCandidate>,
    ) -> io::Result<Arc<ProfilePrompt>> {
        let file = FileVersion::read(path).ok();
        if let Some(cached) = self.cached_profile(path, file) {
            return Ok(cached);
        }
        let recorded = candidate
            .and_then(|candidate| candidate.working_memory.as_ref())
            .filter(|entry| {
                entry.path == path && Some(entry.file) == file && entry.persona == self.persona
            })
            .and_then(|entry| {
                #[cfg(test)]
                let _latch = self.pause_candidate_at("profile");
                unchanged_file(path, file).map(|file| (file, Arc::clone(&entry.prompt)))
            });
        let (verified, prompt) = match recorded {
            Some((file, prompt)) => (Some(file), prompt),
            None => {
                let prompt = self.read_profile(path)?;
                (unchanged_file(path, file), prompt)
            }
        };
        if prompt.explicit_revision.is_some()
            && let Some(file) = verified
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

    fn cached_profile(&self, path: &Path, file: Option<FileVersion>) -> Option<Arc<ProfilePrompt>> {
        let cached = self
            .entries()
            .working_memory
            .as_ref()
            .filter(|entry| {
                entry.path == path && Some(entry.file) == file && entry.persona == self.persona
            })
            .map(|entry| Arc::clone(&entry.prompt))?;
        self.hits.fetch_add(1, Relaxed);
        Some(cached)
    }

    fn read_profile(&self, path: &Path) -> io::Result<Arc<ProfilePrompt>> {
        self.misses.fetch_add(1, Relaxed);
        self.working_memory_reads.fetch_add(1, Relaxed);
        Ok(Arc::new(prompt_context_at(path, &self.persona)?))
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

    /// Read-only lookup used by Recording Preheat so it neither reorders nor evicts entries.
    fn peek(&self, key: &K, valid: impl FnOnce(&V) -> bool) -> Option<&V> {
        let (_, value) = self.entries.iter().find(|(stored, _)| stored == key)?;
        valid(value).then_some(value)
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
    fn a_cold_data_directory_stays_absent_while_a_candidate_is_read() {
        let dir = tempfile::tempdir().unwrap();
        let data = dir.path().join("data");
        let sessions = Sessions::peek(&data).unwrap();
        let cache = TurnCache::with_capacity("{}".into(), 4, 4);

        assert!(
            cache
                .candidate(
                    &sessions,
                    &conversation_id("cold"),
                    &data.join("working-memory.json"),
                )
                .is_ok()
        );
        assert!(!data.exists());
        let stats = cache.stats();
        assert_eq!(stats.preheat_candidates, 1);
        assert_eq!(stats.history_reads, 1);
        assert_eq!(stats.observation_reads, 1);
        assert_eq!(stats.working_memory_reads, 1);
        // A prewarm performs the same three cache lookups as a foreground turn.
        assert_eq!(stats.hits, 0);
        assert_eq!(stats.misses, 3);
    }

    #[test]
    fn capturing_a_candidate_takes_neither_the_turn_nor_the_visibility_lock() {
        let dir = tempfile::tempdir().unwrap();
        let sessions = Sessions::open(dir.path()).unwrap();
        let id = conversation_id("locked");
        let _turn = sessions.lock_turn(&id).unwrap();
        let _visibility = sessions.lock_visibility(false).unwrap();
        let cache = TurnCache::with_capacity("{}".into(), 4, 4);

        assert!(
            cache
                .candidate(&sessions, &id, &dir.path().join("working-memory.json"))
                .is_ok()
        );
    }

    #[test]
    fn a_candidate_never_publishes_into_the_shared_cache() {
        let dir = tempfile::tempdir().unwrap();
        let sessions = Sessions::open(dir.path()).unwrap();
        let id = conversation_id("seeded");
        sessions
            .writer(id.clone())
            .unwrap()
            .save_input(Message::user("Question"))
            .unwrap();
        let cache = TurnCache::with_capacity("{}".into(), 4, 4);

        cache
            .candidate(&sessions, &id, &dir.path().join("working-memory.json"))
            .unwrap();
        let entries = cache.entries();
        assert_eq!(entries.cached_histories(), 0);
        assert_eq!(entries.cached_observations(), 0);
        assert!(entries.working_memory.is_none());
    }

    #[test]
    fn a_candidate_is_reused_only_while_the_stored_versions_still_match() {
        let dir = tempfile::tempdir().unwrap();
        let sessions = Sessions::open(dir.path()).unwrap();
        let id = conversation_id("seeded");
        let history = {
            let mut writer = sessions.writer(id.clone()).unwrap();
            writer.save_input(Message::user("Question")).unwrap();
            writer.history().clone()
        };
        sessions.write_observations(&id, b"[]").unwrap();
        let profile = dir.path().join("working-memory.json");
        fs::write(
            &profile,
            br#"{"preferred_name":"Aster","explicit_revision":9}"#,
        )
        .unwrap();
        let cache = TurnCache::with_capacity("{}".into(), 4, 4);
        let candidate = cache.candidate(&sessions, &id, &profile).unwrap();

        let cache = TurnCache::with_capacity("{}".into(), 4, 4);
        {
            let _turn = sessions.lock_turn(&id).unwrap();
            let _visibility = sessions.lock_visibility(true).unwrap();
            let snapshot = cache.history(&sessions, &id, Some(&candidate)).unwrap();
            assert_eq!(snapshot.conversation.messages(), history.messages());
            assert!(candidate.recorded_at(snapshot.version));
            cache
                .observations(
                    &sessions,
                    &id,
                    &snapshot.conversation,
                    snapshot.version,
                    Some(&candidate),
                )
                .unwrap();
            let prompt = cache.working_memory(&profile, Some(&candidate)).unwrap();
            assert_eq!(prompt.explicit_revision, Some(9));
            let stats = cache.stats();
            assert_eq!(stats.preheat_reuses, 1);
            assert_eq!(stats.history_reads, 0);
            assert_eq!(stats.observation_reads, 0);
            assert_eq!(stats.working_memory_reads, 0);
        }

        let reply = Message::assistant("External reply");
        sessions
            .writer(id.clone())
            .unwrap()
            .save_reply(vec![reply.clone()], None)
            .unwrap();
        let cache = TurnCache::with_capacity("{}".into(), 4, 4);
        let _turn = sessions.lock_turn(&id).unwrap();
        let _visibility = sessions.lock_visibility(true).unwrap();
        let snapshot = cache.history(&sessions, &id, Some(&candidate)).unwrap();
        assert!(!candidate.recorded_at(snapshot.version));
        assert_eq!(
            snapshot.conversation.messages().last().unwrap().as_ref(),
            &reply
        );
        let stats = cache.stats();
        assert_eq!(stats.preheat_discards, 1);
        assert_eq!(stats.history_reads, 1);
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
            sessions
                .writer(id.clone())
                .unwrap()
                .save_input(Message::user("question"))
                .unwrap();
            let mut snapshot = cache
                .history(&sessions, &id, None)
                .expect("a loaded history");
            snapshot.version =
                cache.history_appended(&sessions, &id, &snapshot.conversation, snapshot.version);
            cache
                .observations(
                    &sessions,
                    &id,
                    &snapshot.conversation,
                    snapshot.version,
                    None,
                )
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
        sessions
            .writer(id.clone())
            .unwrap()
            .save_input(Message::user("question"))
            .unwrap();

        {
            let (mut writer, version) = sessions
                .writer_from(id.clone(), |sessions, id| {
                    let HistorySnapshot {
                        conversation,
                        version,
                    } = cache.history(sessions, id, None)?;
                    Ok((conversation, version))
                })
                .expect("a loaded history");
            writer
                .save_input(Message::user("second question"))
                .expect("a saved history");
            cache.history_appended(&sessions, &id, writer.history(), version);
        }

        let warm = cache
            .history(&sessions, &id, None)
            .expect("a cached history");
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
        sessions
            .writer(id.clone())
            .unwrap()
            .save_input(Message::user("question"))
            .unwrap();
        let snapshot = cache
            .history(&sessions, &id, None)
            .expect("a loaded history");
        cache.history_appended(&sessions, &id, &snapshot.conversation, snapshot.version);

        let external = Sessions::open(dir.path()).expect("another Agent's sessions store");
        external
            .writer(id.clone())
            .unwrap()
            .save_reply(vec![Message::assistant("external reply")], None)
            .expect("another Agent's save");

        let reloaded = cache
            .history(&sessions, &id, None)
            .expect("a reloaded history");
        assert_eq!(reloaded.conversation.messages().len(), 2);
        assert_eq!(cache.stats().history_reads, 2);
        assert_eq!(cache.stats().misses, 2);
    }
}
