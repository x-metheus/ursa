use serde::{Deserialize, Serialize};

pub(crate) const DEFAULT_WORKING_MEMORY: &str = "# User Information\n- **First Name**:\n- **Last Name**:\n- **Location**:\n- **Occupation**:\n- **Interests**:\n- **Goals**:\n- **Events**:\n- **Facts**:\n- **Projects**:\n";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkingMemoryRow {
    pub markdown: String,
    pub version: u64,
    pub source_ids: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub legacy_facts: Option<LegacyFacts>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct LegacyFacts {
    pub body_start: usize,
    pub body_end: usize,
    pub container_start: usize,
    pub container_end: usize,
    pub version: u64,
    pub hash: String,
}

impl WorkingMemoryRow {
    pub(crate) fn pristine_with_empty_facts(source_ids: Vec<String>) -> Self {
        let markdown = DEFAULT_WORKING_MEMORY.to_owned();
        let offset =
            markdown.find("- **Facts**:\n").expect("Facts in template") + "- **Facts**:\n".len();
        let hash = blake3::hash(markdown.as_bytes()).to_hex().to_string();
        Self {
            markdown,
            version: 1,
            source_ids,
            legacy_facts: Some(LegacyFacts {
                body_start: offset,
                body_end: offset,
                container_start: offset,
                container_end: offset,
                version: 1,
                hash,
            }),
        }
    }

    pub(crate) fn with_legacy_facts(body: &str, version: u64, source_ids: Vec<String>) -> Self {
        let marker = "- **Facts**:\n";
        let start = DEFAULT_WORKING_MEMORY
            .find(marker)
            .expect("Facts in template")
            + marker.len();
        let (prefix, suffix) = DEFAULT_WORKING_MEMORY.split_at(start);
        let mut max_ticks = 0usize;
        let mut ticks = 0usize;
        for byte in body.bytes() {
            if byte == b'`' {
                ticks += 1;
                max_ticks = max_ticks.max(ticks);
            } else {
                ticks = 0;
            }
        }
        let fence = "`".repeat(max_ticks.saturating_add(1).max(3));
        let mut markdown = prefix.to_owned();
        let container_start = markdown.len();
        markdown.push_str(&fence);
        markdown.push_str("text\n");
        let body_start = markdown.len();
        markdown.push_str(body);
        let body_end = markdown.len();
        markdown.push('\n');
        markdown.push_str(&fence);
        markdown.push('\n');
        let container_end = markdown.len();
        markdown.push_str(suffix);
        let hash = blake3::hash(markdown.as_bytes()).to_hex().to_string();
        Self {
            markdown,
            version,
            source_ids,
            legacy_facts: Some(LegacyFacts {
                body_start,
                body_end,
                container_start,
                container_end,
                version,
                hash,
            }),
        }
    }

    pub(crate) fn replace_legacy_facts(&mut self, body: &str) -> Result<(), WorkingMemoryError> {
        self.legacy_profile()?;
        let current = self
            .legacy_facts
            .as_ref()
            .ok_or(WorkingMemoryError::Unmapped)?;
        let start = current.container_start;
        let end = current.container_end;
        let version = self
            .version
            .checked_add(1)
            .ok_or(WorkingMemoryError::Corrupt)?;
        let replacement = Self::with_legacy_facts(body, version, Vec::new());
        let replacement_map = replacement
            .legacy_facts
            .as_ref()
            .expect("constructed mapping");
        let container =
            &replacement.markdown[replacement_map.container_start..replacement_map.container_end];
        self.markdown.replace_range(start..end, container);
        self.version = version;
        self.legacy_facts = Some(LegacyFacts {
            body_start: start + replacement_map.body_start - replacement_map.container_start,
            body_end: start + replacement_map.body_end - replacement_map.container_start,
            container_start: start,
            container_end: start + container.len(),
            version,
            hash: blake3::hash(self.markdown.as_bytes()).to_hex().to_string(),
        });
        Ok(())
    }

    pub(crate) fn legacy_profile(&self) -> Result<&str, WorkingMemoryError> {
        let facts = self
            .legacy_facts
            .as_ref()
            .ok_or(WorkingMemoryError::Unmapped)?;
        if facts.version != self.version
            || facts.hash != blake3::hash(self.markdown.as_bytes()).to_hex().as_str()
            || !(facts.container_start <= facts.body_start
                && facts.body_start <= facts.body_end
                && facts.body_end <= facts.container_end)
        {
            return Err(WorkingMemoryError::Corrupt);
        }
        if facts.container_start == facts.container_end {
            let expected = DEFAULT_WORKING_MEMORY
                .find("- **Facts**:\n")
                .expect("Facts in template")
                + "- **Facts**:\n".len();
            return if self.version == 1
                && self.markdown == DEFAULT_WORKING_MEMORY
                && facts.container_start == expected
                && facts.body_start == expected
                && facts.body_end == expected
            {
                Ok("")
            } else {
                Err(WorkingMemoryError::Corrupt)
            };
        }
        let prefix = self
            .markdown
            .get(..facts.container_start)
            .ok_or(WorkingMemoryError::Corrupt)?;
        let opening = self
            .markdown
            .get(facts.container_start..facts.body_start)
            .ok_or(WorkingMemoryError::Corrupt)?;
        let body = self
            .markdown
            .get(facts.body_start..facts.body_end)
            .ok_or(WorkingMemoryError::Corrupt)?;
        let closing = self
            .markdown
            .get(facts.body_end..facts.container_end)
            .ok_or(WorkingMemoryError::Corrupt)?;
        self.markdown
            .get(facts.container_end..)
            .ok_or(WorkingMemoryError::Corrupt)?;
        let fence = opening
            .strip_suffix("text\n")
            .ok_or(WorkingMemoryError::Corrupt)?;
        if !prefix.ends_with("- **Facts**:\n")
            || fence.len() < 3
            || !fence.bytes().all(|b| b == b'`')
            || closing != format!("\n{fence}\n")
            || body.contains(fence)
        {
            return Err(WorkingMemoryError::Corrupt);
        }
        Ok(body)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct WorkingMemorySnapshot {
    pub row: WorkingMemoryRow,
    pub epoch: u64,
    pub resource: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct ProfileToken {
    pub resource: String,
    pub expected: WorkingMemoryExpectation,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct CheckedProfileSnapshot {
    pub text: String,
    pub source_ids: Vec<String>,
    pub token: ProfileToken,
    pub facts_only: bool,
    pub pristine: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LegacyProfileSnapshot {
    pub text: String,
    pub expected: WorkingMemoryExpectation,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct WorkingMemoryExpectation {
    pub version: u64,
    pub epoch: u64,
}

#[derive(Debug)]
pub(crate) enum ProfileIntentError {
    Stale,
    Write(crate::durable::WriteFailure),
}
impl From<crate::durable::WriteFailure> for ProfileIntentError {
    fn from(error: crate::durable::WriteFailure) -> Self {
        Self::Write(error)
    }
}
impl std::fmt::Display for ProfileIntentError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Stale => write!(f, "stale profile intent"),
            Self::Write(error) => error.fmt(f),
        }
    }
}
impl std::error::Error for ProfileIntentError {}

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum WorkingMemoryError {
    Unmapped,
    LegacyUnsupported,
    Conflict,
    Corrupt,
    Stale,
    MissingSource,
    Budget,
    Retired,
    Persistence,
}

impl std::fmt::Display for WorkingMemoryError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "working memory: {self:?}")
    }
}
impl std::error::Error for WorkingMemoryError {}

impl super::MemoryStore {
    /// Test-only bootstrap helper; production bootstrap holds the same locks in
    /// [`super::bootstrap_working_memory`].
    #[cfg(test)]
    pub(crate) async fn initialize_working_memory(
        &self,
    ) -> Result<WorkingMemorySnapshot, WorkingMemoryError> {
        let jobs = self.jobs.lock().expect("jobs").clone();
        let _gate = match &jobs {
            Some(jobs) => Some(jobs.lock_memory_commit().await),
            None => None,
        };
        if jobs.as_ref().is_some_and(|j| j.has_incomplete_forget()) {
            return Err(WorkingMemoryError::Conflict);
        }
        let _doc = self.doc.lock().await;
        let _text = self.text_commit.lock().expect("memory text");
        self.store.initialize_working_memory()
    }

    pub(crate) async fn read_working_memory(
        &self,
    ) -> Result<WorkingMemorySnapshot, WorkingMemoryError> {
        let jobs = self.jobs.lock().expect("jobs").clone();
        let _gate = match &jobs {
            Some(jobs) => Some(jobs.lock_memory_commit().await),
            None => None,
        };
        if jobs.as_ref().is_some_and(|j| j.has_incomplete_forget()) {
            return Err(WorkingMemoryError::Conflict);
        }
        let _doc = self.doc.lock().await;
        let _text = self.text_commit.lock().expect("memory text");
        self.store.read_working_memory()
    }

    /// References are unioned with the host-supplied source IDs on each replacement.
    /// Test-only unscoped wrapper; the host path is [`Self::replace_working_memory_scoped`].
    #[cfg(test)]
    pub(crate) async fn replace_working_memory(
        &self,
        expected: WorkingMemoryExpectation,
        markdown: String,
        source_ids: &[String],
        authority: Option<(&crate::turn::TurnGate, u64)>,
    ) -> Result<WorkingMemorySnapshot, WorkingMemoryError> {
        self.replace_working_memory_scoped(expected, None, markdown, source_ids, authority)
            .await
    }

    pub(crate) async fn replace_working_memory_scoped(
        &self,
        expected: WorkingMemoryExpectation,
        resource: Option<&str>,
        markdown: String,
        source_ids: &[String],
        authority: Option<(&crate::turn::TurnGate, u64)>,
    ) -> Result<WorkingMemorySnapshot, WorkingMemoryError> {
        if crate::context::estimate_tokens(&markdown) > self.budget.app_input_tokens {
            return Err(WorkingMemoryError::Budget);
        }
        let jobs = self.jobs.lock().expect("jobs").clone();
        let _gate = match &jobs {
            Some(jobs) => Some(jobs.lock_memory_commit().await),
            None => None,
        };
        if jobs.as_ref().is_some_and(|j| j.has_incomplete_forget()) {
            return Err(WorkingMemoryError::Conflict);
        }
        let _doc = self.doc.lock().await;
        let _text = self.text_commit.lock().expect("memory text");
        let apply = || {
            self.store.replace_working_memory_scoped(
                expected,
                resource,
                markdown,
                source_ids,
                || true,
            )
        };
        match authority {
            Some((gate, generation)) => gate
                .commit_if_live(generation, apply)
                .unwrap_or(Err(WorkingMemoryError::Retired)),
            None => apply(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::store::Store;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn directory() -> std::path::PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ursa-wm-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        path
    }

    #[test]
    fn initialized_working_memory_is_authority_without_migration_marker() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        let wm = store.initialize_working_memory().unwrap();
        assert_eq!(wm.row.markdown, DEFAULT_WORKING_MEMORY);
        let profile = store.checked_profile().unwrap();
        assert_eq!(profile.text, "");
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn checked_profile_keeps_json_legacy_and_rejects_unmapped_cleaned_memory() {
        let json_dir = directory();
        crate::memory::seed_json_store(&json_dir).unwrap();
        let before = std::fs::read(json_dir.join("memory.json")).unwrap();
        assert!(Store::open(&json_dir).is_err());
        assert_eq!(std::fs::read(json_dir.join("memory.json")).unwrap(), before);
        assert!(!json_dir.join("memory.sqlite3").exists());
        std::fs::remove_dir_all(json_dir).unwrap();

        let dir = directory();
        let store = Store::open(&dir).unwrap();
        store.initialize_working_memory().unwrap();
        let wm = store.read_working_memory().unwrap();
        store
            .replace_working_memory(
                WorkingMemoryExpectation {
                    version: wm.row.version,
                    epoch: wm.epoch,
                },
                "native replacement".into(),
                &[],
                || true,
            )
            .unwrap();
        assert!(matches!(
            store.checked_profile(),
            Err(WorkingMemoryError::Unmapped)
        ));
        assert_eq!(
            store.read_working_memory().unwrap().row.markdown,
            "native replacement"
        );
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn scoped_profile_token_rejects_a_different_resource() {
        let a_dir = directory();
        let b_dir = directory();
        let a = Store::open(&a_dir).unwrap();
        let b = Store::open(&b_dir).unwrap();
        a.initialize_working_memory().unwrap();
        b.initialize_working_memory().unwrap();
        let conn = rusqlite::Connection::open(b_dir.join("memory.sqlite3")).unwrap();
        conn.execute(
            "UPDATE texts SET body='different-resource' WHERE name='history_resource'",
            [],
        )
        .unwrap();
        drop(conn);
        let snapshot = a.checked_profile().unwrap();
        let mut doc = b.load().unwrap().unwrap();
        let mut next = doc.clone();
        next.profile_commit = Some(crate::memory::TextCommit {
            origin: snapshot.text,
            body: "wrong resource".into(),
        });
        assert!(matches!(
            b.commit_profile_token_scoped(&mut doc, next, &snapshot.token, &[], || true),
            Err(ProfileIntentError::Stale)
        ));
        assert!(b.load().unwrap().unwrap().profile_commit.is_none());
        drop(a);
        drop(b);
        std::fs::remove_dir_all(a_dir).unwrap();
        std::fs::remove_dir_all(b_dir).unwrap();
    }

    #[test]
    fn recover_profile_applies_scoped_intent_without_recreating_file() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        store.initialize_working_memory().unwrap();
        let snapshot = store.checked_profile().unwrap();
        let mut doc = store.load().unwrap().unwrap();
        let mut next = doc.clone();
        next.profile_commit = Some(crate::memory::TextCommit {
            origin: snapshot.text,
            body: "recovered facts".into(),
        });
        store
            .commit_profile_token_scoped(&mut doc, next, &snapshot.token, &[], || true)
            .unwrap();
        crate::memory::recover_profile(&store, &mut doc).unwrap();
        assert_eq!(store.profile_snapshot().unwrap().text, "recovered facts");
        assert!(doc.profile_commit.is_none());
        assert!(!dir.join(crate::TextTarget::Profile.name()).exists());
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn scoped_profile_intent_persists_with_token() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        store.initialize_working_memory().unwrap();
        let snapshot = store.profile_snapshot().unwrap();
        let mut doc = store.load().unwrap().unwrap();
        let mut next = doc.clone();
        next.profile_commit = Some(crate::memory::TextCommit {
            origin: snapshot.text,
            body: "new fact".into(),
        });
        store
            .commit_profile_intent_scoped(&mut doc, next, snapshot.expected, &[], || true)
            .unwrap();
        assert!(store.load().unwrap().unwrap().profile_commit.is_some());
        assert_eq!(store.profile_snapshot(), Err(WorkingMemoryError::Conflict));
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        let binding: String = conn
            .query_row(
                "SELECT body FROM texts WHERE name='working_memory_profile_intent'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!binding.contains("new fact"));
        store.set_before_commit(Some(std::sync::Arc::new(|_| {
            Err(std::io::Error::other("injected"))
        })));
        assert!(store.apply_profile_commit(&mut doc).is_err());
        assert!(doc.profile_commit.is_some());
        store.set_before_commit(None);
        assert!(store.apply_profile_commit(&mut doc).unwrap());
        assert!(!store.apply_profile_commit(&mut doc).unwrap());
        assert_eq!(store.profile_snapshot().unwrap().text, "new fact");
        assert_eq!(store.read_working_memory().unwrap().row.version, 2);
        assert!(
            conn.query_row(
                "SELECT body FROM texts WHERE name='working_memory_profile_intent'",
                [],
                |r| r.get::<_, String>(0)
            )
            .is_err()
        );
        drop(conn);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn scoped_profile_intent_rejects_stale_aba_epoch_sources_and_retired() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        store.initialize_working_memory().unwrap();
        let a = store.profile_snapshot().unwrap();
        let b = store
            .replace_legacy_profile(a.expected, "B", &[], || true)
            .unwrap();
        let a2 = store
            .replace_legacy_profile(b.expected, "", &[], || true)
            .unwrap();
        let mut doc = store.load().unwrap().unwrap();
        let mut next = doc.clone();
        next.profile_commit = Some(crate::memory::TextCommit {
            origin: "".into(),
            body: "stale".into(),
        });
        assert!(matches!(
            store.commit_profile_intent_scoped(&mut doc, next.clone(), a.expected, &[], || true),
            Err(ProfileIntentError::Stale)
        ));
        assert!(
            store
                .commit_profile_intent_scoped(
                    &mut doc,
                    next.clone(),
                    a2.expected,
                    &["missing".into()],
                    || true
                )
                .is_err()
        );
        assert!(
            store
                .commit_profile_intent_scoped(&mut doc, next.clone(), a2.expected, &[], || false)
                .is_err()
        );
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        conn.execute("INSERT INTO meta(key,value) VALUES ('generation',1) ON CONFLICT(key) DO UPDATE SET value=1", []).unwrap();
        assert!(matches!(
            store.commit_profile_intent_scoped(&mut doc, next, a2.expected, &[], || true),
            Err(ProfileIntentError::Stale)
        ));
        let count: i64 = conn.query_row("SELECT count(*) FROM texts WHERE name IN ('profile_commit','working_memory_profile_intent')", [], |r| r.get(0)).unwrap();
        assert_eq!(count, 0);
        assert_eq!(store.read_working_memory().unwrap().row.version, 3);
        drop(conn);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn scoped_profile_intent_retries_visible_commit_without_double_increment() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        store.initialize_working_memory().unwrap();
        let snapshot = store.profile_snapshot().unwrap();
        let mut doc = store.load().unwrap().unwrap();
        let mut next = doc.clone();
        next.profile_commit = Some(crate::memory::TextCommit {
            origin: snapshot.text,
            body: "authorized".into(),
        });
        store.set_before_commit(Some(std::sync::Arc::new(|_| {
            Err(std::io::Error::other("injected"))
        })));
        assert!(
            store
                .commit_profile_intent_scoped(
                    &mut doc,
                    next.clone(),
                    snapshot.expected,
                    &[],
                    || true
                )
                .is_err()
        );
        assert!(doc.profile_commit.is_none());
        store.set_before_commit(None);
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        let count: i64 = conn.query_row("SELECT count(*) FROM texts WHERE name IN ('profile_commit','working_memory_profile_intent')", [], |r| r.get(0)).unwrap();
        assert_eq!(count, 0);
        let count = std::sync::Arc::new(AtomicU64::new(0));
        let calls = count.clone();
        store.set_before_sync(Some(std::sync::Arc::new(move |_| {
            if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                Err(std::io::Error::other("injected"))
            } else {
                Ok(())
            }
        })));
        assert!(
            store
                .commit_profile_intent_scoped(&mut doc, next, snapshot.expected, &[], || true)
                .is_err()
        );
        assert!(doc.profile_commit.is_some());
        store.set_before_sync(None);
        drop(conn);
        drop(store);
        let store = Store::open(&dir).unwrap();
        let mut doc = store.load().unwrap().unwrap();
        let calls = std::sync::Arc::new(AtomicU64::new(0));
        store.set_before_sync(Some(std::sync::Arc::new(move |_| {
            if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                Err(std::io::Error::other("injected"))
            } else {
                Ok(())
            }
        })));
        assert!(store.apply_profile_commit(&mut doc).is_err());
        assert!(doc.profile_commit.is_none());
        store.set_before_sync(None);
        drop(store);
        let store = Store::open(&dir).unwrap();
        let mut doc = store.load().unwrap().unwrap();
        assert!(!store.apply_profile_commit(&mut doc).unwrap());
        let result = store.read_working_memory().unwrap();
        assert_eq!(result.row.version, 2);
        assert_eq!(result.row.legacy_profile(), Ok("authorized"));
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn scoped_forget_profile_recovery_keeps_epoch_barrier_and_job_hold() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        store.initialize_working_memory().unwrap();
        let mut row = WorkingMemoryRow::with_legacy_facts("A", 1, vec!["source-1".into()]);
        row.markdown = row
            .markdown
            .replace("- **Projects**:\n", "- **Projects**: keep\n");
        row.legacy_facts.as_mut().unwrap().hash =
            blake3::hash(row.markdown.as_bytes()).to_hex().to_string();
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        conn.execute(
            "UPDATE texts SET body=?1 WHERE name='working_memory'",
            [serde_json::to_string(&row).unwrap()],
        )
        .unwrap();
        conn.execute("INSERT INTO sources(id,position,at_ms,heard,revision,state,job,jobs) VALUES ('source-1',0,0,'',1,'completed',NULL,'[]')", []).unwrap();
        conn.execute("INSERT INTO meta(key,value) VALUES ('next_id',2) ON CONFLICT(key) DO UPDATE SET value=2", []).unwrap();
        let graph: u64 = conn
            .query_row("SELECT value FROM meta WHERE key='commit_seq'", [], |r| {
                r.get(0)
            })
            .unwrap();
        let snapshot = store.profile_snapshot().unwrap();
        let mut doc = store.load().unwrap().unwrap();
        let mut intent = doc.clone();
        intent.pending_forget = Some(
            serde_json::from_value(
                serde_json::json!({"source_ids":["source-1"],"profile":"B","expected_profile":"A"}),
            )
            .unwrap(),
        );
        let jobs = crate::jobs::JobStore::open(
            &dir,
            std::sync::Arc::new(|| 0),
            crate::execution::ExecutionSlots::new(),
        )
        .unwrap();
        jobs.begin_forget_release_hold().unwrap();
        let job_fingerprint = vec![7u8; 32];
        jobs.invalidate_for_forget(job_fingerprint.clone()).unwrap();
        assert!(jobs.has_incomplete_forget());
        assert!(
            store
                .commit_forget_intent_scoped(
                    &mut doc,
                    intent.clone(),
                    graph,
                    snapshot.expected,
                    &["source-1".into()],
                    || true
                )
                .is_err()
        );
        assert!(doc.pending_forget.is_none());
        store.set_before_commit(Some(std::sync::Arc::new(|_| {
            Err(std::io::Error::other("injected"))
        })));
        assert!(
            store
                .commit_forget_intent_scoped(
                    &mut doc,
                    intent.clone(),
                    graph,
                    snapshot.expected,
                    &[],
                    || true
                )
                .is_err()
        );
        assert!(doc.pending_forget.is_none());
        let count: i64 = conn.query_row("SELECT count(*) FROM texts WHERE name IN ('pending_forget','working_memory_profile_intent')", [], |r| r.get(0)).unwrap();
        assert_eq!(count, 0);
        store.set_before_commit(None);
        let calls = std::sync::Arc::new(AtomicU64::new(0));
        store.set_before_sync(Some(std::sync::Arc::new(move |_| {
            if calls.fetch_add(1, Ordering::SeqCst) == 1 {
                Err(std::io::Error::other("injected"))
            } else {
                Ok(())
            }
        })));
        assert!(
            store
                .commit_forget_intent_scoped(
                    &mut doc,
                    intent,
                    graph,
                    snapshot.expected,
                    &[],
                    || true
                )
                .is_err()
        );
        assert!(doc.pending_forget.is_some());
        store.set_before_sync(None);
        drop(store);
        let store = Store::open(&dir).unwrap();
        let mut doc = store.load().unwrap().unwrap();
        let pending_json: String = conn
            .query_row(
                "SELECT body FROM texts WHERE name='pending_forget'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&pending_json)
                .unwrap()
                .as_object()
                .unwrap()
                .len(),
            3
        );
        let binding: String = conn
            .query_row(
                "SELECT body FROM texts WHERE name='working_memory_profile_intent'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert!(!binding.contains("expected_profile"));
        let mut damaged: serde_json::Value = serde_json::from_str(&binding).unwrap();
        damaged["profile_hash"] = serde_json::Value::Null;
        conn.execute(
            "UPDATE texts SET body=?1 WHERE name='working_memory_profile_intent'",
            [damaged.to_string()],
        )
        .unwrap();
        let mut discard = doc.clone();
        discard.pending_forget = None;
        discard.sources.clear();
        discard.generation = 1;
        discard.forget_recovery_marker = true;
        assert!(store.commit(&mut doc, discard).is_err());
        conn.execute(
            "UPDATE texts SET body=?1 WHERE name='working_memory_profile_intent'",
            [&binding],
        )
        .unwrap();
        conn.execute(
            "UPDATE texts SET body=?1 WHERE name='pending_forget'",
            [r#"{"source_ids":["source-1"],"profile":"C","expected_profile":"A"}"#],
        )
        .unwrap();
        let mut forged = doc.clone();
        forged.pending_forget = None;
        forged.sources.clear();
        forged.generation = 1;
        forged.forget_recovery_marker = true;
        forged.profile_commit = Some(crate::memory::TextCommit {
            origin: "A".into(),
            body: "B".into(),
        });
        assert!(store.commit(&mut doc, forged).is_err());
        conn.execute(
            "UPDATE texts SET body=?1 WHERE name='pending_forget'",
            [&pending_json],
        )
        .unwrap();
        let mut wrong = doc.clone();
        wrong.pending_forget = None;
        wrong.generation = 1;
        wrong.forget_recovery_marker = true;
        wrong.profile_commit = Some(crate::memory::TextCommit {
            origin: "A".into(),
            body: "other".into(),
        });
        assert!(store.commit(&mut doc, wrong).is_err());
        let mut applied = doc.clone();
        applied.pending_forget = None;
        applied.sources.clear();
        applied.generation = 1;
        applied.forget_recovery_marker = true;
        applied.profile_commit = Some(crate::memory::TextCommit {
            origin: "A".into(),
            body: "B".into(),
        });
        store.commit(&mut doc, applied).unwrap();
        assert_eq!(store.profile_snapshot(), Err(WorkingMemoryError::Conflict));
        assert!(store.apply_profile_commit(&mut doc).unwrap());
        assert!(!store.apply_profile_commit(&mut doc).unwrap());
        assert!(doc.forget_recovery_marker);
        assert!(jobs.has_incomplete_forget());
        assert_eq!(store.profile_snapshot(), Err(WorkingMemoryError::Conflict));
        let body: String = conn
            .query_row(
                "SELECT body FROM texts WHERE name='working_memory'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let saved: WorkingMemoryRow = serde_json::from_str(&body).unwrap();
        assert_eq!(saved.version, 2);
        assert_eq!(saved.legacy_profile(), Ok("B"));
        assert!(saved.source_ids.is_empty());
        assert!(saved.markdown.ends_with("- **Projects**: keep\n"));
        let remaining: i64 = conn.query_row("SELECT count(*) FROM texts WHERE name IN ('profile_commit','working_memory_profile_intent')", [], |r| r.get(0)).unwrap();
        assert_eq!(remaining, 0);
        drop(conn);
        drop(jobs);
        drop(store);
        let reopened = Store::open(&dir).unwrap();
        let mut doc = reopened.load().unwrap().unwrap();
        assert!(!reopened.apply_profile_commit(&mut doc).unwrap());
        assert!(doc.forget_recovery_marker);
        let jobs = crate::jobs::JobStore::open(
            &dir,
            std::sync::Arc::new(|| 0),
            crate::execution::ExecutionSlots::new(),
        )
        .unwrap();
        assert!(jobs.has_incomplete_forget());
        assert!(jobs.check_forget_retry(&job_fingerprint).is_ok());
        assert!(jobs.check_forget_retry(&[8u8; 32]).is_err());
        drop(jobs);
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn scoped_profile_commit_validates_and_preserves_source_references() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        store.initialize_working_memory().unwrap();
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        conn.execute("INSERT INTO sources(id,position,at_ms,heard,revision,state,job,jobs) VALUES ('source-1',0,0,'',1,'completed',NULL,'[]')", []).unwrap();
        conn.execute("INSERT INTO meta(key,value) VALUES ('next_id',2) ON CONFLICT(key) DO UPDATE SET value=2", []).unwrap();
        let snap = store.profile_snapshot().unwrap();
        let mut doc = store.load().unwrap().unwrap();
        let mut next = doc.clone();
        next.profile_commit = Some(crate::memory::TextCommit {
            origin: snap.text,
            body: "kept".into(),
        });
        store
            .commit_profile_intent_scoped(
                &mut doc,
                next,
                snap.expected,
                &["source-1".into(), "source-1".into()],
                || true,
            )
            .unwrap();
        let mut invalid_next = doc.clone();
        invalid_next.sources.clear();
        assert!(store.commit(&mut doc, invalid_next).is_err());
        assert!(store.apply_profile_commit(&mut doc).unwrap());
        assert_eq!(
            store.read_working_memory().unwrap().row.source_ids,
            ["source-1"]
        );
        drop(conn);
        drop(store);
        let reopened = Store::open(&dir).unwrap();
        assert_eq!(
            reopened.read_working_memory().unwrap().row.source_ids,
            ["source-1"]
        );
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn scoped_profile_rejects_unbound_or_tampered_intent() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        store.initialize_working_memory().unwrap();
        let snap = store.profile_snapshot().unwrap();
        let mut doc = store.load().unwrap().unwrap();
        let mut next = doc.clone();
        next.profile_commit = Some(crate::memory::TextCommit {
            origin: snap.text,
            body: "authorized".into(),
        });
        store
            .commit_profile_intent_scoped(&mut doc, next, snap.expected, &[], || true)
            .unwrap();
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        let original: String = conn
            .query_row(
                "SELECT body FROM texts WHERE name='profile_commit'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        conn.execute(
            "UPDATE texts SET body=?1 WHERE name='profile_commit'",
            [r#"{"origin":"","body":"tampered"}"#],
        )
        .unwrap();
        assert!(store.apply_profile_commit(&mut doc).is_err());
        assert!(doc.profile_commit.is_some());
        assert_eq!(
            store.read_working_memory(),
            Err(WorkingMemoryError::Conflict)
        );
        conn.execute(
            "UPDATE texts SET body=?1 WHERE name='profile_commit'",
            [&original],
        )
        .unwrap();
        conn.execute("DELETE FROM texts WHERE name='profile_commit'", [])
            .unwrap();
        assert!(store.history_page(None, 10, None).is_err());
        assert!(store.history_page(None, 10, Some(0)).is_err());
        conn.execute(
            "INSERT INTO texts(name,body) VALUES ('profile_commit',?1)",
            [&original],
        )
        .unwrap();
        let binding: String = conn
            .query_row(
                "SELECT body FROM texts WHERE name='working_memory_profile_intent'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        conn.execute(
            "DELETE FROM texts WHERE name='working_memory_profile_intent'",
            [],
        )
        .unwrap();
        assert!(store.apply_profile_commit(&mut doc).is_err());
        conn.execute(
            "INSERT INTO texts(name,body) VALUES ('working_memory_profile_intent',?1)",
            [&binding],
        )
        .unwrap();
        assert!(store.apply_profile_commit(&mut doc).unwrap());
        assert_eq!(store.profile_snapshot().unwrap().text, "authorized");
        drop(conn);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn scoped_intents_reject_stale_graph_and_full_working_memory_replacement() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        store.initialize_working_memory().unwrap();
        let snap = store.profile_snapshot().unwrap();
        let mut doc = store.load().unwrap().unwrap();
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        let graph: u64 = conn
            .query_row("SELECT value FROM meta WHERE key='commit_seq'", [], |r| {
                r.get(0)
            })
            .unwrap();
        let mut forget = doc.clone();
        forget.pending_forget = Some(
            serde_json::from_value(
                serde_json::json!({"source_ids":[],"profile":"new","expected_profile":""}),
            )
            .unwrap(),
        );
        assert!(matches!(
            store.commit_forget_intent_scoped(
                &mut doc,
                forget,
                graph + 1,
                snap.expected,
                &[],
                || true
            ),
            Err(ProfileIntentError::Stale)
        ));
        let count: i64 = conn.query_row("SELECT count(*) FROM texts WHERE name IN ('pending_forget','working_memory_profile_intent')", [], |r| r.get(0)).unwrap();
        assert_eq!(count, 0);
        store
            .replace_working_memory(snap.expected, "full B".into(), &[], || true)
            .unwrap();
        let mut next = doc.clone();
        next.profile_commit = Some(crate::memory::TextCommit {
            origin: "".into(),
            body: "old A".into(),
        });
        assert!(matches!(
            store.commit_profile_intent_scoped(&mut doc, next, snap.expected, &[], || true),
            Err(ProfileIntentError::Stale)
        ));
        assert_eq!(store.read_working_memory().unwrap().row.markdown, "full B");
        drop(conn);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn scoped_source_only_forget_removes_binding_without_profile_commit() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        store.initialize_working_memory().unwrap();
        let snapshot = store.profile_snapshot().unwrap();
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        conn.execute("INSERT INTO sources(id,position,at_ms,heard,revision,state,job,jobs) VALUES ('source-1',0,0,'',1,'completed',NULL,'[]')", []).unwrap();
        conn.execute("INSERT INTO meta(key,value) VALUES ('next_id',2) ON CONFLICT(key) DO UPDATE SET value=2", []).unwrap();
        let graph: u64 = conn
            .query_row("SELECT value FROM meta WHERE key='commit_seq'", [], |r| {
                r.get(0)
            })
            .unwrap();
        let mut doc = store.load().unwrap().unwrap();
        let mut intent = doc.clone();
        intent.pending_forget = Some(
            serde_json::from_value(
                serde_json::json!({"source_ids":["source-1"],"profile":null,"expected_profile":""}),
            )
            .unwrap(),
        );
        store
            .commit_forget_intent_scoped(&mut doc, intent, graph, snapshot.expected, &[], || true)
            .unwrap();
        let mut applied = doc.clone();
        applied.pending_forget = None;
        applied.sources.clear();
        applied.generation = 1;
        applied.forget_recovery_marker = true;
        store.commit(&mut doc, applied).unwrap();
        let count: i64 = conn.query_row("SELECT count(*) FROM texts WHERE name IN ('pending_forget','profile_commit','working_memory_profile_intent')", [], |r| r.get(0)).unwrap();
        assert_eq!(count, 0);
        assert!(!store.apply_profile_commit(&mut doc).unwrap());
        assert_eq!(store.profile_snapshot(), Err(WorkingMemoryError::Conflict));
        drop(conn);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn migration_without_legacy_preserves_exact_template() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        let snapshot = store.initialize_working_memory().unwrap();
        assert_eq!(snapshot.row.markdown, DEFAULT_WORKING_MEMORY);
        assert_eq!(snapshot.row.legacy_profile(), Ok(""));
        let profile = store.profile_snapshot().unwrap();
        store
            .replace_legacy_profile(profile.expected, "new", &[], || true)
            .unwrap();
        assert_eq!(store.profile_snapshot().unwrap().text, "new");
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn legacy_facts_row_roundtrips_mapping() {
        let value = serde_json::json!({
            "markdown": "x",
            "version": 1,
            "source_ids": [],
            "legacy_facts": {
                "body_start": 0, "body_end": 1,
                "container_start": 0, "container_end": 1,
                "version": 1, "hash": "test"
            }
        });
        let row: WorkingMemoryRow = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(row).unwrap(), value);
    }

    #[test]
    fn legacy_facts_preserves_arbitrary_body_and_validates_mapping() {
        for body in ["", "中文\n# heading\n```\n`````\n", "tail\n\n"] {
            let mut row = WorkingMemoryRow::with_legacy_facts(body, 1, vec!["source".into()]);
            assert_eq!(row.legacy_profile(), Ok(body));
            assert_eq!(row.source_ids, ["source"]);
            assert_eq!(
                row.markdown.matches(body).count(),
                if body.is_empty() {
                    row.markdown.len() + 1
                } else {
                    1
                }
            );
            row.version += 1;
            assert_eq!(row.legacy_profile(), Err(WorkingMemoryError::Corrupt));
        }
        let mut row = WorkingMemoryRow::with_legacy_facts("中文", 1, vec![]);
        row.legacy_facts.as_mut().unwrap().body_start += 1;
        assert_eq!(row.legacy_profile(), Err(WorkingMemoryError::Corrupt));
        row.legacy_facts = None;
        assert_eq!(row.legacy_profile(), Err(WorkingMemoryError::Unmapped));
    }

    #[test]
    fn legacy_profile_cas_rejects_aba_and_full_replace_removes_mapping() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        store.initialize_working_memory().unwrap();
        assert_eq!(store.profile_snapshot().unwrap().text, "");
        let mut row = WorkingMemoryRow::with_legacy_facts("A", 1, vec![]);
        row.markdown = row
            .markdown
            .replace("- **Projects**:\n", "- **Projects**: keep\n");
        row.legacy_facts.as_mut().unwrap().hash =
            blake3::hash(row.markdown.as_bytes()).to_hex().to_string();
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        conn.execute(
            "UPDATE texts SET body=?1 WHERE name='working_memory'",
            [serde_json::to_string(&row).unwrap()],
        )
        .unwrap();
        drop(conn);
        let a = store.profile_snapshot().unwrap();
        let b = store
            .replace_legacy_profile(a.expected, "B\n```", &[], || true)
            .unwrap();
        let a2 = store
            .replace_legacy_profile(b.expected, "A", &[], || true)
            .unwrap();
        assert_eq!(
            store.replace_legacy_profile(a.expected, "stale", &[], || true),
            Err(WorkingMemoryError::Stale)
        );
        let current = store.read_working_memory().unwrap();
        assert!(current.row.markdown.ends_with("- **Projects**: keep\n"));
        assert_eq!(current.row.legacy_profile(), Ok("A"));
        assert_eq!(
            store.replace_legacy_profile(a2.expected, "ignored", &["missing".into()], || true),
            Err(WorkingMemoryError::MissingSource)
        );
        assert_eq!(
            store.replace_legacy_profile(a2.expected, "ignored", &[], || false),
            Err(WorkingMemoryError::Retired)
        );
        store
            .replace_working_memory(a2.expected, current.row.markdown, &[], || true)
            .unwrap();
        assert_eq!(store.profile_snapshot(), Err(WorkingMemoryError::Unmapped));
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn sqlite_roundtrip_and_compare_and_swap() {
        let dir = directory();
        let first = Store::open(&dir).unwrap();
        let initial = first.initialize_working_memory().unwrap();
        assert_eq!(initial.row.markdown, DEFAULT_WORKING_MEMORY);
        assert_eq!(initial.row.version, 1);
        let second = Store::open(&dir).unwrap();
        assert_eq!(second.read_working_memory().unwrap(), initial);
        let expectation = WorkingMemoryExpectation {
            version: 1,
            epoch: initial.epoch,
        };
        let text = format!("{}中文\n", "a".repeat(1200));
        let saved = first
            .replace_working_memory(expectation, text.clone(), &[], || true)
            .unwrap();
        assert_eq!(saved.row.markdown, text);
        assert_eq!(saved.row.version, 2);
        assert_eq!(
            second.replace_working_memory(expectation, "stale".into(), &[], || true),
            Err(WorkingMemoryError::Stale)
        );
        assert_eq!(second.read_working_memory().unwrap(), saved);
        assert!(second.load().unwrap().is_some());
        drop(first);
        drop(second);
        let reopened = Store::open(&dir).unwrap();
        assert_eq!(reopened.initialize_working_memory().unwrap(), saved);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn missing_source_retired_and_corrupt_rows_fail_closed() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        let initial = store.initialize_working_memory().unwrap();
        let expected = WorkingMemoryExpectation {
            version: 1,
            epoch: initial.epoch,
        };
        assert_eq!(
            store.replace_working_memory(expected, "x".into(), &["missing".into()], || true),
            Err(WorkingMemoryError::MissingSource)
        );
        assert_eq!(
            store.replace_working_memory(expected, "x".into(), &[], || false),
            Err(WorkingMemoryError::Retired)
        );
        assert_eq!(store.read_working_memory().unwrap(), initial);
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        conn.execute("DELETE FROM texts WHERE name='working_memory'", [])
            .unwrap();
        assert_eq!(
            store.read_working_memory(),
            Err(WorkingMemoryError::Corrupt)
        );
        assert_eq!(
            store.initialize_working_memory(),
            Err(WorkingMemoryError::Corrupt)
        );
        conn.execute(
            "INSERT INTO texts(name,body) VALUES ('working_memory','not json')",
            [],
        )
        .unwrap();
        assert_eq!(
            store.read_working_memory(),
            Err(WorkingMemoryError::Corrupt)
        );
        conn.execute(
            "UPDATE meta SET value=99 WHERE key='working_memory_format'",
            [],
        )
        .unwrap();
        assert_eq!(
            store.read_working_memory(),
            Err(WorkingMemoryError::Corrupt)
        );
        drop(conn);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn legacy_and_json_are_not_shadowed() {
        let dir = directory();
        std::fs::write(dir.join(crate::TextTarget::Profile.name()), "legacy").unwrap();
        assert!(Store::open(&dir).is_err());
        assert_eq!(
            std::fs::read(dir.join(crate::TextTarget::Profile.name())).unwrap(),
            b"legacy"
        );
        assert!(!dir.join("memory.sqlite3").exists());
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        let store = Store::open(&dir).unwrap();
        let initial = store.initialize_working_memory().unwrap();
        let expected = WorkingMemoryExpectation {
            version: initial.row.version,
            epoch: initial.epoch,
        };
        store
            .replace_working_memory(expected, "custom".into(), &[], || true)
            .unwrap();
        std::fs::write(dir.join(crate::TextTarget::Profile.name()), "legacy").unwrap();
        assert_eq!(
            store.read_working_memory(),
            Err(WorkingMemoryError::Conflict)
        );
        assert_eq!(
            store.initialize_working_memory(),
            Err(WorkingMemoryError::Conflict)
        );
        drop(store);
        std::fs::remove_dir_all(&dir).unwrap();
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("memory.json"), "{}\n").unwrap();
        assert!(Store::open(&dir).is_err());
        assert_eq!(std::fs::read(dir.join("memory.json")).unwrap(), b"{}\n");
        assert!(!dir.join("memory.sqlite3").exists());
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn failed_commit_and_directory_sync_require_recovery() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        let initial = store.initialize_working_memory().unwrap();
        let expected = WorkingMemoryExpectation {
            version: 1,
            epoch: initial.epoch,
        };
        let fail =
            std::sync::Arc::new(|_: &std::path::Path| Err(std::io::Error::other("injected")));
        store.set_before_commit(Some(fail.clone()));
        assert_eq!(
            store.replace_working_memory(expected, "before".into(), &[], || true),
            Err(WorkingMemoryError::Persistence)
        );
        store.set_before_commit(None);
        assert_eq!(store.read_working_memory().unwrap(), initial);
        {
            let reopened = Store::open(&dir).unwrap();
            assert_eq!(reopened.read_working_memory().unwrap(), initial);
        }
        let second = Store::open(&dir).unwrap();
        let calls = std::sync::Arc::new(AtomicU64::new(0));
        let counter = calls.clone();
        store.set_before_sync(Some(std::sync::Arc::new(move |_: &std::path::Path| {
            if counter.fetch_add(1, Ordering::SeqCst) == 0 {
                Ok(())
            } else {
                Err(std::io::Error::other("injected"))
            }
        })));
        assert_eq!(
            store.replace_working_memory(expected, "after".into(), &[], || true),
            Err(WorkingMemoryError::Persistence)
        );
        assert_eq!(
            store.read_working_memory(),
            Err(WorkingMemoryError::Persistence)
        );
        second.set_before_sync(Some(fail));
        assert_eq!(
            second.read_working_memory(),
            Err(WorkingMemoryError::Persistence)
        );
        second.set_before_sync(None);
        assert_eq!(second.read_working_memory().unwrap().row.markdown, "after");
        drop(second);
        store.set_before_sync(None);
        assert_eq!(store.read_working_memory().unwrap().row.markdown, "after");
        drop(store);
        let reopened = Store::open(&dir).unwrap();
        assert_eq!(
            reopened.read_working_memory().unwrap().row.markdown,
            "after"
        );
        drop(reopened);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn wrapper_enforces_budget_gate_sources_and_persistent_epoch() {
        let dir = directory();
        let summarize = crate::Summarize::unmeasured(std::sync::Arc::new(|_, _, _, _| {
            Box::pin(async { Ok("{}".into()) })
        }));
        let memory = std::sync::Arc::new(
            crate::memory::MemoryStore::open(&dir, summarize, std::sync::Arc::new(|| 1)).unwrap(),
        );
        let initial = memory.read_working_memory().await.unwrap();
        assert_eq!(memory.initialize_working_memory().await.unwrap(), initial);
        let expected = WorkingMemoryExpectation {
            version: initial.row.version,
            epoch: initial.epoch,
        };
        let gate = crate::turn::TurnGate::new();
        let source = memory
            .record_input("known source", &gate, 0)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(memory.read_working_memory().await.unwrap(), initial);
        let retired = crate::turn::TurnGate::new();
        retired.retire();
        assert_eq!(
            memory
                .replace_working_memory(expected, "no".into(), &[], Some((&retired, 0)))
                .await,
            Err(WorkingMemoryError::Retired)
        );
        assert_eq!(
            memory
                .replace_working_memory(expected, "word ".repeat(200_000), &[], None)
                .await,
            Err(WorkingMemoryError::Budget)
        );
        let saved = memory
            .replace_working_memory(
                expected,
                "内容\n".into(),
                std::slice::from_ref(&source),
                Some((&gate, 0)),
            )
            .await
            .unwrap();
        assert_eq!(saved.row.source_ids, vec![source]);
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        conn.execute("INSERT INTO meta(key,value) VALUES ('generation',1) ON CONFLICT(key) DO UPDATE SET value=1", []).unwrap();
        let stale = WorkingMemoryExpectation {
            version: saved.row.version,
            epoch: saved.epoch,
        };
        assert_eq!(
            memory
                .replace_working_memory(stale, "stale".into(), &[], None)
                .await,
            Err(WorkingMemoryError::Stale)
        );
        let current = memory.read_working_memory().await.unwrap();
        assert_eq!(current.epoch, 1);
        assert_eq!(current.row, saved.row);
        conn.execute(
            "DELETE FROM sources WHERE id=?1",
            [&saved.row.source_ids[0]],
        )
        .unwrap();
        let current_expected = WorkingMemoryExpectation {
            version: current.row.version,
            epoch: current.epoch,
        };
        assert_eq!(
            memory
                .replace_working_memory(
                    current_expected,
                    "deleted".into(),
                    &saved.row.source_ids,
                    None
                )
                .await,
            Err(WorkingMemoryError::MissingSource)
        );
        assert_eq!(memory.read_working_memory().await.unwrap(), current);
        drop(conn);
        drop(memory);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn persistent_recovery_marker_blocks_current_working_memory_scope() {
        let dir = directory();
        let store = Store::open(&dir).unwrap();
        let initial = store.initialize_working_memory().unwrap();
        let expected = WorkingMemoryExpectation {
            version: initial.row.version,
            epoch: initial.epoch,
        };
        let conn = rusqlite::Connection::open(dir.join("memory.sqlite3")).unwrap();
        conn.execute(
            "INSERT INTO meta(key,value) VALUES ('forget_recovery_marker',1) ON CONFLICT(key) DO UPDATE SET value=1",
            [],
        )
        .unwrap();
        for name in ["pending_forget", "profile_commit"] {
            let present: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM texts WHERE name=?1)",
                    [name],
                    |r| r.get(0),
                )
                .unwrap();
            assert!(!present, "intent text must already be cleared");
        }
        assert_eq!(
            store.initialize_working_memory(),
            Err(WorkingMemoryError::Conflict)
        );
        assert_eq!(
            store.read_working_memory(),
            Err(WorkingMemoryError::Conflict)
        );
        assert_eq!(
            store.replace_working_memory(expected, "must not commit".into(), &[], || true),
            Err(WorkingMemoryError::Conflict)
        );
        let still_held: i64 = conn
            .query_row(
                "SELECT value FROM meta WHERE key='forget_recovery_marker'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(still_held, 1);
        conn.execute(
            "UPDATE meta SET value=0 WHERE key='forget_recovery_marker'",
            [],
        )
        .unwrap();
        assert_eq!(store.read_working_memory().unwrap(), initial);
        let saved = store
            .replace_working_memory(expected, "after recovery".into(), &[], || true)
            .unwrap();
        assert_eq!(saved.row.markdown, "after recovery");
        assert_eq!(saved.row.version, initial.row.version + 1);
        drop(conn);
        drop(store);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn default_template_is_exact() {
        assert_eq!(
            super::DEFAULT_WORKING_MEMORY,
            "# User Information\n- **First Name**:\n- **Last Name**:\n- **Location**:\n- **Occupation**:\n- **Interests**:\n- **Goals**:\n- **Events**:\n- **Facts**:\n- **Projects**:\n"
        );
    }
}
