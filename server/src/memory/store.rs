//! Which durable 记忆 store a directory uses, and what one commit writes.
//!
//! A fresh directory gets `memory.sqlite3` with current history identity and
//! Working Memory. Unsupported JSON, old SQLite schemas, legacy profile files
//! and pending migration directories are refused without modifying them.
//!
//! A SQLite commit diffs the in-memory
//! document against the stored rows inside one transaction, so appending a
//! confirmed sentence inserts its segment row and updates that source's small
//! bookkeeping, and reading a page reads only that page. The process still
//! keeps the whole document in memory for prompt selection and recall scoring;
//! full-history scaling there is unchanged.

use std::collections::{HashMap, HashSet};
use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Serialize, de::DeserializeOwned};

use super::chunk::Coverage;
use super::{Document, MemorySegment, MemorySource, SourceState, invalid, validate_document};
use crate::durable::{SavePhase, WriteFailure};

mod history;
mod identity;
mod text_log;
mod working_memory;

pub(crate) const JSON_FILE: &str = "memory.json";
pub(crate) const SQLITE_FILE: &str = "memory.sqlite3";

/// Marker in the `meta` table, not the 记忆 schema version: it identifies how
/// this build laid out the rows.
const STORE_FORMAT: i64 = 1;
/// Rows read per query when a store is loaded, so no page reads all history.
const LOAD_PAGE: usize = 256;

const TEXT_OBSERVATION_SCHEMA_SQL: &str = "
CREATE TABLE observation_text_blocks (
    id INTEGER PRIMARY KEY,
    epoch INTEGER NOT NULL,
    raw TEXT NOT NULL,
    text TEXT NOT NULL,
    current_task TEXT,
    suggested_response TEXT,
    boundary TEXT NOT NULL
);
CREATE TABLE observation_text_ranges (
    block_id INTEGER NOT NULL,
    position INTEGER NOT NULL,
    message_id TEXT NOT NULL,
    source_id TEXT NOT NULL,
    revision INTEGER NOT NULL,
    part_index INTEGER NOT NULL,
    char_start INTEGER NOT NULL,
    char_end INTEGER NOT NULL,
    PRIMARY KEY (block_id, position)
);
CREATE INDEX observation_text_ranges_by_source ON observation_text_ranges(source_id);
";

const TEXT_OBSERVATION_QUEUE_SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS observation_text_queue (
    id INTEGER PRIMARY KEY,
    epoch INTEGER NOT NULL,
    raw TEXT NOT NULL,
    text TEXT NOT NULL,
    current_task TEXT,
    suggested_response TEXT,
    start_boundary TEXT NOT NULL,
    boundary TEXT NOT NULL,
    ranges TEXT NOT NULL
);
";

const SCHEMA_SQL: &str = "
CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS sources (
    id TEXT PRIMARY KEY,
    position INTEGER NOT NULL,
    at_ms INTEGER NOT NULL,
    heard TEXT NOT NULL,
    revision INTEGER NOT NULL,
    state TEXT NOT NULL,
    job TEXT,
    jobs TEXT NOT NULL,
    user_sequence INTEGER NOT NULL DEFAULT 0,
    assistant_sequence INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS segments (
    source_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    playback_id INTEGER,
    text TEXT NOT NULL,
    at_ms INTEGER NOT NULL,
    jobs TEXT,
    result_prefixes TEXT NOT NULL,
    PRIMARY KEY (source_id, position)
);
CREATE TABLE IF NOT EXISTS observations (
    id TEXT PRIMARY KEY,
    archived INTEGER NOT NULL,
    position INTEGER NOT NULL,
    text TEXT NOT NULL,
    kind TEXT NOT NULL,
    at_ms INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS observation_sources (
    observation_id TEXT NOT NULL,
    position INTEGER NOT NULL,
    source_id TEXT NOT NULL,
    PRIMARY KEY (observation_id, position)
);
CREATE TABLE IF NOT EXISTS observed (source_id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS coverage (
    source_id TEXT PRIMARY KEY,
    heard INTEGER NOT NULL,
    reply INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS profile_sources (source_id TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS texts (name TEXT PRIMARY KEY, body TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS sources_by_position ON sources(position);
CREATE INDEX IF NOT EXISTS observations_by_position ON observations(archived, position);
CREATE INDEX IF NOT EXISTS observation_sources_by_source ON observation_sources(source_id);
";

/// The durable 记忆 authority of one data directory.
pub(crate) struct Store(Sqlite);

impl Store {
    /// Refuse unsupported legacy authorities before opening the current store.
    pub(crate) fn open(dir: &Path) -> io::Result<Self> {
        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            if entry
                .file_name()
                .to_string_lossy()
                .starts_with(".wm-migration-")
            {
                return Err(invalid(
                    "unsupported pending profile migration directory; existing files were preserved",
                ));
            }
        }
        match fs::symlink_metadata(dir.join(crate::TextTarget::Profile.name())) {
            Ok(_) => {
                return Err(invalid(
                    "unsupported legacy profile file; existing file was preserved",
                ));
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        let json = dir.join(JSON_FILE);
        let sqlite = dir.join(SQLITE_FILE);
        let present = |path: &Path| -> io::Result<bool> {
            match fs::symlink_metadata(path) {
                Ok(metadata) if metadata.file_type().is_symlink() => Err(invalid(
                    "symbolic-link memory authority is unsupported; existing files were preserved",
                )),
                Ok(_) => Ok(true),
                Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
                Err(error) => Err(error),
            }
        };
        let json_present = present(&json)?;
        let sqlite_present = present(&sqlite)?;
        match (json_present, sqlite_present) {
            (true, true) => Err(invalid(
                "both memory.json and memory.sqlite3 exist; refusing to choose a 记忆 authority. This build neither imports, merges nor deletes either store; move one aside once that decision is recorded",
            )),
            (true, false) => Err(invalid(
                "unsupported legacy memory.json; existing file was preserved",
            )),
            (false, _) => {
                let fresh = !sqlite_present;
                let store = Self(Sqlite::open(sqlite)?);
                if fresh {
                    store.initialize_working_memory().map_err(invalid)?;
                }
                Ok(store)
            }
        }
    }

    pub(crate) fn path(&self) -> &Path {
        &self.0.path
    }

    /// Read the stored document without applying restart or forget recovery.
    pub(crate) fn load(&self) -> io::Result<Option<Document>> {
        self.0.load()
    }

    /// Read the formal voice-message projection from the same durable rows.
    pub(super) fn history_page(
        &self,
        after: Option<super::history::Cursor>,
        limit: usize,
        expected_epoch: Option<u64>,
    ) -> io::Result<(Vec<super::history::Message>, u64)> {
        let sqlite = &self.0;
        sqlite.ensure_upgrade_verified()?;
        let mut conn = sqlite.conn.lock().expect("memory sqlite");
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(sql)?;
        working_memory::migration_guard(&tx)
            .map_err(|_| invalid("working memory migration is incomplete or corrupt"))?;
        working_memory::profile_intent_guard(&tx)?;
        if let Some(epoch) = expected_epoch {
            history::validate_epoch(&tx, epoch)?;
        }
        let snapshot = uint(meta(&tx, "commit_seq")?.unwrap_or(0))?;
        if after.is_some_and(|cursor| cursor.snapshot != snapshot) {
            return Err(invalid("message history changed; restart pagination"));
        }
        let messages = history::page(&tx, after.map(|cursor| cursor.position), limit)?;
        tx.commit().map_err(sql)?;
        Ok((messages, snapshot))
    }

    #[cfg(test)]
    pub(super) fn derived_source_ids(&self, ids: &[String]) -> io::Result<Vec<String>> {
        self.derived_source_ids_with_snapshot(ids)
            .map(|(ids, _)| ids)
    }

    pub(super) fn derived_source_ids_with_snapshot(
        &self,
        ids: &[String],
    ) -> io::Result<(Vec<String>, Option<u64>)> {
        let sqlite = &self.0;
        sqlite.ensure_upgrade_verified()?;
        let mut conn = sqlite.conn.lock().expect("memory sqlite");
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(sql)?;
        let snapshot = commit_snapshot(&tx)?;
        let expanded = history::derived_source_ids(&tx, ids)?;
        tx.commit().map_err(sql)?;
        Ok((expanded, Some(snapshot)))
    }

    /// The host-created execution sources for one origin channel, latest per
    /// id. Read-only: it never changes the source graph or the stored tasks.
    pub(super) fn execution_sources(
        &self,
        channel: &str,
        ids: &[String],
    ) -> io::Result<Vec<String>> {
        let sqlite = &self.0;
        sqlite.ensure_upgrade_verified()?;
        let conn = sqlite.conn.lock().expect("memory sqlite");
        history::execution_sources(&conn, channel, ids)
    }

    /// Test-only accessor for the stored history identity.
    #[cfg(test)]
    pub(crate) fn history_identity(&self) -> io::Result<(String, String)> {
        let sqlite = &self.0;
        sqlite.ensure_upgrade_verified()?;
        let conn = sqlite.conn.lock().expect("memory sqlite");
        identity::identity(&conn)
    }

    /// Probe without migrating old stores or treating broken schemas as legacy.
    pub(crate) fn supports_history(&self) -> io::Result<bool> {
        let sqlite = &self.0;
        sqlite.ensure_upgrade_verified()?;
        let conn = sqlite.conn.lock().expect("memory sqlite");
        history::supports_history(&conn)
    }

    pub(super) fn record_tool(
        &self,
        scope: &super::history::ToolScope,
        event: &super::history::ToolEvent,
        at_ms: u64,
        refs: &super::history::ToolRefs,
    ) -> io::Result<(bool, String)> {
        self.0.record_tool(scope, event, at_ms, refs)
    }

    /// Make `next` the stored document. The caller's `current` is the document
    /// the store already holds, so the write can be limited to what changed.
    pub(crate) fn commit(&self, current: &mut Document, next: Document) -> io::Result<()> {
        match self.write(current, &next) {
            Ok(()) => {
                *current = next;
                Ok(())
            }
            Err(failure) => {
                if failure.visible() {
                    *current = next;
                }
                Err(failure.into_io())
            }
        }
    }

    pub(super) fn commit_forget_intent(
        &self,
        current: &mut Document,
        next: Document,
        expected_snapshot: Option<u64>,
    ) -> io::Result<()> {
        let result = match expected_snapshot {
            Some(snapshot) => self.0.write(current, &next, Some(snapshot)),
            None => return Err(invalid("invalid forget snapshot for memory backend")),
        };
        match result {
            Ok(()) => {
                *current = next;
                Ok(())
            }
            Err(failure) => {
                if failure.visible() {
                    *current = next;
                }
                Err(failure.into_io())
            }
        }
    }

    pub(crate) fn commit_execution(
        &self,
        current: &mut Document,
        next: Document,
        id: &str,
        origin: &super::history::ExecutionOrigin,
        epoch: u64,
    ) -> io::Result<()> {
        let result = self.0.write_execution(current, &next, id, origin, epoch);
        match result {
            Ok(()) => {
                *current = next;
                Ok(())
            }
            Err(failure) => {
                if failure.visible() {
                    *current = next;
                }
                Err(failure.into_io())
            }
        }
    }

    /// Write `next`, letting `commit_point` refuse it at the exact moment it
    /// becomes visible. Returns `Ok(false)` when the caller's turn was stale.
    pub(crate) fn commit_guarded(
        &self,
        current: &mut Document,
        next: Document,
        commit_point: impl FnOnce() -> io::Result<bool>,
    ) -> Result<bool, WriteFailure> {
        self.0.commit_guarded(current, next, commit_point)
    }

    pub(crate) fn retry(&self) -> io::Result<()> {
        self.0.retry()
    }

    pub(crate) fn write(&self, current: &Document, next: &Document) -> Result<(), WriteFailure> {
        self.0.write(current, next, None)
    }

    /// Test-only: make the next directory sync fail, which is the interval a
    /// committed write is visible before it is durable.
    #[cfg(test)]
    pub(crate) fn set_before_sync(&self, hook: Option<crate::JobDirectorySyncHook>) {
        *self.0.before_sync.lock().expect("sqlite sync hook") = hook;
    }

    /// Test-only: fail inside the SQLite transaction before it can commit.
    #[cfg(test)]
    pub(crate) fn set_before_commit(&self, hook: Option<crate::JobDirectorySyncHook>) {
        *self.0.before_commit.lock().expect("sqlite commit hook") = hook;
    }

    #[cfg(test)]
    pub(crate) fn has_pending(&self) -> bool {
        self.0
            .durability
            .lock()
            .expect("sqlite durability")
            .awaiting_sync
            .is_some()
    }
}

#[derive(Default)]
struct Durability {
    /// Commit sequence whose directory sync is still unconfirmed.
    awaiting_sync: Option<i64>,
    frozen: Option<String>,
    upgrade_unverified: bool,
}

pub(crate) struct Sqlite {
    path: PathBuf,
    conn: Mutex<Connection>,
    durability: Mutex<Durability>,
    #[cfg(test)]
    before_commit: Mutex<Option<crate::JobDirectorySyncHook>>,
    #[cfg(test)]
    before_sync: Mutex<Option<crate::JobDirectorySyncHook>>,
}

fn validate_current_schema(conn: &Connection) -> io::Result<()> {
    for statement in [
        "SELECT key, value FROM meta LIMIT 0",
        "SELECT id, position, at_ms, heard, revision, state, job, jobs, user_sequence, assistant_sequence FROM sources LIMIT 0",
        "SELECT source_id, position, playback_id, text, at_ms, jobs, result_prefixes FROM segments LIMIT 0",
        "SELECT id, archived, position, text, kind, at_ms FROM observations LIMIT 0",
        "SELECT observation_id, position, source_id FROM observation_sources LIMIT 0",
        "SELECT source_id FROM observed LIMIT 0",
        "SELECT source_id, heard, reply FROM coverage LIMIT 0",
        "SELECT source_id FROM profile_sources LIMIT 0",
        "SELECT name, body FROM texts LIMIT 0",
    ] {
        conn.prepare(statement)
            .map_err(|_| invalid("unsupported SQLite schema; existing file was preserved"))?;
    }
    for index in [
        "sources_by_position",
        "observations_by_position",
        "observation_sources_by_source",
    ] {
        let exists: bool = conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='index' AND name=?1)",
                [index],
                |row| row.get(0),
            )
            .map_err(sql)?;
        if !exists {
            return Err(invalid(
                "unsupported SQLite schema; existing file was preserved",
            ));
        }
    }
    match meta(conn, "format")? {
        Some(STORE_FORMAT) => {}
        None => {
            return Err(invalid(
                "memory.sqlite3 has no format marker; restore a valid memory store without deleting existing data",
            ));
        }
        Some(format) => {
            return Err(invalid(format!(
                "unsupported memory.sqlite3 format {format}; keep the file and use a build that reads it without deleting existing data"
            )));
        }
    }
    Ok(())
}

impl Sqlite {
    fn open(path: PathBuf) -> io::Result<Self> {
        let fresh = !path.exists();
        if !fresh {
            let conn =
                Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
                    .map_err(sql)?;
            validate_current_schema(&conn)?;
            working_memory::migration_guard(&conn).map_err(|_| {
                invalid("unsupported pending profile migration; existing files were preserved")
            })?;
            identity::identity(&conn).map_err(|_| {
                invalid("unsupported SQLite memory format; existing file was preserved")
            })?;
            working_memory::check_current_format(&conn).map_err(|_| {
                invalid(
                    "unsupported or incomplete working memory format; existing file was preserved",
                )
            })?;
            if !history::supports_history(&conn)? {
                return Err(invalid(
                    "unsupported SQLite message history; existing file was preserved",
                ));
            }
        }
        Self::open_raw(path, fresh)?.finish_open()
    }

    fn finish_open(self) -> io::Result<Self> {
        self.initialize_history()?;
        Ok(self)
    }

    fn open_raw(path: PathBuf, fresh: bool) -> io::Result<Self> {
        let conn = Connection::open(&path).map_err(io::Error::other)?;
        // One process owns a data directory, but a second reader (a test or an
        // inspection tool) may briefly hold the file; wait instead of failing.
        conn.busy_timeout(std::time::Duration::from_secs(5))
            .map_err(io::Error::other)?;
        conn.execute_batch("PRAGMA journal_mode=DELETE; PRAGMA synchronous=FULL;")
            .map_err(io::Error::other)?;
        conn.execute_batch(SCHEMA_SQL).map_err(io::Error::other)?;
        if fresh {
            conn.execute_batch(TEXT_OBSERVATION_SCHEMA_SQL)
                .map_err(io::Error::other)?;
            conn.execute_batch(TEXT_OBSERVATION_QUEUE_SCHEMA_SQL)
                .map_err(io::Error::other)?;
        }
        Ok(Self {
            path,
            conn: Mutex::new(conn),
            durability: Mutex::new(Durability::default()),
            #[cfg(test)]
            before_commit: Mutex::new(None),
            #[cfg(test)]
            before_sync: Mutex::new(None),
        })
    }

    fn initialize_history(&self) -> io::Result<()> {
        self.retry()?;
        self.durability
            .lock()
            .expect("sqlite durability")
            .upgrade_unverified = false;
        self.ensure_writable().map_err(WriteFailure::into_io)?;
        // Validate the document before changing its schema or metadata.
        self.load()?;
        let seq = {
            let mut conn = self.conn.lock().expect("memory sqlite");
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql)?;
            let seq = identity::initialize(&tx)?;
            if seq.is_some() {
                #[cfg(test)]
                if let Some(hook) = self
                    .before_commit
                    .lock()
                    .expect("sqlite commit hook")
                    .clone()
                {
                    hook(&self.path)?;
                }
                tx.commit().map_err(sql)?;
            }
            seq
        };
        match seq {
            Some(seq) => {
                self.durability
                    .lock()
                    .expect("sqlite durability")
                    .upgrade_unverified = true;
                self.after_commit(seq).map_err(WriteFailure::into_io)?;
                self.durability
                    .lock()
                    .expect("sqlite durability")
                    .upgrade_unverified = false;
                Ok(())
            }
            None => self.sync(),
        }
    }

    fn load(&self) -> io::Result<Option<Document>> {
        self.ensure_upgrade_verified()?;
        let guard = self.conn.lock().expect("memory sqlite");
        let conn: &Connection = &guard;
        identity::check_marker(conn)?;
        let Some(format) = meta(conn, "format")? else {
            let has_identity = meta(conn, "history_upgrade")? == Some(1);
            if has_identity {
                identity::identity(conn)?;
            }
            let rows: i64 = conn
                .query_row(
                    "SELECT (SELECT COUNT(*) FROM sources) + (SELECT COUNT(*) FROM segments)
                          + (SELECT COUNT(*) FROM observations) + (SELECT COUNT(*) FROM texts WHERE name NOT IN ('history_thread', 'history_resource'))
                          + CASE WHEN ?1 THEN 0 ELSE (SELECT COUNT(*) FROM texts WHERE name IN ('history_thread', 'history_resource')) END",
                    [has_identity],
                    |row| row.get(0),
                )
                .map_err(sql)?;
            return if rows == 0 {
                Ok(None)
            } else {
                Err(invalid(
                    "memory.sqlite3 has no format marker; restore a valid memory store without deleting existing data",
                ))
            };
        };
        if format != STORE_FORMAT {
            return Err(invalid(format!(
                "unsupported memory.sqlite3 format {format}; keep the file and use a build that reads it without deleting existing data"
            )));
        }
        let mut doc = Document {
            // A counter that never changed has no row yet; the document default
            // is the stored value, and validation still rejects a source whose
            // identity the counter cannot cover.
            next_id: counter(conn, "next_id", Document::default().next_id)?,
            generation: counter(conn, "generation", 0)?,
            forget_recovery_marker: meta(conn, "forget_recovery_marker")?.unwrap_or(0) != 0,
            ..Document::default()
        };
        load_sources(conn, &mut doc.sources)?;

        let mut statement = conn
            .prepare("SELECT source_id FROM observed")
            .map_err(sql)?;
        for id in statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(sql)?
        {
            doc.observed.insert(id.map_err(sql)?);
        }
        let mut statement = conn
            .prepare("SELECT source_id, heard, reply FROM coverage")
            .map_err(sql)?;
        for row in statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                ))
            })
            .map_err(sql)?
        {
            let (id, heard, reply) = row.map_err(sql)?;
            doc.coverage.insert(
                id,
                Coverage {
                    heard: size(heard)?,
                    reply: size(reply)?,
                },
            );
        }
        doc.profile_commit = payload(conn, "profile_commit")?;
        doc.pending_forget = payload(conn, "pending_forget")?;

        validate_document(&doc).map_err(|reason| {
            invalid(format!(
                "{reason}; restore a valid memory store without deleting existing data"
            ))
        })?;
        Ok(Some(doc))
    }

    pub(crate) fn write(
        &self,
        current: &Document,
        next: &Document,
        expected_snapshot: Option<u64>,
    ) -> Result<(), WriteFailure> {
        self.ensure_writable()?;
        let seq = {
            let mut guard = self.conn.lock().expect("memory sqlite");
            let before =
                |error: io::Error| WriteFailure::new(SavePhase::BeforeRename, error, false);
            #[cfg(test)]
            if let Some(hook) = self
                .before_commit
                .lock()
                .expect("sqlite commit hook")
                .clone()
            {
                hook(&self.path).map_err(before)?;
            }
            let tx = guard
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|error| before(io::Error::other(error)))?;
            identity::check_marker(&tx).map_err(before)?;
            working_memory::migration_guard(&tx).map_err(|_| {
                before(invalid("working memory migration is incomplete or corrupt"))
            })?;
            if let Some(expected) = expected_snapshot
                && commit_snapshot(&tx).map_err(before)? != expected
            {
                return Err(before(invalid(
                    "memory changed concurrently; reopen memory before retrying forget",
                )));
            }
            diff(&tx, current, next).map_err(before)?;
            let seq = next_commit_seq(&tx).map_err(before)?;
            tx.commit()
                .map_err(|error| before(io::Error::other(error)))?;
            seq
        };
        self.after_commit(seq)
    }

    fn write_execution(
        &self,
        current: &Document,
        next: &Document,
        id: &str,
        origin: &super::history::ExecutionOrigin,
        epoch: u64,
    ) -> Result<(), WriteFailure> {
        self.ensure_writable()?;
        let before = |error: io::Error| WriteFailure::new(SavePhase::BeforeRename, error, false);
        let seq = {
            let mut guard = self.conn.lock().expect("memory sqlite");
            #[cfg(test)]
            if let Some(hook) = self
                .before_commit
                .lock()
                .expect("sqlite commit hook")
                .clone()
            {
                hook(&self.path).map_err(before)?;
            }
            let tx = guard
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|e| before(io::Error::other(e)))?;
            history::validate_epoch(&tx, epoch).map_err(before)?;
            if let Some(parent) = origin.parent_source_id() {
                let exists: bool = tx
                    .query_row(
                        "SELECT EXISTS(SELECT 1 FROM sources WHERE id=?1)",
                        params![parent],
                        |row| row.get(0),
                    )
                    .map_err(|error| before(sql(error)))?;
                if !exists {
                    return Err(before(invalid(
                        "execution history parent source is stale or missing",
                    )));
                }
            }
            if !history::supports_history(&tx).map_err(before)? {
                return Err(before(invalid("message history requires SQLite upgrade")));
            }
            diff(&tx, current, next).map_err(before)?;
            tx.execute_batch("CREATE TABLE IF NOT EXISTS history_origins(source_id TEXT PRIMARY KEY, origin TEXT NOT NULL)").map_err(|e| before(sql(e)))?;
            let encoded = serde_json::to_string(origin).map_err(|e| before(io::Error::other(e)))?;
            tx.execute(
                "INSERT INTO history_origins(source_id, origin) VALUES (?1, ?2)",
                params![id, encoded],
            )
            .map_err(|e| before(sql(e)))?;
            let seq = next_commit_seq(&tx).map_err(before)?;
            tx.commit().map_err(|e| before(io::Error::other(e)))?;
            seq
        };
        self.after_commit(seq)
    }

    fn record_tool(
        &self,
        scope: &super::history::ToolScope,
        event: &super::history::ToolEvent,
        at_ms: u64,
        refs: &super::history::ToolRefs,
    ) -> io::Result<(bool, String)> {
        self.ensure_writable().map_err(WriteFailure::into_io)?;
        let (created, status, seq) = {
            let mut conn = self.conn.lock().expect("memory sqlite");
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql)?;
            let (created, status) = history::record_tool(&tx, scope, event, at_ms, refs)?;
            if !created {
                return Ok((false, status));
            }
            let seq = next_commit_seq(&tx)?;
            tx.commit().map_err(sql)?;
            (created, status, seq)
        };
        self.after_commit(seq).map_err(WriteFailure::into_io)?;
        Ok((created, status))
    }

    fn commit_guarded(
        &self,
        current: &mut Document,
        next: Document,
        commit_point: impl FnOnce() -> io::Result<bool>,
    ) -> Result<bool, WriteFailure> {
        self.ensure_writable()?;
        let before = |error: io::Error| WriteFailure::new(SavePhase::BeforeRename, error, false);
        let committed = {
            let mut guard = self.conn.lock().expect("memory sqlite");
            let tx = guard
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(|error| before(io::Error::other(error)))?;
            identity::check_marker(&tx).map_err(before)?;
            working_memory::migration_guard(&tx).map_err(|_| {
                before(invalid("working memory migration is incomplete or corrupt"))
            })?;
            diff(&tx, current, &next).map_err(before)?;
            let seq = next_commit_seq(&tx).map_err(before)?;
            if !commit_point().map_err(before)? {
                return Ok(false);
            }
            tx.commit()
                .map_err(|error| before(io::Error::other(error)))?;
            seq
        };
        match self.after_commit(committed) {
            Ok(()) => {
                *current = next;
                Ok(true)
            }
            Err(failure) => {
                if failure.visible() {
                    *current = next;
                }
                Err(failure)
            }
        }
    }

    fn ensure_upgrade_verified(&self) -> io::Result<()> {
        if self
            .durability
            .lock()
            .expect("sqlite durability")
            .upgrade_unverified
        {
            return Err(invalid(
                "message history upgrade durability is unverified; retry or reopen",
            ));
        }
        Ok(())
    }

    /// A write that could not be verified stops the store before the next
    /// transaction, as an unverified file replacement does for JSON.
    fn ensure_writable(&self) -> Result<(), WriteFailure> {
        self.ensure_upgrade_verified()
            .map_err(|error| WriteFailure::new(SavePhase::BeforeRename, error, false))?;
        let durability = self.durability.lock().expect("sqlite durability");
        match &durability.frozen {
            Some(reason) => Err(WriteFailure::new(
                SavePhase::BeforeRename,
                io::Error::other(reason.clone()),
                false,
            )),
            None => Ok(()),
        }
    }

    fn after_commit(&self, seq: i64) -> Result<(), WriteFailure> {
        let mut durability = self.durability.lock().expect("sqlite durability");
        if let Some(reason) = &durability.frozen {
            return Err(WriteFailure::new(
                SavePhase::AfterRename,
                io::Error::other(reason.clone()),
                true,
            ));
        }
        durability.awaiting_sync = Some(seq);
        if let Err(error) = self.sync() {
            return Err(WriteFailure::new(SavePhase::AfterRename, error, true));
        }
        durability.awaiting_sync = None;
        Ok(())
    }

    /// Confirm the committed rows are visible and their directory entry is
    /// durable, or stop writing until the file is reopened.
    fn retry(&self) -> io::Result<()> {
        let mut durability = self.durability.lock().expect("sqlite durability");
        if let Some(reason) = &durability.frozen {
            return Err(io::Error::other(reason.clone()));
        }
        let Some(expected) = durability.awaiting_sync else {
            return Ok(());
        };
        let visible = {
            let guard = self.conn.lock().expect("memory sqlite");
            meta(&guard, "commit_seq")?
        };
        if visible != Some(expected) {
            let reason =
                "visible memory.sqlite3 could not be verified; writes stopped until reopen";
            durability.frozen = Some(reason.into());
            durability.awaiting_sync = None;
            return Err(io::Error::other(reason));
        }
        self.sync()?;
        durability.awaiting_sync = None;
        durability.upgrade_unverified = false;
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        #[cfg(test)]
        if let Some(hook) = self.before_sync.lock().expect("sqlite sync hook").clone() {
            hook(&self.path)?;
        }
        let directory = self.path.parent().unwrap_or_else(|| Path::new("."));
        File::open(directory)?.sync_all()
    }
}

fn sql(error: rusqlite::Error) -> io::Error {
    io::Error::other(error)
}

fn int(value: u64) -> io::Result<i64> {
    i64::try_from(value).map_err(|_| invalid("memory counter exceeds the SQLite integer range"))
}

fn uint(value: i64) -> io::Result<u64> {
    u64::try_from(value).map_err(|_| invalid("stored memory counter is negative"))
}

fn size(value: i64) -> io::Result<usize> {
    usize::try_from(uint(value)?).map_err(|_| invalid("stored character offset is out of range"))
}

fn meta(conn: &Connection, key: &str) -> io::Result<Option<i64>> {
    conn.query_row(
        "SELECT value FROM meta WHERE key = ?1",
        params![key],
        |row| row.get(0),
    )
    .optional()
    .map_err(sql)
}

fn counter(conn: &Connection, key: &str, default: u64) -> io::Result<u64> {
    match meta(conn, key)? {
        Some(value) => uint(value),
        None => Ok(default),
    }
}

fn write_meta(conn: &Connection, key: &str, value: i64) -> io::Result<()> {
    conn.execute(
        "INSERT INTO meta(key, value) VALUES (?1, ?2)
         ON CONFLICT(key) DO UPDATE SET value = excluded.value",
        params![key, value],
    )
    .map_err(sql)?;
    Ok(())
}

fn set_counter(conn: &Connection, key: &str, current: u64, next: u64) -> io::Result<()> {
    if current == next {
        return Ok(());
    }
    write_meta(conn, key, int(next)?)
}

fn commit_snapshot(conn: &Connection) -> io::Result<u64> {
    uint(meta(conn, "commit_seq")?.ok_or_else(|| invalid("memory commit sequence is missing"))?)
}

fn next_commit_seq(conn: &Connection) -> io::Result<i64> {
    let next = meta(conn, "commit_seq")?
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| invalid("memory commit sequence exhausted"))?;
    write_meta(conn, "commit_seq", next)?;
    Ok(next)
}

fn text_body(conn: &Connection, name: &str) -> io::Result<Option<String>> {
    conn.query_row(
        "SELECT body FROM texts WHERE name = ?1",
        params![name],
        |row| row.get::<_, String>(0),
    )
    .optional()
    .map_err(sql)
}

fn payload<T: DeserializeOwned>(conn: &Connection, name: &str) -> io::Result<Option<T>> {
    text_body(conn, name)?
        .map(|body| {
            serde_json::from_str(&body)
                .map_err(|error| invalid(format!("stored {name} in memory.sqlite3: {error}")))
        })
        .transpose()
}

fn state_text(state: SourceState) -> io::Result<String> {
    match serde_json::to_value(state).map_err(io::Error::other)? {
        serde_json::Value::String(text) => Ok(text),
        _ => Err(invalid("source state did not serialize as text")),
    }
}

fn parse_state(text: &str) -> io::Result<SourceState> {
    serde_json::from_value(serde_json::Value::String(text.to_owned()))
        .map_err(|error| invalid(format!("stored source state {text}: {error}")))
}

/// Read one page of sources in document order. The caller keeps asking until a
/// page comes back short.
fn sources_page(conn: &Connection, offset: usize, limit: usize) -> io::Result<Vec<MemorySource>> {
    let mut statement = conn
        .prepare(
            "SELECT id, at_ms, heard, revision, state, job, jobs FROM sources
             ORDER BY position LIMIT ?1 OFFSET ?2",
        )
        .map_err(sql)?;
    let rows = statement
        .query_map(params![int(limit as u64)?, int(offset as u64)?], |row| {
            Ok(SourceRow {
                id: row.get(0)?,
                at_ms: row.get(1)?,
                heard: row.get(2)?,
                revision: row.get(3)?,
                state: row.get(4)?,
                job: row.get(5)?,
                jobs: row.get(6)?,
            })
        })
        .map_err(sql)?;
    let mut sources = Vec::new();
    for row in rows {
        sources.push(source_from_row(conn, row.map_err(sql)?)?);
    }
    Ok(sources)
}

struct SourceRow {
    id: String,
    at_ms: i64,
    heard: String,
    revision: i64,
    state: String,
    job: Option<String>,
    jobs: String,
}

fn source_from_row(conn: &Connection, row: SourceRow) -> io::Result<MemorySource> {
    let segments = segments_of(conn, &row.id)?;
    // The confirmed 应答 is by definition the acknowledged segments in order;
    // appending one segment never rewrites the text already stored.
    let reply = segments
        .iter()
        .map(|segment| segment.text.as_str())
        .collect::<String>();
    let jobs: Vec<String> = serde_json::from_str(&row.jobs)
        .map_err(|error| invalid(format!("stored source jobs: {error}")))?;
    let revision = uint(row.revision)?;
    if revision == 0 {
        return Err(invalid("stored source revision is zero"));
    }
    Ok(MemorySource {
        id: row.id,
        at_ms: uint(row.at_ms)?,
        heard: row.heard,
        reply,
        revision,
        state: parse_state(&row.state)?,
        segments,
        job: row.job,
        jobs,
    })
}

fn segments_of(conn: &Connection, source_id: &str) -> io::Result<Vec<MemorySegment>> {
    let mut statement = conn
        .prepare(
            "SELECT playback_id, text, at_ms, jobs, result_prefixes FROM segments
             WHERE source_id = ?1 ORDER BY position",
        )
        .map_err(sql)?;
    let rows = statement
        .query_map(params![source_id], |row| {
            Ok((
                row.get::<_, Option<i64>>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, String>(4)?,
            ))
        })
        .map_err(sql)?;
    let mut segments = Vec::new();
    for row in rows {
        let (playback_id, text, at_ms, jobs, result_prefixes) = row.map_err(sql)?;
        let jobs = jobs
            .map(|jobs| {
                serde_json::from_str::<Vec<String>>(&jobs)
                    .map_err(|error| invalid(format!("stored segment jobs: {error}")))
            })
            .transpose()?;
        segments.push(MemorySegment {
            playback_id: playback_id.map(uint).transpose()?,
            text,
            at_ms: uint(at_ms)?,
            jobs,
            result_prefixes: serde_json::from_str(&result_prefixes)
                .map_err(|error| invalid(format!("stored segment result prefixes: {error}")))?,
        });
    }
    Ok(segments)
}

fn load_sources(conn: &Connection, sources: &mut Vec<MemorySource>) -> io::Result<()> {
    let mut offset = 0;
    loop {
        let page = sources_page(conn, offset, LOAD_PAGE)?;
        offset += page.len();
        let last = page.len() < LOAD_PAGE;
        sources.extend(page);
        if last {
            return Ok(());
        }
    }
}

/// Write only what the stored rows lack. Everything one logical mutation
/// touches is in this one transaction.
fn diff(conn: &Connection, current: &Document, next: &Document) -> io::Result<()> {
    working_memory::validate_intent_transition(conn, current, next)?;
    conn.execute(
        "INSERT OR IGNORE INTO meta(key, value) VALUES ('format', ?1)",
        params![STORE_FORMAT],
    )
    .map_err(sql)?;
    set_counter(conn, "next_id", current.next_id, next.next_id)?;
    set_counter(conn, "generation", current.generation, next.generation)?;
    set_counter(
        conn,
        "forget_recovery_marker",
        u64::from(current.forget_recovery_marker),
        u64::from(next.forget_recovery_marker),
    )?;

    let previous: HashMap<&str, &MemorySource> = current
        .sources
        .iter()
        .map(|source| (source.id.as_str(), source))
        .collect();
    let retained: HashSet<&str> = next
        .sources
        .iter()
        .map(|source| source.id.as_str())
        .collect();
    for source in &next.sources {
        match previous.get(source.id.as_str()) {
            Some(previous) => update_source(conn, previous, source)?,
            None => insert_source(conn, source)?,
        }
    }
    let mut removed_source = false;
    for source in &current.sources {
        if !retained.contains(source.id.as_str()) {
            delete_source(conn, &source.id)?;
            removed_source = true;
        }
    }
    // The trigger is the forget's actual Working Memory replacement, not a
    // non-empty source selection: a profile-only or Markdown-only forget with
    // `source_ids: []` still replaces the body that every recorded snapshot
    // carrier holds. A source-only forget with an empty replacement also
    // replaces it. The intent is durable before this diff, so a later recovery
    // failure cannot make the old snapshot readable again.
    // The intent commit carries the pending forget in `next`; the recovery
    // commit carries the same intent in `current` and the applied document in
    // `next`. Both transitions must treat the Working Memory body as replaced.
    let replaces_working_memory = next
        .pending_forget
        .as_ref()
        .or(current.pending_forget.as_ref())
        .is_some_and(|pending| pending.replaces_working_memory());
    if (removed_source || replaces_working_memory) && history::tools_exist(conn)? {
        // A forget removes every recorded Working Memory snapshot: the pre-forget
        // Markdown is the most direct derived copy of what was just forgotten, and
        // the model can re-read the current one through its own tool. The rows are
        // marked rather than dropped so the forget's own pair can still complete
        // truthfully; a marked row is never part of the model-visible page.
        // Completed carriers lose their body outright: the stored outcome of a
        // Working Memory read is the whole pre-forget Markdown. The real terminal
        // status is kept — a failed or cancelled call must not be rewritten as a
        // success — and removal is stated explicitly. A pending carrier keeps
        // `outcome` NULL so its real terminal fact can still be written.
        let completed: Vec<(String, i64, String, String)> = {
            let mut statement = conn
                .prepare(
                    "SELECT source_id, run, call_id, outcome FROM history_tools WHERE outcome IS NOT NULL AND (source_id, run, call_id) IN (SELECT source_id, run, call_id FROM history_tool_refs WHERE kind='working_memory')",
                )
                .map_err(sql)?;

            statement
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, i64>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, String>(3)?,
                    ))
                })
                .map_err(sql)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(sql)?
        };
        for (source_id, run, call_id, outcome) in completed {
            let stripped = history::strip_outcome_payload(&outcome)?;
            conn.execute(
                "UPDATE history_tools SET removed=1, arguments='{}', outcome=?1 WHERE source_id=?2 AND run=?3 AND call_id=?4",
                params![stripped, source_id, run, call_id],
            )
            .map_err(sql)?;
        }
        conn.execute(
            "UPDATE history_tools SET removed=1, arguments='{}' WHERE outcome IS NULL AND (source_id, run, call_id) IN (SELECT source_id, run, call_id FROM history_tool_refs WHERE kind='working_memory')",
            [],
        )
        .map_err(sql)?;
    }

    text_log::forget_sources(conn, current, next, replaces_working_memory)?;
    sync_ids(conn, "observed", &current.observed, &next.observed)?;
    sync_coverage(conn, &current.coverage, &next.coverage)?;

    sync_payload(
        conn,
        "profile_commit",
        &current.profile_commit,
        &next.profile_commit,
    )?;
    sync_payload(
        conn,
        "pending_forget",
        &current.pending_forget,
        &next.pending_forget,
    )?;
    Ok(())
}

fn insert_source(conn: &Connection, source: &MemorySource) -> io::Result<()> {
    let position: i64 = conn
        .query_row(
            "SELECT COALESCE(MAX(position), -1) + 1 FROM sources",
            [],
            |row| row.get(0),
        )
        .map_err(sql)?;
    if !history::insert_source(conn, source, position)? {
        conn.execute(
            "INSERT INTO sources(id, position, at_ms, heard, revision, state, job, jobs)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
            params![
                source.id,
                position,
                int(source.at_ms)?,
                source.heard,
                int(source.revision)?,
                state_text(source.state)?,
                source.job,
                serde_json::to_string(&source.jobs).map_err(io::Error::other)?,
            ],
        )
        .map_err(sql)?;
    }
    for (index, segment) in source.segments.iter().enumerate() {
        insert_segment(conn, &source.id, index, segment)?;
    }
    Ok(())
}

fn update_source(
    conn: &Connection,
    previous: &MemorySource,
    source: &MemorySource,
) -> io::Result<()> {
    // Legacy SQLite headers remain writable until the explicit M09 upgrade.
    // New headers assign first-message sequences in the same bookkeeping row.
    if !history::update_source(conn, previous, source)? {
        if previous.heard != source.heard {
            conn.execute(
                "UPDATE sources SET heard = ?1 WHERE id = ?2",
                params![source.heard, source.id],
            )
            .map_err(sql)?;
        }
        if previous.at_ms != source.at_ms
            || previous.revision != source.revision
            || previous.state != source.state
            || previous.job != source.job
            || previous.jobs != source.jobs
        {
            conn.execute(
                "UPDATE sources SET at_ms = ?1, revision = ?2, state = ?3, job = ?4, jobs = ?5
                 WHERE id = ?6",
                params![
                    int(source.at_ms)?,
                    int(source.revision)?,
                    state_text(source.state)?,
                    source.job,
                    serde_json::to_string(&source.jobs).map_err(io::Error::other)?,
                    source.id,
                ],
            )
            .map_err(sql)?;
        }
    }
    let shared = previous
        .segments
        .iter()
        .zip(source.segments.iter())
        .take_while(|(previous, next)| previous == next)
        .count();
    if shared < previous.segments.len() {
        conn.execute(
            "DELETE FROM segments WHERE source_id = ?1 AND position >= ?2",
            params![source.id, int(shared as u64)?],
        )
        .map_err(sql)?;
    }
    for (index, segment) in source.segments.iter().enumerate().skip(shared) {
        insert_segment(conn, &source.id, index, segment)?;
    }
    Ok(())
}

fn insert_segment(
    conn: &Connection,
    source_id: &str,
    position: usize,
    segment: &MemorySegment,
) -> io::Result<()> {
    conn.execute(
        "INSERT INTO segments(source_id, position, playback_id, text, at_ms, jobs, result_prefixes)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        params![
            source_id,
            int(position as u64)?,
            segment.playback_id.map(int).transpose()?,
            segment.text,
            int(segment.at_ms)?,
            segment
                .jobs
                .as_ref()
                .map(serde_json::to_string)
                .transpose()
                .map_err(io::Error::other)?,
            serde_json::to_string(&segment.result_prefixes).map_err(io::Error::other)?,
        ],
    )
    .map_err(sql)?;
    Ok(())
}

fn delete_source(conn: &Connection, id: &str) -> io::Result<()> {
    if history::origins_exist(conn)? {
        conn.execute(
            "DELETE FROM history_origins WHERE source_id = ?1",
            params![id],
        )
        .map_err(sql)?;
    }
    if history::tools_exist(conn)? {
        // Delete every pair the host recorded as reading this source. The edge is
        // host-supplied, so a genuine read is removed whatever shape its output
        // took, and an unrelated external result that merely quotes the id is
        // preserved.
        conn.execute(
            "DELETE FROM history_tools WHERE (source_id, run, call_id) IN (SELECT r.source_id, r.run, r.call_id FROM history_tool_refs r WHERE r.kind='source' AND r.ref=?1 AND NOT EXISTS (SELECT 1 FROM history_tool_refs w WHERE w.source_id=r.source_id AND w.run=r.run AND w.call_id=r.call_id AND w.kind='working_memory'))",
            params![id],
        )
        .map_err(sql)?;
        conn.execute(
            "DELETE FROM history_tool_refs WHERE kind='source' AND ref=?1",
            params![id],
        )
        .map_err(sql)?;
        conn.execute(
            "DELETE FROM history_tools WHERE source_id = ?1",
            params![id],
        )
        .map_err(sql)?;
        conn.execute(
            "DELETE FROM history_tool_refs WHERE source_id = ?1",
            params![id],
        )
        .map_err(sql)?;
    }
    for statement in [
        "DELETE FROM segments WHERE source_id = ?1",
        "DELETE FROM observed WHERE source_id = ?1",
        "DELETE FROM coverage WHERE source_id = ?1",
        "DELETE FROM profile_sources WHERE source_id = ?1",
        "DELETE FROM observation_sources WHERE source_id = ?1",
        "DELETE FROM sources WHERE id = ?1",
    ] {
        conn.execute(statement, params![id]).map_err(sql)?;
    }
    Ok(())
}

fn sync_ids(
    conn: &Connection,
    table: &str,
    current: &HashSet<String>,
    next: &HashSet<String>,
) -> io::Result<()> {
    if current == next {
        return Ok(());
    }
    conn.execute(&format!("DELETE FROM {table}"), [])
        .map_err(sql)?;
    let mut insert = conn
        .prepare(&format!("INSERT INTO {table}(source_id) VALUES (?1)"))
        .map_err(sql)?;
    for id in next {
        insert.execute(params![id]).map_err(sql)?;
    }
    Ok(())
}

fn sync_coverage(
    conn: &Connection,
    current: &HashMap<String, Coverage>,
    next: &HashMap<String, Coverage>,
) -> io::Result<()> {
    if current == next {
        return Ok(());
    }
    conn.execute("DELETE FROM coverage", []).map_err(sql)?;
    let mut insert = conn
        .prepare("INSERT INTO coverage(source_id, heard, reply) VALUES (?1, ?2, ?3)")
        .map_err(sql)?;
    for (id, coverage) in next {
        insert
            .execute(params![
                id,
                int(coverage.heard as u64)?,
                int(coverage.reply as u64)?
            ])
            .map_err(sql)?;
    }
    Ok(())
}

fn sync_text(
    conn: &Connection,
    name: &str,
    current: Option<&str>,
    next: Option<&str>,
) -> io::Result<()> {
    if current == next {
        return Ok(());
    }
    match next {
        Some(body) => {
            conn.execute(
                "INSERT INTO texts(name, body) VALUES (?1, ?2)
                 ON CONFLICT(name) DO UPDATE SET body = excluded.body",
                params![name, body],
            )
            .map_err(sql)?;
        }
        None => {
            conn.execute("DELETE FROM texts WHERE name = ?1", params![name])
                .map_err(sql)?;
        }
    }
    Ok(())
}

fn sync_payload<T: Serialize>(
    conn: &Connection,
    name: &str,
    current: &Option<T>,
    next: &Option<T>,
) -> io::Result<()> {
    let current = serde_json::to_string(current).map_err(io::Error::other)?;
    let next = serde_json::to_string(next).map_err(io::Error::other)?;
    if current == next {
        return Ok(());
    }
    sync_text(
        conn,
        name,
        Some(current.as_str()),
        next.as_str().ne("null").then_some(next.as_str()),
    )
}

#[cfg(test)]
mod tests;
