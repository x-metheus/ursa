//! Durable text observation blocks and their host-provided message ranges.
use super::{
    Connection, OptionalExtension, Store, TransactionBehavior, commit_snapshot, history, int,
    invalid, meta, next_commit_seq, params, sql, write_meta,
};
use crate::memory::history::{HistoryBoundary, HistoryRangePage};
use crate::memory::log::{self, ObservationOutput};
use std::io;

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub(in crate::memory) struct ReflectionSnapshot {
    epoch: u64,
    blocks: Vec<(i64, String, String)>,
    pub text: String,
}

#[derive(serde::Serialize, serde::Deserialize)]
struct ReflectionCandidate {
    snapshot: ReflectionSnapshot,
    raw: String,
}

fn reflection_blocks(conn: &Connection) -> io::Result<Vec<(i64, String, String)>> {
    let mut statement = conn
        .prepare("SELECT id,raw,boundary FROM observation_text_blocks ORDER BY id")
        .map_err(sql)?;
    let rows = statement
        .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .map_err(sql)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(sql)
}

fn reflection_digest(blocks: &[(i64, String, String)]) -> io::Result<String> {
    let encoded = serde_json::to_vec(blocks).map_err(io::Error::other)?;
    Ok(blake3::hash(&encoded).to_hex().to_string())
}

pub(in crate::memory) struct TextState {
    pub boundary: Option<HistoryBoundary>,
    pub text: String,
    pub current_task: Option<String>,
    pub suggested_response: Option<String>,
    pub snapshot: u64,
}

fn text_state_in(conn: &Connection, epoch: u64) -> io::Result<TextState> {
    history::validate_epoch(conn, epoch)?;
    check_format(conn)?;
    let snapshot = commit_snapshot(conn)?;
    let mut statement = conn
        .prepare("SELECT text,boundary,current_task,suggested_response FROM observation_text_blocks ORDER BY id")
        .map_err(sql)?;
    let rows = statement
        .query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, Option<String>>(2)?,
                row.get::<_, Option<String>>(3)?,
            ))
        })
        .map_err(sql)?;
    let mut text = String::new();
    let mut boundary = None;
    let mut current_task = None;
    let mut suggested_response = None;
    for row in rows {
        let (block, encoded, task, response) = row.map_err(sql)?;
        current_task = task;
        suggested_response = response;
        if !text.is_empty() {
            text.push('\n');
        }
        text.push_str(&block);
        boundary = Some(
            serde_json::from_str::<HistoryBoundary>(&encoded)
                .map_err(|e| invalid(format!("invalid text observation boundary: {e}")))?,
        );
    }
    drop(statement);
    if boundary.as_ref().is_some_and(|b| b.epoch != epoch) {
        return Err(invalid("stale text observation boundary"));
    }
    Ok(TextState {
        boundary,
        text,
        current_task,
        suggested_response,
        snapshot,
    })
}

fn mode_present(conn: &Connection) -> io::Result<bool> {
    let marker = meta(conn, "text_observation_format")?;
    if marker.is_some_and(|value| value != 1) {
        return Err(invalid("unsupported text observation format"));
    }
    let blocks: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM observation_text_blocks)",
            [],
            |row| row.get(0),
        )
        .map_err(sql)?;
    let queue_exists: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='observation_text_queue')", [], |row| row.get(0)).map_err(sql)?;
    let queued = if queue_exists {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM observation_text_queue)",
            [],
            |row| row.get(0),
        )
        .map_err(sql)?
    } else {
        false
    };
    let reflection_exists: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='observation_text_reflection')", [], |row| row.get(0)).map_err(sql)?;
    let reflected = if reflection_exists {
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM observation_text_reflection)",
            [],
            |row| row.get(0),
        )
        .map_err(sql)?
    } else {
        false
    };
    if (blocks || queued || reflected) && marker.is_none() {
        return Err(invalid("text observation format marker missing"));
    }
    Ok(marker.is_some())
}

fn check_format(conn: &Connection) -> io::Result<()> {
    let tables: i64 = conn.query_row(
        "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('observation_text_blocks','observation_text_ranges')", [], |row| row.get(0)
    ).map_err(sql)?;
    if tables != 2 {
        return Err(invalid(
            "unsupported observation format; existing database was preserved",
        ));
    }
    mode_present(conn)?;
    let damaged: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM observation_text_blocks b WHERE b.raw='' OR b.text='' OR NOT EXISTS (SELECT 1 FROM observation_text_ranges r WHERE r.block_id=b.id)) OR EXISTS(SELECT 1 FROM observation_text_ranges r LEFT JOIN observation_text_blocks b ON b.id=r.block_id LEFT JOIN sources s ON s.id=r.source_id WHERE b.id IS NULL OR s.id IS NULL OR r.message_id='' OR r.revision<=0 OR r.revision>s.revision OR r.part_index<0 OR r.char_start<0 OR r.char_end<=r.char_start) OR EXISTS(SELECT 1 FROM observation_text_ranges GROUP BY block_id HAVING MIN(position)<>0 OR MAX(position)+1<>COUNT(*))", [], |row| row.get(0)
    ).map_err(sql)?;
    if damaged {
        return Err(invalid(
            "invalid text observation ranges; existing database was preserved",
        ));
    }
    let cleared_through = meta(conn, "text_hints_cleared_through")?.unwrap_or(0);
    if cleared_through < 0 {
        return Err(invalid("invalid text hint boundary"));
    }
    let mut blocks = conn
        .prepare(
            "SELECT id,raw,text,current_task,suggested_response,boundary FROM observation_text_blocks",
        )
        .map_err(sql)?;
    let rows = blocks
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, String>(5)?,
            ))
        })
        .map_err(sql)?;
    for row in rows {
        let (id, raw, text, current_task, suggested_response, encoded) = row.map_err(sql)?;
        let parsed = log::parse_content(&raw)
            .map_err(|error| invalid(format!("invalid text observation output: {error}")))?;
        let expected_hints = if id <= cleared_through {
            (None, None)
        } else {
            (parsed.1, parsed.2)
        };
        if parsed.0 != text || (current_task, suggested_response) != expected_hints {
            return Err(invalid(
                "text observation output does not match raw provider response",
            ));
        }
        serde_json::from_str::<HistoryBoundary>(&encoded)
            .map_err(|error| invalid(format!("invalid text observation boundary: {error}")))?;
    }
    let reflection_present: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='observation_text_reflection')", [], |r| r.get(0)).map_err(sql)?;
    if reflection_present {
        let mut statement = conn
            .prepare("SELECT id,candidate FROM observation_text_reflection")
            .map_err(sql)?;
        let rows = statement
            .query_map([], |r| Ok((r.get::<_, i64>(0)?, r.get::<_, String>(1)?)))
            .map_err(sql)?;
        for row in rows {
            let (id, value) = row.map_err(sql)?;
            match id {
                1 => {
                    let candidate: ReflectionCandidate = serde_json::from_str(&value)
                        .map_err(|e| invalid(format!("invalid text reflection candidate: {e}")))?;
                    if candidate.snapshot.blocks.is_empty() || candidate.snapshot.text.is_empty() {
                        return Err(invalid("invalid text reflection snapshot"));
                    }
                    let (text, _, _) = log::parse_content(&candidate.raw).map_err(invalid)?;
                    if text == candidate.snapshot.text {
                        return Err(invalid("duplicate text reflection candidate"));
                    }
                }
                2 => {
                    if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
                        return Err(invalid("invalid text reflection state"));
                    }
                }
                _ => return Err(invalid("invalid text reflection state")),
            }
        }
    }
    // `observed` and `coverage` are current-format bookkeeping: the shared
    // execution/history commits write them in text mode too. Legacy OM data is
    // identified by its own observation rows and prepared/reflection payloads;
    // the text tables above already reject a store that never had this format.
    let legacy: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM observations UNION ALL SELECT 1 FROM texts WHERE name IN ('prepared','prepared_reflection','reflection_attempt') OR (name='reflection' AND body <> ''))", [], |row| row.get(0)
    ).map_err(sql)?;
    if legacy {
        return Err(invalid(
            "unsupported legacy observations; existing database was preserved",
        ));
    }
    Ok(())
}

pub(super) fn preflight(dir: &std::path::Path, enabled: bool) -> io::Result<()> {
    let path = dir.join(super::SQLITE_FILE);
    let metadata = match std::fs::symlink_metadata(&path) {
        Ok(metadata) => metadata,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(error),
    };
    if metadata.file_type().is_symlink() {
        return Err(invalid(
            "symbolic-link memory authority is unsupported; existing file was preserved",
        ));
    }
    let conn = Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
        .map_err(sql)?;
    if enabled {
        return check_format(&conn);
    }
    let count: i64 = conn.query_row("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('observation_text_blocks','observation_text_ranges')", [], |row| row.get(0)).map_err(sql)?;
    match count {
        0 => Ok(()),
        2 => {
            if mode_present(&conn)? {
                Err(invalid(
                    "text observation data requires text observation mode; existing file was preserved",
                ))
            } else {
                Ok(())
            }
        }
        _ => Err(invalid(
            "incomplete text observation schema; existing database was preserved",
        )),
    }
}

impl Store {
    pub(in crate::memory) fn preflight_text_mode(
        dir: &std::path::Path,
        enabled: bool,
    ) -> io::Result<()> {
        preflight(dir, enabled)
    }
    pub(in crate::memory) fn initialize_text_observation(&self, epoch: u64) -> io::Result<()> {
        let sqlite = &self.0;
        sqlite.retry()?;
        sqlite
            .ensure_writable()
            .map_err(crate::durable::WriteFailure::into_io)?;
        let seq = {
            let mut guard = sqlite.conn.lock().expect("memory sqlite");
            let tx = guard
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql)?;
            history::validate_epoch(&tx, epoch)?;
            check_format(&tx)?;
            let format_present = mode_present(&tx)?;
            let queue_present: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='observation_text_queue')", [], |r| r.get(0)).map_err(sql)?;
            let reflection_present: bool = tx.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='observation_text_reflection')", [], |r| r.get(0)).map_err(sql)?;
            if format_present && queue_present && reflection_present {
                return Ok(());
            }
            if !reflection_present {
                tx.execute_batch("CREATE TABLE observation_text_reflection (id INTEGER PRIMARY KEY, candidate TEXT NOT NULL)").map_err(sql)?;
            }
            if !queue_present {
                tx.execute_batch(super::TEXT_OBSERVATION_QUEUE_SCHEMA_SQL)
                    .map_err(sql)?;
            }
            if !format_present {
                write_meta(&tx, "text_observation_format", 1)?;
            }
            let seq = next_commit_seq(&tx)?;
            tx.commit().map_err(sql)?;
            seq
        };
        sqlite
            .after_commit(seq)
            .map_err(crate::durable::WriteFailure::into_io)
    }

    pub(in crate::memory) fn reflection_snapshot(
        &self,
        epoch: u64,
    ) -> io::Result<ReflectionSnapshot> {
        let sqlite = &self.0;
        sqlite.retry()?;
        let mut conn = sqlite.conn.lock().expect("memory sqlite");
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(sql)?;
        let state = text_state_in(&tx, epoch)?;
        let blocks = reflection_blocks(&tx)?;
        tx.commit().map_err(sql)?;
        Ok(ReflectionSnapshot {
            epoch,
            blocks,
            text: state.text,
        })
    }

    pub(in crate::memory) fn text_reflection_prepared(&self) -> io::Result<bool> {
        let sqlite = &self.0;
        let conn = sqlite.conn.lock().expect("memory sqlite");
        conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM observation_text_reflection WHERE id=1)",
            [],
            |r| r.get(0),
        )
        .map_err(sql)
    }

    pub(in crate::memory) fn text_reflection_needed(
        &self,
        snapshot: &ReflectionSnapshot,
    ) -> io::Result<bool> {
        let sqlite = &self.0;
        let conn = sqlite.conn.lock().expect("memory sqlite");
        let done: Option<String> = conn
            .query_row(
                "SELECT candidate FROM observation_text_reflection WHERE id=2",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(sql)?;
        Ok(done.as_deref() != Some(reflection_digest(&snapshot.blocks)?.as_str()))
    }

    pub(in crate::memory) fn prepare_text_reflection(
        &self,
        snapshot: ReflectionSnapshot,
        raw: String,
    ) -> io::Result<bool> {
        let sqlite = &self.0;
        let (text, _, _) = log::parse_content(&raw).map_err(invalid)?;
        if snapshot.blocks.is_empty() || text == snapshot.text {
            return Err(invalid("empty or duplicate reflection"));
        }
        sqlite
            .ensure_writable()
            .map_err(crate::durable::WriteFailure::into_io)?;
        let mut conn = sqlite.conn.lock().expect("memory sqlite");
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        if super::uint(meta(&tx, "generation")?.unwrap_or(0))? != snapshot.epoch {
            return Ok(false);
        }
        history::validate_epoch(&tx, snapshot.epoch)?;
        let blocks = reflection_blocks(&tx)?;
        if !blocks.starts_with(&snapshot.blocks) {
            return Ok(false);
        }
        // A concurrent reflection may have prepared this or an earlier
        // snapshot while the model ran. Preserve that candidate for activation.
        let prepared: bool = tx
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM observation_text_reflection WHERE id=1)",
                [],
                |row| row.get(0),
            )
            .map_err(sql)?;
        if prepared {
            return Ok(false);
        }
        let candidate = serde_json::to_string(&ReflectionCandidate { snapshot, raw })
            .map_err(io::Error::other)?;
        tx.execute(
            "INSERT OR REPLACE INTO observation_text_reflection(id,candidate) VALUES(1,?1)",
            [candidate],
        )
        .map_err(sql)?;
        let seq = next_commit_seq(&tx)?;
        tx.commit().map_err(sql)?;
        drop(conn);
        sqlite
            .after_commit(seq)
            .map_err(crate::durable::WriteFailure::into_io)?;
        Ok(true)
    }

    pub(in crate::memory) fn activate_text_reflection(&self, epoch: u64) -> io::Result<bool> {
        let sqlite = &self.0;
        sqlite
            .ensure_writable()
            .map_err(crate::durable::WriteFailure::into_io)?;
        let mut conn = sqlite.conn.lock().expect("memory sqlite");
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(sql)?;
        history::validate_epoch(&tx, epoch)?;
        let saved: Option<String> = tx
            .query_row(
                "SELECT candidate FROM observation_text_reflection WHERE id=1",
                [],
                |r| r.get(0),
            )
            .optional()
            .map_err(sql)?;
        let Some(saved) = saved else {
            return Ok(false);
        };
        let candidate: ReflectionCandidate =
            serde_json::from_str(&saved).map_err(io::Error::other)?;
        let blocks = reflection_blocks(&tx)?;
        if candidate.snapshot.epoch != epoch
            || !blocks.starts_with(&candidate.snapshot.blocks)
            || candidate.snapshot.blocks.is_empty()
        {
            tx.execute("DELETE FROM observation_text_reflection WHERE id=1", [])
                .map_err(sql)?;
            let seq = next_commit_seq(&tx)?;
            tx.commit().map_err(sql)?;
            drop(conn);
            sqlite
                .after_commit(seq)
                .map_err(crate::durable::WriteFailure::into_io)?;
            return Ok(false);
        }
        let (text, _, _) = log::parse_content(&candidate.raw).map_err(invalid)?;
        if text == candidate.snapshot.text {
            return Err(invalid("duplicate reflection"));
        }
        let first = candidate
            .snapshot
            .blocks
            .first()
            .expect("reflection snapshot is non-empty")
            .0;
        let last = candidate
            .snapshot
            .blocks
            .last()
            .expect("reflection snapshot is non-empty");
        let boundary = last.2.clone();
        let mut statement = tx.prepare("SELECT message_id,source_id,revision,part_index,char_start,char_end FROM observation_text_ranges WHERE block_id BETWEEN ?1 AND ?2 ORDER BY block_id,position").map_err(sql)?;
        let ranges = statement
            .query_map(params![first, last.0], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            })
            .map_err(sql)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sql)?;
        drop(statement);
        if ranges.is_empty() {
            return Err(invalid("reflection source ranges missing"));
        }
        tx.execute(
            "DELETE FROM observation_text_ranges WHERE block_id BETWEEN ?1 AND ?2",
            params![first, last.0],
        )
        .map_err(sql)?;
        tx.execute(
            "DELETE FROM observation_text_blocks WHERE id BETWEEN ?1 AND ?2",
            params![first, last.0],
        )
        .map_err(sql)?;
        let cleared = meta(&tx, "text_hints_cleared_through")?.unwrap_or(0);
        write_meta(&tx, "text_hints_cleared_through", cleared.max(last.0))?;
        tx.execute("INSERT INTO observation_text_blocks(id,epoch,raw,text,current_task,suggested_response,boundary) VALUES(?1,?2,?3,?4,NULL,NULL,?5)", params![last.0,int(epoch)?,candidate.raw,text,boundary]).map_err(sql)?;
        for (position, (message, source, revision, part, start, end)) in ranges.iter().enumerate() {
            tx.execute("INSERT INTO observation_text_ranges(block_id,position,message_id,source_id,revision,part_index,char_start,char_end) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",params![last.0,int(position as u64)?,message,source,revision,part,start,end]).map_err(sql)?;
        }
        tx.execute("DELETE FROM observation_text_reflection WHERE id=1", [])
            .map_err(sql)?;
        // This stamp suppresses another ladder for the exact active state at
        // commit; it does not attribute the concurrent tail to the reflector.
        let completed = reflection_digest(&reflection_blocks(&tx)?)?;
        tx.execute(
            "INSERT OR REPLACE INTO observation_text_reflection(id,candidate) VALUES(2,?1)",
            [completed],
        )
        .map_err(sql)?;
        let seq = next_commit_seq(&tx)?;
        tx.commit().map_err(sql)?;
        drop(conn);
        sqlite
            .after_commit(seq)
            .map_err(crate::durable::WriteFailure::into_io)?;
        Ok(true)
    }

    /// Select active observations and their uncovered history from one SQLite snapshot.
    pub(in crate::memory) fn text_prompt_snapshot(
        &self,
        epoch: u64,
        exclude_user: Option<&str>,
    ) -> io::Result<(TextState, crate::memory::history::HistoryWindow)> {
        let sqlite = &self.0;
        sqlite.retry()?;
        sqlite.ensure_upgrade_verified()?;
        let mut conn = sqlite.conn.lock().expect("memory sqlite");
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(sql)?;
        let state = text_state_in(&tx, epoch)?;
        let history = history::window_in(
            &tx,
            crate::memory::history::HistorySelection::After(state.boundary.clone()),
            epoch,
            exclude_user,
        )?;
        tx.commit().map_err(sql)?;
        Ok((state, history))
    }

    pub(in crate::memory) fn text_observation_state(&self, epoch: u64) -> io::Result<TextState> {
        let sqlite = &self.0;
        sqlite.retry()?;
        sqlite.ensure_upgrade_verified()?;
        let mut guard = sqlite.conn.lock().expect("memory sqlite");
        let tx = guard
            .transaction_with_behavior(TransactionBehavior::Deferred)
            .map_err(sql)?;
        let state = text_state_in(&tx, epoch)?;
        tx.commit().map_err(sql)?;
        Ok(state)
    }

    /// Active text-log blocks that cover any of `source_ids`, in log order.
    /// Recall reads the current observation authority instead of the retired
    /// per-source document entries.
    pub(in crate::memory) fn text_observations_for_sources(
        &self,
        source_ids: &[String],
    ) -> io::Result<Vec<serde_json::Value>> {
        let sqlite = &self.0;
        if source_ids.is_empty() {
            return Ok(Vec::new());
        }
        sqlite.retry()?;
        sqlite.ensure_upgrade_verified()?;
        let conn = sqlite.conn.lock().expect("memory sqlite");
        check_format(&conn)?;
        let placeholders = std::iter::repeat_n("?", source_ids.len())
            .collect::<Vec<_>>()
            .join(",");
        let query = format!(
            "SELECT DISTINCT b.id,b.text FROM observation_text_blocks b JOIN observation_text_ranges r ON r.block_id=b.id WHERE r.source_id IN ({placeholders}) ORDER BY b.id"
        );
        let mut statement = conn.prepare(&query).map_err(sql)?;
        let blocks = statement
            .query_map(rusqlite::params_from_iter(source_ids.iter()), |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(sql)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sql)?;
        drop(statement);
        let mut result = Vec::new();
        for (id, text) in blocks {
            let mut ranges = conn
                .prepare("SELECT DISTINCT source_id FROM observation_text_ranges WHERE block_id=?1 ORDER BY source_id")
                .map_err(sql)?;
            let sources = ranges
                .query_map([id], |row| row.get::<_, String>(0))
                .map_err(sql)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(sql)?;
            result.push(serde_json::json!({
                "id": format!("text-block-{id}"),
                "text": text,
                "kind": "observation",
                "source_ids": sources,
                "at_ms": 0,
            }));
        }
        Ok(result)
    }

    /// Read the durable generation cursor without changing active coverage.
    pub(in crate::memory) fn text_generation_boundary(
        &self,
        epoch: u64,
        active: Option<HistoryBoundary>,
    ) -> io::Result<(Option<HistoryBoundary>, bool)> {
        let sqlite = &self.0;
        sqlite.retry()?;
        sqlite.ensure_upgrade_verified()?;
        let conn = sqlite.conn.lock().expect("memory sqlite");
        history::validate_epoch(&conn, epoch)?;
        let mut cursor = active;
        let mut queued = false;
        let mut statement = conn.prepare("SELECT epoch,raw,text,current_task,suggested_response,start_boundary,boundary,ranges FROM observation_text_queue ORDER BY id").map_err(sql)?;
        let mut rows = statement.query([]).map_err(sql)?;
        while let Some(row) = rows.next().map_err(sql)? {
            let saved_epoch: i64 = row.get(0).map_err(sql)?;
            let raw: String = row.get(1).map_err(sql)?;
            let text: String = row.get(2).map_err(sql)?;
            let task: Option<String> = row.get(3).map_err(sql)?;
            let response: Option<String> = row.get(4).map_err(sql)?;
            let start: String = row.get(5).map_err(sql)?;
            let end: String = row.get(6).map_err(sql)?;
            let ranges: String = row.get(7).map_err(sql)?;
            let start: Option<HistoryBoundary> = serde_json::from_str(&start)
                .map_err(|e| invalid(format!("invalid observation queue start: {e}")))?;
            let end: HistoryBoundary = serde_json::from_str(&end)
                .map_err(|e| invalid(format!("invalid observation queue boundary: {e}")))?;
            let ranges: Vec<log::ObservationRange> = serde_json::from_str(&ranges)
                .map_err(|e| invalid(format!("invalid observation queue ranges: {e}")))?;
            if saved_epoch != int(epoch)?
                || end.epoch != epoch
                || ranges.is_empty()
                || serde_json::to_value(&start).map_err(io::Error::other)?
                    != serde_json::to_value(&cursor).map_err(io::Error::other)?
                || log::parse_content(&raw).map_err(invalid)? != (text, task, response)
            {
                return Err(invalid("invalid or stale observation queue"));
            }
            for range in &ranges {
                let revision: Option<i64> = conn
                    .query_row(
                        "SELECT revision FROM sources WHERE id=?1",
                        [&range.source_id],
                        |r| r.get(0),
                    )
                    .optional()
                    .map_err(sql)?;
                if range.message_id.is_empty()
                    || range.revision == 0
                    || range.char_end <= range.char_start
                    || revision
                        .is_none_or(|r| r < i64::try_from(range.revision).unwrap_or(i64::MAX))
                {
                    return Err(invalid("invalid observation queue source range"));
                }
            }
            cursor = Some(end);
            queued = true;
        }
        Ok((cursor, queued))
    }

    /// Store model output and host-owned range metadata without copying source bodies.
    pub(in crate::memory) fn queue_text_observation(
        &self,
        epoch: u64,
        snapshot: u64,
        start: &Option<HistoryBoundary>,
        page: &HistoryRangePage,
        output: &ObservationOutput,
    ) -> io::Result<()> {
        let sqlite = &self.0;
        let verified = log::parse(&output.raw, page.fragments()).map_err(invalid)?;
        if serde_json::to_value(&verified).map_err(io::Error::other)?
            != serde_json::to_value(&output.log).map_err(io::Error::other)?
        {
            return Err(invalid(
                "text observation does not match its raw output and input ranges",
            ));
        }
        let boundary = page
            .candidate_boundary()
            .ok_or_else(|| invalid("text observation boundary missing"))?;
        if boundary.epoch != epoch || output.log.ranges.is_empty() {
            return Err(invalid("text observation boundary or ranges are stale"));
        }
        sqlite
            .ensure_writable()
            .map_err(crate::durable::WriteFailure::into_io)?;
        let seq = {
            #[cfg(test)]
            if let Some(hook) = sqlite
                .before_commit
                .lock()
                .expect("sqlite commit hook")
                .clone()
            {
                hook(&sqlite.path)?;
            }
            let mut conn = sqlite.conn.lock().expect("memory sqlite");
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql)?;
            history::validate_epoch(&tx, epoch)?;
            check_format(&tx)?;
            if commit_snapshot(&tx)? != snapshot {
                return Err(invalid(
                    "history changed while text observation was generated",
                ));
            }
            // The current tail must still be the beginning of this page even
            // when the caller holds a newer snapshot than the generated page.
            let queued_tail: Option<String> = tx
                .query_row(
                    "SELECT boundary FROM observation_text_queue ORDER BY id DESC LIMIT 1",
                    [],
                    |row| row.get(0),
                )
                .optional()
                .map_err(sql)?;
            let encoded = match queued_tail {
                Some(encoded) => Some(encoded),
                None => tx
                    .query_row(
                        "SELECT boundary FROM observation_text_blocks ORDER BY id DESC LIMIT 1",
                        [],
                        |row| row.get(0),
                    )
                    .optional()
                    .map_err(sql)?,
            };
            let current: Option<HistoryBoundary> = encoded
                .map(|encoded| {
                    serde_json::from_str(&encoded).map_err(|error| {
                        invalid(format!("invalid text observation boundary: {error}"))
                    })
                })
                .transpose()?;
            if current
                .as_ref()
                .is_some_and(|boundary| boundary.epoch != epoch)
                || serde_json::to_value(&current).map_err(io::Error::other)?
                    != serde_json::to_value(start).map_err(io::Error::other)?
            {
                return Err(invalid("text observation generation boundary changed"));
            }
            tx.execute("INSERT INTO observation_text_queue(epoch,raw,text,current_task,suggested_response,start_boundary,boundary,ranges) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)", params![int(epoch)?, output.raw, output.log.text, output.log.current_task, output.log.suggested_response, serde_json::to_string(start).map_err(io::Error::other)?, serde_json::to_string(boundary).map_err(io::Error::other)?, serde_json::to_string(&output.log.ranges).map_err(io::Error::other)?]).map_err(sql)?;
            let seq = next_commit_seq(&tx)?;
            tx.commit().map_err(sql)?;
            seq
        };
        sqlite
            .after_commit(seq)
            .map_err(crate::durable::WriteFailure::into_io)
    }

    /// Return validated queue boundaries in generation order.
    pub(in crate::memory) fn text_queue_boundaries(
        &self,
        epoch: u64,
        active: Option<HistoryBoundary>,
    ) -> io::Result<Vec<(i64, HistoryBoundary)>> {
        self.text_generation_boundary(epoch, active)?;
        let sqlite = &self.0;
        let conn = sqlite.conn.lock().expect("memory sqlite");
        history::validate_epoch(&conn, epoch)?;
        let mut statement = conn
            .prepare("SELECT id,boundary FROM observation_text_queue ORDER BY id")
            .map_err(sql)?;
        let rows = statement
            .query_map([], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })
            .map_err(sql)?;
        rows.map(|row| {
            let (id, encoded) = row.map_err(sql)?;
            let boundary = serde_json::from_str(&encoded)
                .map_err(|e| invalid(format!("invalid observation queue boundary: {e}")))?;
            Ok((id, boundary))
        })
        .collect()
    }

    /// Move a validated queue prefix and its lineage into the active log atomically.
    pub(in crate::memory) fn activate_text_queue(
        &self,
        epoch: u64,
        snapshot: u64,
        last_id: i64,
    ) -> io::Result<()> {
        let sqlite = &self.0;
        sqlite
            .ensure_writable()
            .map_err(crate::durable::WriteFailure::into_io)?;
        let seq = {
            #[cfg(test)]
            if let Some(hook) = sqlite
                .before_commit
                .lock()
                .expect("sqlite commit hook")
                .clone()
            {
                hook(&sqlite.path)?;
            }
            let mut conn = sqlite.conn.lock().expect("memory sqlite");
            let tx = conn
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql)?;
            history::validate_epoch(&tx, epoch)?;
            check_format(&tx)?;
            if commit_snapshot(&tx)? != snapshot {
                return Err(invalid(
                    "history changed while selecting observation activation",
                ));
            }
            let mut statement = tx.prepare("SELECT id,raw,text,boundary,ranges FROM observation_text_queue WHERE id<=?1 ORDER BY id").map_err(sql)?;
            let rows = statement
                .query_map([last_id], |r| {
                    Ok((
                        r.get::<_, i64>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, String>(3)?,
                        r.get::<_, String>(4)?,
                    ))
                })
                .map_err(sql)?;
            let entries = rows.collect::<Result<Vec<_>, _>>().map_err(sql)?;
            drop(statement);
            if entries.last().map(|row| row.0) != Some(last_id) {
                return Err(invalid("observation queue prefix changed"));
            }
            tx.execute(
                "UPDATE observation_text_blocks SET current_task=NULL,suggested_response=NULL",
                [],
            )
            .map_err(sql)?;
            for (_, raw, text, boundary, ranges) in entries {
                let ranges: Vec<log::ObservationRange> = serde_json::from_str(&ranges)
                    .map_err(|e| invalid(format!("invalid observation queue ranges: {e}")))?;
                tx.execute("INSERT INTO observation_text_blocks(epoch,raw,text,current_task,suggested_response,boundary) VALUES (?1,?2,?3,NULL,NULL,?4)", params![int(epoch)?, raw, text, boundary]).map_err(sql)?;
                let id = tx.last_insert_rowid();
                for (position, range) in ranges.iter().enumerate() {
                    tx.execute("INSERT INTO observation_text_ranges(block_id,position,message_id,source_id,revision,part_index,char_start,char_end) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)", params![id, int(position as u64)?, range.message_id, range.source_id, int(range.revision)?, int(range.part_index as u64)?, int(range.char_start as u64)?, int(range.char_end as u64)?]).map_err(sql)?;
                }
            }
            tx.execute("DELETE FROM observation_text_queue WHERE id<=?1", [last_id])
                .map_err(sql)?;
            let last_block: i64 = tx
                .query_row("SELECT MAX(id) FROM observation_text_blocks", [], |r| {
                    r.get(0)
                })
                .map_err(sql)?;
            write_meta(&tx, "text_hints_cleared_through", last_block)?;
            let seq = next_commit_seq(&tx)?;
            tx.commit().map_err(sql)?;
            seq
        };
        sqlite
            .after_commit(seq)
            .map_err(crate::durable::WriteFailure::into_io)
    }

    pub(in crate::memory) fn append_text_observation(
        &self,
        epoch: u64,
        snapshot: u64,
        page: &HistoryRangePage,
        output: &ObservationOutput,
    ) -> io::Result<()> {
        let sqlite = &self.0;
        let verified = log::parse(&output.raw, page.fragments()).map_err(invalid)?;
        if serde_json::to_value(&verified).map_err(io::Error::other)?
            != serde_json::to_value(&output.log).map_err(io::Error::other)?
        {
            return Err(invalid(
                "text observation does not match its raw output and input ranges",
            ));
        }
        let boundary = page
            .candidate_boundary()
            .ok_or_else(|| invalid("text observation boundary missing"))?;
        if boundary.epoch != epoch {
            return Err(invalid("text observation boundary is stale"));
        }
        sqlite
            .ensure_writable()
            .map_err(crate::durable::WriteFailure::into_io)?;
        let seq = {
            #[cfg(test)]
            if let Some(hook) = sqlite
                .before_commit
                .lock()
                .expect("sqlite commit hook")
                .clone()
            {
                hook(&sqlite.path)?;
            }
            let mut guard = sqlite.conn.lock().expect("memory sqlite");
            let tx = guard
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .map_err(sql)?;
            history::validate_epoch(&tx, epoch)?;
            check_format(&tx)?;
            if commit_snapshot(&tx)? != snapshot {
                return Err(invalid(
                    "history changed while text observation was generated",
                ));
            }
            write_meta(&tx, "text_observation_format", 1)?;
            let encoded = serde_json::to_string(boundary).map_err(io::Error::other)?;
            tx.execute("INSERT INTO observation_text_blocks(epoch,raw,text,current_task,suggested_response,boundary) VALUES (?1,?2,?3,?4,?5,?6)", params![int(epoch)?, output.raw, output.log.text, output.log.current_task, output.log.suggested_response, encoded]).map_err(sql)?;
            let id = tx.last_insert_rowid();
            for (position, range) in output.log.ranges.iter().enumerate() {
                tx.execute("INSERT INTO observation_text_ranges(block_id,position,message_id,source_id,revision,part_index,char_start,char_end) VALUES (?1,?2,?3,?4,?5,?6,?7,?8)", params![id, int(position as u64)?, range.message_id, range.source_id, int(range.revision)?, int(range.part_index as u64)?, int(range.char_start as u64)?, int(range.char_end as u64)?]).map_err(sql)?;
            }
            let seq = next_commit_seq(&tx)?;
            tx.commit().map_err(sql)?;
            seq
        };
        sqlite
            .after_commit(seq)
            .map_err(crate::durable::WriteFailure::into_io)
    }
}

/// Drop the dependent tail when a source is forgotten. Later model output saw
/// the earlier log, so its raw text cannot safely survive that deletion. A
/// forget that replaces the Working Memory body does the same from the earliest
/// block that covered a source carrying that snapshot, even when it selects no
/// source: the observer saw the pre-forget Markdown.
pub(super) fn forget_sources(
    conn: &Connection,
    current: &super::Document,
    next: &super::Document,
    replaces_working_memory: bool,
) -> io::Result<()> {
    if current.generation == next.generation {
        return Ok(());
    }
    let table_count: i64 = conn.query_row("SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('observation_text_blocks','observation_text_ranges')", [], |row| row.get(0)).map_err(sql)?;
    if table_count == 0 {
        return Ok(());
    }
    if table_count != 2 {
        return Err(invalid("incomplete text observation schema"));
    }
    let reflection_present: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='observation_text_reflection')", [], |r| r.get(0)).map_err(sql)?;
    if reflection_present {
        conn.execute("DELETE FROM observation_text_reflection", [])
            .map_err(sql)?;
    }
    // Queued outputs share the old epoch and can depend on any forgotten
    // source. Drop them together; their unactivated ranges remain in history.
    let queue_present: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='observation_text_queue')", [], |r| r.get(0)).map_err(sql)?;
    if queue_present {
        conn.execute("DELETE FROM observation_text_queue", [])
            .map_err(sql)?;
    };
    let retained: std::collections::HashSet<_> =
        next.sources.iter().map(|s| s.id.as_str()).collect();
    let mut earliest: Option<i64> = None;
    for source in &current.sources {
        if retained.contains(source.id.as_str()) {
            continue;
        }
        let first: Option<i64> = conn
            .query_row(
                "SELECT MIN(block_id) FROM observation_text_ranges WHERE source_id=?1",
                [&source.id],
                |row| row.get(0),
            )
            .map_err(sql)?;
        if let Some(first) = first {
            earliest = Some(earliest.map_or(first, |old| old.min(first)));
        }
    }
    // A Working Memory carrier names the source whose observed messages held
    // the old snapshot. The host refs are the authority; nothing is inferred
    // from the block text.
    if replaces_working_memory
        && conn
            .query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='history_tool_refs')",
                [],
                |row| row.get::<_, bool>(0),
            )
            .map_err(sql)?
    {
        // Match the exact tool message the carrier names, not every message of
        // its source: a block that covered only earlier unrelated content of the
        // same source stays. `message_id` is `source:run:hex(call):call|result`.
        let first: Option<i64> = conn
            .query_row(
                "SELECT MIN(r.block_id)
                   FROM observation_text_ranges r
                   JOIN history_tool_refs t
                     ON t.source_id = r.source_id
                    AND t.kind = 'working_memory'
                    AND r.message_id IN (
                        t.source_id || ':' || t.run || ':' || lower(hex(t.call_id)) || ':call',
                        t.source_id || ':' || t.run || ':' || lower(hex(t.call_id)) || ':result'
                    )",
                [],
                |row| row.get(0),
            )
            .map_err(sql)?;
        if let Some(first) = first {
            earliest = Some(earliest.map_or(first, |old| old.min(first)));
        }
    }
    if let Some(first) = earliest {
        conn.execute(
            "DELETE FROM observation_text_ranges WHERE block_id >= ?1",
            [first],
        )
        .map_err(sql)?;
        conn.execute(
            "DELETE FROM observation_text_blocks WHERE id >= ?1",
            [first],
        )
        .map_err(sql)?;
    }
    if let Some(cleared) = meta(conn, "text_hints_cleared_through")? {
        let max_id: i64 = conn
            .query_row(
                "SELECT COALESCE(MAX(id),0) FROM observation_text_blocks",
                [],
                |r| r.get(0),
            )
            .map_err(sql)?;
        write_meta(conn, "text_hints_cleared_through", cleared.min(max_id))?;
    }
    let last: Option<(i64, String)> = conn
        .query_row(
            "SELECT id,boundary FROM observation_text_blocks ORDER BY id DESC LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(sql)?;
    if let Some((id, encoded)) = last {
        let mut boundary: HistoryBoundary = serde_json::from_str(&encoded)
            .map_err(|e| invalid(format!("invalid text observation boundary: {e}")))?;
        boundary.epoch = next.generation;
        conn.execute(
            "UPDATE observation_text_blocks SET boundary=?1 WHERE id=?2",
            params![
                serde_json::to_string(&boundary).map_err(io::Error::other)?,
                id
            ],
        )
        .map_err(sql)?;
    }
    Ok(())
}
