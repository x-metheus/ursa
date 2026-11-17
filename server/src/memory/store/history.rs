//! The voice-message projection shares source/segment storage and commits.
//!
//! Creation sequences live in source bookkeeping, so a late first playback
//! confirmation sorts after already-recorded user messages without adding an
//! extra transcript row to each confirmation transaction.

use crate::memory::MemorySource;
use crate::memory::history::{Message, Position, Role, ToolMessage};

use super::{
    Connection, OptionalExtension, SourceRow, int, invalid, meta, params, source_from_row, sql,
    state_text, uint,
};

pub(super) fn enabled(conn: &Connection) -> std::io::Result<bool> {
    super::identity::check_marker(conn)?;
    let mut statement = conn.prepare("PRAGMA table_info(sources)").map_err(sql)?;
    let names = statement
        .query_map([], |row| row.get::<_, String>(1))
        .map_err(sql)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql)?;
    if names.is_empty() {
        return Err(invalid("message history sources table is missing"));
    }
    if [
        "id", "position", "at_ms", "heard", "revision", "state", "job", "jobs",
    ]
    .iter()
    .any(|name| !names.iter().any(|column| column == name))
    {
        return Err(invalid("incomplete message history source schema"));
    }
    let columns = names
        .iter()
        .filter(|name| matches!(name.as_str(), "user_sequence" | "assistant_sequence"))
        .count();
    match columns {
        0 => Ok(false),
        2 => Ok(true),
        _ => Err(invalid("incomplete message history sequence schema")),
    }
}

fn next_sequence(conn: &Connection) -> std::io::Result<i64> {
    meta(conn, "commit_seq")?
        .unwrap_or(0)
        .checked_add(1)
        .ok_or_else(|| invalid("memory commit sequence exhausted"))
}

/// Return false for the old schema, whose normal write path stays compatible
/// until its explicit upgrade. Opening a legacy file does not add columns.
pub(super) fn insert_source(
    conn: &Connection,
    source: &MemorySource,
    position: i64,
) -> std::io::Result<bool> {
    if !enabled(conn)? {
        return Ok(false);
    }
    let sequence = next_sequence(conn)?;
    conn.execute(
        "INSERT INTO sources(id, position, at_ms, heard, revision, state, job, jobs,
                             user_sequence, assistant_sequence)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        params![
            source.id,
            position,
            int(source.at_ms)?,
            source.heard,
            int(source.revision)?,
            state_text(source.state)?,
            source.job,
            serde_json::to_string(&source.jobs).map_err(std::io::Error::other)?,
            if source.heard.is_empty() { 0 } else { sequence },
            if source.reply.is_empty() { 0 } else { sequence },
        ],
    )
    .map_err(sql)?;
    Ok(true)
}

pub(super) fn update_source(
    conn: &Connection,
    previous: &MemorySource,
    source: &MemorySource,
) -> std::io::Result<bool> {
    let metadata_changed = previous.at_ms != source.at_ms
        || previous.revision != source.revision
        || previous.state != source.state
        || previous.job != source.job
        || previous.jobs != source.jobs
        || (previous.reply.is_empty() && !source.reply.is_empty());
    // diff visits retained sources too; unchanged headers need no schema or
    // sequence queries. Their segment handling remains in the caller.
    if previous.heard == source.heard && !metadata_changed {
        return Ok(true);
    }
    if !enabled(conn)? {
        return Ok(false);
    }
    let sequence = next_sequence(conn)?;
    if previous.heard != source.heard {
        conn.execute(
            "UPDATE sources SET heard = ?1,
                 user_sequence = CASE WHEN user_sequence = 0 AND ?3 THEN ?4 ELSE user_sequence END
             WHERE id = ?2",
            params![
                source.heard,
                source.id,
                previous.heard.is_empty() && !source.heard.is_empty(),
                sequence
            ],
        )
        .map_err(sql)?;
    }
    if metadata_changed {
        conn.execute(
            "UPDATE sources SET at_ms = ?1, revision = ?2, state = ?3, job = ?4, jobs = ?5,
                 assistant_sequence = CASE WHEN assistant_sequence = 0 AND ?7
                                           THEN ?8 ELSE assistant_sequence END
             WHERE id = ?6",
            params![
                int(source.at_ms)?,
                int(source.revision)?,
                state_text(source.state)?,
                source.job,
                serde_json::to_string(&source.jobs).map_err(std::io::Error::other)?,
                source.id,
                previous.reply.is_empty() && !source.reply.is_empty(),
                sequence,
            ],
        )
        .map_err(sql)?;
    }
    Ok(true)
}

pub(super) fn page(
    conn: &Connection,
    after: Option<Position>,
    limit: usize,
) -> std::io::Result<Vec<Message>> {
    page_selected(conn, after, limit, false, None)
}

fn page_selected(
    conn: &Connection,
    after: Option<Position>,
    limit: usize,
    recent: bool,
    exclude_user: Option<&str>,
) -> std::io::Result<Vec<Message>> {
    validate_sequences(conn)?;
    let tools = tools_exist(conn)?;
    let tool_union = if tools {
        " UNION ALL SELECT source_id, request_sequence, CAST(substr(source_id,8) AS INTEGER), 2, run, call_id FROM history_tools WHERE outcome IS NOT NULL AND removed=0 UNION ALL SELECT source_id, finish_sequence, CAST(substr(source_id,8) AS INTEGER), 3, run, call_id FROM history_tools WHERE outcome IS NOT NULL AND removed=0"
    } else {
        ""
    };
    let query = format!("WITH messages AS (
                SELECT id AS source_id, user_sequence AS sequence,
                       CAST(substr(id, 8) AS INTEGER) AS source_sequence, 0 AS message, 0 AS run, '' AS call_id
                FROM sources WHERE heard <> ''
                UNION ALL
                SELECT id AS source_id, assistant_sequence AS sequence,
                       CAST(substr(id, 8) AS INTEGER) AS source_sequence, 1 AS message, 0 AS run, '' AS call_id
                FROM sources WHERE EXISTS (
                    SELECT 1 FROM segments WHERE source_id = sources.id AND text <> ''
                )
             {tool_union})
             SELECT source_id, message, sequence, run, call_id FROM messages
             WHERE (sequence > ?1
                OR (sequence = ?1 AND source_sequence > ?2)
                OR (sequence = ?1 AND source_sequence = ?2 AND message > ?3))
                AND NOT (message = 0 AND source_id = ?5)
             ORDER BY sequence {order}, source_sequence {order}, message {order} LIMIT ?4", order = if recent { "DESC" } else { "ASC" });
    let mut statement = conn.prepare(&query).map_err(sql)?;
    let keys = statement
        .query_map(
            params![
                int(after.map_or(0, |position| position.sequence))?,
                int(after.map_or(0, |position| position.source))?,
                i64::from(after.map_or(0, |position| position.message)),
                int(limit as u64)?,
                exclude_user.unwrap_or(""),
            ],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, String>(4)?,
                ))
            },
        )
        .map_err(sql)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(sql)?;
    let mut messages = Vec::with_capacity(keys.len());
    for (id, message, sequence, run, call_id) in keys {
        messages.push(load_message(
            conn,
            &Key {
                source_id: id,
                message,
                sequence,
                run,
                call_id,
                revision: 0,
                parts: 0,
            },
        )?);
    }
    if recent {
        messages.reverse();
    }
    Ok(messages)
}

#[derive(Clone, Debug)]
struct Key {
    source_id: String,
    message: i64,
    sequence: i64,
    run: i64,
    call_id: String,
    revision: u64,
    parts: usize,
}

fn load_message(conn: &Connection, key: &Key) -> std::io::Result<Message> {
    let Key {
        source_id: id,
        message,
        sequence,
        run,
        call_id,
        ..
    } = key.clone();
    let row = conn
        .query_row(
            "SELECT id, at_ms, CASE WHEN ?2=0 THEN heard ELSE '' END, revision, state, job, jobs
                 FROM sources WHERE id = ?1",
            params![id, message],
            |row| {
                Ok(SourceRow {
                    id: row.get(0)?,
                    at_ms: row.get(1)?,
                    heard: row.get(2)?,
                    revision: row.get(3)?,
                    state: row.get(4)?,
                    job: row.get(5)?,
                    jobs: row.get(6)?,
                })
            },
        )
        .map_err(sql)?;
    let source = if message == 1 {
        source_from_row(conn, row)?
    } else {
        let revision = uint(row.revision)?;
        if revision == 0 {
            return Err(invalid("stored source revision is zero"));
        }
        MemorySource {
            id: row.id,
            at_ms: uint(row.at_ms)?,
            heard: row.heard,
            reply: String::new(),
            revision,
            state: super::parse_state(&row.state)?,
            segments: vec![],
            job: row.job,
            jobs: serde_json::from_str(&row.jobs).map_err(std::io::Error::other)?,
        }
    };
    if message >= 2 {
        let (tool, arguments, outcome, at): (String, String, String, i64) = conn.query_row("SELECT tool, CASE WHEN ?4=2 THEN arguments ELSE 'null' END, CASE WHEN ?4=3 THEN outcome ELSE '{\"status\":\"succeeded\",\"result\":null}' END, CASE WHEN ?4=2 THEN request_at ELSE finish_at END FROM history_tools WHERE source_id=?1 AND run=?2 AND call_id=?3 AND removed=0", params![id, run, call_id, message], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?))).map_err(sql)?;
        return Message::from_tool(
            source,
            ToolMessage {
                origin: if origins_exist(conn)? {
                    conn.query_row(
                        "SELECT origin FROM history_origins WHERE source_id=?1",
                        params![id],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()
                    .map_err(sql)?
                    .map(|value| serde_json::from_str(&value).map_err(std::io::Error::other))
                    .transpose()?
                } else {
                    None
                },
                run: uint(run)?,
                call_id,
                tool,
                arguments: serde_json::from_str(&arguments).map_err(std::io::Error::other)?,
                outcome: serde_json::from_str(&outcome).map_err(std::io::Error::other)?,
                sequence: uint(sequence)?,
                at_ms: uint(at)?,
            },
            message == 3,
        );
    }
    let role = if message == 0 {
        Role::User
    } else {
        Role::Assistant
    };
    Message::from_source(source, role, uint(sequence)?)
}

fn key_id(key: &Key) -> String {
    match key.message {
        0 => format!("{}:user", key.source_id),
        1 => format!("{}:assistant", key.source_id),
        _ => {
            let hex: String = key
                .call_id
                .as_bytes()
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect();
            format!(
                "{}:{}:{}:{}",
                key.source_id,
                key.run,
                hex,
                if key.message == 2 { "call" } else { "result" }
            )
        }
    }
}

fn parse_key(id: &str) -> std::io::Result<(String, i64, i64, String)> {
    let fields: Vec<_> = id.split(':').collect();
    let source = fields
        .first()
        .ok_or_else(|| invalid("invalid message id"))?;
    let number: u64 = source
        .strip_prefix("source-")
        .ok_or_else(|| invalid("invalid message id"))?
        .parse()
        .map_err(|_| invalid("invalid message id"))?;
    if number == 0 || format!("source-{number}") != *source {
        return Err(invalid("invalid message id"));
    }
    match fields.as_slice() {
        [_, "user"] => Ok((source.to_string(), 0, 0, String::new())),
        [_, "assistant"] => Ok((source.to_string(), 1, 0, String::new())),
        [_, run, hex, suffix] if *suffix == "call" || *suffix == "result" => {
            let run: i64 = run.parse().map_err(|_| invalid("invalid message id"))?;
            if run <= 0
                || hex.len() % 2 != 0
                || hex
                    .bytes()
                    .any(|c| !c.is_ascii_digit() && !(b'a'..=b'f').contains(&c))
            {
                return Err(invalid("invalid message id"));
            }
            let bytes = (0..hex.len())
                .step_by(2)
                .map(|i| {
                    u8::from_str_radix(&hex[i..i + 2], 16)
                        .map_err(|_| invalid("invalid message id"))
                })
                .collect::<std::io::Result<Vec<_>>>()?;
            let call_id = String::from_utf8(bytes).map_err(|_| invalid("invalid message id"))?;
            Ok((
                source.to_string(),
                if *suffix == "call" { 2 } else { 3 },
                run,
                call_id,
            ))
        }
        _ => Err(invalid("invalid message id")),
    }
}

fn keys(
    conn: &Connection,
    target: Option<&str>,
    exclude: Option<&str>,
) -> std::io::Result<Vec<Key>> {
    validate_sequences(conn)?;
    let tools = tools_exist(conn)?;
    if let Some(id) = target {
        let (source, message, run, call_id) = parse_key(id)?;
        let row = if message < 2 {
            conn.query_row("SELECT CASE WHEN ?2=0 THEN user_sequence ELSE assistant_sequence END, revision, CASE WHEN ?2=0 THEN 1 ELSE (SELECT count(*) FROM segments WHERE source_id=sources.id) END FROM sources WHERE id=?1 AND CASE WHEN ?2=0 THEN user_sequence>0 ELSE assistant_sequence>0 END", params![source, message], |r| Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?))).optional().map_err(sql)?
        } else if tools {
            conn.query_row("SELECT CASE WHEN ?4=2 THEN request_sequence ELSE finish_sequence END, 1, 1 FROM history_tools WHERE source_id=?1 AND run=?2 AND call_id=?3 AND outcome IS NOT NULL AND removed=0", params![source,run,call_id,message], |r| Ok((r.get::<_,i64>(0)?,r.get::<_,i64>(1)?,r.get::<_,i64>(2)?))).optional().map_err(sql)?
        } else {
            None
        };
        let (sequence, revision, parts) =
            row.ok_or_else(|| invalid("message not present in history"))?;
        let key = Key {
            source_id: source,
            message,
            sequence,
            run,
            call_id,
            revision: uint(revision)?,
            parts: parts as usize,
        };
        if key_id(&key) != id {
            return Err(invalid("invalid message id"));
        }
        return Ok(vec![key]);
    }
    let tool_union = if tools {
        " UNION ALL SELECT t.source_id, 2, t.request_sequence, t.run, t.call_id, 1, 1 FROM history_tools t WHERE t.outcome IS NOT NULL AND t.removed=0 UNION ALL SELECT t.source_id, 3, t.finish_sequence, t.run, t.call_id, 1, 1 FROM history_tools t WHERE t.outcome IS NOT NULL AND t.removed=0"
    } else {
        ""
    };
    let query = format!(
        "SELECT * FROM (SELECT s.id AS source_id, 0 AS message, s.user_sequence AS sequence, 0 AS run, '' AS call_id, s.revision AS revision, 1 AS parts FROM sources s WHERE s.user_sequence>0 UNION ALL SELECT s.id, 1, s.assistant_sequence, 0, '', s.revision, (SELECT count(*) FROM segments WHERE source_id=s.id) FROM sources s WHERE s.assistant_sequence>0 {tool_union}) WHERE NOT (message=0 AND source_id=?1) ORDER BY sequence, CAST(substr(source_id,8) AS INTEGER), message"
    );
    let mut statement = conn.prepare(&query).map_err(sql)?;
    let rows = statement
        .query_map(params![exclude.unwrap_or("")], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, i64>(6)?,
            ))
        })
        .map_err(sql)?;
    rows.map(|row| {
        let (source_id, message, sequence, run, call_id, revision, parts) = row.map_err(sql)?;
        Ok(Key {
            source_id,
            message,
            sequence,
            run,
            call_id,
            revision: uint(revision)?,
            parts: parts as usize,
        })
    })
    .collect()
}

fn needs_body(
    key: &Key,
    boundary: &crate::memory::history::HistoryBoundary,
) -> std::io::Result<bool> {
    if let Some(old) = boundary.covered.get(&key_id(key)) {
        if old.parts.iter().any(|hash| {
            hash.len() != 64
                || !hash
                    .bytes()
                    .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
        }) || old.parts.len() > key.parts
        {
            return Err(invalid("message history covered prefix changed"));
        }
        if key.revision < old.revision {
            return Err(invalid("message history revision regressed"));
        }
        return Ok(old.revision != key.revision
            || old.partial.is_some()
            || old.parts.len() != key.parts);
    }
    Ok(true)
}

impl super::Store {
    pub(crate) fn history_ranges(
        &self,
        epoch: u64,
        after: Option<crate::memory::history::HistoryBoundary>,
        budget: usize,
    ) -> std::io::Result<crate::memory::history::HistoryRangePage> {
        self.range_read(epoch, after, None, None, budget, false)
    }
    pub(crate) fn history_observer_range(
        &self,
        epoch: u64,
        after: Option<crate::memory::history::HistoryBoundary>,
        budget: usize,
    ) -> std::io::Result<crate::memory::history::HistoryRangePage> {
        self.range_read(epoch, after, None, None, budget, true)
    }
    /// Batch adjacent history pages into one maintenance input while retaining
    /// the exact last included boundary. The ordinary reader remains paged.
    pub(crate) fn history_observation_ranges(
        &self,
        epoch: u64,
        after: Option<crate::memory::history::HistoryBoundary>,
        budget: usize,
    ) -> std::io::Result<crate::memory::history::HistoryRangePage> {
        let mut page = self.history_observer_range(epoch, after, budget)?;
        while !page.is_end() && !page.fragments().is_empty() {
            let remaining = budget.saturating_sub(page.input_tokens());
            if remaining < 16 {
                break;
            }
            let boundary = page.candidate_boundary().cloned();
            let next = match self.history_observer_range(epoch, boundary, remaining) {
                Ok(next) => next,
                Err(error)
                    if error
                        .to_string()
                        .contains("history range budget cannot fit") =>
                {
                    break;
                }
                Err(error) => return Err(error),
            };
            if next.fragments().is_empty() || !page.append_page(next, budget).map_err(invalid)? {
                break;
            }
        }
        Ok(page)
    }

    pub(crate) fn history_message(
        &self,
        epoch: u64,
        id: &str,
        after: Option<crate::memory::history::HistoryRangeCursor>,
        budget: usize,
    ) -> std::io::Result<crate::memory::history::HistoryRangePage> {
        self.range_read(epoch, None, Some(id), after, budget, false)
    }
    fn range_read(
        &self,
        epoch: u64,
        after: Option<crate::memory::history::HistoryBoundary>,
        target: Option<&str>,
        cursor: Option<crate::memory::history::HistoryRangeCursor>,
        budget: usize,
        include_dependencies: bool,
    ) -> std::io::Result<crate::memory::history::HistoryRangePage> {
        use crate::memory::history::{HistoryBoundary, HistorySelection};
        let sqlite = &self.0;
        sqlite.ensure_upgrade_verified()?;
        let mut conn = sqlite.conn.lock().expect("memory sqlite");
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Deferred)
            .map_err(sql)?;
        validate_epoch(&tx, epoch)?;
        if !supports_history(&tx)? {
            return Err(invalid("message history requires SQLite upgrade"));
        }
        let boundary = after.unwrap_or(HistoryBoundary {
            epoch,
            covered: Default::default(),
        });
        if boundary.epoch != epoch {
            return Err(invalid("message history boundary epoch is stale"));
        }
        if let Some(cursor) = &cursor
            && (cursor.epoch != epoch || Some(cursor.message_id.as_str()) != target)
        {
            return Err(invalid(
                "message range cursor is stale or targets another message",
            ));
        }
        let keys = keys(&tx, target, None)?;
        let active = keys
            .iter()
            .filter_map(|key| {
                if target.is_some() {
                    Some(Ok(key))
                } else {
                    match needs_body(key, &boundary) {
                        Ok(true) => Some(Ok(key)),
                        Ok(false) => None,
                        Err(e) => Some(Err(e)),
                    }
                }
            })
            .collect::<std::io::Result<Vec<_>>>()?;
        let mut page = None;
        for (index, key) in active.iter().enumerate() {
            let message = load_message(&tx, key)?;
            let mut selected = Vec::new();
            if include_dependencies && target.is_none() && key.message == 3 {
                let call = keys
                    .iter()
                    .find(|item| {
                        item.source_id == key.source_id
                            && item.message == 2
                            && item.run == key.run
                            && item.call_id == key.call_id
                    })
                    .ok_or_else(|| invalid("paired call is missing"))?;
                if boundary
                    .covered
                    .get(&key_id(call))
                    .is_some_and(|old| !old.parts.is_empty())
                {
                    selected.push(load_message(&tx, call)?);
                }
            }
            selected.push(message);
            let window = crate::memory::history::window::select(
                epoch,
                HistorySelection::After(if target.is_some() {
                    None
                } else {
                    Some(boundary.clone())
                }),
                selected,
            )
            .map_err(invalid)?;
            let mut next = if let Some(id) = target {
                window.message_range_page(id, cursor.clone(), budget)
            } else {
                window.range_page(budget)
            }
            .map_err(invalid)?;
            if target.is_some() || !next.fragments().is_empty() || !next.is_end() {
                if index + 1 < active.len() {
                    next.set_has_more();
                }
                page = Some(next);
                break;
            }
        }
        let page = if let Some(page) = page {
            page
        } else {
            if let Some(id) = target {
                let message = load_message(&tx, &keys[0])?;
                crate::memory::history::window::select(
                    epoch,
                    HistorySelection::After(None),
                    vec![message],
                )
                .map_err(invalid)?
                .message_range_page(id, cursor, budget)
                .map_err(invalid)?
            } else {
                crate::memory::history::window::select(
                    epoch,
                    HistorySelection::After(Some(boundary)),
                    vec![],
                )
                .map_err(invalid)?
                .range_page(budget)
                .map_err(invalid)?
            }
        };
        tx.commit().map_err(sql)?;
        Ok(page)
    }

    pub(crate) fn history_window(
        &self,
        selection: crate::memory::history::HistorySelection,
        epoch: u64,
        exclude_user: Option<&str>,
    ) -> std::io::Result<crate::memory::history::HistoryWindow> {
        let sqlite = &self.0;
        sqlite.ensure_upgrade_verified()?;
        let mut conn = sqlite.conn.lock().expect("memory sqlite");
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Deferred)
            .map_err(sql)?;
        let window = window_in(&tx, selection, epoch, exclude_user)?;
        tx.commit().map_err(sql)?;
        Ok(window)
    }
}

pub(super) fn window_in(
    conn: &Connection,
    selection: crate::memory::history::HistorySelection,
    epoch: u64,
    exclude_user: Option<&str>,
) -> std::io::Result<crate::memory::history::HistoryWindow> {
    use crate::memory::history::HistorySelection;
    validate_epoch(conn, epoch)?;
    if !supports_history(conn)? {
        return Err(invalid("message history requires SQLite upgrade"));
    }
    let _snapshot = super::meta(conn, "commit_seq")?;
    let recent = matches!(selection, HistorySelection::Recent);
    let messages = if recent {
        page_selected(conn, None, 10, true, exclude_user)?
    } else {
        let previous = match &selection {
            HistorySelection::After(previous) => previous.clone(),
            _ => unreachable!(),
        };
        let boundary = previous.unwrap_or(crate::memory::history::HistoryBoundary {
            epoch,
            covered: Default::default(),
        });
        if boundary.epoch != epoch {
            return Err(invalid("message history boundary epoch is stale"));
        }
        let keys = keys(conn, None, exclude_user)?;
        let mut selected = Vec::new();
        for key in &keys {
            if needs_body(key, &boundary)? {
                if key.message == 3 {
                    let mut call = key.clone();
                    call.message = 2;
                    if boundary
                        .covered
                        .get(&key_id(&call))
                        .is_some_and(|old| !old.parts.is_empty())
                    {
                        let call = keys
                            .iter()
                            .find(|item| {
                                item.source_id == call.source_id
                                    && item.message == 2
                                    && item.run == call.run
                                    && item.call_id == call.call_id
                            })
                            .ok_or_else(|| invalid("paired call is missing"))?;
                        selected.push(load_message(conn, call)?);
                    }
                }
                selected.push(load_message(conn, key)?);
            }
        }
        selected
    };
    let mut window =
        crate::memory::history::window::select(epoch, selection, messages).map_err(invalid)?;
    window.notices = unconfirmed_calls(conn, epoch, UNCONFIRMED_LIMIT)?;
    Ok(window)
}

/// A saved request with no recorded outcome is never part of the native pair
/// view. It is surfaced separately, as data, so a reopen cannot silently hide
/// that the request exists while its execution and result are unknown.
pub(super) const UNCONFIRMED_LIMIT: usize = 4;

pub(super) fn unconfirmed_calls(
    conn: &Connection,
    read_memory_epoch: u64,
    limit: usize,
) -> std::io::Result<Option<crate::memory::history::UnconfirmedCalls>> {
    if !tools_exist(conn)? {
        return Ok(None);
    }
    // `JOIN sources` is the liveness test: a forgotten source's rows are gone.
    // `removed=0` excludes a pending carrier a forget already invalidated while
    // its source survives. Neither filter may be inferred from the payload.
    let mut statement = conn
        .prepare(
            "SELECT h.source_id, h.run, h.call_id, h.tool, h.request_at
               FROM history_tools h
               JOIN sources s ON s.id = h.source_id
              WHERE h.outcome IS NULL AND h.removed = 0
              ORDER BY h.request_at DESC, h.request_sequence DESC
              LIMIT ?1",
        )
        .map_err(sql)?;
    let rows = statement
        .query_map(params![int((limit + 1) as u64)?], |row| {
            Ok(crate::memory::history::UnconfirmedCall {
                source_id: row.get(0)?,
                run: row.get::<_, i64>(1)? as u64,
                call_id: row.get(2)?,
                tool: row.get(3)?,
                request_at_ms: row.get::<_, i64>(4)? as u64,
            })
        })
        .map_err(sql)?;
    let mut calls = rows.collect::<Result<Vec<_>, _>>().map_err(sql)?;
    let truncated = calls.len() > limit;
    calls.truncate(limit);
    if calls.is_empty() {
        return Ok(None);
    }
    Ok(Some(crate::memory::history::UnconfirmedCalls {
        read_memory_epoch,
        truncated,
        calls,
    }))
}

pub(super) fn origins_exist(conn: &Connection) -> std::io::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='history_origins')",
        [],
        |row| row.get(0),
    )
    .map_err(sql)
}

pub(super) fn derived_source_ids(
    conn: &Connection,
    ids: &[String],
) -> std::io::Result<Vec<String>> {
    use crate::memory::history::ExecutionOrigin;
    use std::collections::{HashMap, HashSet};

    super::identity::check_marker(conn)?;
    if !origins_exist(conn)? {
        return Ok(ids.to_vec());
    }
    let mut children: HashMap<String, Vec<String>> = HashMap::new();
    let mut statement = conn
        .prepare("SELECT source_id, origin FROM history_origins ORDER BY source_id")
        .map_err(sql)?;
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sql)?;
    for row in rows {
        let (id, encoded) = row.map_err(sql)?;
        let origin: ExecutionOrigin =
            serde_json::from_str(&encoded).map_err(std::io::Error::other)?;
        if let Some(parent) = origin.parent_source_id() {
            children.entry(parent.to_owned()).or_default().push(id);
        }
    }
    let mut result = ids.to_vec();
    let mut visited: HashSet<String> = ids.iter().cloned().collect();
    let mut index = 0;
    while index < result.len() {
        if let Some(descendants) = children.get(&result[index]) {
            for child in descendants {
                if visited.insert(child.clone()) {
                    result.push(child.clone());
                }
            }
        }
        index += 1;
    }
    Ok(result)
}

/// The host-created execution sources for one origin channel. A job or a
/// schedule can have several executions; the latest source per id wins, so a
/// read of the latest result is not tied to an older run. The ids come from the
/// host origin graph, never from a stored prompt or result.
pub(super) fn execution_sources(
    conn: &Connection,
    channel: &str,
    ids: &[String],
) -> std::io::Result<Vec<String>> {
    use crate::memory::history::ExecutionOrigin;
    use std::collections::HashMap;

    super::identity::check_marker(conn)?;
    if ids.is_empty() || !origins_exist(conn)? {
        return Ok(Vec::new());
    }
    let mut latest: HashMap<String, (u64, String)> = HashMap::new();
    let mut statement = conn
        .prepare("SELECT source_id, origin FROM history_origins ORDER BY source_id")
        .map_err(sql)?;
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })
        .map_err(sql)?;
    for row in rows {
        let (source_id, encoded) = row.map_err(sql)?;
        let origin: ExecutionOrigin =
            serde_json::from_str(&encoded).map_err(std::io::Error::other)?;
        let (origin_channel, id) = match &origin {
            ExecutionOrigin::Job { id, .. } => ("job", id),
            ExecutionOrigin::Scheduled { id, .. } => ("scheduled", id),
        };
        if origin_channel != channel || !ids.iter().any(|wanted| wanted == id) {
            continue;
        }
        let order = source_id
            .strip_prefix("source-")
            .and_then(|number| number.parse::<u64>().ok())
            .unwrap_or(0);
        if latest.get(id).is_none_or(|(current, _)| order > *current) {
            latest.insert(id.clone(), (order, source_id));
        }
    }
    Ok(latest.into_values().map(|(_, source)| source).collect())
}

pub(super) fn tools_exist(conn: &Connection) -> std::io::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='history_tools')",
        [],
        |row| row.get(0),
    )
    .map_err(sql)
}

pub(super) fn record_tool(
    conn: &Connection,
    scope: &crate::memory::history::ToolScope,
    event: &crate::memory::history::ToolEvent,
    at_ms: u64,
    refs: &crate::memory::history::ToolRefs,
) -> std::io::Result<(bool, String)> {
    use crate::memory::history::ToolEvent;
    validate_sequences(conn)?;
    validate_epoch(conn, scope.epoch)?;
    let exists: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM sources WHERE id=?1)",
            params![scope.source_id],
            |row| row.get(0),
        )
        .map_err(sql)?;
    if !exists {
        return Err(invalid("message history source is stale"));
    }
    conn.execute_batch("CREATE TABLE IF NOT EXISTS history_tools (source_id TEXT NOT NULL, run INTEGER NOT NULL, call_id TEXT NOT NULL, tool TEXT NOT NULL, arguments TEXT NOT NULL, request_sequence INTEGER NOT NULL, request_at INTEGER NOT NULL, outcome TEXT, finish_sequence INTEGER, finish_at INTEGER, removed INTEGER NOT NULL DEFAULT 0, PRIMARY KEY(source_id, run, call_id))")
        .map_err(sql)?;
    // The host records what a call actually read. Deletion uses this edge, never
    // a scan of the stored payload, so an unrelated external result that merely
    // quotes a source id survives and a genuine read is removed whatever shape
    // its output took.
    conn.execute_batch("CREATE TABLE IF NOT EXISTS history_tool_refs (source_id TEXT NOT NULL, run INTEGER NOT NULL, call_id TEXT NOT NULL, kind TEXT NOT NULL, ref TEXT NOT NULL, version INTEGER, PRIMARY KEY (source_id, run, call_id, kind, ref))")
        .map_err(sql)?;
    let call_id = match event {
        ToolEvent::Request { call_id, .. } | ToolEvent::Finish { call_id, .. } => call_id,
    };
    let existing = conn.query_row("SELECT tool, arguments, outcome, removed FROM history_tools WHERE source_id=?1 AND run=?2 AND call_id=?3", params![scope.source_id, int(scope.run)?, call_id], |row| Ok((row.get::<_,String>(0)?, row.get::<_,String>(1)?, row.get::<_,Option<String>>(2)?, row.get::<_,i64>(3)?))).optional().map_err(sql)?;
    match event {
        ToolEvent::Request {
            tool, arguments, ..
        } => {
            let args = serde_json::to_string(arguments).map_err(std::io::Error::other)?;
            if let Some((old_tool, old_args, outcome, _)) = existing {
                if old_tool != *tool || old_args != args {
                    return Err(invalid("conflicting tool request"));
                }
                return Ok((
                    false,
                    match outcome {
                        Some(value) => outcome_status(&value)?,
                        None => "requested".into(),
                    },
                ));
            }
            conn.execute("INSERT INTO history_tools(source_id,run,call_id,tool,arguments,request_sequence,request_at) VALUES(?1,?2,?3,?4,?5,?6,?7)", params![scope.source_id, int(scope.run)?, call_id, tool, args, next_sequence(conn)?, int(at_ms)?]).map_err(sql)?;
            write_tool_refs(conn, scope, call_id, refs)?;
            Ok((true, "requested".into()))
        }
        ToolEvent::Finish { outcome, .. } => {
            let (_, _, old, removed) =
                existing.ok_or_else(|| invalid("tool finish has no request"))?;
            // A carrier the forget already removed must not store a late body
            // back. Keep only the real status as non-sensitive metadata.
            let encoded = if removed != 0 {
                // Keep the real terminal status, drop every payload.
                strip_outcome_payload(
                    &serde_json::to_string(outcome).map_err(std::io::Error::other)?,
                )?
            } else {
                serde_json::to_string(outcome).map_err(std::io::Error::other)?
            };
            if let Some(old) = old {
                if old != encoded {
                    return Err(invalid("conflicting tool finish"));
                }
                return Ok((false, outcome_status(&old)?));
            }
            conn.execute("UPDATE history_tools SET outcome=?1, finish_sequence=?2, finish_at=?3 WHERE source_id=?4 AND run=?5 AND call_id=?6", params![encoded, next_sequence(conn)?, int(at_ms)?, scope.source_id, int(scope.run)?, call_id]).map_err(sql)?;
            write_tool_refs(conn, scope, call_id, refs)?;
            Ok((true, outcome_status(&encoded)?))
        }
    }
}

/// Replace one call's host-recorded references. Only the host supplies these;
/// nothing is derived from the stored payload.
fn write_tool_refs(
    conn: &Connection,
    scope: &crate::memory::history::ToolScope,
    call_id: &str,
    refs: &crate::memory::history::ToolRefs,
) -> std::io::Result<()> {
    conn.execute(
        "DELETE FROM history_tool_refs WHERE source_id=?1 AND run=?2 AND call_id=?3",
        params![scope.source_id, int(scope.run)?, call_id],
    )
    .map_err(sql)?;
    for source in &refs.sources {
        conn.execute(
            "INSERT OR IGNORE INTO history_tool_refs(source_id,run,call_id,kind,ref,version) VALUES(?1,?2,?3,'source',?4,NULL)",
            params![scope.source_id, int(scope.run)?, call_id, source],
        )
        .map_err(sql)?;
    }
    if let Some(memory) = &refs.working_memory {
        conn.execute(
            "INSERT OR REPLACE INTO history_tool_refs(source_id,run,call_id,kind,ref,version) VALUES(?1,?2,?3,'working_memory',?4,?5)",
            params![
                scope.source_id,
                int(scope.run)?,
                call_id,
                memory.resource,
                int(memory.version)?
            ],
        )
        .map_err(sql)?;
    }
    Ok(())
}

/// Read this inside the transaction that reads or changes tool facts. A held
/// host handle may outlive the in-memory snapshot of the owner that issued it.
pub(super) fn validate_epoch(conn: &Connection, epoch: u64) -> std::io::Result<()> {
    super::identity::check_marker(conn)?;
    super::working_memory::migration_guard(conn)
        .map_err(|_| invalid("working memory migration is incomplete or corrupt"))?;
    super::working_memory::profile_intent_guard(conn)?;
    if uint(meta(conn, "generation")?.unwrap_or(0))? != epoch {
        return Err(invalid("message history scope is stale"));
    }
    let pending: bool = conn
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM texts WHERE name IN ('pending_forget','profile_commit'))",
            [],
            |row| row.get(0),
        )
        .map_err(sql)?;
    if pending || meta(conn, "forget_recovery_marker")?.unwrap_or(0) != 0 {
        return Err(invalid("message history forget recovery is incomplete"));
    }
    Ok(())
}

fn validate_sequences(conn: &Connection) -> std::io::Result<()> {
    if !enabled(conn)? {
        return Err(invalid(
            "message history requires a SQLite sequence upgrade; legacy data is unchanged",
        ));
    }
    if unsequenced(conn)? {
        return Err(invalid(
            "message history requires a source-sequence upgrade; stored data is unchanged",
        ));
    }
    Ok(())
}

pub(super) fn supports_history(conn: &Connection) -> std::io::Result<bool> {
    conn.prepare("SELECT source_id, text FROM segments LIMIT 0")
        .map_err(sql)?
        .query([])
        .map_err(sql)?
        .next()
        .map_err(sql)?;
    let enabled = enabled(conn)?;
    let tools = tools_exist(conn)?;
    let origins = origins_exist(conn)?;
    if origins {
        conn.prepare("SELECT source_id, origin FROM history_origins LIMIT 0")
            .map_err(sql)?;
        let mut statement = conn
            .prepare("PRAGMA table_info(history_origins)")
            .map_err(sql)?;
        let columns = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(1)?, row.get::<_, i64>(5)?))
            })
            .map_err(sql)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(sql)?;
        if columns.len() != 2
            || !columns
                .iter()
                .any(|(name, pk)| name == "source_id" && *pk == 1)
            || !columns.iter().any(|(name, _)| name == "origin")
        {
            return Err(invalid("incomplete history origins schema"));
        }
    }
    if !enabled && (tools || origins) {
        return Err(invalid(
            "tool history exists without message sequence schema",
        ));
    }
    if !enabled {
        return Ok(false);
    }
    if tools {
        conn.prepare("SELECT source_id, run, call_id, tool, arguments, request_sequence, request_at, outcome, finish_sequence, finish_at FROM history_tools LIMIT 0").map_err(sql)?;
    }
    Ok(!unsequenced(conn)?)
}

fn unsequenced(conn: &Connection) -> std::io::Result<bool> {
    conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sources
                WHERE (user_sequence <= 0 AND heard <> '')
                   OR (assistant_sequence <= 0 AND EXISTS (
                       SELECT 1 FROM segments WHERE source_id = sources.id AND text <> ''
                   )))",
        [],
        |row| row.get(0),
    )
    .map_err(sql)
}

/// Remove every payload from a stored outcome while keeping its real terminal
/// status. Used both when a forget clears an old carrier and when a late finish
/// lands on an already-removed row. Removal is stated explicitly, so nothing
/// reads as a fabricated success or as proof that no external effect happened.
pub(super) fn strip_outcome_payload(encoded: &str) -> std::io::Result<String> {
    use crate::memory::history::HistoryOutcome;
    let outcome: HistoryOutcome = serde_json::from_str(encoded).map_err(std::io::Error::other)?;
    let stripped = match outcome {
        HistoryOutcome::Succeeded { .. } => HistoryOutcome::Succeeded {
            result: serde_json::json!({"payload_removed": true}),
        },
        HistoryOutcome::Failed { .. } => HistoryOutcome::Failed {
            error: serde_json::json!({"payload_removed": true}),
        },
        HistoryOutcome::Cancelled { .. } => HistoryOutcome::Cancelled {
            external_effects:
                "details removed by the authorized forget; whether external effects occurred is not recorded here"
                    .into(),
        },
    };
    serde_json::to_string(&stripped).map_err(std::io::Error::other)
}

fn outcome_status(encoded: &str) -> std::io::Result<String> {
    let outcome: crate::memory::history::HistoryOutcome =
        serde_json::from_str(encoded).map_err(std::io::Error::other)?;
    Ok(match outcome {
        crate::memory::history::HistoryOutcome::Succeeded { .. } => "succeeded",
        crate::memory::history::HistoryOutcome::Failed { .. } => "failed",
        crate::memory::history::HistoryOutcome::Cancelled { .. } => "cancelled",
    }
    .into())
}
