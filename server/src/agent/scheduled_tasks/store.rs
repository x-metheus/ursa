use std::{fs::File, io, path::Path};

use chrono::{DateTime, Utc};
use rusqlite::{Connection, OptionalExtension, Transaction, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, to_value};

use super::{
    Announcement, AnnouncementOrigin, CompletedOccurrence, Outcome, TaskType,
    rule::{Rule, invalid},
    tools::Request,
};

const RECENT_RESULTS: u32 = 20;

pub(super) struct Store {
    db: Connection,
    _lock: File,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Trigger {
    task_id: i64,
    revision: i64,
    pub(super) at: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub(super) struct Claim {
    pub(super) id: i64,
    due: Trigger,
    pub(super) instruction: String,
    pub(super) task_type: TaskType,
    announcement: Option<Announcement>,
}

#[derive(Serialize)]
struct Task {
    id: i64,
    revision: i64,
    #[serde(flatten)]
    spec: Spec,
    next_due: Option<DateTime<Utc>>,
    state: State,
}

#[derive(Deserialize, Serialize)]
struct Spec {
    instruction: String,
    rule: Rule,
    task_type: TaskType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    announcement_origin: Option<AnnouncementOrigin>,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum State {
    Scheduled,
    Exhausted,
    Skipped,
    Canceled,
}

impl State {
    fn from_db(value: &str) -> io::Result<Self> {
        match value {
            "scheduled" => Ok(Self::Scheduled),
            "exhausted" => Ok(Self::Exhausted),
            "skipped" => Ok(Self::Skipped),
            "canceled" => Ok(Self::Canceled),
            _ => Err(data_error("invalid Scheduled Task state")),
        }
    }
}

const TASK_FIELDS: &str = "id, revision, spec, next_due, state";

impl Store {
    pub(super) fn open(root: &Path, now: DateTime<Utc>) -> io::Result<Self> {
        let lock = File::options()
            .create(true)
            .truncate(false)
            .write(true)
            .open(root.join("scheduled-tasks.lock"))?;
        lock.try_lock().map_err(io::Error::from)?;
        let mut db =
            Connection::open(root.join("scheduled-tasks.sqlite3")).map_err(io::Error::other)?;
        db.execute_batch("PRAGMA foreign_keys = ON; PRAGMA synchronous = EXTRA;")
            .map_err(io::Error::other)?;
        let startup = db.transaction().map_err(io::Error::other)?;
        startup.execute_batch(
            "CREATE TABLE IF NOT EXISTS task (
                 id INTEGER PRIMARY KEY,
                 revision INTEGER NOT NULL DEFAULT 1,
                 spec TEXT NOT NULL,
                 next_due INTEGER,
                 state TEXT NOT NULL
             );
             CREATE INDEX IF NOT EXISTS task_due ON task(next_due, id) WHERE next_due IS NOT NULL;
             CREATE TABLE IF NOT EXISTS execution (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 task_id INTEGER NOT NULL REFERENCES task(id),
                 revision INTEGER NOT NULL,
                 scheduled_at INTEGER NOT NULL,
                 task_type TEXT NOT NULL,
                 completed_at INTEGER,
                 outcome TEXT,
                 announcement TEXT,
                 UNIQUE(task_id, revision, scheduled_at)
             );
             CREATE INDEX IF NOT EXISTS execution_recent ON execution(task_id, scheduled_at DESC, id DESC);",
        ).map_err(io::Error::other)?;
        startup
            .prepare(
                "SELECT id, task_id, revision, scheduled_at, task_type, completed_at, outcome, announcement
                 FROM execution LIMIT 0",
            )
            .map_err(|error| {
                io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("incompatible Scheduled Execution schema: {error}"),
                )
            })?;
        Self::recover(&startup, now)?;
        startup.commit().map_err(io::Error::other)?;
        Ok(Self { db, _lock: lock })
    }

    fn recover(tx: &Transaction<'_>, now: DateTime<Utc>) -> io::Result<()> {
        let missed = tasks(
            tx,
            &format!("SELECT {TASK_FIELDS} FROM task WHERE next_due < ?1"),
            [now.timestamp_millis()],
        )?;
        for task in missed {
            let next = task
                .spec
                .rule
                .advance(task.next_due.expect("query selects due"), now)?;
            let state = if next.is_some() {
                "scheduled"
            } else {
                "skipped"
            };
            tx.execute(
                "UPDATE task SET next_due = ?1, state = ?2 WHERE id = ?3",
                params![stamp(next), state, task.id],
            )
            .map_err(io::Error::other)?;
        }
        let outcome = Outcome::Unknown {
            summary:
                "Agent stopped before the result was saved. External effects may have occurred."
                    .into(),
        };
        tx.execute(
            "UPDATE execution SET completed_at = ?1, outcome = ?2 WHERE outcome IS NULL",
            params![now.timestamp_millis(), encode(&outcome)?],
        )
        .map_err(io::Error::other)?;
        Ok(())
    }

    pub(super) fn next(&self) -> io::Result<Option<Trigger>> {
        let row = self.db.query_row(
            "SELECT id, revision, next_due FROM task WHERE next_due IS NOT NULL ORDER BY next_due, id LIMIT 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        ).optional().map_err(io::Error::other)?;
        row.map(|(task_id, revision, at)| {
            Ok(Trigger {
                task_id,
                revision,
                at: instant(at)?,
            })
        })
        .transpose()
    }

    pub(super) fn claim(&mut self, due: Trigger, now: DateTime<Utc>) -> io::Result<Option<Claim>> {
        if due.at > now {
            return Ok(None);
        }
        let tx = self.db.transaction().map_err(io::Error::other)?;
        let task = tasks(
            &tx,
            &format!(
                "SELECT {TASK_FIELDS} FROM task WHERE id = ?1 AND revision = ?2 AND next_due = ?3"
            ),
            params![due.task_id, due.revision, due.at.timestamp_millis()],
        )?
        .pop();
        let Some(task) = task else {
            return Ok(None);
        };
        let next = task.spec.rule.advance(due.at, due.at)?;
        let state = if next.is_some() {
            "scheduled"
        } else {
            "exhausted"
        };
        tx.execute(
            "UPDATE task SET next_due = ?1, state = ?2 WHERE id = ?3",
            params![stamp(next), state, task.id],
        )
        .map_err(io::Error::other)?;
        let announcement = task.spec.announcement_origin.map(|origin| Announcement {
            origin,
            goal: task.spec.instruction.clone(),
        });
        tx.execute(
            "INSERT INTO execution (task_id, revision, scheduled_at, task_type, announcement)
             VALUES (?1, ?2, ?3, ?4, ?5)",
            params![
                task.id,
                due.revision,
                due.at.timestamp_millis(),
                encode(&task.spec.task_type)?,
                announcement.as_ref().map(encode).transpose()?,
            ],
        )
        .map_err(io::Error::other)?;
        let id = tx.last_insert_rowid();
        tx.commit().map_err(io::Error::other)?;
        Ok(Some(Claim {
            id,
            due,
            instruction: task.spec.instruction,
            task_type: task.spec.task_type,
            announcement,
        }))
    }

    pub(super) fn finish(
        &mut self,
        claim: &Claim,
        outcome: &Outcome,
        now: DateTime<Utc>,
    ) -> io::Result<Option<CompletedOccurrence>> {
        let tx = self.db.transaction().map_err(io::Error::other)?;
        let updated = tx.execute(
            "UPDATE execution SET completed_at = ?1, outcome = ?2 WHERE id = ?3 AND outcome IS NULL",
            params![now.timestamp_millis(), encode(outcome)?, claim.id],
        ).map_err(io::Error::other)?;
        if updated == 0 {
            return Ok(None);
        }
        tx.execute(
            "DELETE FROM execution WHERE id IN (
                 SELECT id FROM execution WHERE task_id = ?1 AND completed_at IS NOT NULL AND id != ?2
                 ORDER BY completed_at DESC, id DESC LIMIT -1 OFFSET ?3
             )",
            params![claim.due.task_id, claim.id, RECENT_RESULTS - 1],
        )
        .map_err(io::Error::other)?;
        tx.commit().map_err(io::Error::other)?;
        Ok(Some(CompletedOccurrence {
            id: claim.id,
            task_id: claim.due.task_id,
            task_type: claim.task_type,
            scheduled_at: claim.due.at,
            completed_at: instant(now.timestamp_millis())?,
            outcome: outcome.clone(),
            announcement: claim.announcement.clone(),
        }))
    }

    pub(super) fn manage(
        &mut self,
        request: Request,
        now: DateTime<Utc>,
        announcement_origin: Option<AnnouncementOrigin>,
    ) -> io::Result<Value> {
        let now = instant(now.timestamp_millis())?;
        match request {
            Request::List => value(tasks(
                &self.db,
                &format!("SELECT {TASK_FIELDS} FROM task ORDER BY id"),
                [],
            )?),
            Request::Results { id } => {
                self.task(id)?;
                value(self.results(id)?)
            }
            Request::Create {
                instruction,
                rule,
                task_type,
            } => {
                if (task_type == TaskType::Announce) != announcement_origin.is_some() {
                    return Err(invalid("announce type requires a verified delivery origin"));
                }
                let due = rule.first_after(now)?;
                let spec = Spec {
                    instruction: checked_instruction(instruction)?,
                    rule,
                    task_type,
                    announcement_origin,
                };
                self.db
                    .execute(
                        "INSERT INTO task (spec, next_due, state) VALUES (?1, ?2, 'scheduled')",
                        params![encode(&spec)?, due.timestamp_millis()],
                    )
                    .map_err(io::Error::other)?;
                value(Task {
                    id: self.db.last_insert_rowid(),
                    revision: 1,
                    spec,
                    next_due: Some(due),
                    state: State::Scheduled,
                })
            }
            Request::Edit {
                id,
                instruction,
                rule,
            } => {
                if instruction.is_none() && rule.is_none() {
                    return Err(invalid("provide an instruction or a timing rule to edit"));
                }
                let mut task = self.task(id)?;
                if matches!(task.state, State::Canceled) {
                    return Err(invalid("a canceled Scheduled Task cannot be edited"));
                }
                if let Some(instruction) = instruction {
                    task.spec.instruction = checked_instruction(instruction)?;
                }
                if let Some(rule) = rule {
                    task.next_due = Some(rule.first_after(now)?);
                    task.spec.rule = rule;
                    task.state = State::Scheduled;
                } else if task.next_due.is_none() {
                    return Err(invalid(
                        "provide a timing rule to reschedule this inactive Scheduled Task",
                    ));
                }
                task.revision += 1;
                self.db.execute("UPDATE task SET spec = ?1, next_due = ?2, revision = ?3, state = 'scheduled' WHERE id = ?4", params![encode(&task.spec)?, stamp(task.next_due), task.revision, id]).map_err(io::Error::other)?;
                value(task)
            }
            Request::Cancel { id } => {
                let mut task = self.task(id)?;
                if !matches!(task.state, State::Canceled) {
                    self.db.execute("UPDATE task SET next_due = NULL, revision = revision + 1, state = 'canceled' WHERE id = ?1", [id]).map_err(io::Error::other)?;
                    task.next_due = None;
                    task.revision += 1;
                    task.state = State::Canceled;
                }
                value(task)
            }
        }
    }

    fn task(&self, id: i64) -> io::Result<Task> {
        tasks(
            &self.db,
            &format!("SELECT {TASK_FIELDS} FROM task WHERE id = ?1"),
            [id],
        )?
        .pop()
        .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "Scheduled Task not found"))
    }

    fn results(&self, id: i64) -> io::Result<Vec<CompletedOccurrence>> {
        let mut query = self.db.prepare(
            "SELECT id, task_type, scheduled_at, completed_at, outcome, announcement FROM execution
             WHERE task_id = ?1 AND completed_at IS NOT NULL ORDER BY scheduled_at DESC, id DESC LIMIT ?2",
        ).map_err(io::Error::other)?;
        let mut rows = query
            .query(params![id, RECENT_RESULTS])
            .map_err(io::Error::other)?;
        let mut results = Vec::new();
        while let Some(row) = rows.next().map_err(io::Error::other)? {
            results.push(CompletedOccurrence {
                id: field(row, 0)?,
                task_id: id,
                task_type: serde_json::from_str(&field::<String>(row, 1)?)?,
                scheduled_at: instant(field(row, 2)?)?,
                completed_at: instant(field(row, 3)?)?,
                outcome: serde_json::from_str(&field::<String>(row, 4)?)?,
                announcement: field::<Option<String>>(row, 5)?
                    .as_deref()
                    .map(serde_json::from_str)
                    .transpose()?,
            });
        }
        Ok(results)
    }
}

fn tasks(db: &Connection, sql: &str, params: impl rusqlite::Params) -> io::Result<Vec<Task>> {
    let mut query = db.prepare(sql).map_err(io::Error::other)?;
    let mut rows = query.query(params).map_err(io::Error::other)?;
    let mut tasks = Vec::new();
    while let Some(row) = rows.next().map_err(io::Error::other)? {
        tasks.push(Task {
            id: field(row, 0)?,
            revision: field(row, 1)?,
            spec: serde_json::from_str(&field::<String>(row, 2)?)?,
            next_due: field::<Option<i64>>(row, 3)?.map(instant).transpose()?,
            state: State::from_db(&field::<String>(row, 4)?)?,
        });
    }
    Ok(tasks)
}

fn field<T: rusqlite::types::FromSql>(row: &rusqlite::Row<'_>, column: usize) -> io::Result<T> {
    row.get(column).map_err(io::Error::other)
}

fn checked_instruction(instruction: String) -> io::Result<String> {
    let instruction = instruction.trim();
    if instruction.is_empty() || instruction.len() > 4096 {
        return Err(invalid("instructions must contain 1–4096 UTF-8 bytes"));
    }
    Ok(instruction.to_owned())
}

fn stamp(date: Option<DateTime<Utc>>) -> Option<i64> {
    date.map(|date| date.timestamp_millis())
}

fn instant(stamp: i64) -> io::Result<DateTime<Utc>> {
    DateTime::from_timestamp_millis(stamp).ok_or_else(|| data_error("invalid schedule timestamp"))
}

fn data_error(detail: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, detail)
}

fn encode(value: &impl Serialize) -> io::Result<String> {
    Ok(serde_json::to_string(value)?)
}

fn value(value: impl Serialize) -> io::Result<Value> {
    Ok(to_value(value)?)
}
