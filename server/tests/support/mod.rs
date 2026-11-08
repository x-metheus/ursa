//! Reads the persisted 记忆 rows of a session test, whichever backend the data
//! directory selected. A fresh session fixture gets `memory.sqlite3`; a fixture
//! that writes `memory.json` first keeps the legacy file backend.

#![allow(dead_code)]

use std::path::Path;

#[derive(Debug, PartialEq, Eq)]
pub struct StoredTurn {
    pub heard: String,
    pub reply: String,
    pub state: String,
}

enum Reader {
    Json(serde_json::Value),
    Sqlite(rusqlite::Connection),
}

fn reader(dir: &Path) -> Reader {
    let json = dir.join("memory.json");
    if json.exists() {
        let bytes = std::fs::read(&json).expect("read memory.json");
        return Reader::Json(serde_json::from_slice(&bytes).expect("memory.json"));
    }
    let path = dir.join("memory.sqlite3");
    let connection =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap_or_else(|error| panic!("open {}: {error}", path.display()));
    Reader::Sqlite(connection)
}

impl Reader {
    fn rows(&self, statement: &str) -> Vec<(String, String, String)> {
        match self {
            Reader::Json(document) => document["sources"]
                .as_array()
                .map(|sources| {
                    sources
                        .iter()
                        .map(|source| {
                            (
                                source["heard"].as_str().unwrap_or_default().to_owned(),
                                source["reply"].as_str().unwrap_or_default().to_owned(),
                                source["state"].as_str().unwrap_or_default().to_owned(),
                            )
                        })
                        .collect()
                })
                .unwrap_or_default(),
            Reader::Sqlite(connection) => {
                let mut sources = connection.prepare(statement).expect("sources query");
                let rows = sources
                    .query_map([], |row| {
                        Ok((
                            row.get::<_, String>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                        ))
                    })
                    .expect("sources");
                let mut turns = Vec::new();
                for row in rows {
                    let (id, heard, state) = row.expect("source row");
                    let mut segments = connection
                        .prepare("SELECT text FROM segments WHERE source_id = ?1 ORDER BY position")
                        .expect("segments query");
                    let reply: String = segments
                        .query_map(rusqlite::params![id], |row| row.get::<_, String>(0))
                        .expect("segments")
                        .map(|text| text.expect("segment text"))
                        .collect();
                    turns.push((heard, reply, state));
                }
                turns
            }
        }
    }
}

/// Every stored source in document order. The SQLite store derives a source's
/// 应答 from its confirmed segments, so the helper concatenates them too.
pub fn turns(dir: &Path) -> Vec<StoredTurn> {
    reader(dir)
        .rows("SELECT id, heard, state FROM sources ORDER BY position")
        .into_iter()
        .map(|(heard, reply, state)| StoredTurn {
            heard,
            reply,
            state,
        })
        .collect()
}

/// `(听写, 应答)` of sources with at least one confirmed reply segment.
pub fn replied_turns(dir: &Path) -> Vec<(String, String)> {
    turns(dir)
        .into_iter()
        .filter(|turn| !turn.reply.is_empty())
        .map(|turn| (turn.heard, turn.reply))
        .collect()
}

pub fn source_count(dir: &Path) -> usize {
    turns(dir).len()
}

pub fn observed_source_ids(dir: &Path) -> Vec<String> {
    match reader(dir) {
        Reader::Json(document) => document["observed"]
            .as_array()
            .map(|ids| {
                ids.iter()
                    .filter_map(|id| id.as_str().map(str::to_owned))
                    .collect()
            })
            .unwrap_or_default(),
        Reader::Sqlite(connection) => {
            let mut statement = connection
                .prepare("SELECT source_id FROM observed ORDER BY source_id")
                .expect("observed query");
            statement
                .query_map([], |row| row.get::<_, String>(0))
                .expect("observed")
                .map(|id| id.expect("observed source"))
                .collect()
        }
    }
}

/// Whether a 反思 candidate is durably stored without having replaced the log.
pub fn prepared_reflection_stored(dir: &Path) -> bool {
    match reader(dir) {
        Reader::Json(document) => document["prepared_reflection"].is_object(),
        Reader::Sqlite(connection) => {
            let count: i64 = connection
                .query_row(
                    "SELECT COUNT(*) FROM texts WHERE name = 'prepared_reflection'",
                    [],
                    |row| row.get(0),
                )
                .expect("prepared reflection query");
            count > 0
        }
    }
}
