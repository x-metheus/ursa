//! 记忆 on disk: the 听写 and 应答 that finished playing, and one summary of
//! what has fallen out of the latest 20 messages.
//!
//! The JSON document is the authority. A SQLite file beside it indexes
//! 应答 texts after they leave that window, so a later 听写 can fetch them.
//! If that file is missing, those texts are embedded again from the JSON.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde_json::json;
use tokio::sync::Mutex;

use crate::{FinishedTurn, PromptView};

/// Latest 听写 and 应答 kept beside the summary. Each finished turn is two messages.
const RECENT_MESSAGES: usize = 20;

/// Cosine distance at which an earlier 应答 still counts as the same topic.
/// Identical directions are 0; orthogonal directions are 1.
const MATCH_DISTANCE: f32 = 0.5;

/// One 听写 brings back at most this many earlier 应答 texts.
const MAX_RETRIEVED: usize = 5;

struct Document {
    summary: Option<String>,
    turns: Vec<FinishedTurn>,
    /// 应答 texts that have left the latest 20. The index is rebuilt from these.
    evicted: Vec<String>,
}

struct IndexedReply {
    id: String,
    reply: String,
    vector: Vec<f32>,
}

pub(crate) struct MemoryStore {
    path: PathBuf,
    index_path: PathBuf,
    doc: Mutex<Document>,
    /// Writes and searches share this so a fetch waits for the rows just evicted.
    index: Mutex<()>,
    summarize: Arc<
        dyn Fn(Option<&str>, &[FinishedTurn], &str, &str) -> Result<String, String> + Send + Sync,
    >,
    embed: Arc<dyn Fn(&str) -> Result<Vec<f32>, String> + Send + Sync>,
}

impl MemoryStore {
    pub(crate) fn open(
        dir: &Path,
        summarize: Arc<
            dyn Fn(Option<&str>, &[FinishedTurn], &str, &str) -> Result<String, String>
                + Send
                + Sync,
        >,
        embed: Arc<dyn Fn(&str) -> Result<Vec<f32>, String> + Send + Sync>,
    ) -> std::io::Result<Self> {
        fs::create_dir_all(dir)?;
        let path = dir.join("memory.json");
        let doc = if path.exists() {
            load(&path)?
        } else {
            Document {
                summary: None,
                turns: Vec::new(),
                evicted: Vec::new(),
            }
        };
        Ok(Self {
            path,
            index_path: dir.join("index.sqlite"),
            doc: Mutex::new(doc),
            index: Mutex::new(()),
            summarize,
            embed,
        })
    }

    pub(crate) async fn view(&self, heard: &str) -> PromptView {
        let (fallen, summary, recent) = {
            let mut doc = self.doc.lock().await;
            let fallen = drain_fallen(&mut doc);
            if !fallen.is_empty() {
                match self.fold(doc.summary.as_deref(), &fallen) {
                    Ok(summary) => doc.summary = Some(summary),
                    Err(err) => tracing::error!(%err, "摘要失败，保留已有摘要"),
                }
                if let Err(err) = save(&self.path, &doc) {
                    tracing::error!(%err, "记忆没有写下");
                }
            }
            (fallen, doc.summary.clone(), doc.turns.clone())
        };
        self.index_replies(&fallen).await;
        let retrieved = self.retrieve(heard, &recent).await;
        let persona = self.contents(crate::TextTarget::Persona);
        let profile = self.contents(crate::TextTarget::Profile);
        PromptView {
            summary,
            recent,
            retrieved,
            persona,
            profile,
            ..Default::default()
        }
    }

    pub(crate) fn contents(&self, target: crate::TextTarget) -> String {
        read_text(&self.text_path(target))
    }

    fn fold(&self, previous: Option<&str>, fallen: &[FinishedTurn]) -> Result<String, String> {
        let persona = self.contents(crate::TextTarget::Persona);
        let profile = self.contents(crate::TextTarget::Profile);
        (self.summarize)(previous, fallen, &persona, &profile)
    }

    /// Write staged 人格 and 档案 when playback finished without 打断.
    /// A file the user changed since the turn started is left as they left it.
    pub(crate) fn commit_texts(&self, mut texts: crate::StagedTexts) {
        for target in [crate::TextTarget::Persona, crate::TextTarget::Profile] {
            self.commit_one(target, texts.take(target));
        }
    }

    fn commit_one(&self, target: crate::TextTarget, staged: Option<crate::StagedText>) {
        let Some(staged) = staged else {
            return;
        };
        let path = self.text_path(target);
        if read_text(&path) != staged.origin {
            tracing::info!("落盘前文件已改，保留人的版本");
            return;
        }
        if let Err(err) = fs::write(&path, staged.body) {
            tracing::error!(%err, "文本没有写下");
        }
    }

    fn text_path(&self, target: crate::TextTarget) -> PathBuf {
        self.path.with_file_name(target.name())
    }

    pub(crate) async fn append(&self, turn: FinishedTurn) {
        let fallen = {
            let mut doc = self.doc.lock().await;
            doc.turns.push(turn);
            let fallen = drain_fallen(&mut doc);
            if !fallen.is_empty() {
                match self.fold(doc.summary.as_deref(), &fallen) {
                    Ok(summary) => doc.summary = Some(summary),
                    Err(err) => tracing::error!(%err, "摘要失败，保留已有摘要"),
                }
            }
            if let Err(err) = save(&self.path, &doc) {
                tracing::error!(%err, "记忆没有写下");
            }
            fallen
        };
        self.index_replies(&fallen).await;
    }

    pub(crate) async fn forget(&self, turn: &FinishedTurn) {
        let mut doc = self.doc.lock().await;
        let ends = matches!(doc.turns.last(), Some(last) if last == turn);
        if !ends {
            return;
        }
        doc.turns.pop();
        if let Err(err) = save(&self.path, &doc) {
            tracing::error!(%err, "记忆没有写下");
        }
    }

    async fn index_replies(&self, fallen: &[FinishedTurn]) {
        if fallen.is_empty() {
            return;
        }
        let _gate = self.index.lock().await;
        if let Err(err) = self.upsert(fallen).await {
            tracing::error!(%err, "索引没有写下");
        }
    }

    async fn retrieve(&self, heard: &str, recent: &[FinishedTurn]) -> Vec<String> {
        if !self.index_path.exists() {
            let evicted = self.evicted_turns().await;
            if evicted.is_empty() {
                return Vec::new();
            }
            let _gate = self.index.lock().await;
            if let Err(err) = self.upsert(&evicted).await {
                tracing::error!(%err, "索引没有重建");
                return Vec::new();
            }
        }
        let vector = match (self.embed)(heard) {
            Ok(vector) if !vector.is_empty() => vector,
            Ok(_) => return Vec::new(),
            Err(err) => {
                tracing::error!(%err, "嵌入失败");
                return Vec::new();
            }
        };
        let _gate = self.index.lock().await;
        let replies = match self
            .search(&vector, MAX_RETRIEVED.saturating_add(recent.len()))
            .await
        {
            Ok(replies) => replies,
            Err(err) => {
                tracing::error!(%err, "索引没有取回");
                return Vec::new();
            }
        };
        let still_recent: std::collections::HashSet<&str> =
            recent.iter().map(|turn| turn.reply.as_str()).collect();
        replies
            .into_iter()
            .filter(|reply| !still_recent.contains(reply.as_str()))
            .take(MAX_RETRIEVED)
            .collect()
    }

    async fn evicted_turns(&self) -> Vec<FinishedTurn> {
        self.doc
            .lock()
            .await
            .evicted
            .iter()
            .map(|reply| FinishedTurn {
                heard: String::new(),
                reply: reply.clone(),
            })
            .collect()
    }

    async fn upsert(&self, fallen: &[FinishedTurn]) -> Result<(), String> {
        let mut rows = Vec::new();
        for turn in fallen {
            match (self.embed)(&turn.reply) {
                Ok(vector) if !vector.is_empty() => rows.push(IndexedReply {
                    id: reply_id(&turn.reply),
                    reply: turn.reply.clone(),
                    vector,
                }),
                Ok(_) => {}
                Err(err) => tracing::error!(%err, reply = %turn.reply, "嵌入失败"),
            }
        }
        if rows.is_empty() {
            return Ok(());
        }
        let dim = rows[0].vector.len();
        rows.retain(|row| row.vector.len() == dim);
        let mut seen = std::collections::HashSet::new();
        rows.retain(|row| seen.insert(row.id.clone()));
        let db = self.connect()?;
        let tx = db.unchecked_transaction().map_err(|err| err.to_string())?;
        for row in &rows {
            tx.execute(
                "INSERT INTO replies (id, reply, vector) VALUES (?1, ?2, ?3)
                 ON CONFLICT(id) DO UPDATE SET reply = excluded.reply, vector = excluded.vector",
                rusqlite::params![row.id, row.reply, vector_bytes(&row.vector)],
            )
            .map_err(|err| err.to_string())?;
        }
        tx.commit().map_err(|err| err.to_string())?;
        Ok(())
    }

    async fn search(&self, vector: &[f32], limit: usize) -> Result<Vec<String>, String> {
        let db = self.connect()?;
        let mut statement = db
            .prepare("SELECT reply, vector FROM replies")
            .map_err(|err| err.to_string())?;
        let rows = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Vec<u8>>(1)?))
            })
            .map_err(|err| err.to_string())?;
        let mut found = Vec::new();
        for row in rows {
            let (reply, bytes) = row.map_err(|err| err.to_string())?;
            let stored = vector_from_bytes(&bytes);
            let distance = cosine_distance(vector, &stored);
            if distance < MATCH_DISTANCE {
                found.push((distance, reply));
            }
        }
        found.sort_by(|left, right| left.0.total_cmp(&right.0));
        Ok(found
            .into_iter()
            .take(limit)
            .map(|(_, reply)| reply)
            .collect())
    }

    fn connect(&self) -> Result<rusqlite::Connection, String> {
        let db = rusqlite::Connection::open(&self.index_path).map_err(|err| err.to_string())?;
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS replies (
                id TEXT PRIMARY KEY,
                reply TEXT NOT NULL,
                vector BLOB NOT NULL
            )",
        )
        .map_err(|err| err.to_string())?;
        Ok(db)
    }
}

/// One conversation on this server. The same 应答 text is one row.
fn reply_id(reply: &str) -> String {
    format!("conversation\u{1e}{reply}")
}

fn drain_fallen(doc: &mut Document) -> Vec<FinishedTurn> {
    let extra = doc
        .turns
        .len()
        .saturating_mul(2)
        .saturating_sub(RECENT_MESSAGES);
    if extra == 0 {
        return Vec::new();
    }
    let evict = extra.div_ceil(2).min(doc.turns.len());
    let fallen: Vec<_> = doc.turns.drain(..evict).collect();
    doc.evicted
        .extend(fallen.iter().map(|turn| turn.reply.clone()));
    fallen
}

fn vector_bytes(vector: &[f32]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(vector.len() * 4);
    for value in vector {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    bytes
}

fn vector_from_bytes(bytes: &[u8]) -> Vec<f32> {
    bytes
        .chunks_exact(4)
        .map(|chunk| f32::from_le_bytes([chunk[0], chunk[1], chunk[2], chunk[3]]))
        .collect()
}

/// Identical directions are 0. Orthogonal directions are 1.
fn cosine_distance(left: &[f32], right: &[f32]) -> f32 {
    if left.len() != right.len() || left.is_empty() {
        return f32::MAX;
    }
    let mut dot = 0.0;
    let mut left_norm = 0.0;
    let mut right_norm = 0.0;
    for (a, b) in left.iter().zip(right) {
        dot += a * b;
        left_norm += a * a;
        right_norm += b * b;
    }
    if left_norm == 0.0 || right_norm == 0.0 {
        return f32::MAX;
    }
    1.0 - dot / (left_norm.sqrt() * right_norm.sqrt())
}

fn read_text(path: &Path) -> String {
    fs::read_to_string(path).unwrap_or_default()
}

fn load(path: &Path) -> std::io::Result<Document> {
    let text = fs::read_to_string(path)?;
    let value: serde_json::Value = serde_json::from_str(&text)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    let summary = value
        .get("summary")
        .and_then(|item| item.as_str())
        .map(str::to_owned);
    let turns = value
        .get("turns")
        .and_then(|item| item.as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|item| {
                    let heard = item.get("heard")?.as_str()?.to_owned();
                    let reply = item.get("reply")?.as_str()?.to_owned();
                    Some(FinishedTurn { heard, reply })
                })
                .collect()
        })
        .unwrap_or_default();
    let evicted = value
        .get("evicted")
        .and_then(|item| item.as_array())
        .map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    Ok(Document {
        summary,
        turns,
        evicted,
    })
}

fn save(path: &Path, doc: &Document) -> std::io::Result<()> {
    let turns: Vec<_> = doc
        .turns
        .iter()
        .map(|turn| json!({"heard": turn.heard, "reply": turn.reply}))
        .collect();
    let body = json!({
        "summary": doc.summary,
        "turns": turns,
        "evicted": doc.evicted,
    });
    let bytes = serde_json::to_vec_pretty(&body)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, path)
}
