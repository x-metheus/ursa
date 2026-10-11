//! 记忆 on disk: the 听写 and 应答 that finished playing, and one summary of
//! what has fallen out of the latest 20 messages.
//!
//! The JSON document is the authority. A LanceDB directory beside it indexes
//! 应答 texts after they leave that window, so a later 听写 can fetch them.
//! If that directory is missing, those texts are embedded again from the JSON.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::types::Float32Type;
use arrow_array::{
    Array, FixedSizeListArray, Float32Array, Float64Array, LargeStringArray, RecordBatch,
    RecordBatchIterator, StringArray,
};
use arrow_schema::{DataType, Field, Schema};
use futures::TryStreamExt;
use lancedb::query::{ExecutableQuery, QueryBase};
use serde_json::json;
use tokio::sync::Mutex;

use crate::{FinishedTurn, PromptView};

/// Latest 听写 and 应答 kept beside the summary. Each finished turn is two messages.
const RECENT_MESSAGES: usize = 20;

/// Cosine distance at which an earlier 应答 still counts as the same topic.
/// Identical directions are 0; orthogonal directions are 1.
const MATCH_DISTANCE: f32 = 0.5;

const INDEX_TABLE: &str = "replies";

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
    index_dir: PathBuf,
    doc: Mutex<Document>,
    /// Lance writes and searches share this so a fetch waits for the rows just evicted.
    index: Mutex<()>,
    summarize: Arc<dyn Fn(Option<&str>, &[FinishedTurn]) -> String + Send + Sync>,
    embed: Arc<dyn Fn(&str) -> Result<Vec<f32>, String> + Send + Sync>,
}

impl MemoryStore {
    pub(crate) fn open(
        dir: &Path,
        summarize: Arc<dyn Fn(Option<&str>, &[FinishedTurn]) -> String + Send + Sync>,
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
            index_dir: dir.join("lancedb"),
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
                let summary = (self.summarize)(doc.summary.as_deref(), &fallen);
                doc.summary = Some(summary);
                if let Err(err) = save(&self.path, &doc) {
                    tracing::error!(%err, "记忆没有写下");
                }
            }
            (fallen, doc.summary.clone(), doc.turns.clone())
        };
        self.index_replies(&fallen).await;
        let retrieved = self.retrieve(heard, &recent).await;
        PromptView {
            summary,
            recent,
            retrieved,
        }
    }

    pub(crate) async fn append(&self, turn: FinishedTurn) {
        let fallen = {
            let mut doc = self.doc.lock().await;
            doc.turns.push(turn);
            let fallen = drain_fallen(&mut doc);
            if !fallen.is_empty() {
                let summary = (self.summarize)(doc.summary.as_deref(), &fallen);
                doc.summary = Some(summary);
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
        if !self.index_dir.exists() {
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
        let batch = reply_batch(&rows)?;
        let db = self.connect().await?;
        let names = db
            .table_names()
            .execute()
            .await
            .map_err(|err| err.to_string())?;
        if names.iter().any(|name| name == INDEX_TABLE) {
            let table = db
                .open_table(INDEX_TABLE)
                .execute()
                .await
                .map_err(|err| err.to_string())?;
            let schema = batch.schema();
            let reader = RecordBatchIterator::new(std::iter::once(Ok(batch)), schema);
            let mut merge = table.merge_insert(&["id"]);
            merge
                .when_matched_update_all(None)
                .when_not_matched_insert_all();
            merge
                .execute(Box::new(reader))
                .await
                .map_err(|err| err.to_string())?;
        } else {
            db.create_table(INDEX_TABLE, batch)
                .execute()
                .await
                .map_err(|err| err.to_string())?;
        }
        Ok(())
    }

    async fn search(&self, vector: &[f32], limit: usize) -> Result<Vec<String>, String> {
        let db = self.connect().await?;
        let names = db
            .table_names()
            .execute()
            .await
            .map_err(|err| err.to_string())?;
        if !names.iter().any(|name| name == INDEX_TABLE) {
            return Ok(Vec::new());
        }
        let table = db
            .open_table(INDEX_TABLE)
            .execute()
            .await
            .map_err(|err| err.to_string())?;
        let stream = table
            .query()
            .nearest_to(vector)
            .map_err(|err| err.to_string())?
            .distance_type(lancedb::DistanceType::Cosine)
            .limit(limit)
            .execute()
            .await
            .map_err(|err| err.to_string())?;
        let batches: Vec<RecordBatch> =
            stream.try_collect().await.map_err(|err| err.to_string())?;
        let mut found = Vec::new();
        for batch in batches {
            let replies = string_column(&batch, "reply")?;
            let distances = distance_column(&batch)?;
            for (reply, distance) in replies.into_iter().zip(distances) {
                if distance < MATCH_DISTANCE {
                    found.push(reply);
                }
            }
        }
        Ok(found)
    }

    async fn connect(&self) -> Result<lancedb::Connection, String> {
        let uri = self
            .index_dir
            .to_str()
            .ok_or_else(|| "索引路径".to_string())?;
        lancedb::connect(uri)
            .execute()
            .await
            .map_err(|err| err.to_string())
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

fn reply_batch(rows: &[IndexedReply]) -> Result<RecordBatch, String> {
    let dim = i32::try_from(rows[0].vector.len()).map_err(|err| err.to_string())?;
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Utf8, false),
        Field::new("reply", DataType::Utf8, false),
        Field::new(
            "vector",
            DataType::FixedSizeList(Arc::new(Field::new("item", DataType::Float32, true)), dim),
            false,
        ),
    ]));
    let ids = StringArray::from_iter_values(rows.iter().map(|row| row.id.as_str()));
    let replies = StringArray::from_iter_values(rows.iter().map(|row| row.reply.as_str()));
    let vectors = FixedSizeListArray::from_iter_primitive::<Float32Type, _, _>(
        rows.iter()
            .map(|row| Some(row.vector.iter().copied().map(Some).collect::<Vec<_>>())),
        dim,
    );
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(ids) as arrow_array::ArrayRef,
            Arc::new(replies),
            Arc::new(vectors),
        ],
    )
    .map_err(|err| err.to_string())
}

fn string_column(batch: &RecordBatch, name: &str) -> Result<Vec<String>, String> {
    let column = batch.column_by_name(name).ok_or_else(|| {
        let names: Vec<_> = batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        format!("索引没有 {name}，列是 {names:?}")
    })?;
    if let Some(array) = column.as_any().downcast_ref::<StringArray>() {
        return Ok(array
            .iter()
            .map(|value| value.unwrap_or("").to_owned())
            .collect());
    }
    if let Some(array) = column.as_any().downcast_ref::<LargeStringArray>() {
        return Ok(array
            .iter()
            .map(|value| value.unwrap_or("").to_owned())
            .collect());
    }
    Err(format!("{name} 不是字符串"))
}

fn distance_column(batch: &RecordBatch) -> Result<Vec<f32>, String> {
    let column = batch.column_by_name("_distance").ok_or_else(|| {
        let names: Vec<_> = batch
            .schema()
            .fields()
            .iter()
            .map(|field| field.name().clone())
            .collect();
        format!("索引没有 _distance，列是 {names:?}")
    })?;
    if let Some(array) = column.as_any().downcast_ref::<Float32Array>() {
        return Ok(array
            .iter()
            .map(|value| value.unwrap_or(f32::MAX))
            .collect());
    }
    if let Some(array) = column.as_any().downcast_ref::<Float64Array>() {
        return Ok(array
            .iter()
            .map(|value| value.map(|distance| distance as f32).unwrap_or(f32::MAX))
            .collect());
    }
    Err("_distance 不是浮点".to_string())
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
