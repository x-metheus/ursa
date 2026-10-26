//! 记忆 on disk: the 听写 and 应答 the client reported played, and one summary of
//! what has fallen out of the latest 20 messages.
//!
//! The JSON document is the authority. A SQLite file beside it indexes
//! 应答 texts after they leave that window, so a later 听写 can fetch them.
//! If that file is missing, those texts are embedded again from the JSON.
//!
//! A turn is written only after the client acks its `audio_end`, and that write
//! is a file save with no network in it. The 摘要 and index for turns that left
//! the window are then folded by a background task, and again by the next prompt
//! build if it has not finished: a provider that never answers holds no worker
//! thread, and dropping that wait loses nothing because the turns are already in
//! the document.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex as StdMutex};

use serde_json::json;
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

use crate::{BoxFuture, FinishedTurn, PromptView};

/// Latest 听写 and 应答 kept beside the summary. Each finished turn is two messages.
const RECENT_MESSAGES: usize = 20;

/// Cosine distance at which an earlier 应答 still counts as the same topic.
/// Identical directions are 0; orthogonal directions are 1.
const MATCH_DISTANCE: f32 = 0.5;

/// One 听写 brings back at most this many earlier 应答 texts.
const MAX_RETRIEVED: usize = 5;

/// How long shutdown waits for a 摘要 already started.
const QUIESCE_BOUND: std::time::Duration = std::time::Duration::from_secs(2);

#[derive(Default)]
struct Document {
    summary: Option<String>,
    turns: Vec<FinishedTurn>,
    /// Turns that left the latest 20 and still need folding into the summary
    /// and the index. Persisted, so a dropped fold does not lose them.
    pending: Vec<FinishedTurn>,
    /// Bumped whenever `pending` changes, so a fold that started on an older
    /// snapshot cannot overwrite a newer summary.
    pending_epoch: u64,
    /// Turns already summarized whose index write failed. Persisted, so a
    /// restart retries them without summarizing them twice.
    unindexed: Vec<FinishedTurn>,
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
        dyn Fn(
                Option<String>,
                Vec<FinishedTurn>,
                String,
                String,
            ) -> BoxFuture<Result<String, String>>
            + Send
            + Sync,
    >,
    embed: Arc<dyn Fn(String) -> BoxFuture<Result<Vec<f32>, String>> + Send + Sync>,
    /// Background folds, so [`quiesce`](Self::quiesce) can wait for them.
    folding: StdMutex<Vec<JoinHandle<()>>>,
    text_commit: StdMutex<()>,
}

impl MemoryStore {
    pub(crate) fn open(
        dir: &Path,
        summarize: Arc<
            dyn Fn(
                    Option<String>,
                    Vec<FinishedTurn>,
                    String,
                    String,
                ) -> BoxFuture<Result<String, String>>
                + Send
                + Sync,
        >,
        embed: Arc<dyn Fn(String) -> BoxFuture<Result<Vec<f32>, String>> + Send + Sync>,
    ) -> std::io::Result<Self> {
        fs::create_dir_all(dir)?;
        let path = dir.join("memory.json");
        let doc = if path.exists() {
            load(&path)?
        } else {
            Document::default()
        };
        Ok(Self {
            path,
            index_path: dir.join("index.sqlite"),
            doc: Mutex::new(doc),
            index: Mutex::new(()),
            summarize,
            embed,
            folding: StdMutex::new(Vec::new()),
            text_commit: StdMutex::new(()),
        })
    }

    /// The prompt for a new 听写.
    ///
    /// Folds whatever left the window and fetches earlier 应答 first. Both are
    /// awaits; the document is only changed after the summary call returns, so
    /// dropping this future loses nothing.
    pub(crate) async fn view(&self, heard: &str) -> PromptView {
        let (pending, unindexed, epoch, summary) = {
            let doc = self.doc.lock().await;
            (
                doc.pending.clone(),
                doc.unindexed.clone(),
                doc.pending_epoch,
                doc.summary.clone(),
            )
        };
        if !pending.is_empty() {
            self.maintain(pending, epoch, summary).await;
        } else if !unindexed.is_empty() {
            // Summarized already, but a row never reached the index: retry the
            // write alone so retrieval can still find those 应答.
            self.index_replies(&[]).await;
        }
        // Summary and recent are read together after the fold, so the prompt
        // never shows a summary of turns that are still in `recent` (an ack may
        // have landed during the fold).
        let (summary, recent) = {
            let doc = self.doc.lock().await;
            (doc.summary.clone(), doc.turns.clone())
        };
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

    /// Fold whatever left the window: one 摘要, then the index rows.
    ///
    /// Both steps are idempotent, so the background task and a prompt build can
    /// race without duplicating a fold or a row.
    /// Index first, then fold. The index upsert is idempotent, and `pending` is
    /// only cleared once the summary is stored, so a 打断 that drops this work
    /// leaves the turns durable and the next prompt build retries both steps.
    async fn maintain(&self, pending: Vec<FinishedTurn>, epoch: u64, previous: Option<String>) {
        let indexed = self.index_replies(&pending).await;
        self.fold_pending(pending, epoch, previous, indexed).await;
    }

    /// Keep folding after an ack without making the socket wait for a provider.
    ///
    /// The snapshot is the whole `pending` list, not just this ack's evictions:
    /// a fold that is still running when the next ack lands would otherwise
    /// leave the older turns unfolded until the next prompt build.
    fn spawn_maintenance(
        self: &Arc<Self>,
        pending: Vec<FinishedTurn>,
        epoch: u64,
        previous: Option<String>,
    ) {
        if pending.is_empty() {
            return;
        }
        let memory = Arc::clone(self);
        let task = tokio::spawn(async move { memory.maintain(pending, epoch, previous).await });
        let mut folding = self.folding.lock().expect("摘要");
        folding.retain(|task| !task.is_finished());
        folding.push(task);
    }

    /// Stop the background folds. A fold that is already inside a provider call
    /// cannot be interrupted remotely, so its write is dropped by the epoch
    /// guard instead.
    pub(crate) fn abort_maintenance(&self) {
        for task in self.folding.lock().expect("摘要").drain(..) {
            task.abort();
        }
    }

    /// Let the background folds finish when the server stops.
    ///
    /// Bounded: a provider that never answers must not hold shutdown, and the
    /// turns are already durable in `pending`, so the next start folds them
    /// again. Tasks still running when the bound passes are aborted.
    ///
    /// shortcut: a 摘要 that needs longer than [`QUIESCE_BOUND`] is finished by
    /// the next start instead, which is slower but never loses the turns.
    pub(crate) async fn quiesce(&self) {
        let mut tasks: Vec<JoinHandle<()>> = self.folding.lock().expect("摘要").drain(..).collect();
        let deadline = tokio::time::Instant::now() + QUIESCE_BOUND;
        for index in 0..tasks.len() {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            // Await through `&mut` so the handle stays owned and can still be
            // aborted when the bound passes.
            if tokio::time::timeout(left, &mut tasks[index]).await.is_err() {
                tracing::warn!("摘要还没写完，下次启动再折叠");
                for task in tasks.drain(index..) {
                    task.abort();
                }
                return;
            }
        }
    }

    /// Ask for one summary of `pending`, then store it.
    ///
    /// Nothing is mutated before the provider answers. A failure keeps the
    /// previous summary and every pending turn, so the next prompt build retries
    /// them; only the snapshot that is still current may clear `pending` and
    /// write a summary, so an older, slower fold cannot overwrite a newer one.
    async fn fold_pending(
        &self,
        pending: Vec<FinishedTurn>,
        epoch: u64,
        previous: Option<String>,
        indexed: bool,
    ) {
        let persona = self.contents(crate::TextTarget::Persona);
        let profile = self.contents(crate::TextTarget::Profile);
        let folded = (self.summarize)(previous, pending.clone(), persona, profile).await;
        let mut doc = self.doc.lock().await;
        if doc.pending_epoch != epoch {
            return;
        }
        match folded {
            Ok(summary) => {
                doc.summary = Some(summary);
                doc.pending.clear();
                doc.pending_epoch += 1;
                if !indexed {
                    // Summarized but not indexed: keep them for a retry that
                    // only writes rows, so the summary is not folded twice.
                    doc.unindexed.extend(pending);
                }
                if let Err(err) = save(&self.path, &doc) {
                    tracing::error!(%err, "记忆没有写下");
                }
            }
            Err(err) => tracing::error!(%err, "摘要失败，保留已有摘要和待折叠的轮次"),
        }
    }

    /// Write staged 人格 and 档案 when the client reported that 应答 played.
    /// A file the user changed since the turn started is left as they left it.
    pub(crate) fn commit_texts(&self, mut texts: crate::StagedTexts) -> std::io::Result<()> {
        let _guard = self.text_commit.lock().expect("文本");
        let mut errors = Vec::new();
        for target in [crate::TextTarget::Persona, crate::TextTarget::Profile] {
            if let Err(error) = self.commit_one(target, texts.take(target)) {
                errors.push(format!("{}: {error}", target.name()));
            }
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(std::io::Error::other(errors.join("; ")))
        }
    }

    fn commit_one(
        &self,
        target: crate::TextTarget,
        staged: Option<crate::StagedText>,
    ) -> std::io::Result<()> {
        let Some(staged) = staged else {
            return Ok(());
        };
        let path = self.text_path(target);
        let current = match fs::read_to_string(&path) {
            Ok(current) => current,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => String::new(),
            Err(error) => return Err(error),
        };
        if current != staged.origin {
            tracing::info!("落盘前文件已改，保留人的版本");
            return Err(std::io::Error::other(
                "text changed since completion began; retained the current version",
            ));
        }
        let tmp = path.with_extension("text.tmp");
        fs::write(&tmp, staged.body)?;
        fs::rename(tmp, path)
    }

    fn text_path(&self, target: crate::TextTarget) -> PathBuf {
        self.path.with_file_name(target.name())
    }

    /// Store one 应答 the client says it played.
    ///
    /// A file save only, so an ack is durable before the socket reads anything
    /// else. The 摘要 and index for turns that just left the window continue in
    /// the background. `false` means the document was not written.
    pub(crate) async fn append(self: &Arc<Self>, turn: FinishedTurn) -> bool {
        let (written, pending, epoch, previous) = {
            let mut doc = self.doc.lock().await;
            doc.turns.push(turn);
            let fallen = drain_fallen(&mut doc);
            if !fallen.is_empty() {
                doc.pending.extend(fallen);
                doc.pending_epoch += 1;
            }
            let written = match save(&self.path, &doc) {
                Ok(()) => true,
                Err(err) => {
                    tracing::error!(%err, "记忆没有写下");
                    false
                }
            };
            (
                written,
                doc.pending.clone(),
                doc.pending_epoch,
                doc.summary.clone(),
            )
        };
        if written {
            self.spawn_maintenance(pending, epoch, previous);
        }
        written
    }

    /// Write index rows for `fallen` and any turn left over from a failed
    /// attempt. Returns whether every row is now in the index.
    async fn index_replies(&self, fallen: &[FinishedTurn]) -> bool {
        let mut rows: Vec<FinishedTurn> = fallen.to_vec();
        rows.extend(self.doc.lock().await.unindexed.clone());
        if rows.is_empty() {
            return true;
        }
        let complete = match self.upsert(&rows).await {
            Ok(complete) => complete,
            Err(err) => {
                tracing::error!(%err, "索引没有写下");
                return false;
            }
        };
        if !complete {
            return false;
        }
        let mut doc = self.doc.lock().await;
        if !doc.unindexed.is_empty() {
            doc.unindexed.clear();
            if let Err(err) = save(&self.path, &doc) {
                tracing::error!(%err, "记忆没有写下");
            }
        }
        true
    }

    async fn retrieve(&self, heard: &str, recent: &[FinishedTurn]) -> Vec<String> {
        if !self.index_path.exists() {
            let evicted = self.evicted_turns().await;
            if evicted.is_empty() {
                return Vec::new();
            }
            if let Err(err) = self.upsert(&evicted).await {
                tracing::error!(%err, "索引没有重建");
                return Vec::new();
            }
        }
        let vector = match (self.embed)(heard.to_string()).await {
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

    /// Write rows for `fallen`. `false` means at least one 应答 could not be
    /// embedded, so it still needs a retry; the rows that did work are kept.
    async fn upsert(&self, fallen: &[FinishedTurn]) -> Result<bool, String> {
        let mut rows = Vec::new();
        let mut complete = true;
        for turn in fallen {
            match (self.embed)(turn.reply.clone()).await {
                Ok(vector) if !vector.is_empty() => rows.push(IndexedReply {
                    id: reply_id(&turn.reply),
                    reply: turn.reply.clone(),
                    vector,
                }),
                Ok(_) => complete = false,
                Err(err) => {
                    tracing::error!(%err, reply = %turn.reply, "嵌入失败");
                    complete = false;
                }
            }
        }
        if rows.is_empty() {
            return Ok(complete);
        }
        // Only the write needs the index gate: a provider that hangs while
        // embedding must not hold it, or retrieval would wait forever.
        let _gate = self.index.lock().await;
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
        Ok(complete)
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

/// Move turns past the latest 20 out of the window, into the summary and index.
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
    let turns = turns_from(value.get("turns"));
    // A document written before the fold moved out of `append` has no `pending`.
    let pending = turns_from(value.get("pending"));
    let unindexed = turns_from(value.get("unindexed"));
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
        pending,
        // Loaded pending work starts at epoch 0; any fold that captured it uses
        // this value, so an older snapshot cannot claim it.
        pending_epoch: 0,
        unindexed,
        evicted,
    })
}

fn turns_from(value: Option<&serde_json::Value>) -> Vec<FinishedTurn> {
    value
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
        .unwrap_or_default()
}

fn save(path: &Path, doc: &Document) -> std::io::Result<()> {
    let turns: Vec<_> = doc
        .turns
        .iter()
        .map(|turn| json!({"heard": turn.heard, "reply": turn.reply}))
        .collect();
    let pending: Vec<_> = doc
        .pending
        .iter()
        .map(|turn| json!({"heard": turn.heard, "reply": turn.reply}))
        .collect();
    let unindexed: Vec<_> = doc
        .unindexed
        .iter()
        .map(|turn| json!({"heard": turn.heard, "reply": turn.reply}))
        .collect();
    let body = json!({
        "summary": doc.summary,
        "turns": turns,
        "pending": pending,
        "unindexed": unindexed,
        "evicted": doc.evicted,
    });
    let bytes = serde_json::to_vec_pretty(&body)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::InvalidData, err))?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, path)
}
