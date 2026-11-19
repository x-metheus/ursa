use std::{collections::HashMap, fs::File, io, sync::Arc};

use rig::{
    DynModel,
    completion::ToolAnnotations,
    embeddings::Embedding,
    operation,
    tool::{Tool, ToolContext},
    vector_store::{
        VectorStoreIndex,
        in_memory_store::{InMemoryVectorIndex, InMemoryVectorStore},
        request::VectorSearchRequest,
    },
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::sync::Mutex;

use super::{
    AgentError,
    conversations::{Original, Sessions, SourceRef, searchable_text, text_chunks},
};

const CHUNK_BYTES: usize = 4096;
const BATCH_SIZE: usize = 16;
const MAX_HITS: usize = 5;
const MIN_SIMILARITY: f64 = 0.35;

#[derive(Debug)]
pub struct RecallResult {
    pub indexed_sources: usize,
    pub hits: Vec<Original>,
}

struct Vectors {
    fingerprint: blake3::Hash,
    chunks: Vec<Embedding>,
}

/// Rebuilds the searchable view from live Rig entries. Only vectors and their
/// source identities are cached. The originals are resolved in the read snapshot.
#[derive(Clone)]
pub(super) struct Recall {
    sessions: Sessions,
    model: DynModel<operation::Embedding>,
    vectors: Arc<Mutex<HashMap<SourceRef, Vectors>>>,
}

impl Recall {
    pub(super) fn new(sessions: Sessions, model: DynModel<operation::Embedding>) -> Self {
        Self {
            sessions,
            model,
            vectors: Default::default(),
        }
    }

    pub(super) async fn search(
        &self,
        query: &str,
        exclude: Option<&SourceRef>,
    ) -> Result<(File, RecallResult), AgentError> {
        let query = query.trim();
        if query.is_empty() || query.len() > CHUNK_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Recall queries must contain 1–4096 UTF-8 bytes",
            )
            .into());
        }
        let mut vectors = self.vectors.lock().await;
        let sessions = self.sessions.clone();
        let (visibility, snapshot) = tokio::task::spawn_blocking(move || {
            let visibility = sessions.lock_visibility(true)?;
            let mut originals = Vec::new();
            for conversation in sessions.conversations()? {
                if sessions.pending_deletion(&conversation)?.is_none() {
                    originals.extend(sessions.history(&conversation)?);
                }
            }
            Ok::<_, AgentError>((visibility, originals))
        })
        .await??;
        let mut originals = HashMap::new();
        let mut missing = Vec::new();
        for original in snapshot {
            let text = searchable_text(&original.message);
            if text.trim().is_empty() {
                continue;
            }
            let fingerprint = blake3::hash(text.as_bytes());
            if !vectors
                .get(&original.source)
                .is_some_and(|saved| saved.fingerprint == fingerprint)
            {
                missing.push((original.source.clone(), fingerprint, text));
            }
            originals.insert(original.source.clone(), original);
        }
        vectors.retain(|source, _| originals.contains_key(source));
        for (source, _, _) in &missing {
            vectors.remove(source);
        }
        let pending = missing
            .iter()
            .flat_map(|(source, fingerprint, text)| {
                text_chunks(text, CHUNK_BYTES).map(move |chunk| (source, *fingerprint, chunk))
            })
            .collect::<Vec<_>>();
        let mut fresh = HashMap::<SourceRef, Vectors>::new();
        for batch in pending.chunks(BATCH_SIZE) {
            let response = self
                .model
                .call(
                    batch
                        .iter()
                        .map(|(_, _, text)| (*text).to_owned())
                        .collect::<Vec<_>>(),
                )
                .await?;
            if response.embeddings.len() != batch.len()
                || response.embeddings.iter().any(|item| item.vec.is_empty())
            {
                return Err(io::Error::other(
                    "embedding provider returned incomplete source vectors",
                )
                .into());
            }
            for ((source, fingerprint, _), item) in batch.iter().zip(response.embeddings) {
                fresh
                    .entry((*source).clone())
                    .or_insert_with(|| Vectors {
                        fingerprint: *fingerprint,
                        chunks: Vec::new(),
                    })
                    .chunks
                    .push(Embedding {
                        document: String::new(),
                        vec: item.vec,
                    });
            }
        }
        vectors.extend(fresh);
        if vectors.is_empty() {
            return Ok((
                visibility,
                RecallResult {
                    indexed_sources: 0,
                    hits: Vec::new(),
                },
            ));
        }
        let store = InMemoryVectorStore::from_documents_with_ids(vectors.iter().map(
            |(source, embedding)| {
                (
                    format!("{}/{}", source.conversation, source.message_id),
                    source,
                    embedding.chunks.clone(),
                )
            },
        ));
        let index = InMemoryVectorIndex::new(self.model.clone(), store);
        let request = VectorSearchRequest::builder()
            .query(query)
            .samples((MAX_HITS + usize::from(exclude.is_some())) as u64)
            .threshold(MIN_SIMILARITY)
            .build();
        let hits = index
            .top_n::<SourceRef>(request)
            .await?
            .into_iter()
            .filter(|hit| Some(&hit.document) != exclude)
            .filter_map(|hit| originals.remove(&hit.document))
            .take(MAX_HITS)
            .collect();
        Ok((
            visibility,
            RecallResult {
                indexed_sources: index.len(),
                hits,
            },
        ))
    }
}

#[derive(Deserialize, Serialize, rig::ContextValue)]
#[context(key = "ursa.recall_request_source")]
pub(super) struct RecallRequestSource(pub(super) SourceRef);

#[derive(Deserialize)]
pub(super) struct RecallArgs {
    query: String,
}

impl Tool for Recall {
    const NAME: &'static str = "recall";
    type Args = RecallArgs;
    type Output = Value;
    type Error = io::Error;

    fn description(&self) -> String {
        "Find relevant original messages in this user's current and earlier conversations. Search by meaning and cite the returned conversation and message IDs when needed.".into()
    }

    fn parameters(&self) -> Value {
        json!({"type":"object", "properties":{"query":{"type":"string"}}, "required":["query"], "additionalProperties":false})
    }

    fn annotations(&self) -> ToolAnnotations {
        ToolAnnotations {
            read_only_hint: Some(true),
            ..ToolAnnotations::default()
        }
    }

    async fn call(&self, context: &mut ToolContext, args: Self::Args) -> io::Result<Self::Output> {
        let source = context
            .get::<RecallRequestSource>()
            .map_err(io::Error::other)?;
        let (_visibility, result) = self
            .search(&args.query, source.as_ref().map(|source| &source.0))
            .await
            .map_err(|error| {
                tracing::warn!(%error, "Recall failed");
                io::Error::other("Recall is unavailable")
            })?;
        let hits: Vec<_> = result
            .hits
            .iter()
            .map(|hit| {
                let original = searchable_text(&hit.message);
                let end = original.floor_char_boundary(CHUNK_BYTES);
                json!({"source": hit.source, "text": &original[..end], "truncated": end != original.len()})
            })
            .collect();
        Ok(json!({"hits": hits}))
    }
}
