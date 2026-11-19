//! Local candidate retrieval. The caller owns the conversation records and
//! must check each candidate against the current record before returning text.

use std::{collections::HashMap, sync::Arc};

use rig::{
    DynModel, Embed,
    embeddings::{EmbedError, EmbeddingsBuilder, TextEmbedder},
    fastembed::{Fastembed, FastembedModel},
    operation::Embedding,
    vector_store::{VectorSearchRequest, VectorStoreIndex, in_memory_store::InMemoryVectorIndex},
};
use tokio::sync::Mutex;

const CHUNK_CHARS: usize = 384;
const QUERY_INSTRUCTION: &str = "为这个句子生成表示以用于检索相关文章：";

/// A live source and its revision from the caller's conversation store.
pub struct Source {
    pub id: String,
    pub revision: u64,
    pub text: String,
}

impl Embed for Source {
    fn embed(&self, embedder: &mut TextEmbedder) -> Result<(), EmbedError> {
        let mut chunk = String::new();
        for (index, character) in self.text.chars().enumerate() {
            if index > 0 && index % CHUNK_CHARS == 0 {
                embedder.embed(std::mem::take(&mut chunk));
            }
            chunk.push(character);
        }
        if !chunk.is_empty() {
            embedder.embed(chunk);
        }
        Ok(())
    }
}

/// A ranked source identifier. Even a high score requires checking the original.
pub struct Candidate {
    pub id: String,
    pub revision: u64,
}

/// One local index per conversation store. Within an epoch, source IDs are
/// stable and revisions increase when their text changes. Removing any source
/// requires advancing the epoch so the next search can rebuild the index.
/// Model initialization and inference run off the async executor.
#[derive(Default)]
pub struct SemanticRecall {
    state: Arc<Mutex<Option<Index>>>,
}

impl SemanticRecall {
    /// Search a snapshot of the currently readable sources. An excluded source
    /// (such as the current user prompt) remains available to later searches.
    pub async fn search(
        &self,
        epoch: u64,
        sources: Vec<Source>,
        query: String,
        exclude: Option<String>,
        limit: u64,
    ) -> Result<Vec<Candidate>, String> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let mut state = Arc::clone(&self.state).lock_owned().await;
        if sources.is_empty() {
            if let Some(index) = state.as_mut() {
                index.advance_epoch(epoch)?;
            }
            return Ok(Vec::new());
        }
        let runtime = tokio::runtime::Handle::current();
        tokio::task::spawn_blocking(move || {
            runtime.block_on(async move {
                let index = match state.as_mut() {
                    Some(index) => index,
                    None => state.insert(Index::load(epoch)?),
                };
                index.search(epoch, sources, query, exclude, limit).await
            })
        })
        .await
        .map_err(|error| error.to_string())?
    }
}

struct Index {
    epoch: u64,
    model: DynModel<Embedding>,
    vectors: InMemoryVectorIndex<u64>,
}

impl Index {
    fn load(epoch: u64) -> Result<Self, String> {
        let kind = FastembedModel::BGESmallZHV15;
        let model = Fastembed::load(&kind)
            .and_then(|transport| transport.embedding(&kind, None))
            .map_err(|error| error.to_string())?
            .erase();
        Ok(Self {
            epoch,
            vectors: InMemoryVectorIndex::new(model.clone(), Default::default()),
            model,
        })
    }

    fn advance_epoch(&mut self, epoch: u64) -> Result<(), String> {
        if epoch < self.epoch {
            return Err("semantic recall snapshot is stale".into());
        }
        if epoch > self.epoch {
            self.epoch = epoch;
            self.vectors.store = Default::default();
        }
        Ok(())
    }

    async fn search(
        &mut self,
        epoch: u64,
        sources: Vec<Source>,
        query: String,
        exclude: Option<String>,
        limit: u64,
    ) -> Result<Vec<Candidate>, String> {
        self.advance_epoch(epoch)?;
        let versions: HashMap<_, _> = self
            .vectors
            .iter()
            .map(|(id, (revision, _))| (id.as_str(), *revision))
            .collect();
        let changes = sources.into_iter().filter(|source| {
            versions
                .get(source.id.as_str())
                .is_none_or(|revision| *revision < source.revision)
                && !source.text.trim().is_empty()
        });
        let indexed = EmbeddingsBuilder::new(self.model.clone())
            .documents(changes)
            .map_err(|error| error.to_string())?
            .build()
            .await
            .map_err(|error| error.to_string())?;
        self.vectors
            .store
            .add_documents_with_ids(indexed.into_iter().map(|(source, mut embeddings)| {
                for embedding in &mut embeddings {
                    // Retain the vector and revision, never an extra copy of the text.
                    embedding.document = String::new();
                }
                (source.id, source.revision, embeddings)
            }));
        if self.vectors.is_empty() {
            return Ok(Vec::new());
        }
        let request = VectorSearchRequest::builder()
            .query(format!("{QUERY_INSTRUCTION}{query}"))
            .samples(limit.saturating_add(u64::from(exclude.is_some())))
            .build();
        let ranked = self
            .vectors
            .top_n::<u64>(request)
            .await
            .map_err(|error| error.to_string())?;
        Ok(ranked
            .into_iter()
            .filter(|result| exclude.as_deref() != Some(result.id.as_str()))
            .take(limit as usize)
            .map(|result| Candidate {
                id: result.id,
                revision: result.document,
            })
            .collect())
    }
}
