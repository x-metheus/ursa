//! The 观察 batch protocol: generation and activation are two commits.
//!
//! A prepared batch records exactly what one 观察 request carried — each source
//! identity, the revision it was read at, the covered character offsets it
//! extends, and the 遗忘代次 it was generated under — together with the 观察 the
//! model returned. Generation alone never marks 原话 covered. [`activate`] is
//! the one commit that appends the 观察, advances the contiguous covered prefix
//! and clears the candidate; it discards a candidate that no longer starts
//! where coverage is, so 原话 that changed in between stays pending instead of
//! being skipped.

use std::collections::HashSet;

use serde::{Deserialize, Serialize};

use super::chunk::{Chunk, Coverage};
use super::{
    Document, ExtractedObservation, MemoryStore, TextCommit, TextTarget, apply_entries,
    check_entries, commit, read_text, recover_profile,
};
use crate::TEXT_CHAR_LIMIT;

/// A 观察 result that is durable but not yet part of the active log.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparedBatch {
    /// The 遗忘代次 (document generation) the batch was generated under. A 遗忘
    /// that lands later invalidates it: the text it saw is already gone.
    epoch: u64,
    /// The 原话 ranges the request carried, in document order.
    ranges: Vec<PreparedRange>,
    /// What the 观察 model returned, exactly as activation must append it.
    observations: Vec<ExtractedObservation>,
    /// A 档案 replacement the same request produced, with the 档案 text it was
    /// generated against: activation applies it only while 档案 is unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    profile: Option<PreparedProfile>,
}

/// One source's part of a prepared batch.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PreparedRange {
    source_id: String,
    /// The source revision the fragment was read at.
    revision: u64,
    /// Coverage the fragment starts at and the coverage it establishes.
    before: Coverage,
    after: Coverage,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PreparedProfile {
    origin: String,
    body: String,
}

/// Covered sources one request carried, which its entries may cite besides
/// sources an active 观察 already names.
fn supplied_ids(doc: &Document, ranges: &[PreparedRange]) -> HashSet<String> {
    ranges
        .iter()
        .map(|range| range.source_id.clone())
        .chain(
            doc.observations
                .iter()
                .flat_map(|observation| observation.source_ids.iter().cloned()),
        )
        .collect()
}

impl PreparedBatch {
    /// Record one 观察 result against the text it was generated from. What the
    /// reply must satisfy on its own is checked here, so an invalid reply never
    /// becomes a durable candidate.
    fn new(
        doc: &Document,
        chunks: &[Chunk],
        extraction: super::Extraction,
        profile: &str,
    ) -> Result<Self, String> {
        if let Some(body) = &extraction.profile
            && body.chars().count() > TEXT_CHAR_LIMIT
        {
            return Err("extracted profile exceeds text limit".into());
        }
        let ranges: Vec<_> = chunks
            .iter()
            .map(|chunk| PreparedRange {
                source_id: chunk.source_id.clone(),
                revision: chunk.revision,
                before: chunk.covered,
                after: chunk.after(),
            })
            .collect();
        check_entries(doc, &supplied_ids(doc, &ranges), &extraction.observations)?;
        Ok(Self {
            epoch: doc.generation,
            ranges,
            observations: extraction.observations,
            profile: extraction.profile.map(|body| PreparedProfile {
                origin: profile.to_owned(),
                body,
            }),
        })
    }

    /// The document after activation, or why this candidate must be discarded.
    fn apply(self, memory: &MemoryStore, doc: &Document) -> Result<Document, String> {
        if doc.generation != self.epoch {
            return Err("the 遗忘代次 changed after the batch was prepared".into());
        }
        let mut next = doc.clone();
        for range in &self.ranges {
            let Some(source) = next.sources.iter().find(|s| s.id == range.source_id) else {
                return Err("a prepared source was removed".into());
            };
            // Only a fragment that still starts exactly where coverage is now
            // can advance the covered prefix; an append, a finish or a covered
            // change would leave a gap this candidate never saw.
            if source.revision != range.revision
                || Coverage::of(doc, &range.source_id) != range.before
            {
                return Err("a prepared source changed after the batch was prepared".into());
            }
            if range.after.heard > source.heard.chars().count()
                || range.after.reply > source.reply.chars().count()
            {
                return Err("prepared coverage exceeds its source text".into());
            }
        }
        let supplied_ids = supplied_ids(doc, &self.ranges);
        check_entries(doc, &supplied_ids, &self.observations)?;
        apply_entries(doc, &mut next, self.observations, &supplied_ids, false)?;
        for range in &self.ranges {
            let Some(source) = next.sources.iter().find(|s| s.id == range.source_id) else {
                return Err("a prepared source was removed".into());
            };
            if range.after.heard >= source.heard.chars().count()
                && range.after.reply >= source.reply.chars().count()
            {
                next.coverage.remove(&range.source_id);
                next.observed.insert(range.source_id.clone());
            } else {
                next.coverage.insert(range.source_id.clone(), range.after);
            }
        }
        if let Some(profile) = self.profile {
            let current = read_text(&memory.text_path(TextTarget::Profile))
                .map_err(|error| error.to_string())?;
            // 档案 changed while the batch was pending: keep the current text
            // and drop the replacement instead of overwriting an edit.
            if current == profile.origin {
                next.profile_commit = Some(TextCommit {
                    origin: profile.origin,
                    body: profile.body,
                });
                next.profile_sources
                    .extend(self.ranges.iter().map(|range| range.source_id.clone()));
            }
        }
        next.prepared = None;
        Ok(next)
    }
}

/// Persist one 观察 result as a candidate, without claiming any coverage.
///
/// Returns `false` when the 遗忘代次 it was generated under no longer holds: a
/// 遗忘 landed while the model ran, so its result describes text that is gone.
pub(super) async fn prepare(
    memory: &MemoryStore,
    epoch: u64,
    chunks: &[Chunk],
    extraction: super::Extraction,
    profile: &str,
) -> Result<bool, String> {
    let mut doc = memory.doc.lock().await;
    if doc.generation != epoch {
        return Ok(false);
    }
    let candidate = PreparedBatch::new(&doc, chunks, extraction, profile)?;
    let mut next = doc.clone();
    next.prepared = Some(candidate);
    commit(&memory.store, &mut doc, next).map_err(|error| {
        format!(
            "memory persistence failed: {error}; the 观察 batch was not prepared and no 原话 was marked covered"
        )
    })?;
    Ok(true)
}

/// What one activation attempt did to the prepared batch.
pub(super) enum Activation {
    /// The candidate became the active log.
    Activated,
    /// Nothing became active: either no candidate is prepared or it is not due
    /// yet and stays durable for a later pass.
    Waiting,
    /// The candidate no longer matched its 原话 and was discarded.
    Discarded,
}

/// Activate the prepared 观察 batch once `due`, if it still matches its
/// sources.
///
/// A candidate that no longer starts where coverage is now is discarded in its
/// own commit instead: nothing is activated and no coverage moves, so the 原话
/// it would have seen stays pending for the next attempt. Its 观察 cites every
/// source of the batch at once, so a batch with one changed range is replaced
/// as a whole rather than half-applied.
pub(super) async fn activate(memory: &MemoryStore, due: bool) -> Result<Activation, String> {
    let mut doc = memory.doc.lock().await;
    let Some(candidate) = doc.prepared.clone().filter(|_| due) else {
        return Ok(Activation::Waiting);
    };
    let _guard = memory.text_commit.lock().expect("memory text");
    let next = match candidate.apply(memory, &doc) {
        Ok(next) => next,
        Err(reason) => {
            tracing::info!(%reason, "prepared 观察 batch discarded; its 原话 stays pending");
            let mut discard = doc.clone();
            discard.prepared = None;
            commit(&memory.store, &mut doc, discard).map_err(|error| {
                format!(
                    "memory persistence failed: {error}; the discarded 观察 batch is still prepared and no 原话 was marked covered"
                )
            })?;
            return Ok(Activation::Discarded);
        }
    };
    commit(&memory.store, &mut doc, next).map_err(|error| {
        format!(
            "memory persistence failed: {error}; the 观察 batch is still prepared and no 原话 was marked covered"
        )
    })?;
    recover_profile(&memory.store, &mut doc).map_err(|error| error.to_string())?;
    Ok(Activation::Activated)
}

/// Validate a stored candidate against the text it claims to cover, so a
/// damaged file is refused instead of activated.
pub(super) fn validate(doc: &Document) -> bool {
    doc.prepared.as_ref().is_none_or(|prepared| {
        prepared.ranges.iter().all(|range| {
            doc.sources.iter().any(|source| {
                source.id == range.source_id
                    && range.before.heard <= range.after.heard
                    && range.before.reply <= range.after.reply
                    && range.after.heard <= source.heard.chars().count()
                    && range.after.reply <= source.reply.chars().count()
            })
        })
    })
}
