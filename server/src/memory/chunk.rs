//! Per-source observation coverage.
//!
//! The original text stays whole in the document. Only the characters already
//! sent in a successful observation request are charged as covered, so a later
//! turn, a restart or a failed request never loses or duplicates acknowledged
//! text. The current text log keeps its own block/ranges authority.

use serde::{Deserialize, Serialize};

use super::Document;

/// How much of one source earlier observation requests already carried.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Coverage {
    pub heard: usize,
    pub reply: usize,
}

/// Validate stored progress against the text it claims to cover.
pub(super) fn validate(doc: &Document) -> bool {
    doc.coverage.iter().all(|(id, covered)| {
        !doc.observed.contains(id)
            && doc.sources.iter().any(|source| {
                source.id == *id
                    && covered.heard <= source.heard.chars().count()
                    && covered.reply <= source.reply.chars().count()
            })
    })
}
