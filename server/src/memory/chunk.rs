//! Cover a source that no single maintenance request can hold.
//!
//! The original text stays whole in the document. Only the characters already
//! sent in a successful observation request are charged as covered, so a later
//! turn, a restart or a failed request never loses or duplicates acknowledged
//! text.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::{Document, MemorySource};
use crate::context::estimate_tokens;
use crate::{FinishedTurn, SourceState};

/// How much of one source earlier observation requests already carried.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Coverage {
    pub heard: usize,
    pub reply: usize,
}

impl Coverage {
    pub(super) fn of(doc: &Document, id: &str) -> Self {
        doc.coverage.get(id).copied().unwrap_or_default()
    }
}

/// A pending source appears in an ordinary request as an index of this many
/// characters per side; the rest is read through paginated recall.
pub(super) const PENDING_PREVIEW_CHARS: usize = 1_000;
/// A partial fragment below this is left to the next request instead of
/// spending a model call on a sliver.
const MIN_FRAGMENT_TOKENS: usize = 256;

/// One bounded observation request worth of source text.
pub(super) struct Chunk {
    pub(super) source_id: String,
    pub(super) revision: u64,
    /// Coverage this fragment started from; a mismatch discards the result.
    pub(super) covered: Coverage,
    pub(super) value: Value,
    pub(super) heard: usize,
    pub(super) reply: usize,
}

impl Chunk {
    /// Coverage once this fragment is committed.
    pub(super) fn after(&self) -> Coverage {
        Coverage {
            heard: self.covered.heard.saturating_add(self.heard),
            reply: self.covered.reply.saturating_add(self.reply),
        }
    }

    fn complete(&self) -> bool {
        self.value["complete"].as_bool().unwrap_or(false)
    }

    /// The bounded text paired with the envelope for the maintenance model.
    pub(super) fn turn(&self) -> FinishedTurn {
        FinishedTurn {
            heard: self.value["heard"].as_str().unwrap_or_default().to_owned(),
            reply: self.value["reply"].as_str().unwrap_or_default().to_owned(),
        }
    }
}

/// The uncovered tail of `source` as one model input fragment.
///
/// `chars` is shared: the unheard tail first, then the unconfirmed reply. The
/// fragment never repeats a segment's text, so no text is sent twice within a
/// request.
fn fragment(source: &MemorySource, covered: Coverage, chars: usize) -> (Value, usize, usize) {
    let heard_chars = source.heard.chars().count();
    let reply_chars = source.reply.chars().count();
    let heard = heard_chars.saturating_sub(covered.heard).min(chars);
    let reply = reply_chars
        .saturating_sub(covered.reply)
        .min(chars.saturating_sub(heard));
    let heard_text: String = source
        .heard
        .chars()
        .skip(covered.heard)
        .take(heard)
        .collect();
    let reply_text: String = source
        .reply
        .chars()
        .skip(covered.reply)
        .take(reply)
        .collect();
    let complete = covered.heard.saturating_add(heard) >= heard_chars
        && covered.reply.saturating_add(reply) >= reply_chars;
    (
        json!({
            "id": source.id,
            "at_ms": source.at_ms,
            "state": source.state,
            "revision": source.revision,
            "heard": heard_text,
            "reply": reply_text,
            "heard_offset": covered.heard,
            "reply_offset": covered.reply,
            "heard_chars": heard_chars,
            "reply_chars": reply_chars,
            "segments": segment_refs(source, covered.reply, reply),
            "truncated": !complete,
            "complete": complete,
        }),
        heard,
        reply,
    )
}

/// Boundaries of the confirmed reply fragments inside this request. Their text
/// is already in `reply`, so only positions and attribution are repeated.
fn segment_refs(source: &MemorySource, offset: usize, included: usize) -> Vec<Value> {
    let end = offset.saturating_add(included);
    let mut start = 0usize;
    source
        .segments
        .iter()
        .enumerate()
        .filter_map(|(index, segment)| {
            let chars = segment.text.chars().count();
            let segment_end = start.saturating_add(chars);
            let from = offset.max(start);
            let to = end.min(segment_end);
            let value = (from < to).then(|| {
                let mut value = json!({
                    "index": index,
                    "at_ms": segment.at_ms,
                    "offset": start,
                    "text_chars": chars,
                    "included_chars": to - from,
                });
                if let Some(playback_id) = segment.playback_id {
                    value["playback_id"] = json!(playback_id);
                }
                if let Some(jobs) = &segment.jobs {
                    value["jobs"] = json!(jobs);
                }
                value
            });
            start = segment_end;
            value
        })
        .collect()
}

/// Shrink the fragment until its serialized request input fits `budget` and the
/// adapter would dispatch the envelope carrying it. `None` means not even one
/// character fits: no request can make progress on this source.
fn fit(
    source: &MemorySource,
    covered: Coverage,
    budget: usize,
    fits: &dyn Fn(&[Value]) -> bool,
) -> Option<Chunk> {
    let remaining = source
        .heard
        .chars()
        .count()
        .saturating_sub(covered.heard)
        .saturating_add(source.reply.chars().count().saturating_sub(covered.reply));
    let mut chars = remaining.max(1);
    loop {
        let (value, heard, reply) = fragment(source, covered, chars);
        if estimate_tokens(&value.to_string()) <= budget && fits(std::slice::from_ref(&value)) {
            return Some(Chunk {
                source_id: source.id.clone(),
                revision: source.revision,
                covered,
                value,
                heard,
                reply,
            });
        }
        if chars <= 1 {
            return None;
        }
        chars /= 2;
    }
}

/// Pick what one observation request may carry: whole sources while they fit,
/// then at most one partial fragment. A partial fragment is never enough to
/// mark its source observed.
///
/// `fits` is the adapter's own admission test for an envelope carrying the
/// candidate sources, so a fragment never exceeds the request the model budget
/// actually accepts.
pub(super) fn select_batch(
    doc: &Document,
    force: bool,
    current: Option<&str>,
    budget: usize,
    fits: &dyn Fn(&[Value]) -> bool,
) -> Result<Vec<Chunk>, String> {
    let mut chunks = Vec::new();
    let mut used = 0usize;
    for source in &doc.sources {
        if doc.observed.contains(&source.id)
            || Some(source.id.as_str()) == current
            || (!force && source.state == SourceState::InProgress)
        {
            continue;
        }
        let remaining = budget.saturating_sub(used);
        if !chunks.is_empty() && remaining < MIN_FRAGMENT_TOKENS {
            break;
        }
        let Some(chunk) = fit(source, Coverage::of(doc, &source.id), remaining, fits) else {
            if chunks.is_empty() {
                return Err(
                    "a maintenance request cannot fit the configured app input budget; increase URSA_APP_INPUT_TOKENS"
                        .into(),
                );
            }
            break;
        };
        let tokens = estimate_tokens(&chunk.value.to_string());
        if !chunk.complete() {
            chunks.push(chunk);
            break;
        }
        if !chunks.is_empty() && used.saturating_add(tokens) > budget {
            break;
        }
        used = used.saturating_add(tokens);
        chunks.push(chunk);
    }
    Ok(chunks)
}

/// What the ordinary prompt view may show of the stored sources.
pub(super) struct RecentView {
    pub(super) sources: Vec<MemorySource>,
    pub(super) truncated_source_ids: Vec<String>,
}

/// Recent observed sources within `budget`, plus a bounded index of pending
/// sources. The budget belongs to 原话 whose 观察 is already active: a pending
/// backlog spends only what is left, and never carries its whole text into an
/// ordinary request.
pub(super) fn select_recent(doc: &Document, budget: usize) -> RecentView {
    let mut selected: Vec<(usize, MemorySource)> = Vec::new();
    let mut truncated: Vec<(usize, String)> = Vec::new();
    let mut used = 0usize;
    for (position, source) in doc.sources.iter().enumerate().rev() {
        if !doc.observed.contains(&source.id) {
            continue;
        }
        let cost = source.tokens();
        if used.saturating_add(cost) > budget {
            break;
        }
        used = used.saturating_add(cost);
        selected.push((position, source.clone()));
    }
    for (position, source) in doc.sources.iter().enumerate().rev() {
        if doc.observed.contains(&source.id) {
            continue;
        }
        let (preview, partial) = preview(source, Coverage::of(doc, &source.id));
        let preview_cost = preview.tokens();
        // Beyond the visible budget a pending source keeps only its index, so a
        // long backlog cannot inflate the request.
        let (shown, cost, partial) = if used.saturating_add(preview_cost) <= budget {
            (preview, preview_cost, partial)
        } else {
            let mut index = source.clone();
            index.truncate(0, 0);
            let cost = index.index_tokens();
            if used.saturating_add(cost) > budget {
                // Even the index does not fit: the id still names the source so
                // the model knows to read it through recall, but the request
                // stops growing here.
                truncated.push((position, source.id.clone()));
                continue;
            }
            (index, cost, true)
        };
        used = used.saturating_add(cost);
        if partial {
            truncated.push((position, shown.id.clone()));
        }
        selected.push((position, shown));
    }
    selected.sort_by_key(|(position, _)| *position);
    truncated.sort_by_key(|(position, _)| *position);
    RecentView {
        sources: selected.into_iter().map(|(_, source)| source).collect(),
        truncated_source_ids: truncated.into_iter().map(|(_, id)| id).collect(),
    }
}

/// The part of a pending source the ordinary view may carry: the text after
/// what an activated 观察 already covered, bounded per side. The stored 原话
/// stays whole and `recall` reads the rest by character offset.
fn preview(source: &MemorySource, covered: Coverage) -> (MemorySource, bool) {
    let heard_chars = source.heard.chars().count();
    let reply_chars = source.reply.chars().count();
    let heard_from = covered.heard.min(heard_chars);
    let reply_from = covered.reply.min(reply_chars);
    let mut preview = source.clone();
    preview.heard = source
        .heard
        .chars()
        .skip(heard_from)
        .take(PENDING_PREVIEW_CHARS)
        .collect();
    preview.reply = source
        .reply
        .chars()
        .skip(reply_from)
        .take(PENDING_PREVIEW_CHARS)
        .collect();
    trim_segments(&mut preview, reply_from);
    let partial = heard_from > 0
        || reply_from > 0
        || heard_chars - heard_from > PENDING_PREVIEW_CHARS
        || reply_chars - reply_from > PENDING_PREVIEW_CHARS;
    (preview, partial)
}

/// Keep only the segment text inside the shown part of the reply, so the copy
/// never claims text the view does not show.
fn trim_segments(source: &mut MemorySource, skip: usize) {
    let end = skip.saturating_add(PENDING_PREVIEW_CHARS);
    let mut start = 0usize;
    for segment in &mut source.segments {
        let chars = segment.text.chars().count();
        let segment_end = start.saturating_add(chars);
        let from = skip.max(start);
        let to = end.min(segment_end);
        segment.text = if from < to {
            segment
                .text
                .chars()
                .skip(from - start)
                .take(to - from)
                .collect()
        } else {
            String::new()
        };
        start = segment_end;
    }
    source.segments.retain(|segment| !segment.text.is_empty());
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
