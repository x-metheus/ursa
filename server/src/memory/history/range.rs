use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::window::{CoveredMessage, HistoryBoundary, HistoryWindow, PartialPart};
use crate::context::estimate_tokens;

/// A character range in the deterministic payload of one original part.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistoryFragment {
    pub message_id: String,
    pub revision: u64,
    pub part_index: usize,
    pub char_start: usize,
    pub char_end: usize,
    /// `text` is literal; `json` is a fragment of a deterministic JSON value.
    pub encoding: String,
    pub payload: String,
    /// Original message metadata without its parts or payload.
    pub message: Value,
    /// Original part metadata without its payload, including tool pair references.
    pub part: Value,
}

impl HistoryFragment {
    /// Encode the original part using the same character coordinate space as range reads.
    pub fn payload(part: &Value) -> Result<(String, &'static str), String> {
        let (payload, encoding, _) = payload_codec(part)?;
        Ok((payload, encoding))
    }
}

/// Opaque progress for a single message; it cannot activate global coverage.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistoryRangeCursor {
    pub(crate) epoch: u64,
    pub(crate) message_id: String,
    pub(crate) covered: Option<CoveredMessage>,
}

/// A bounded serialized input and the progress represented by exactly that input.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistoryRangePage {
    fragments: Vec<HistoryFragment>,
    #[serde(default)]
    dependencies: Vec<Value>,
    input: String,
    input_tokens: usize,
    end: bool,
    candidate: Option<HistoryBoundary>,
    next: Option<HistoryRangeCursor>,
}
impl HistoryRangePage {
    pub(crate) fn set_has_more(&mut self) {
        self.end = false;
    }

    /// Join contiguous pages without repeating their source payloads.
    pub(crate) fn append_page(&mut self, next: Self, budget: usize) -> Result<bool, String> {
        let mut fragments = self.fragments.clone();
        fragments.extend(next.fragments);
        let mut dependencies = self.dependencies.clone();
        dependencies.extend(next.dependencies);
        let input = encode_input(&fragments, &dependencies)?;
        let input_tokens = estimate_tokens(&input);
        if input_tokens > budget {
            return Ok(false);
        }
        self.fragments = fragments;
        self.dependencies = dependencies;
        self.input = input;
        self.input_tokens = input_tokens;
        self.end = next.end;
        self.candidate = next.candidate;
        Ok(true)
    }
    pub fn fragments(&self) -> &[HistoryFragment] {
        &self.fragments
    }
    pub fn input(&self) -> &str {
        &self.input
    }
    pub fn input_tokens(&self) -> usize {
        self.input_tokens
    }
    pub fn is_end(&self) -> bool {
        self.end
    }
    pub fn candidate_boundary(&self) -> Option<&HistoryBoundary> {
        self.candidate.as_ref()
    }
    pub fn next_progress(&self) -> Option<&HistoryRangeCursor> {
        self.next.as_ref()
    }
}

fn encode_input(fragments: &[HistoryFragment], dependencies: &[Value]) -> Result<String, String> {
    let mut input = dependencies
        .iter()
        .map(|message| json!({"dependency": message}))
        .collect::<Vec<_>>();
    for fragment in fragments {
        input.push(serde_json::to_value(fragment).map_err(|e| e.to_string())?);
    }
    serde_json::to_string(&input).map_err(|e| e.to_string())
}

// This codec is the shared definition for future storage range reads. Metadata
// remains separate, so a JSON or base64 fragment is never a complete value.
pub(crate) fn payload_codec(part: &Value) -> Result<(String, &'static str, Value), String> {
    let mut meta = part.as_object().cloned().ok_or("invalid history part")?;
    // Legacy Job prefixes attribute old playback; they are generated text,
    // not additional heard words or range metadata for the model.
    meta.remove("result_prefixes");
    let (key, encoding) = if meta.contains_key("text") {
        ("text", "text")
    } else if meta.get("type").and_then(Value::as_str) == Some("tool_call") {
        ("arguments", "json")
    } else if meta.get("type").and_then(Value::as_str) == Some("tool_result") {
        ("outcome", "json")
    } else {
        return Err("invalid history part payload".into());
    };
    let value = meta.remove(key).ok_or("missing history part payload")?;
    let payload = if encoding == "text" {
        value.as_str().ok_or("invalid history text")?.to_owned()
    } else {
        serde_json::to_string(&value).map_err(|e| e.to_string())?
    };
    Ok((payload, encoding, Value::Object(meta)))
}
pub(super) fn fingerprint(part: &Value) -> Result<String, String> {
    // Result tool is additive metadata; preserve fingerprints issued before it existed.
    let mut stable_part = part.clone();
    if stable_part.get("type").and_then(Value::as_str) == Some("tool_result")
        && let Some(object) = stable_part.as_object_mut()
    {
        object.remove("tool");
    }
    let original: super::Part = serde_json::from_value(stable_part).map_err(|e| e.to_string())?;
    Ok(
        blake3::hash(&serde_json::to_vec(&original).map_err(|e| e.to_string())?)
            .to_hex()
            .to_string(),
    )
}
fn prefix_hash(meta: &Value, encoding: &str, prefix: &str) -> String {
    blake3::hash(json!([meta, encoding, prefix]).to_string().as_bytes())
        .to_hex()
        .to_string()
}
pub(super) fn validate_partial(
    part: &Value,
    complete: usize,
    partial: &PartialPart,
) -> Result<(), String> {
    let (payload, encoding, meta) = payload_codec(part)?;
    let prefix: String = payload.chars().take(partial.chars).collect();
    let mut legacy_meta = meta.clone();
    if legacy_meta.get("type").and_then(Value::as_str) == Some("tool_result")
        && let Some(object) = legacy_meta.as_object_mut()
    {
        object.remove("tool");
    }
    if partial.part != complete
        || prefix.chars().count() != partial.chars
        || (prefix_hash(&meta, encoding, &prefix) != partial.prefix_hash
            && prefix_hash(&legacy_meta, encoding, &prefix) != partial.prefix_hash)
    {
        return Err("message history covered prefix changed".into());
    }
    Ok(())
}

impl HistoryWindow {
    /// Slice an incremental window from its original coverage, never its end boundary.
    pub fn range_page(&self, max_tokens: usize) -> Result<HistoryRangePage, String> {
        let boundary = self
            .coverage_start
            .clone()
            .ok_or("range requires incremental window coverage")?;
        self.slice(boundary, None, max_tokens)
    }

    /// Slice one message from a full incremental window, with independent progress.
    pub fn message_range_page(
        &self,
        message_id: &str,
        after: Option<HistoryRangeCursor>,
        max_tokens: usize,
    ) -> Result<HistoryRangePage, String> {
        let start = self
            .coverage_start
            .as_ref()
            .ok_or("range requires incremental window coverage")?;
        let mut boundary = HistoryBoundary {
            epoch: start.epoch,
            covered: Default::default(),
        };
        if let Some(cursor) = after {
            if cursor.epoch != start.epoch || cursor.message_id != message_id {
                return Err("message range cursor is stale or targets another message".into());
            }
            if let Some(covered) = cursor.covered {
                boundary.covered.insert(message_id.to_owned(), covered);
            }
        }
        self.slice(boundary, Some(message_id), max_tokens)
    }

    fn slice(
        &self,
        mut boundary: HistoryBoundary,
        target: Option<&str>,
        budget: usize,
    ) -> Result<HistoryRangePage, String> {
        let mut fragments = Vec::new();
        let dependencies = if target.is_none() {
            self.pairing.clone()
        } else {
            Vec::new()
        };
        let mut stopped = false;
        let mut found = false;
        'messages: for message in &self.messages {
            let id = message["id"].as_str().ok_or("invalid history message id")?;
            if target.is_some_and(|target| target != id) {
                continue;
            }
            found = true;
            let revision = message["revision"]
                .as_u64()
                .ok_or("invalid history revision")?;
            let base = message
                .get("part_start")
                .and_then(Value::as_u64)
                .unwrap_or(0) as usize;
            if target.is_some() && base != 0 {
                return Err("single message range requires a full window".into());
            }
            let parts = message["parts"].as_array().ok_or("invalid history parts")?;
            let mut metadata = message
                .as_object()
                .ok_or("invalid history message")?
                .clone();
            metadata.remove("parts");
            metadata.remove("part_start");
            metadata.remove("char_start");
            let entry = boundary
                .covered
                .entry(id.to_owned())
                .or_insert_with(|| CoveredMessage {
                    revision,
                    parts: Vec::new(),
                    partial: None,
                });
            if revision < entry.revision {
                return Err("message history revision regressed".into());
            }
            for (offset, part) in parts.iter().enumerate() {
                let index = base + offset;
                if index < entry.parts.len() {
                    if entry.parts[index] != fingerprint(part)? {
                        return Err("message history covered prefix changed".into());
                    }
                    continue;
                }
                if index != entry.parts.len() {
                    return Err("message history range has a gap".into());
                }
                if let Some(partial) = &entry.partial {
                    validate_partial(part, entry.parts.len(), partial)?;
                }
                let (payload, encoding, part_meta) = payload_codec(part)?;
                let chars: Vec<char> = payload.chars().collect();
                let start = entry.partial.as_ref().map_or(0, |p| p.chars);
                // Tokenizing the whole accumulated input for every binary-search
                // step made a large tool result cost minutes. The input around
                // the candidate is fixed, so count it once and add the candidate
                // payload estimate; the chosen boundary is verified exactly
                // below and shrunk if the estimate was optimistic.
                let base_tokens = estimate_tokens(&encode_input(&fragments, &dependencies)?);
                let frame_tokens = {
                    let frame = HistoryFragment {
                        message_id: id.into(),
                        revision,
                        part_index: index,
                        char_start: start,
                        char_end: start,
                        encoding: encoding.into(),
                        payload: String::new(),
                        message: Value::Object(metadata.clone()),
                        part: part_meta.clone(),
                    };
                    estimate_tokens(&encode_input(std::slice::from_ref(&frame), &[])?)
                };
                // The concatenated input differs from base + frame only by the
                // JSON separators around the candidate. Measure that constant
                // once so the fast estimate stays exact enough to need only a
                // tiny verification window.
                let correction = {
                    let frame = HistoryFragment {
                        message_id: id.into(),
                        revision,
                        part_index: index,
                        char_start: start,
                        char_end: start,
                        encoding: encoding.into(),
                        payload: String::new(),
                        message: Value::Object(metadata.clone()),
                        part: part_meta.clone(),
                    };
                    let mut with_empty = fragments.clone();
                    with_empty.push(frame);
                    estimate_tokens(&encode_input(&with_empty, &dependencies)?) as i64
                        - base_tokens as i64
                        - frame_tokens as i64
                };
                let mut low = start;
                let mut high = chars.len();
                let fits_at = |mid: usize| -> Result<bool, String> {
                    let payload = chars[start..mid].iter().collect::<String>();
                    let encoded = serde_json::to_string(&payload).map_err(|e| e.to_string())?;
                    Ok((base_tokens as i64
                        + frame_tokens as i64
                        + correction
                        + estimate_tokens(&encoded) as i64)
                        <= budget as i64)
                };
                // Gallop out from a small window before bisecting. The fitting
                // boundary is bounded by the budget, so probing the midpoint of
                // the whole remaining part tokenizes the entire payload to
                // reject a fragment that was never going to fit; one page of a
                // large stored part then cost hundreds of milliseconds. Doubling
                // keeps every probe near the answer and brackets the same
                // boundary that full-range bisection converges to.
                let mut step = 64usize;
                let mut probe = (start + step).min(chars.len());
                while probe < chars.len() {
                    if fits_at(probe)? {
                        low = probe;
                        step = step.saturating_mul(2);
                        probe = low.saturating_add(step).min(chars.len());
                    } else {
                        high = probe;
                        break;
                    }
                }
                if probe == chars.len() && fits_at(probe)? {
                    low = probe;
                    high = probe;
                }
                while low < high {
                    let mid = low + (high - low).div_ceil(2);
                    if fits_at(mid)? {
                        low = mid;
                    } else {
                        high = mid - 1;
                    }
                }
                let fits_exact = |fragments: &mut Vec<HistoryFragment>,
                                  mid: usize|
                 -> Result<bool, String> {
                    let fragment = HistoryFragment {
                        message_id: id.into(),
                        revision,
                        part_index: index,
                        char_start: start,
                        char_end: mid,
                        encoding: encoding.into(),
                        payload: chars[start..mid].iter().collect(),
                        message: Value::Object(metadata.clone()),
                        part: part_meta.clone(),
                    };
                    fragments.push(fragment);
                    let fits = estimate_tokens(&encode_input(fragments, &dependencies)?) <= budget;
                    fragments.pop();
                    Ok(fits)
                };
                // Verify the chosen boundary exactly. The corrected estimate is
                // normally exact; when it was optimistic the exact fit is found
                // by bisection. Walking back one character at a time re-encoded
                // the whole fragment per step, and the chunked estimate can be
                // optimistic by hundreds of characters on a large part.
                if low > start && !fits_exact(&mut fragments, low)? {
                    let mut fits = start;
                    let mut over = low;
                    while over - fits > 1 {
                        let mid = fits + (over - fits) / 2;
                        if fits_exact(&mut fragments, mid)? {
                            fits = mid;
                        } else {
                            over = mid;
                        }
                    }
                    low = fits;
                }
                if low == start && start < chars.len() {
                    if fragments.is_empty() {
                        return Err("history range budget cannot fit a minimal fragment".into());
                    }
                    stopped = true;
                    break 'messages;
                }
                let fragment = HistoryFragment {
                    message_id: id.into(),
                    revision,
                    part_index: index,
                    char_start: start,
                    char_end: low,
                    encoding: encoding.into(),
                    payload: chars[start..low].iter().collect(),
                    message: Value::Object(metadata.clone()),
                    part: part_meta.clone(),
                };
                fragments.push(fragment);
                if estimate_tokens(&encode_input(&fragments, &dependencies)?) > budget {
                    fragments.pop();
                    if fragments.is_empty() {
                        return Err("history range budget cannot fit a minimal fragment".into());
                    }
                    stopped = true;
                    break 'messages;
                }
                entry.revision = revision;
                if low == chars.len() {
                    entry.parts.push(fingerprint(part)?);
                    entry.partial = None;
                } else {
                    let prefix: String = chars[..low].iter().collect();
                    entry.partial = Some(PartialPart {
                        part: index,
                        chars: low,
                        prefix_hash: prefix_hash(&part_meta, encoding, &prefix),
                    });
                    stopped = true;
                    break 'messages;
                }
            }
        }
        if target.is_some() && !found {
            return Err("message not present in history window".into());
        }
        boundary
            .covered
            .retain(|_, entry| !entry.parts.is_empty() || entry.partial.is_some());
        let input = encode_input(&fragments, &dependencies)?;
        let input_tokens = estimate_tokens(&input);
        if input_tokens > budget {
            return Err("history range budget cannot fit input".into());
        }
        let next = target.map(|id| HistoryRangeCursor {
            epoch: boundary.epoch,
            message_id: id.into(),
            covered: boundary.covered.get(id).cloned(),
        });
        Ok(HistoryRangePage {
            fragments,
            dependencies,
            input,
            input_tokens,
            end: !stopped,
            candidate: if target.is_none() {
                Some(boundary)
            } else {
                None
            },
            next,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::SourceState;
    use crate::memory::history::window::{HistorySelection, select};
    use crate::memory::history::{Message, Part, Position, Role, TextPart};

    fn text(value: &str) -> Part {
        Part::Text(TextPart {
            text: value.into(),
            at_ms: 9,
            playback_id: None,
            jobs: None,
            result_prefixes: vec![],
        })
    }
    fn message(id: &str, role: Role, parts: Vec<Part>) -> Message {
        Message {
            id: id.into(),
            source_id: "source-1".into(),
            position: Position {
                sequence: 1,
                source: 1,
                message: match role {
                    Role::User => 0,
                    Role::Assistant => 1,
                    Role::Tool => 3,
                },
            },
            role,
            at_ms: 9,
            revision: 1,
            source_state: SourceState::InProgress,
            parts,
            job: None,
            jobs: vec![],
            origin: None,
        }
    }
    fn window(messages: Vec<Message>, after: Option<HistoryBoundary>) -> HistoryWindow {
        select(7, HistorySelection::After(after), messages).unwrap()
    }
    fn collect(messages: &[Message], budget: usize) -> Vec<HistoryFragment> {
        let mut boundary = None;
        let mut all = Vec::new();
        for _ in 0..100 {
            let page = window(messages.to_vec(), boundary)
                .range_page(budget)
                .unwrap();
            assert_eq!(page.input_tokens(), estimate_tokens(page.input()));
            assert!(page.input_tokens() <= budget);
            all.extend_from_slice(page.fragments());
            boundary = page.candidate_boundary().cloned();
            if page.is_end() {
                return all;
            }
        }
        panic!("range failed to finish")
    }
    #[test]
    fn range_empty_window_has_no_progress() {
        let page = window(vec![], None).range_page(100).unwrap();
        assert!(page.is_end());
        assert!(page.candidate_boundary().is_some());
    }
    #[test]
    fn range_unicode_text_and_json_are_contiguous() {
        let heard = "你好🙂heard".repeat(60);
        let confirmed = "确认🌟reply".repeat(60);
        let outcome = json!({"status":"succeeded","result":{"body":"结果🚀".repeat(100)}});
        let messages = vec![
            message("a", Role::User, vec![text(&heard)]),
            message("b", Role::Assistant, vec![text(&confirmed)]),
            message(
                "c",
                Role::Tool,
                vec![Part::Tool(
                    json!({"type":"tool_result","pair_id":"pair","call_id":"call","outcome":outcome,"delivery":"not_spoken"}),
                )],
            ),
        ];
        let all = collect(&messages, 170);
        for (id, expected, encoding) in [
            ("a", heard, "text"),
            ("b", confirmed, "text"),
            ("c", outcome.to_string(), "json"),
        ] {
            let mut offset = 0;
            let mut joined = String::new();
            for fragment in all.iter().filter(|f| f.message_id == id) {
                assert_eq!(fragment.char_start, offset);
                assert_eq!(fragment.encoding, encoding);
                offset = fragment.char_end;
                joined.push_str(&fragment.payload);
                assert!(fragment.message.get("parts").is_none());
                assert!(fragment.part.get("text").is_none());
                assert!(fragment.part.get("outcome").is_none());
            }
            assert_eq!(joined, expected);
            assert_eq!(offset, expected.chars().count());
        }
        let tool: Vec<_> = all.iter().filter(|f| f.message_id == "c").collect();
        assert!(tool.len() > 1);
        assert!(
            tool.iter()
                .all(|f| f.part["pair_id"] == "pair" && f.part["call_id"] == "call")
        );
        assert!(serde_json::from_str::<Value>(&tool[0].payload).is_err());
    }
    #[test]
    fn range_first_page_only_covers_returned_content() {
        let messages = vec![
            message("a", Role::User, vec![text(&"甲🙂".repeat(1000))]),
            message("b", Role::Assistant, vec![text("later")]),
        ];
        let page = window(messages.clone(), None).range_page(150).unwrap();
        assert!(!page.is_end());
        let boundary = page.candidate_boundary().unwrap();
        assert!(!boundary.covered.contains_key("b"));
        assert!(boundary.covered["a"].parts.is_empty());
        let partial = boundary.covered["a"].partial.as_ref().unwrap();
        assert_eq!(partial.chars, page.fragments()[0].char_end);
        let next = window(messages, Some(boundary.clone()));
        assert_eq!(next.messages[0]["char_start"], partial.chars);
        assert_eq!(
            next.range_page(150).unwrap().fragments()[0].char_start,
            partial.chars
        );
    }
    #[test]
    fn range_eof_candidate_continues_after_append() {
        let mut msg = message("a", Role::Assistant, vec![text("old")]);
        let page = window(vec![msg.clone()], None).range_page(1000).unwrap();
        assert!(page.is_end());
        msg.revision += 1;
        msg.parts.push(text("new🙂"));
        let next = window(vec![msg], page.candidate_boundary().cloned())
            .range_page(1000)
            .unwrap();
        assert_eq!(next.fragments().len(), 1);
        assert_eq!(next.fragments()[0].part_index, 1);
        assert_eq!(next.fragments()[0].payload, "new🙂");
    }
    #[test]
    fn range_rejects_changed_prefix_revision_and_epoch() {
        let msg = message("a", Role::User, vec![text(&"甲🙂".repeat(1000))]);
        let page = window(vec![msg.clone()], None).range_page(150).unwrap();
        let boundary = page.candidate_boundary().cloned();
        let mut changed = msg.clone();
        changed.parts[0] = text("changed");
        changed.revision += 1;
        assert!(select(7, HistorySelection::After(boundary.clone()), vec![changed]).is_err());
        let mut older = msg.clone();
        older.revision = 0;
        assert!(select(7, HistorySelection::After(boundary.clone()), vec![older]).is_err());
        assert!(
            select(
                8,
                HistorySelection::After(boundary.clone()),
                vec![msg.clone()]
            )
            .is_err()
        );
        let mut newer = msg;
        newer.revision += 1;
        newer.source_state = SourceState::Failed;
        assert!(select(7, HistorySelection::After(boundary), vec![newer]).is_ok());
    }
    #[test]
    fn range_metadata_excludes_legacy_generated_prefixes() {
        let mut part = text("HEARD_BODY_ONLY");
        if let Part::Text(text) = &mut part {
            text.result_prefixes.push("LEGACY_GENERATED_PREFIX".into());
        }
        let page = window(
            vec![message("source-1:assistant", Role::Assistant, vec![part])],
            None,
        )
        .range_page(1000)
        .unwrap();
        assert_eq!(page.fragments()[0].payload, "HEARD_BODY_ONLY");
        assert_eq!(page.input().matches("HEARD_BODY_ONLY").count(), 1);
        assert!(!page.input().contains("LEGACY_GENERATED_PREFIX"));
    }
    #[test]
    fn range_tiny_budget_errors_and_no_body_duplication() {
        let msg = message("a", Role::User, vec![text("unique-body🙂")]);
        let window = window(vec![msg], None);
        assert!(window.range_page(1).is_err());
        let page = window.range_page(1000).unwrap();
        assert_eq!(page.input().matches("unique-body").count(), 1);
        assert_eq!(page.input_tokens(), estimate_tokens(page.input()));
    }
    #[test]
    fn range_tool_call_arguments_have_encoding_and_pair_metadata() {
        let arguments = json!({"query":"中文🙂".repeat(300)});
        let call = message(
            "call",
            Role::Assistant,
            vec![Part::Tool(
                json!({"type":"tool_call","pair_id":"pair","call_id":"id","tool":"search","arguments":arguments,"delivery":"not_spoken"}),
            )],
        );
        let all = collect(&[call], 160);
        assert!(all.len() > 1);
        assert!(all.iter().all(|f| f.encoding == "json"
            && f.part["pair_id"] == "pair"
            && f.part["tool"] == "search"
            && f.part.get("arguments").is_none()));
        assert_eq!(
            all.iter().map(|f| f.payload.as_str()).collect::<String>(),
            arguments.to_string()
        );
    }
    #[test]
    fn range_partial_unicode_append_and_late_tool_pair_remain_visible() {
        let original = "旧🙂文".repeat(300);
        let mut old = message("old", Role::User, vec![text(&original)]);
        let first = window(vec![old.clone()], None).range_page(160).unwrap();
        let covered = first.fragments()[0].char_end;
        assert!(covered > 0 && covered < original.chars().count());
        let appended = format!("{original}追加🐻");
        old.parts = vec![text(&appended)];
        old.revision += 1;
        let call = message(
            "call",
            Role::Assistant,
            vec![Part::Tool(
                json!({"type":"tool_call","pair_id":"p","call_id":"c","tool":"search","arguments":{"q":"x"},"delivery":"not_spoken"}),
            )],
        );
        let result = message(
            "result",
            Role::Tool,
            vec![Part::Tool(
                json!({"type":"tool_result","pair_id":"p","call_id":"c","outcome":{"status":"succeeded","result":"ok"},"delivery":"not_spoken"}),
            )],
        );
        let messages = vec![old, call, result];
        let mut boundary = first.candidate_boundary().cloned();
        let mut fragments = Vec::new();
        for _ in 0..100 {
            let page = window(messages.clone(), boundary).range_page(160).unwrap();
            fragments.extend_from_slice(page.fragments());
            boundary = page.candidate_boundary().cloned();
            if page.is_end() {
                break;
            }
        }
        let tail = fragments
            .iter()
            .filter(|f| f.message_id == "old")
            .map(|f| f.payload.as_str())
            .collect::<String>();
        assert_eq!(tail, appended.chars().skip(covered).collect::<String>());
        assert!(
            fragments
                .iter()
                .any(|f| f.message_id == "call" && f.part["pair_id"] == "p")
        );
        assert!(
            fragments
                .iter()
                .any(|f| f.message_id == "result" && f.part["pair_id"] == "p")
        );
    }
    #[test]
    fn range_late_completed_pair_before_boundary_is_returned() {
        let later = message("later", Role::User, vec![text("later")]);
        let first = window(vec![later.clone()], None).range_page(1000).unwrap();
        let mut call = message(
            "call",
            Role::Assistant,
            vec![Part::Tool(
                json!({"type":"tool_call","pair_id":"p","call_id":"c","tool":"search","arguments":{"q":"x"},"delivery":"not_spoken"}),
            )],
        );
        call.position.message = 2;
        let result = message(
            "result",
            Role::Tool,
            vec![Part::Tool(
                json!({"type":"tool_result","pair_id":"p","call_id":"c","outcome":{"status":"failed","error":"no"},"delivery":"not_spoken"}),
            )],
        );
        let page = window(
            vec![call, result, later],
            first.candidate_boundary().cloned(),
        )
        .range_page(1000)
        .unwrap();
        assert_eq!(
            page.fragments()
                .iter()
                .map(|f| f.message_id.as_str())
                .collect::<Vec<_>>(),
            vec!["call", "result"]
        );
        assert!(page.fragments().iter().all(|f| f.part["pair_id"] == "p"));
    }
    #[test]
    fn range_legacy_full_part_hash_and_window_deserialize() {
        let msg = message("a", Role::User, vec![text("old")]);
        let old_hash = blake3::hash(&serde_json::to_vec(&msg.parts[0]).unwrap())
            .to_hex()
            .to_string();
        let boundary: HistoryBoundary = serde_json::from_value(
            json!({"epoch":7,"covered":{"a":{"revision":1,"parts":[old_hash]}}}),
        )
        .unwrap();
        assert!(window(vec![msg], Some(boundary)).messages.is_empty());
        let old_window: HistoryWindow =
            serde_json::from_value(json!({"messages":[],"boundary":null})).unwrap();
        assert!(old_window.coverage_start.is_none());
    }
    #[test]
    fn range_result_tool_metadata_preserves_legacy_progress() {
        let old = json!({"type":"tool_result", "pair_id":"p", "call_id":"c", "outcome":{"status":"succeeded","result":"中文🙂".repeat(100)}, "delivery":"not_spoken"});
        let mut new = old.clone();
        new["tool"] = json!("search");
        assert_eq!(fingerprint(&old).unwrap(), fingerprint(&new).unwrap());
        let (payload, encoding, metadata) = payload_codec(&old).unwrap();
        let prefix: String = payload.chars().take(9).collect();
        let partial = PartialPart {
            part: 0,
            chars: 9,
            prefix_hash: prefix_hash(&metadata, encoding, &prefix),
        };
        validate_partial(&new, 0, &partial).unwrap();
    }

    #[test]
    fn range_single_message_cursor_never_exposes_global_coverage() {
        let msg = message("a", Role::User, vec![text(&"中文🙂".repeat(500))]);
        let full = window(vec![msg], None);
        let first = full.message_range_page("a", None, 150).unwrap();
        assert!(first.candidate_boundary().is_none());
        let cursor = first.next_progress().cloned().unwrap();
        let next = full
            .message_range_page("a", Some(cursor.clone()), 150)
            .unwrap();
        assert_eq!(
            next.fragments()[0].char_start,
            first.fragments()[0].char_end
        );
        assert!(full.message_range_page("other", Some(cursor), 150).is_err());
    }
}
