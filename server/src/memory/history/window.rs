use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::{Message, Role};

/// A request for a bounded recent window or an incremental coverage window.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum HistorySelection {
    Recent,
    After(Option<HistoryBoundary>),
}

/// Opaque candidate coverage. Activate only after consuming the returned messages.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistoryBoundary {
    pub(crate) epoch: u64,
    pub(crate) covered: BTreeMap<String, CoveredMessage>,
}

impl HistoryBoundary {
    /// Whether this boundary includes every original part covered by `other`.
    pub(crate) fn covers(&self, other: &Self) -> bool {
        self.epoch == other.epoch
            && other.covered.iter().all(|(id, expected)| {
                let Some(actual) = self.covered.get(id) else {
                    return false;
                };
                if actual.revision < expected.revision || !actual.parts.starts_with(&expected.parts)
                {
                    return false;
                }
                match &expected.partial {
                    None => true,
                    Some(_) if actual.parts.len() > expected.parts.len() => true,
                    Some(partial) => actual.partial.as_ref().is_some_and(|current| {
                        current.part == partial.part
                            && current.chars == partial.chars
                            && current.prefix_hash == partial.prefix_hash
                    }),
                }
            })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct CoveredMessage {
    pub(crate) revision: u64,
    pub(crate) parts: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) partial: Option<PartialPart>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct PartialPart {
    pub(super) part: usize,
    pub(super) chars: usize,
    pub(super) prefix_hash: String,
}

/// A saved tool request with no recorded terminal outcome; whether it executed
/// is unconfirmed in this history record. Identity and time only: no arguments,
/// result, error or provider payload.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnconfirmedCall {
    pub source_id: String,
    /// The host run that saved the request. `(source_id, run, call_id)` is the
    /// stored identity: two runs may legally reuse the same call id.
    pub run: u64,
    pub call_id: String,
    pub tool: String,
    pub request_at_ms: u64,
}

/// Saved requests with no recorded outcome, surfaced as data instead of a
/// native pair. A saved request is not evidence that it was issued or executed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnconfirmedCalls {
    /// Memory generation this list was read at, not the request's creation
    /// epoch: `history_tools` stores no epoch, and adding one is out of scope.
    pub read_memory_epoch: u64,
    /// More pending requests exist than the capped list shows.
    pub truncated: bool,
    pub calls: Vec<UnconfirmedCall>,
}

/// Read-only request snapshot. A boundary is present only for incremental reads.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct HistoryWindow {
    pub messages: Vec<Value>,
    /// Previously covered calls needed to replay selected results.
    #[serde(default)]
    pub pairing: Vec<Value>,
    pub boundary: Option<HistoryBoundary>,
    /// Coverage supplied to the selection, before any returned content.
    #[serde(default)]
    pub coverage_start: Option<HistoryBoundary>,
    /// Saved requests with no recorded execution or result. Never a native pair
    /// and never part of coverage.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notices: Option<UnconfirmedCalls>,
}

pub(crate) fn select(
    epoch: u64,
    selection: HistorySelection,
    messages: Vec<Message>,
) -> Result<HistoryWindow, String> {
    match selection {
        HistorySelection::Recent => {
            let mut counts = HashMap::new();
            for message in &messages {
                if let Some(pair) = pair_id(message) {
                    *counts.entry(pair.to_owned()).or_insert(0usize) += 1;
                }
            }
            let messages = messages
                .into_iter()
                .filter(|m| pair_id(m).is_none_or(|id| counts.get(id) == Some(&2)))
                .map(|m| serde_json::to_value(m).map_err(|e| e.to_string()))
                .collect::<Result<_, _>>()?;
            Ok(HistoryWindow {
                messages,
                pairing: Vec::new(),
                boundary: None,
                coverage_start: None,
                notices: None,
            })
        }
        HistorySelection::After(previous) => {
            let mut boundary = previous.unwrap_or(HistoryBoundary {
                epoch,
                covered: BTreeMap::new(),
            });
            if boundary.epoch != epoch {
                return Err("message history boundary epoch is stale".into());
            }
            let coverage_start = boundary.clone();
            let calls: HashMap<String, &Message> = messages
                .iter()
                .filter(|message| message.position.message == 2)
                .filter_map(|message| pair_id(message).map(|id| (id.to_owned(), message)))
                .collect();
            let mut pairing = Vec::new();
            for message in &messages {
                if message.role != Role::Tool
                    || boundary
                        .covered
                        .get(&message.id)
                        .is_some_and(|old| old.parts.len() >= message.parts.len())
                {
                    continue;
                }
                if let Some(call) = pair_id(message).and_then(|id| calls.get(id))
                    && boundary
                        .covered
                        .get(&call.id)
                        .is_some_and(|old| !old.parts.is_empty())
                {
                    pairing.push(serde_json::to_value(call).map_err(|e| e.to_string())?);
                }
            }
            let mut output = Vec::new();
            for message in messages {
                let fingerprints = message
                    .parts
                    .iter()
                    .map(|part| {
                        serde_json::to_value(part)
                            .map_err(|e| e.to_string())
                            .and_then(|value| super::range::fingerprint(&value))
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                let start = if let Some(old) = boundary.covered.get(&message.id) {
                    if message.revision < old.revision {
                        return Err("message history revision regressed".into());
                    }
                    if old.parts.len() > fingerprints.len()
                        || old.parts != fingerprints[..old.parts.len()]
                    {
                        return Err("message history covered prefix changed".into());
                    }
                    if let Some(partial) = &old.partial {
                        let part = message
                            .parts
                            .get(partial.part)
                            .ok_or("message history covered prefix changed")?;
                        let value = serde_json::to_value(part).map_err(|e| e.to_string())?;
                        super::range::validate_partial(&value, old.parts.len(), partial)?;
                    }
                    old.parts.len()
                } else {
                    0
                };
                boundary.covered.insert(
                    message.id.clone(),
                    CoveredMessage {
                        revision: message.revision,
                        parts: fingerprints,
                        partial: None,
                    },
                );
                if start < message.parts.len() {
                    let mut value = serde_json::to_value(&message).map_err(|e| e.to_string())?;
                    value["parts"] =
                        Value::Array(value["parts"].as_array().unwrap()[start..].to_vec());
                    value["part_start"] = Value::from(start);
                    if let Some(partial) = coverage_start
                        .covered
                        .get(&message.id)
                        .and_then(|old| old.partial.as_ref())
                    {
                        value["char_start"] = Value::from(partial.chars);
                    }
                    output.push(value);
                }
            }
            Ok(HistoryWindow {
                messages: output,
                pairing,
                boundary: Some(boundary),
                coverage_start: Some(coverage_start),
                notices: None,
            })
        }
    }
}

fn pair_id(message: &Message) -> Option<&str> {
    if message.role != Role::Tool && message.position.message != 2 {
        return None;
    }
    match message.parts.first() {
        Some(super::Part::Tool(value)) => value.get("pair_id").and_then(Value::as_str),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::super::*;
    use super::{CoveredMessage, PartialPart};

    #[test]
    fn boundary_coverage_rejects_later_parts_and_preserves_partial_progress() {
        let boundary = |parts: Vec<&str>, partial: Option<PartialPart>| HistoryBoundary {
            epoch: 3,
            covered: [(
                "message".to_owned(),
                CoveredMessage {
                    revision: 1,
                    parts: parts.into_iter().map(str::to_owned).collect(),
                    partial,
                },
            )]
            .into_iter()
            .collect(),
        };
        let captured = boundary(vec!["first", "second"], None);
        let partial = boundary(
            vec!["first"],
            Some(PartialPart {
                part: 1,
                chars: 2,
                prefix_hash: "prefix".into(),
            }),
        );
        let later = boundary(vec!["first", "second", "later"], None);
        assert!(captured.covers(&partial));
        assert!(!partial.covers(&captured));
        assert!(later.covers(&captured));
        assert!(!captured.covers(&later));
        let mut revised = captured.clone();
        revised.covered.get_mut("message").unwrap().revision += 1;
        assert!(!captured.covers(&revised));
        assert!(revised.covers(&captured));
        let mut other_epoch = captured.clone();
        other_epoch.epoch += 1;
        assert!(!captured.covers(&other_epoch));
    }

    #[tokio::test]
    async fn unavailable_window_returns_error() {
        assert!(
            MessageHistory::default()
                .window(HistorySelection::Recent)
                .await
                .is_err()
        );
    }
}

#[cfg(test)]
mod storage_tests {
    use super::*;
    use crate::memory::{ConfirmedFragment, MemoryStore, SourceState};
    use crate::turn::TurnGate;
    use crate::{HistoryOutcome, Summarize};
    use serde_json::json;
    use std::sync::Arc;

    fn open(path: &std::path::Path) -> Arc<MemoryStore> {
        Arc::new(
            MemoryStore::open(
                path,
                Summarize::unmeasured(Arc::new(|_, _, _, _| {
                    Box::pin(async {
                        Ok(json!({"observations":[],"profile":null,"reflection":""}).to_string())
                    })
                })),
                Arc::new(|| 9000),
            )
            .unwrap(),
        )
    }
    fn directory() -> std::path::PathBuf {
        static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "ursa-window-{}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos(),
            NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&path).unwrap();
        path
    }
    async fn fragment(memory: &Arc<MemoryStore>, source: &str, id: u64, text: &str) {
        memory
            .record_confirmed(&ConfirmedFragment {
                epoch: memory.epoch(),
                source_id: source.into(),
                playback_id: id,
                text: text.into(),
                jobs: vec![],
                failure_notice: false,
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn range_store_reads_old_message_and_resumes() {
        let path = directory();
        let memory = open(&path);
        let original = "历史🙂".repeat(500);
        memory
            .record_input(&original, &TurnGate::new(), 0)
            .await
            .unwrap();
        let history = memory.history_for(None, memory.epoch());
        let first_window = history.window(HistorySelection::After(None)).await.unwrap();
        let id = first_window.messages[0]["id"].as_str().unwrap().to_owned();
        for _ in 0..12 {
            memory
                .record_input("later", &TurnGate::new(), 0)
                .await
                .unwrap();
        }
        let mut cursor = None;
        let mut joined = String::new();
        loop {
            let page = history
                .read_message(&id, cursor.as_ref(), 140)
                .await
                .unwrap();
            assert!(page.candidate_boundary().is_none());
            assert_eq!(
                page.input_tokens(),
                crate::context::estimate_tokens(page.input())
            );
            for part in page.fragments() {
                joined.push_str(&part.payload);
            }
            cursor = page.next_progress().cloned();
            if page.is_end() {
                break;
            }
        }
        assert_eq!(joined, original);
        memory.quiesce().await;
        drop(history);
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn range_store_lazy_skips_covered_and_does_not_read_later_body() {
        let path = directory();
        let memory = open(&path);
        let source = memory
            .record_input("heard", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let history = memory
            .view_for("heard", Some(&source))
            .await
            .history()
            .for_run(1);
        history
            .request("first", "lookup", json!({"big":"甲🙂".repeat(400)}))
            .await
            .unwrap();
        history
            .finish(
                "first",
                HistoryOutcome::Succeeded {
                    result: json!("完🙂".repeat(400)),
                },
            )
            .await
            .unwrap();
        let mut boundary = None;
        loop {
            let page = history.read_ranges(boundary, 180).await.unwrap();
            boundary = page.candidate_boundary().cloned();
            if page.is_end() {
                break;
            }
        }
        history
            .request("second", "lookup", json!({"x":1}))
            .await
            .unwrap();
        history
            .finish(
                "second",
                HistoryOutcome::Succeeded {
                    result: json!("done"),
                },
            )
            .await
            .unwrap();
        let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
        conn.execute("UPDATE history_tools SET arguments='invalid-json', outcome='invalid-json' WHERE call_id='first'", []).unwrap();
        conn.execute(
            "UPDATE history_tools SET outcome='invalid-json' WHERE call_id='second'",
            [],
        )
        .unwrap();
        let page = history.read_ranges(boundary, 1000).await.unwrap();
        assert_eq!(page.fragments().len(), 1);
        assert_eq!(page.fragments()[0].part["call_id"], "second");
        assert!(!page.is_end());
        assert!(
            history
                .read_ranges(page.candidate_boundary().cloned(), 1000)
                .await
                .is_err()
        );
        memory.quiesce().await;
        drop(conn);
        drop(history);
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn range_store_unicode_append_late_pair_and_unrelated_commit() {
        let path = directory();
        let memory = open(&path);
        let heard = "听写🙂".repeat(100);
        let source = memory
            .record_input(&heard, &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        fragment(&memory, &source, 1, &"确认🚀".repeat(100)).await;
        let history = memory
            .view_for("heard", Some(&source))
            .await
            .history()
            .for_run(3);
        history
            .request("late", "search", json!({"query":"参数🙂".repeat(80)}))
            .await
            .unwrap();
        let mut boundary = None;
        let mut joined = std::collections::BTreeMap::<(String, usize), String>::new();
        loop {
            let page = history.read_ranges(boundary, 160).await.unwrap();
            assert_eq!(
                page.input_tokens(),
                crate::context::estimate_tokens(page.input())
            );
            assert!(page.input_tokens() <= 160);
            for f in page.fragments() {
                let entry = joined
                    .entry((f.message_id.clone(), f.part_index))
                    .or_default();
                assert_eq!(entry.chars().count(), f.char_start);
                entry.push_str(&f.payload);
            }
            boundary = page.candidate_boundary().cloned();
            if page.is_end() {
                break;
            }
        }
        assert_eq!(joined[&(format!("{source}:user"), 0)], heard);
        assert_eq!(
            joined[&(format!("{source}:assistant"), 0)],
            "确认🚀".repeat(100)
        );
        fragment(&memory, &source, 2, "新增🙂").await;
        history
            .finish(
                "late",
                HistoryOutcome::Succeeded {
                    result: json!({"result":"结果🌟".repeat(80)}),
                },
            )
            .await
            .unwrap();
        memory
            .record_input("unrelated", &TurnGate::new(), 0)
            .await
            .unwrap();
        let mut calls = 0;
        let mut results = 0;
        let mut call_payload = String::new();
        let mut result_payload = String::new();
        let mut append = String::new();
        loop {
            let page = history.read_ranges(boundary, 160).await.unwrap();
            for f in page.fragments() {
                if f.message_id == format!("{source}:assistant") {
                    assert_eq!(f.part_index, 1);
                    append.push_str(&f.payload);
                }
                if f.part["type"] == "tool_call" {
                    calls += 1;
                    assert_eq!(call_payload.chars().count(), f.char_start);
                    call_payload.push_str(&f.payload);
                    assert_eq!(f.encoding, "json");
                    assert_eq!(f.part["tool"], "search");
                }
                if f.part["type"] == "tool_result" {
                    results += 1;
                    assert_eq!(result_payload.chars().count(), f.char_start);
                    result_payload.push_str(&f.payload);
                    assert_eq!(f.encoding, "json");
                    assert_eq!(f.part["tool"], "search");
                    assert!(f.part.get("arguments").is_none());
                }
            }
            boundary = page.candidate_boundary().cloned();
            if page.is_end() {
                break;
            }
        }
        assert_eq!(append, "新增🙂");
        assert!(calls > 1 && results > 1);
        assert_eq!(
            call_payload,
            json!({"query":"参数🙂".repeat(80)}).to_string()
        );
        assert_eq!(
            result_payload,
            json!({"status":"succeeded", "result":{"result":"结果🌟".repeat(80)}}).to_string()
        );
        memory.quiesce().await;
        drop(history);
        drop(memory);
        let memory = open(&path);
        let history = memory.history_for(None, memory.epoch());
        let eof = history.read_ranges(boundary, 160).await.unwrap();
        assert!(eof.is_end() && eof.fragments().is_empty());
        memory.quiesce().await;
        drop(history);
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn range_store_append_before_eof_retains_unread_parts() {
        for partial in [false, true] {
            let path = directory();
            let memory = open(&path);
            let source = memory
                .record_input("question", &TurnGate::new(), 0)
                .await
                .unwrap()
                .unwrap();
            let a = "A已覆盖。";
            let b = "B未读🙂".repeat(300);
            let c = "C追加片段。";
            fragment(&memory, &source, 1, a).await;
            fragment(&memory, &source, 2, &b).await;
            let history = memory.history_for(None, memory.epoch());
            let user = history.read_ranges(None, 1000).await.unwrap();
            let start = user.candidate_boundary().cloned().unwrap();
            let whole = history
                .window(HistorySelection::After(Some(start.clone())))
                .await
                .unwrap()
                .range_page(100_000)
                .unwrap();
            assert_eq!(whole.fragments().len(), 2);
            let mut expected = vec![whole.fragments()[0].clone()];
            if partial {
                let mut prefix = whole.fragments()[1].clone();
                prefix.payload = b.chars().take(4).collect();
                prefix.char_end = 4;
                expected.push(prefix);
            }
            let budget =
                crate::context::estimate_tokens(&serde_json::to_string(&expected).unwrap());
            let first = history.read_ranges(Some(start), budget).await.unwrap();
            assert!(!first.is_end());
            assert_eq!(first.fragments()[0].payload, a);
            let mut joined = first
                .fragments()
                .iter()
                .map(|part| part.payload.as_str())
                .collect::<String>();
            let b_start = if partial {
                let tail = first.fragments().last().unwrap();
                assert_eq!(tail.part_index, 1);
                assert!(tail.char_end > 0 && tail.char_end < b.chars().count());
                tail.char_end
            } else {
                assert_eq!(first.fragments().len(), 1);
                0
            };
            let mut boundary = first.candidate_boundary().cloned();
            fragment(&memory, &source, 3, c).await;
            let rest = history.read_ranges(boundary, 100_000).await.unwrap();
            assert_eq!(rest.fragments()[0].part_index, 1);
            assert_eq!(rest.fragments()[0].char_start, b_start);
            assert_eq!(rest.fragments().last().unwrap().part_index, 2);
            for part in rest.fragments() {
                assert!(part.part_index > 0);
                joined.push_str(&part.payload);
            }
            assert!(rest.is_end());
            assert_eq!(joined, format!("{a}{b}{c}"));
            boundary = rest.candidate_boundary().cloned();
            let empty = history.read_ranges(boundary, 1000).await.unwrap();
            assert!(empty.is_end());
            assert!(empty.fragments().is_empty());
            memory.quiesce().await;
            drop(history);
            drop(memory);
            std::fs::remove_dir_all(path).unwrap();
        }
    }

    #[tokio::test]
    async fn range_store_eof_append_survives_reopen() {
        let path = directory();
        let memory = open(&path);
        let source = memory
            .record_input("old", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        fragment(&memory, &source, 1, "first").await;
        let history = memory.history_for(None, memory.epoch());
        let mut boundary = None;
        loop {
            let page = history.read_ranges(boundary, 1000).await.unwrap();
            boundary = page.candidate_boundary().cloned();
            if page.is_end() {
                break;
            }
        }
        fragment(&memory, &source, 2, "second🙂").await;
        memory.quiesce().await;
        drop(history);
        drop(memory);
        let memory = open(&path);
        let history = memory.history_for(None, memory.epoch());
        let page = history.read_ranges(boundary, 1000).await.unwrap();
        assert!(page.is_end());
        assert_eq!(page.fragments().len(), 1);
        assert_eq!(page.fragments()[0].part_index, 1);
        assert_eq!(page.fragments()[0].payload, "second🙂");
        memory.quiesce().await;
        drop(history);
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn range_store_rejects_rewritten_prefix_and_revision_regression() {
        let path = directory();
        let memory = open(&path);
        let source = memory
            .record_input(&"原文🙂".repeat(400), &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let history = memory.history_for(None, memory.epoch());
        let page = history.read_ranges(None, 150).await.unwrap();
        let boundary = page.candidate_boundary().cloned();
        let conn = rusqlite::Connection::open(path.join("memory.sqlite3")).unwrap();
        conn.execute(
            "UPDATE sources SET revision=revision+1, heard='改写' WHERE id=?1",
            rusqlite::params![source],
        )
        .unwrap();
        assert!(
            history
                .read_ranges(boundary.clone(), 150)
                .await
                .unwrap_err()
                .contains("prefix changed")
        );
        conn.execute(
            "UPDATE sources SET revision=0 WHERE id=?1",
            rusqlite::params![source],
        )
        .unwrap();
        assert!(
            history
                .read_ranges(boundary, 150)
                .await
                .unwrap_err()
                .contains("revision regressed")
        );
        memory.quiesce().await;
        drop(conn);
        drop(history);
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn range_store_forget_rejects_surviving_message_cursor() {
        let path = directory();
        let memory = open(&path);
        let erased = memory
            .record_input("erase", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let keep = memory
            .record_input(&"keep🙂".repeat(100), &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let view = memory.view_for("erase", Some(&erased)).await;
        let page = view
            .history()
            .read_message(&format!("{keep}:user"), None, 140)
            .await
            .unwrap();
        let cursor = page.next_progress().cloned().unwrap();
        view.memory()
            .call(
                json!({"action":"forget","source_ids":[erased],"expected_profile":"","profile":""}),
            )
            .await
            .unwrap();
        let fresh = memory.history_for(None, memory.epoch());
        assert!(
            fresh
                .read_message(&format!("{keep}:user"), Some(&cursor), 140)
                .await
                .is_err()
        );
        memory.quiesce().await;
        drop(view);
        drop(fresh);
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn range_store_paired_job_forget_gate_is_not_released() {
        let path = directory();
        let memory = open(&path);
        let source = memory
            .record_input("keep", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let jobs = Arc::new(
            crate::jobs::JobStore::open(
                &path,
                Arc::new(|| 9000),
                crate::execution::ExecutionSlots::new(),
            )
            .unwrap(),
        );
        memory.attach_jobs(Arc::clone(&jobs));
        jobs.invalidate_for_forget(vec![1, 2, 3]).unwrap();
        assert!(jobs.has_incomplete_forget());
        let history = memory.history_for(None, memory.epoch());
        assert!(history.read_ranges(None, 1000).await.is_err());
        assert!(
            history
                .read_message(&format!("{source}:user"), None, 1000)
                .await
                .is_err()
        );
        assert!(jobs.has_incomplete_forget());
        memory.quiesce().await;
        drop(history);
        drop(memory);
        drop(jobs);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn window_rejects_forget_recovery_without_releasing_marker() {
        let path = directory();
        let memory = open(&path);
        let history = memory.history_for(None, memory.epoch());
        memory.doc.lock().await.forget_recovery_marker = true;
        assert!(history.window(HistorySelection::Recent).await.is_err());
        assert!(history.window(HistorySelection::After(None)).await.is_err());
        assert!(history.read_ranges(None, 1000).await.is_err());
        assert!(
            history
                .read_message("source-1:user", None, 1000)
                .await
                .is_err()
        );
        assert!(memory.doc.lock().await.forget_recovery_marker);
        memory.doc.lock().await.forget_recovery_marker = false;
        memory.quiesce().await;
        drop(history);
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn formal_window_over_budget_is_measured_once_without_compaction() {
        let path = directory();
        let memory = open(&path);
        memory
            .record_input("old input", &TurnGate::new(), 0)
            .await
            .unwrap();
        let view = memory
            .view_for("current", None)
            .await
            .load_history(HistorySelection::After(None))
            .await
            .unwrap();
        let mut measurements = 0;
        let result = view
            .fit(0, |_| {
                measurements += 1;
                Ok(((), false))
            })
            .await;
        assert!(result.is_err());
        assert_eq!(measurements, 1);
    }

    #[tokio::test]
    async fn recent_and_incremental_cover_parts_and_late_pairs() {
        let path = directory();
        let memory = open(&path);
        let mut sources = Vec::new();
        for _ in 0..8 {
            let source = memory
                .record_input("same", &TurnGate::new(), 0)
                .await
                .unwrap()
                .unwrap();
            fragment(&memory, &source, 1, "reply").await;
            sources.push(source);
        }
        let current = sources.last().unwrap();
        let view = memory.view_for("same", Some(current)).await;
        let history = view.history().for_run(1);
        history
            .request("pending", "lookup", json!({"x":1}))
            .await
            .unwrap();
        history
            .request("finished", "lookup", json!({}))
            .await
            .unwrap();
        history
            .finish(
                "finished",
                HistoryOutcome::Succeeded {
                    result: json!("done"),
                },
            )
            .await
            .unwrap();
        let all = history.window(HistorySelection::After(None)).await.unwrap();
        assert_eq!(all.messages.len(), 18);
        assert_ne!(all.messages[0]["id"], all.messages[2]["id"]);
        // Model the future parts boundary: the call was covered, its result was not.
        let result = all.messages.iter().find(|m| m["role"] == "tool").unwrap();
        let mut partial = all.boundary.clone().unwrap();
        partial
            .covered
            .get_mut(result["id"].as_str().unwrap())
            .unwrap()
            .parts
            .clear();
        let result_only = history
            .window(HistorySelection::After(Some(partial)))
            .await
            .unwrap();
        assert_eq!(result_only.messages.len(), 1);
        assert_eq!(result_only.pairing.len(), 1);
        assert_eq!(
            result_only.pairing[0]["parts"][0]["pair_id"],
            result["parts"][0]["pair_id"]
        );
        let mut changed_prefix = all.boundary.clone().unwrap();
        changed_prefix.covered.values_mut().next().unwrap().parts[0] = "changed".into();
        assert!(
            history
                .window(HistorySelection::After(Some(changed_prefix)))
                .await
                .unwrap_err()
                .contains("prefix changed")
        );
        let recent = history.window(HistorySelection::Recent).await.unwrap();
        assert_eq!(recent.messages.len(), 10);
        let loaded = view
            .clone()
            .load_history(HistorySelection::Recent)
            .await
            .unwrap();
        let selected = loaded.history();
        let selected = selected.selected_snapshot().unwrap();
        assert_eq!(selected.messages.len(), 10);
        assert!(
            !selected
                .messages
                .iter()
                .any(|m| m["id"] == format!("{current}:user"))
        );
        assert!(
            selected
                .messages
                .iter()
                .any(|m| m["id"] == format!("{current}:assistant"))
        );
        fragment(&memory, current, 2, "appended").await;
        history
            .finish("pending", HistoryOutcome::Succeeded { result: json!(42) })
            .await
            .unwrap();
        let delta = history
            .window(HistorySelection::After(all.boundary))
            .await
            .unwrap();
        assert_eq!(delta.messages.len(), 3);
        let assistant = delta
            .messages
            .iter()
            .find(|m| m["id"] == format!("{current}:assistant"))
            .unwrap();
        assert_eq!(assistant["part_start"], 1);
        assert_eq!(assistant["parts"][0]["text"], "appended");
        assert_eq!(
            delta
                .messages
                .iter()
                .filter(|m| m["parts"][0]["pair_id"].is_string())
                .count(),
            2
        );
        let next = history
            .window(HistorySelection::After(delta.boundary))
            .await
            .unwrap();
        assert!(next.messages.is_empty());
        memory
            .finish_source(current, SourceState::Completed)
            .await
            .unwrap();
        let next = history
            .window(HistorySelection::After(next.boundary))
            .await
            .unwrap();
        assert!(next.messages.is_empty());
        let extra = memory
            .record_input("unrelated", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let after_commit = history
            .window(HistorySelection::After(next.boundary))
            .await
            .unwrap();
        assert_eq!(after_commit.messages.len(), 1);
        assert_eq!(after_commit.messages[0]["id"], format!("{extra}:user"));
        let boundary = after_commit.boundary;
        memory.quiesce().await;
        drop(loaded);
        drop(view);
        drop(history);
        drop(memory);
        let memory = open(&path);
        let reader = memory.history_for(None, memory.epoch());
        assert!(
            reader
                .window(HistorySelection::After(boundary))
                .await
                .unwrap()
                .messages
                .is_empty()
        );
        assert!(reader.request("x", "x", json!({})).await.is_err());
        memory.quiesce().await;
        drop(reader);
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn recent_discards_a_pair_cut_by_the_ten_message_boundary() {
        let path = directory();
        let memory = open(&path);
        let source = memory
            .record_input("first", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let history = memory.history_for(Some(source), memory.epoch()).for_run(1);
        history.request("call", "lookup", json!({})).await.unwrap();
        history
            .finish("call", HistoryOutcome::Succeeded { result: json!(1) })
            .await
            .unwrap();
        for _ in 0..9 {
            memory
                .record_input("same", &TurnGate::new(), 0)
                .await
                .unwrap();
        }
        let window = history.window(HistorySelection::Recent).await.unwrap();
        assert_eq!(window.messages.len(), 9);
        assert!(
            window
                .messages
                .iter()
                .all(|m| m["parts"][0]["pair_id"].is_null())
        );
        memory.quiesce().await;
        drop(history);
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn old_boundary_rejected_after_forget_even_with_new_handle() {
        let path = directory();
        let memory = open(&path);
        let source = memory
            .record_input("erase", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let survivor = memory
            .record_input("keep", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let view = memory.view_for("erase", Some(&source)).await;
        let boundary = view
            .history()
            .window(HistorySelection::After(None))
            .await
            .unwrap()
            .boundary;
        view.memory()
            .call(json!({"action":"forget", "source_ids":[source],"expected_profile":"","profile":""}))
            .await
            .unwrap();
        let fresh = memory.view_for("keep", Some(&survivor)).await;
        assert!(
            fresh
                .history()
                .window(HistorySelection::After(boundary))
                .await
                .is_err()
        );
        memory.quiesce().await;
        drop(view);
        drop(fresh);
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn legacy_window_does_not_create_sqlite() {
        let path = directory();
        crate::memory::seed_json_store(&path).unwrap();
        let before = std::fs::read(path.join("memory.json")).unwrap();
        assert!(crate::memory::store::Store::open(&path).is_err());
        assert_eq!(std::fs::read(path.join("memory.json")).unwrap(), before);
        assert!(!path.join("memory.sqlite3").exists());
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn empty_execution_source_never_becomes_a_user_message() {
        let path = directory();
        let memory = open(&path);
        let history = memory
            .execution_history(
                crate::memory::history::ExecutionOrigin::Job {
                    id: "goal".into(),
                    parent_source_id: None,
                },
                memory.epoch(),
            )
            .await
            .unwrap();
        assert!(
            history
                .window(HistorySelection::After(None))
                .await
                .unwrap()
                .messages
                .is_empty()
        );
        history.request("call", "lookup", json!({})).await.unwrap();
        history
            .finish(
                "call",
                HistoryOutcome::Succeeded {
                    result: json!("ok"),
                },
            )
            .await
            .unwrap();
        let messages = history
            .window(HistorySelection::After(None))
            .await
            .unwrap()
            .messages;
        assert_eq!(messages.len(), 2);
        assert!(messages.iter().all(|m| m["role"] != "user"));
        assert!(messages.iter().all(|m| !m.to_string().contains("Saved")));
        memory.quiesce().await;
        drop(history);
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    fn has_native_tool_part(window: &HistoryWindow) -> bool {
        window.messages.iter().any(|message| {
            matches!(
                message["parts"][0]["type"].as_str(),
                Some("tool_call" | "tool_result")
            )
        })
    }

    #[tokio::test]
    async fn reopen_surfaces_an_unfinished_request_as_data_not_a_pair() {
        use crate::memory::history::{ToolEvent, ToolScope};

        let path = directory();
        let memory = open(&path);
        let source = memory
            .record_input("查上海航班", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let scope = ToolScope {
            source_id: source.clone(),
            run: 1,
            epoch: memory.epoch(),
        };
        memory
            .record_tool(
                &scope,
                ToolEvent::Request {
                    call_id: "call-1".into(),
                    tool: "lookup_flights".into(),
                    arguments: json!({"destination":"上海","secret":"EXACT_ARGUMENT"}),
                },
            )
            .await
            .unwrap();
        memory.quiesce().await;
        // Shutdown between the saved request and any recorded outcome.
        drop(memory);

        let memory = open(&path);
        let history = memory.history_for(None, memory.epoch());
        let window = history.window(HistorySelection::Recent).await.unwrap();
        let notices = window
            .notices
            .as_ref()
            .expect("the saved request is surfaced as data");
        assert_eq!(notices.read_memory_epoch, memory.epoch());
        assert!(!notices.truncated);
        assert_eq!(notices.calls.len(), 1);
        assert_eq!(notices.calls[0].source_id, source);
        assert_eq!(notices.calls[0].run, 1);
        assert_eq!(notices.calls[0].call_id, "call-1");
        assert_eq!(notices.calls[0].tool, "lookup_flights");
        // The recorded request time comes from the host clock; the helper's is 9000.
        assert_eq!(notices.calls[0].request_at_ms, 9000);
        // The formal native view keeps only complete pairs: no dangling half.
        assert!(!has_native_tool_part(&window));
        // Identity only: no arguments, no payload, no old body. The notice is
        // checked alone because the user's own heard text stays in history.
        let notice = serde_json::to_string(notices).unwrap();
        assert!(!notice.contains("上海"));
        assert!(!notice.contains("EXACT_ARGUMENT"));
        assert!(!notice.contains("destination"));
        // The incremental selection keeps the same coverage contract.
        let after = history.window(HistorySelection::After(None)).await.unwrap();
        assert_eq!(
            after
                .notices
                .as_ref()
                .expect("notice is not a coverage fact")
                .calls[0]
                .call_id,
            "call-1"
        );
        assert!(!has_native_tool_part(&after));
        memory.quiesce().await;
        drop(history);
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn the_same_call_id_in_two_runs_is_two_distinct_requests() {
        use crate::memory::history::{ToolEvent, ToolScope};

        let path = directory();
        let memory = open(&path);
        let source = memory
            .record_input("同源两次运行", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        for run in 1..=2u64 {
            memory
                .record_tool(
                    &ToolScope {
                        source_id: source.clone(),
                        run,
                        epoch: memory.epoch(),
                    },
                    ToolEvent::Request {
                        call_id: "call_0".into(),
                        tool: "lookup".into(),
                        arguments: json!({"run":run}),
                    },
                )
                .await
                .unwrap();
        }
        memory.quiesce().await;
        drop(memory);

        let memory = open(&path);
        let notices = memory
            .history_for(None, memory.epoch())
            .window(HistorySelection::Recent)
            .await
            .unwrap()
            .notices
            .expect("both pending requests are surfaced");
        assert_eq!(
            notices.calls.len(),
            2,
            "the same call id in two runs is two distinct requests"
        );
        assert!(notices.calls.iter().all(|call| call.call_id == "call_0"));
        assert!(notices.calls.iter().all(|call| call.source_id == source));
        let mut runs = notices
            .calls
            .iter()
            .map(|call| call.run)
            .collect::<Vec<_>>();
        runs.sort_unstable();
        assert_eq!(
            runs,
            [1, 2],
            "both runs are kept, never collapsed by call id"
        );
        memory.quiesce().await;
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn unfinished_requests_are_capped_and_truncation_is_explicit() {
        use crate::memory::history::{ToolEvent, ToolScope};

        let path = directory();
        let memory = open(&path);
        let source = memory
            .record_input("五个请求", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let scope = ToolScope {
            source_id: source.clone(),
            run: 1,
            epoch: memory.epoch(),
        };
        for index in 1..=5u64 {
            memory
                .record_tool(
                    &scope,
                    ToolEvent::Request {
                        call_id: format!("call-{index}"),
                        tool: "lookup".into(),
                        arguments: json!({"index":index}),
                    },
                )
                .await
                .unwrap();
        }
        memory.quiesce().await;
        drop(memory);

        let memory = open(&path);
        let notices = memory
            .history_for(None, memory.epoch())
            .window(HistorySelection::Recent)
            .await
            .unwrap()
            .notices
            .expect("pending requests are surfaced");
        assert!(
            notices.truncated,
            "a fifth request must be reported as truncated, never silently trimmed"
        );
        assert_eq!(notices.calls.len(), 4);
        let ids = notices
            .calls
            .iter()
            .map(|call| call.call_id.as_str())
            .collect::<Vec<_>>();
        assert_eq!(ids, ["call-5", "call-4", "call-3", "call-2"]);
        memory.quiesce().await;
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }

    #[tokio::test]
    async fn removed_or_forgotten_pending_requests_are_not_surfaced() {
        use crate::memory::history::{ToolEvent, ToolRefs, ToolScope};

        let path = directory();
        let memory = open(&path);
        let kept = memory
            .record_input("保留的来源", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let forgotten = memory
            .record_input("被遗忘的来源", &TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        let wm = memory.read_working_memory().await.unwrap();
        // A pending Working Memory carrier on a source that survives the forget:
        // the forget marks the row removed while its source row stays live.
        memory
            .record_tool_with_refs(
                &ToolScope {
                    source_id: kept.clone(),
                    run: 1,
                    epoch: memory.epoch(),
                },
                ToolEvent::Request {
                    call_id: "call-wm".into(),
                    tool: "read_working_memory".into(),
                    arguments: json!({"secret":"WM_ARGUMENT"}),
                },
                ToolRefs::default().working_memory(wm.resource.clone(), wm.row.version),
            )
            .await
            .unwrap();
        // A pending request on the source that is then forgotten outright.
        memory
            .record_tool(
                &ToolScope {
                    source_id: forgotten.clone(),
                    run: 1,
                    epoch: memory.epoch(),
                },
                ToolEvent::Request {
                    call_id: "call-forgotten".into(),
                    tool: "lookup".into(),
                    arguments: json!({"secret":"FORGOTTEN_ARGUMENT"}),
                },
            )
            .await
            .unwrap();
        memory
            .forget(
                &json!({
                    "source_ids":[forgotten],
                    "expected_markdown":wm.row.markdown,
                    "replacement_markdown":wm.row.markdown,
                    "working_memory_version":wm.row.version,
                    "memory_epoch":wm.epoch,
                    "working_memory_resource":wm.resource,
                }),
                None,
            )
            .await
            .unwrap();
        memory.quiesce().await;
        drop(memory);

        let memory = open(&path);
        let window = memory
            .history_for(None, memory.epoch())
            .window(HistorySelection::Recent)
            .await
            .unwrap();
        assert!(
            window.notices.is_none(),
            "removed and forgotten requests must stay hidden"
        );
        // The kept source is still formal history, so the exclusion above is the
        // removed flag, not a missing source.
        let encoded = serde_json::to_string(&window).unwrap();
        assert!(encoded.contains("保留的来源"));
        assert!(!encoded.contains("WM_ARGUMENT"));
        assert!(!encoded.contains("FORGOTTEN_ARGUMENT"));
        memory.quiesce().await;
        drop(memory);
        std::fs::remove_dir_all(path).unwrap();
    }
}
