//! Parsed observation text and its host ranges.
use serde::{Deserialize, Serialize};

use super::HistoryFragment;

/// A validated response and its untouched provider output. The host owns the
/// range attribution and keeps the returned boundary separate until commit.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObservationOutput {
    pub raw: String,
    pub log: ObservationLog,
}

/// Observe an actual history range page through the configured maintenance
/// adapter. Generation alone never advances history coverage.
pub async fn observe(
    summarize: &crate::Summarize,
    page: &super::HistoryRangePage,
    previous: &str,
) -> Result<ObservationOutput, String> {
    observe_with_hints(summarize, page, previous, true).await
}

pub(super) async fn observe_with_hints(
    summarize: &crate::Summarize,
    page: &super::HistoryRangePage,
    previous: &str,
    continuation_hints: bool,
) -> Result<ObservationOutput, String> {
    if page.fragments().is_empty() || page.candidate_boundary().is_none() {
        return Err("observation requires a nonempty history range and boundary".into());
    }
    let input: serde_json::Value = serde_json::from_str(page.input())
        .map_err(|error| format!("invalid observation history input: {error}"))?;
    use chrono::TimeZone;
    let source_times = page.fragments().iter().map(|fragment| {
        let at_ms = fragment.part.get("at_ms").or_else(|| fragment.message.get("at_ms"))
            .and_then(serde_json::Value::as_u64)
            .and_then(|value| i64::try_from(value).ok())
            .ok_or("observation source timestamp is missing or invalid")?;
        let local = chrono::Local.timestamp_millis_opt(at_ms).single()
            .ok_or("observation source timestamp is out of range")?;
        Ok(serde_json::json!({"message_id":fragment.message_id,"part_index":fragment.part_index,"at_ms":at_ms,"local_time":local.to_rfc3339()}))
    }).collect::<Result<Vec<_>, &str>>()?;
    let envelope = serde_json::json!({
        "phase": "observation_text",
        "previous_observations": previous,
        "source_times": source_times,
        "continuation_hints": continuation_hints,
        "messages": input,
    })
    .to_string();
    if !summarize.fits(&envelope, "") {
        return Err("observation request exceeds the maintenance budget".into());
    }
    let raw = summarize
        .extract(Some(envelope), Vec::new(), String::new(), String::new())
        .await?;
    let log = parse(&raw, page.fragments())?;
    // The pinned Observer can still emit continuation sections for a background
    // request. Preserve that metadata as data; activation decides its lifetime.
    Ok(ObservationOutput { raw, log })
}

/// Parsed observation text plus the host ranges it was projected from.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ObservationLog {
    /// Normalized observation text, ordered by date and time.
    pub text: String,
    /// Host ranges the text covers, in the same order.
    pub ranges: Vec<ObservationRange>,
    /// The model's current-task hint, when it emitted one.
    pub current_task: Option<String>,
    /// The model's suggested-response hint, when it emitted one.
    pub suggested_response: Option<String>,
}

/// One host range an observation block was projected from.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ObservationRange {
    /// Formal message the block came from.
    pub message_id: String,
    /// Source the message belongs to.
    pub source_id: String,
    /// Message revision the range was read at.
    pub revision: u64,
    /// Part index within the message.
    pub part_index: usize,
    /// Character offset where the range starts.
    pub char_start: usize,
    /// Character offset where the range ends.
    pub char_end: usize,
}

fn sanitize_output(output: &str) -> Result<String, String> {
    use std::collections::HashMap;
    const LIMIT: usize = 10_000;
    let sanitized = output
        .lines()
        .map(|line| {
            if line.encode_utf16().count() > LIMIT {
                let mut units = 0;
                let prefix: String = line
                    .chars()
                    .take_while(|ch| {
                        units += ch.len_utf16();
                        units <= LIMIT
                    })
                    .collect();
                format!("{prefix} … [truncated]")
            } else {
                line.to_owned()
            }
        })
        .collect::<Vec<_>>();
    let mut runs: Vec<(&str, usize)> = Vec::new();
    for line in &sanitized {
        if let Some((_, count)) = runs.last_mut().filter(|(last, _)| *last == line) {
            *count += 1;
        } else {
            runs.push((line, 1));
        }
    }
    let mut run_counts = HashMap::new();
    for (line, _) in &runs {
        *run_counts.entry(*line).or_insert(0usize) += 1;
    }
    let mut lines = Vec::new();
    for (line, count) in runs {
        let size = line.encode_utf16().count() + 1;
        let count = if run_counts[line] == 1 && count.saturating_mul(size) <= LIMIT {
            1
        } else {
            count
        };
        lines.extend(std::iter::repeat_n(line, count));
    }
    if output.encode_utf16().count() >= 2000 {
        let mut counts = HashMap::new();
        let mut total = 0usize;
        let mut duplicates = 0usize;
        for line in &lines {
            let line = line.trim();
            if line.encode_utf16().count() < 24 {
                continue;
            }
            total += 1;
            let n = counts.entry(line).or_insert(0usize);
            *n += 1;
            if *n > 1 {
                duplicates += 1;
            }
        }
        if total >= 20 && duplicates * 2 > total {
            return Err("degenerate observation repetition".into());
        }
        let window_text: Vec<u16> = lines
            .iter()
            .filter(|line| {
                let len = line.encode_utf16().count();
                line.trim().encode_utf16().count() >= 24 && len <= LIMIT
            })
            .copied()
            .collect::<Vec<_>>()
            .join("\n")
            .encode_utf16()
            .collect();
        if window_text.len() >= 2000 {
            let step = (window_text.len() / 50).max(1);
            let mut windows = HashMap::new();
            let mut total = 0usize;
            let mut duplicates = 0usize;
            for start in (0..=window_text.len() - 200).step_by(step) {
                total += 1;
                let count = windows
                    .entry(&window_text[start..start + 200])
                    .or_insert(0usize);
                *count += 1;
                if *count > 1 {
                    duplicates += 1;
                }
            }
            if total > 5 && duplicates * 5 > total * 2 {
                return Err("degenerate observation repetition".into());
            }
        }
        let mut shorts: HashMap<&str, (usize, usize)> = HashMap::new();
        let exceeds = |shorts: &HashMap<&str, (usize, usize)>| {
            shorts
                .values()
                .filter(|(n, _)| *n > 1)
                .map(|(_, size)| size)
                .sum::<usize>()
                .saturating_sub(1)
                > LIMIT
        };
        for line in &lines {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }
            if trimmed.encode_utf16().count() >= 24 {
                if exceeds(&shorts) {
                    return Err("degenerate observation repetition".into());
                }
                shorts.clear();
            } else if !trimmed.starts_with("Date:")
                && !(trimmed.starts_with('<') && trimmed.ends_with('>'))
            {
                let item = shorts.entry(trimmed).or_default();
                item.0 += 1;
                item.1 += line.encode_utf16().count() + 1;
            }
        }
        if exceeds(&shorts) {
            return Err("degenerate observation repetition".into());
        }
    }
    Ok(sanitized.join("\n"))
}

/// Validate and normalize the provider content independently of host ranges.
pub(super) fn parse_content(
    output: &str,
) -> Result<(String, Option<String>, Option<String>), String> {
    let sanitized = sanitize_output(output)?;
    let output = sanitized.as_str();
    fn sections(output: &str, name: &str) -> Result<Vec<String>, String> {
        let open = format!("<{name}>");
        let close = format!("</{name}>");
        let mut result = Vec::new();
        let mut active: Option<String> = None;
        for line in output.lines() {
            let anchored = line.trim_start_matches([' ', '\t']);
            if let Some(content) = active.as_mut() {
                if let Some(tail) = anchored.strip_prefix(&close) {
                    if !tail.trim().is_empty() {
                        return Err(format!("invalid {name} closing line"));
                    }
                    result.push(content.trim().to_owned());
                    active = None;
                } else {
                    if !content.is_empty() {
                        content.push('\n');
                    }
                    content.push_str(line);
                }
            } else if let Some(rest) = anchored.strip_prefix(&open) {
                if let Some((content, tail)) = rest.split_once(&close) {
                    if !tail.trim().is_empty() {
                        return Err(format!("invalid {name} closing line"));
                    }
                    result.push(content.trim().to_owned());
                } else {
                    active = Some(rest.to_owned());
                }
            } else if anchored.starts_with(&close) {
                return Err(format!("unexpected {name} closing tag"));
            }
        }
        if active.is_some() {
            return Err(format!("unclosed {name} section"));
        }
        Ok(result)
    }
    fn date(line: &str) -> bool {
        let Some(value) = line.strip_prefix("Date: ") else {
            return false;
        };
        let parts: Vec<_> = value.split_whitespace().collect();
        parts.len() == 3
            && [
                "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
            ]
            .contains(&parts[0])
            && parts[1]
                .strip_suffix(',')
                .and_then(|d| d.parse::<u8>().ok())
                .is_some_and(|d| (1..=31).contains(&d))
            && parts[2].len() == 4
            && parts[2].bytes().all(|b| b.is_ascii_digit())
    }
    /// Minutes since midnight and the entry text for a timed line, or `None`
    /// when the line does not carry a 24-hour `(HH:MM)` stamp. Validation and
    /// ordering share this parser so the accepted format has one definition.
    fn entry(line: &str) -> Option<(u16, &str)> {
        let rest = line.strip_prefix("* ")?;
        let rest = ["🔴", "🟡", "🟢", "✅"]
            .iter()
            .find_map(|mark| rest.strip_prefix(mark))?;
        let rest = rest.trim_start().strip_prefix('(')?;
        let (time, text) = rest.split_once(')')?;
        let (hours, minutes) = time.split_once(':')?;
        if hours.len() != 2 || minutes.len() != 2 {
            return None;
        }
        let hours: u16 = hours.parse().ok()?;
        let minutes: u16 = minutes.parse().ok()?;
        (hours < 24 && minutes < 60).then_some((hours * 60 + minutes, text))
    }
    fn timed_entry(line: &str) -> bool {
        entry(line).is_some_and(|(_, text)| !text.trim().is_empty())
    }
    let text = sections(output, "observations")?
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("\n");
    let mut has_date = false;
    let mut has_entry = false;
    let mut group_has_entry = false;
    for line in text.lines() {
        if line.trim().is_empty() {
            continue;
        }
        if line.starts_with("Date:") {
            if !date(line) || (has_date && !group_has_entry) {
                return Err("invalid observation date group".into());
            }
            has_date = true;
            group_has_entry = false;
        } else if !line.starts_with(char::is_whitespace) && has_date && timed_entry(line) {
            has_entry = true;
            group_has_entry = true;
        } else if line.starts_with(char::is_whitespace)
            && group_has_entry
            && line.trim_start().starts_with("* ")
            && line.trim_start().len() > 2
        {
            // Upstream groups related tool actions as indented sub-bullets.
        } else {
            return Err("invalid observation entry".into());
        }
    }
    if !has_entry || !group_has_entry {
        return Err("empty observation log".into());
    }
    // All top-level items passed the 24-hour parser above, so ordering each
    // date group is unambiguous. Keep nested tool results with their parent.
    let mut ordered = Vec::new();
    let mut items: Vec<(u16, Vec<&str>)> = Vec::new();
    let flush = |items: &mut Vec<(u16, Vec<&str>)>, ordered: &mut Vec<String>| {
        items.sort_by_key(|(minute, _)| *minute);
        for (_, lines) in items.drain(..) {
            ordered.extend(lines.into_iter().map(str::to_owned));
        }
    };
    for line in text.lines() {
        if line.starts_with("Date:") {
            flush(&mut items, &mut ordered);
            ordered.push(line.to_owned());
        } else if line.starts_with("* ")
            && let Some((minute, _)) = entry(line)
        {
            items.push((minute, vec![line]));
        } else if let Some((_, lines)) = items.last_mut() {
            lines.push(line);
        } else {
            ordered.push(line.to_owned());
        }
    }
    flush(&mut items, &mut ordered);
    let text = ordered.join("\n");
    let hint = |name| -> Result<Option<String>, String> {
        Ok(sections(output, name)?.into_iter().find(|s| !s.is_empty()))
    };
    Ok((text, hint("current-task")?, hint("suggested-response")?))
}

/// Parse a model response and attach the exact input ranges on the host. The
/// range set attributes the whole block, not individual claims within it.
pub fn parse(output: &str, fragments: &[HistoryFragment]) -> Result<ObservationLog, String> {
    let (text, current_task, suggested_response) = parse_content(output)?;
    let ranges = fragments
        .iter()
        .map(|fragment| {
            let source_id = fragment
                .message
                .get("source_id")
                .and_then(|value| value.as_str())
                .filter(|s| !s.is_empty())
                .ok_or("missing source identity")?;
            if fragment.message_id.is_empty()
                || fragment.char_end <= fragment.char_start
                || fragment.payload.chars().count() != fragment.char_end - fragment.char_start
            {
                return Err("invalid observation input range");
            }
            Ok(ObservationRange {
                message_id: fragment.message_id.clone(),
                source_id: source_id.into(),
                revision: fragment.revision,
                part_index: fragment.part_index,
                char_start: fragment.char_start,
                char_end: fragment.char_end,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    if ranges.is_empty() {
        return Err("observation has no input ranges".into());
    }
    Ok(ObservationLog {
        text,
        ranges,
        current_task,
        suggested_response,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn fragment() -> HistoryFragment {
        HistoryFragment {
            message_id: "m1".into(),
            revision: 2,
            part_index: 1,
            char_start: 3,
            char_end: 6,
            encoding: "text".into(),
            payload: "abc".into(),
            message: json!({"source_id":"s1"}),
            part: json!({}),
        }
    }

    #[test]
    fn dated_observations_keep_text_and_host_range() {
        let output = "<observations>\nDate: Dec 5, 2025\n* 🔴 (14:30) User did not buy 3 apples.\n  * -> Tool returned 0 results; not yet spoken.\n* ✅ (14:31) Search completed.\n</observations>";
        let log = parse(output, &[fragment()]).unwrap();
        assert!(log.text.contains("did not buy 3 apples"));
        assert!(log.text.contains("not yet spoken"));
        assert_eq!(log.ranges[0].source_id, "s1");
        assert_eq!((log.ranges[0].char_start, log.ranges[0].char_end), (3, 6));
    }
    #[test]
    fn rejects_unusable_and_obsolete_outputs_without_coverage() {
        for output in [
            "{\"observations\":[],\"reflection\":\"\"}",
            "<observations></observations>",
            "<observations>Date: Dec 5, 2025</observations>",
            "<observations>\nDate: Dec 5, 2025\n* 🔴 (25:00) invalid\n</observations>",
            "<observations>\nDate: Dec 5, 2025\n* 🔴 (12:00) fact\n",
            "<observations>\nDate: Dec 5, 2025\n* 🔴 (12:00) fact\n</observations><observations>x</observations>",
        ] {
            assert!(parse(output, &[fragment()]).is_err(), "accepted {output}");
        }
        assert!(
            parse(
                "<observations>\nDate: Dec 5, 2025\n* 🟡 (12:00) fact\n</observations>",
                &[]
            )
            .is_err()
        );
        let mut invalid = fragment();
        invalid.char_end = 100;
        assert!(
            parse(
                "<observations>\nDate: Dec 5, 2025\n* 🟡 (12:00) fact\n</observations>",
                &[invalid]
            )
            .is_err()
        );
    }

    #[test]
    fn quoted_inline_tags_do_not_create_continuations_or_end_observations() {
        let output = "<observations>\nDate: Dec 5, 2025\n* 🔴 (14:30) Fiction quoted <current-task>ship the plan</current-task> and </observations>.\n* 🟡 (14:31) The story continues.\n</observations>";
        let result = parse(output, &[fragment()]).unwrap();
        assert!(result.text.contains("The story continues"));
        assert!(
            result
                .text
                .contains("<current-task>ship the plan</current-task>")
        );
        assert_eq!(result.current_task, None);
    }

    #[test]
    fn orders_multiple_date_blocks_and_keeps_children_with_parent() {
        let output = "<observations>\nDate: Dec 5, 2025\n* 🔴 (14:31) Later.\n  * -> Later detail.\n* 🟡 (14:30) Earlier.\n  * -> Earlier detail.\n</observations>\n<observations>\nDate: Dec 6, 2025\n* ✅ (09:00) Done.\n</observations>";
        let log = parse(output, &[fragment()]).unwrap();
        assert!(log.text.find("Earlier detail").unwrap() < log.text.find("Later.").unwrap());
        assert!(log.text.contains("Date: Dec 6, 2025"));
    }

    #[test]
    fn bounds_long_lines_and_rejects_degenerate_output() {
        let output = format!(
            "<observations>\nDate: Dec 5, 2025\n* 🔴 (12:00) {}\n</observations>",
            "a".repeat(10_100)
        );
        let log = parse(&output, &[fragment()]).unwrap();
        assert!(log.text.contains(" … [truncated]"));
        assert!(!log.text.contains(&"a".repeat(10_100)));
        let mut looping = String::from("<observations>\nDate: Dec 5, 2025\n");
        for _ in 0..30 {
            looping.push_str("* 🔴 (12:00) a repeated substantial detail.\n* 🟡 (12:01) another repeated substantial detail.\n");
        }
        looping.push_str("</observations>");
        assert!(parse(&looping, &[fragment()]).is_err());
    }

    #[test]
    fn preserves_continuations_and_unlimited_entries() {
        let mut output = String::from("<observations>\nDate: Dec 5, 2025\n");
        for index in 0..81 {
            output.push_str(&format!(
                "* 🟢 (12:00) Fiction: character saw {index} stars.\n"
            ));
        }
        output.push_str("</observations>\n<current-task>Wait for the user</current-task>\n<suggested-response>Ask which story to continue</suggested-response>");
        let log = parse(&output, &[fragment()]).unwrap();
        assert_eq!(
            log.text
                .lines()
                .filter(|line| line.starts_with('*'))
                .count(),
            81
        );
        assert!(log.text.contains("Fiction: character saw 80 stars"));
        assert_eq!(log.current_task.as_deref(), Some("Wait for the user"));
        assert_eq!(
            log.suggested_response.as_deref(),
            Some("Ask which story to continue")
        );
        let encoded = serde_json::to_string(&log).unwrap();
        let restored: ObservationLog = serde_json::from_str(&encoded).unwrap();
        assert_eq!(restored.text, log.text);
        assert_eq!(restored.ranges, log.ranges);
    }
}
