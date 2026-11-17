//! The 反思 protocol for the thread text log: a candidate is prepared from one
//! snapshot and later replaces only that snapshot.
//!
//! The candidate records the covered log snapshot and the 遗忘代次 it was
//! generated under. Activation replaces exactly that snapshot and keeps blocks
//! appended while the model ran. A failed ladder aborts the current turn and is
//! not recorded, so the next turn or restart can retry the same input.

use super::*;

const COMPRESSION_GUIDANCE: [&str; 5] = [
    "",
    r#"## COMPRESSION REQUIRED

Your previous reflection was the same size or larger than the original observations.

Please re-process with slightly more compression:
- Towards the beginning, condense more observations into higher-level reflections
- Closer to the end, retain more fine details (recent context matters more)
- Memory is getting long - use a more condensed style throughout
- Combine related items more aggressively but do not lose important specific details of names, places, events, and people
- Combine repeated similar tool calls (e.g. multiple file views, searches, or edits in the same area) into a single summary line describing what was explored/changed and the outcome
- Preserve ✅ completion markers — they are memory signals that tell the assistant what is already resolved and help prevent repeated work
- Preserve the concrete resolved outcome captured by ✅ markers so the assistant knows what exactly is done

Aim for a 8/10 detail level."#,
    r#"## AGGRESSIVE COMPRESSION REQUIRED

Your previous reflection was still too large after compression guidance.

Please re-process with much more aggressive compression:
- Towards the beginning, heavily condense observations into high-level summaries
- Closer to the end, retain fine details (recent context matters more)
- Memory is getting very long - use a significantly more condensed style throughout
- Combine related items aggressively but do not lose important specific details of names, places, events, and people
- Combine repeated similar tool calls (e.g. multiple file views, searches, or edits in the same area) into a single summary line describing what was explored/changed and the outcome
- If the same file or module is mentioned across many observations, merge into one entry covering the full arc
- Preserve ✅ completion markers — they are memory signals that tell the assistant what is already resolved and help prevent repeated work
- Preserve the concrete resolved outcome captured by ✅ markers so the assistant knows what exactly is done
- Remove redundant information and merge overlapping observations

Aim for a 6/10 detail level."#,
    r#"## CRITICAL COMPRESSION REQUIRED

Your previous reflections have failed to compress sufficiently after multiple attempts.

Please re-process with maximum compression:
- Summarize the oldest observations (first 50-70%) into brief high-level paragraphs — only key facts, decisions, and outcomes
- For the most recent observations (last 30-50%), retain important details but still use a condensed style
- Ruthlessly merge related observations — if 10 observations are about the same topic, combine into 1-2 lines
- Combine all tool call sequences (file views, searches, edits, builds) into outcome-only summaries — drop individual steps entirely
- Drop procedural details (tool calls, retries, intermediate steps) — keep only final outcomes
- Drop observations that are no longer relevant or have been superseded by newer information
- Preserve ✅ completion markers — they are memory signals that tell the assistant what is already resolved and help prevent repeated work
- Preserve the concrete resolved outcome captured by ✅ markers so the assistant knows what exactly is done
- Preserve: names, dates, decisions, errors, user preferences, and architectural choices

Aim for a 4/10 detail level."#,
    r#"## EXTREME COMPRESSION REQUIRED

Multiple compression attempts have failed. The content may already be dense from a prior reflection.

You MUST dramatically reduce the number of observations while keeping the standard observation format (date groups with bullet points and priority emojis):
- Tool call observations are the biggest source of bloat. Collapse ALL tool call sequences into outcome-only observations — e.g. 10 observations about viewing/searching/editing files become 1 observation about what was actually learned or achieved (e.g. "Investigated auth module and found token validation was skipping expiry check")
- Never preserve individual tool calls (viewed file X, searched for Y, ran build) — only preserve what was discovered or accomplished
- Consolidate many related observations into single, more generic observations
- Merge all same-day date groups into at most 2-3 date groups per day
- For older content, each topic or task should be at most 1-2 observations capturing the key outcome
- For recent content, retain more detail but still merge related items aggressively
- If multiple observations describe incremental progress on the same task, keep only the final state
- Preserve ✅ completion markers and their outcomes but merge related completions into fewer lines
- Preserve: user preferences, key decisions, architectural choices, and unresolved issues

Aim for a 2/10 detail level. Fewer, more generic observations are better than many specific ones that exceed the budget."#,
];

/// Generate one text-log reflection using the pinned finite compression ladder.
/// A failed ladder aborts the current turn; it is not recorded as an attempted
/// snapshot, so the next turn or restart can retry the same unchanged input.
pub(super) async fn prepare_text(memory: &MemoryStore, epoch: u64) -> Result<bool, String> {
    let _owner = memory.reflection_owner.try_lock().map_err(|_| {
        "text reflection is already in progress; retry the current input".to_owned()
    })?;
    prepare_text_from_level(memory, epoch, 0).await
}

async fn prepare_text_from_level(
    memory: &MemoryStore,
    epoch: u64,
    start: u8,
) -> Result<bool, String> {
    if start > 4 {
        return Err("invalid reflection compression level".into());
    }
    let snapshot = memory
        .store
        .reflection_snapshot(epoch)
        .map_err(|e| e.to_string())?;
    if snapshot.text.is_empty()
        || !memory
            .store
            .text_reflection_needed(&snapshot)
            .map_err(|e| e.to_string())?
    {
        return Ok(false);
    }
    let threshold = memory.budget.reflection_activation_tokens;
    for level in start..=4u8.min(start.saturating_add(3)) {
        let guidance = COMPRESSION_GUIDANCE[level as usize];
        let envelope = json!({"phase":"reflection_text", "observations":snapshot.text, "compression_level":level, "guidance":guidance}).to_string();
        if !memory.summarize.fits(&envelope, "") {
            return Err("reflection request exceeds the maintenance budget".into());
        }
        let raw = memory
            .summarize
            .extract(Some(envelope), Vec::new(), String::new(), String::new())
            .await?;
        let Ok((text, _, _)) = log::parse_content(&raw) else {
            continue;
        };
        if text == snapshot.text {
            continue;
        }
        if estimate_tokens(&text) < threshold || level == 4u8.min(start.saturating_add(3)) {
            let jobs = memory.jobs.lock().expect("jobs").clone();
            let _gate = match jobs.as_ref() {
                Some(jobs) => Some(jobs.lock_memory_commit().await),
                None => None,
            };
            if jobs
                .as_ref()
                .is_some_and(|jobs| jobs.has_incomplete_forget())
            {
                return Err("text reflection unavailable during incomplete forget".into());
            }
            let doc = memory.doc.lock().await;
            if doc.generation != epoch || doc.pending_forget.is_some() || doc.forget_recovery_marker
            {
                return Ok(false);
            }
            return memory
                .store
                .prepare_text_reflection(snapshot, raw)
                .map_err(|e| e.to_string());
        }
    }
    Err("reflection returned empty, duplicate or degenerate output; previous log retained".into())
}

#[cfg(test)]
mod text_tests {
    use super::*;
    use crate::memory::tests::{clock_at, immediate_budget, open_chunked_budget};

    #[tokio::test]
    async fn compression_start_two_reaches_level_four() {
        let levels = Arc::new(StdMutex::new(Vec::new()));
        let model = Summarize::unmeasured(Arc::new({
            let levels = Arc::clone(&levels);
            move |previous, _, _, _| {
                let levels = Arc::clone(&levels);
                Box::pin(async move {
                    let envelope: Value =
                        serde_json::from_str(previous.as_deref().unwrap()).unwrap();
                    let fact = if envelope["phase"] == "reflection_text" {
                        levels
                            .lock()
                            .unwrap()
                            .push(envelope["compression_level"].as_u64().unwrap());
                        "a distinct condensed fact still above the small threshold"
                    } else {
                        "the original detailed observation"
                    };
                    Ok(format!(
                        "<observations>\nDate: Jan 1, 1970\n* 🔴 (00:00) {fact}.\n</observations>"
                    ))
                })
            }
        }));
        let (dir, initial) =
            open_chunked_budget("m21-level-four", model.clone(), immediate_budget());
        drop(initial);
        let budget = MemoryBudget {
            reflection_activation_tokens: 1,
            ..MemoryBudget::default()
        };
        let memory =
            Arc::new(MemoryStore::open_with_budget(&dir, model, clock_at(9_000), budget).unwrap());
        memory
            .record_input("a fact", &crate::turn::TurnGate::new(), 0)
            .await
            .unwrap()
            .unwrap();
        assert!(memory.maintain(true, None).await.unwrap());
        assert!(prepare_text_from_level(&memory, 0, 2).await.unwrap());
        assert_eq!(*levels.lock().unwrap(), [2, 3, 4]);
        assert!(memory.store.activate_text_reflection(0).unwrap());
        assert!(
            memory
                .store
                .text_observation_state(0)
                .unwrap()
                .text
                .contains("distinct condensed fact")
        );
        drop(memory);
        fs::remove_dir_all(dir).unwrap();
    }
}
