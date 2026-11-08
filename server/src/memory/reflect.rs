//! The 反思 protocol: a candidate is prepared from one snapshot and later
//! replaces only that snapshot.
//!
//! 反思 rewrites the active 观察 log, so a candidate records the covered
//! observation identities and the 遗忘代次 it was generated under. Activation
//! replaces exactly the covered prefix and keeps 观察 appended while the model
//! ran; the covered 观察 the result does not keep move to the archive, which
//! recall and forgetting still reach but no model request carries. One snapshot
//! gets a bounded number of attempts, so a log the model cannot compress is
//! left as it is instead of being re-reflected forever.

use super::*;

/// How often one active-log snapshot may be sent to the 反思 model. Only a
/// change to that log — a new 观察 or a correction — starts a fresh budget.
const MAX_ATTEMPTS: u32 = 3;

/// A 反思 result that is durable but not yet the active log.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PreparedReflection {
    /// The 遗忘代次 (document generation) the candidate was generated under.
    epoch: u64,
    /// Active observation identities the request carried, in log order.
    covered: Vec<String>,
    /// The replacement log, exactly as activation must install it.
    observations: Vec<ExtractedObservation>,
    reflection: String,
}

/// How many 反思 attempts one snapshot already spent.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Attempt {
    covered: Vec<String>,
    attempts: u32,
}

fn active_ids(doc: &Document) -> Vec<String> {
    doc.observations
        .iter()
        .map(|observation| observation.id.clone())
        .collect()
}

/// Whether a 反思 result is smaller than the log it replaces. Both measures
/// must shrink: a result with fewer entries can still be larger once each
/// entry carries more text, and accepting it would commit a log that is no
/// closer to the reflection target.
pub(super) fn reduces(previous: &[Observation], next: &[Observation]) -> bool {
    next.len() < previous.len()
        && estimate_tokens(&json!(next).to_string()) < estimate_tokens(&json!(previous).to_string())
}

/// Turn one 反思 reply into the replacement log for `covered`, or say why it
/// must be refused.
///
/// Only observations the request carried may be cited, and the result must
/// both drop entries and shrink the serialized log. Facts the merged log no
/// longer states stay recoverable through the archived observations and
/// recall, so a 反思 is not required to name every historical source.
fn replacement(
    doc: &Document,
    covered: &[Observation],
    entries: Vec<ExtractedObservation>,
) -> Result<(Vec<Observation>, u64), String> {
    if entries.is_empty() {
        return Err("reflection discarded every observation; previous log retained".into());
    }
    let supplied: HashSet<String> = covered
        .iter()
        .flat_map(|observation| observation.source_ids.iter().cloned())
        .collect();
    check_entries(doc, &supplied, &entries)?;
    let mut replaced = doc.clone();
    replaced.observations.clear();
    apply_entries(doc, &mut replaced, entries, &supplied, true)?;
    if !reduces(covered, &replaced.observations) {
        return Err("reflection did not reduce the observation log; previous log retained".into());
    }
    // The next identity counter moves with the replacement, so its new 观察
    // identities stay below the stored counter.
    Ok((replaced.observations, replaced.next_id))
}

impl PreparedReflection {
    fn new(doc: &Document, extraction: Extraction) -> Result<Self, String> {
        if extraction.profile.is_some()
            || extraction
                .observations
                .iter()
                .any(|entry| !entry.supersedes.is_empty())
        {
            return Err(
                "reflection must replace observations without editing profile or superseding IDs"
                    .into(),
            );
        }
        replacement(doc, &doc.observations, extraction.observations.clone())?;
        Ok(Self {
            epoch: doc.generation,
            covered: active_ids(doc),
            observations: extraction.observations,
            reflection: extraction.reflection,
        })
    }

    /// The document after activation, or why this candidate must be discarded.
    fn apply(self, doc: &Document) -> Result<Document, String> {
        if doc.generation != self.epoch {
            return Err("the 遗忘代次 changed after the reflection was prepared".into());
        }
        let covered = doc
            .observations
            .get(..self.covered.len())
            .filter(|prefix| {
                prefix
                    .iter()
                    .map(|observation| observation.id.as_str())
                    .eq(self.covered.iter().map(String::as_str))
            })
            .ok_or("the observation log changed before the reflection was activated")?;
        // Reuse identities only from the covered snapshot: the tail was never
        // shown to the model, so it cannot be the entry this reply keeps.
        let mut snapshot = doc.clone();
        snapshot.observations = covered.to_vec();
        let (replacement, allocated) = replacement(&snapshot, covered, self.observations)?;
        let kept: HashSet<&str> = replacement
            .iter()
            .map(|observation| observation.id.as_str())
            .collect();
        let mut next = doc.clone();
        // The stored counter must pass every identity the replacement allocated,
        // or the document cannot be reopened.
        next.next_id = next.next_id.max(allocated);
        // The covered 观察 leave the model log but not the store: recall and
        // forgetting still reach them, while the active log stays bounded.
        next.archived.extend(
            covered
                .iter()
                .filter(|observation| !kept.contains(observation.id.as_str()))
                .cloned(),
        );
        next.observations = replacement;
        next.observations
            .extend(doc.observations[self.covered.len()..].iter().cloned());
        next.reflection = self.reflection;
        next.prepared_reflection = None;
        next.reflection_attempt = None;
        Ok(next)
    }
}

fn note_failure(store: &Store, doc: &mut Document, covered: Vec<String>) -> Result<(), String> {
    let attempts = match &doc.reflection_attempt {
        Some(attempt) if attempt.covered == covered => attempt.attempts.saturating_add(1),
        _ => 1,
    };
    let mut next = doc.clone();
    next.reflection_attempt = Some(Attempt { covered, attempts });
    commit(store, doc, next).map_err(|error| {
        format!("memory persistence failed: {error}; the 反思 attempt was not recorded")
    })
}

/// Persist one 反思 result as a candidate, or record the failed attempt.
///
/// Generation alone replaces nothing: the active log stays visible until
/// activation. `extraction` is the model reply or the error that produced none.
/// Returns `false` when the 遗忘代次 the result was generated under no longer
/// holds: a 遗忘 landed while the model ran, so its result describes text that
/// is gone.
pub(super) async fn prepare(
    memory: &MemoryStore,
    epoch: u64,
    extraction: Result<Extraction, String>,
) -> Result<bool, String> {
    let mut doc = memory.doc.lock().await;
    if doc.generation != epoch {
        return Ok(false);
    }
    let covered = active_ids(&doc);
    if covered.is_empty() {
        return Ok(false);
    }
    let candidate =
        match extraction.and_then(|extraction| PreparedReflection::new(&doc, extraction)) {
            Ok(candidate) => candidate,
            Err(reason) => {
                note_failure(&memory.store, &mut doc, covered)?;
                return Err(reason);
            }
        };
    let mut next = doc.clone();
    next.prepared_reflection = Some(candidate);
    next.reflection_attempt = None;
    commit(&memory.store, &mut doc, next).map_err(|error| {
        format!("memory persistence failed: {error}; the 反思 candidate was not prepared")
    })?;
    Ok(true)
}

/// What one activation attempt did to the prepared 反思.
pub(super) enum Activation {
    /// The candidate replaced its covered snapshot.
    Activated,
    /// Nothing became active: either no candidate is prepared or it is not due
    /// yet and stays durable for a later pass.
    Waiting,
    /// The candidate no longer matched the active log and was discarded.
    Discarded,
}

/// Activate the prepared 反思 once `due`, if it still covers the log prefix.
///
/// A candidate prepared before an append still activates: only its own covered
/// snapshot is replaced and the appended tail stays. A candidate whose covered
/// prefix changed (a correction, a 遗忘, or replaced entries) is discarded in
/// its own commit, so no observation is lost or duplicated.
pub(super) async fn activate(memory: &MemoryStore, due: bool) -> Result<Activation, String> {
    let mut doc = memory.doc.lock().await;
    let Some(candidate) = doc.prepared_reflection.clone().filter(|_| due) else {
        return Ok(Activation::Waiting);
    };
    let _guard = memory.text_commit.lock().expect("memory text");
    match candidate.apply(&doc) {
        Ok(next) => {
            commit(&memory.store, &mut doc, next).map_err(|error| {
                format!(
                    "memory persistence failed: {error}; the 反思 candidate is still prepared and the previous log is retained"
                )
            })?;
            Ok(Activation::Activated)
        }
        Err(reason) => {
            tracing::info!(%reason, "prepared 反思 discarded; the previous log is retained");
            let mut discard = doc.clone();
            discard.prepared_reflection = None;
            commit(&memory.store, &mut doc, discard).map_err(|error| {
                format!(
                    "memory persistence failed: {error}; the discarded 反思 candidate is still prepared"
                )
            })?;
            Ok(Activation::Discarded)
        }
    }
}

/// Whether one more 反思 attempt may start for the active log's snapshot.
pub(super) fn attempts_left(doc: &Document) -> bool {
    match &doc.reflection_attempt {
        Some(attempt) if attempt.covered == active_ids(doc) => attempt.attempts < MAX_ATTEMPTS,
        _ => true,
    }
}

/// Validate a stored candidate against the log it claims to replace, so a
/// damaged file is refused instead of activated. A candidate may cover a
/// strict prefix: observations appended while it waited are the tail it never
/// saw. An attempt only bounds retries and may name a snapshot that has since
/// changed, so it needs no identity check here.
pub(super) fn validate(doc: &Document) -> bool {
    doc.prepared_reflection.as_ref().is_none_or(|prepared| {
        !prepared.covered.is_empty()
            && doc
                .observations
                .iter()
                .map(|observation| observation.id.as_str())
                .take(prepared.covered.len())
                .eq(prepared.covered.iter().map(String::as_str))
            && prepared.observations.iter().all(|entry| {
                !entry.source_ids.is_empty()
                    && entry
                        .source_ids
                        .iter()
                        .all(|id| doc.sources.iter().any(|source| &source.id == id))
            })
    }) && doc
        .reflection_attempt
        .as_ref()
        .is_none_or(|attempt| attempt.attempts > 0)
}
