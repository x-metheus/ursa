//! Cross-store explicit forgetting. Single-file durability stays in DurableFile.
//!
//! The persisted intent is the already-authorized deletion, not another request
//! to interpret on recovery. Reads/open may finish its memory/profile writes;
//! only Transaction, under the Job commit gate, may qualify paired release.
use super::*;

/// Job invalidation is durable before this intent is saved. Keep the existing
/// schema-3 representation: absence means no text deletion was authorized.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct PendingForget {
    source_ids: Vec<String>,
    profile: Option<String>,
    expected_profile: String,
}

impl PendingForget {
    /// Selection (explicit recalled IDs) is distinct from authorizing their
    /// removal and the exact profile replacement against the current text.
    fn authorize(
        memory: &MemoryStore,
        doc: &Document,
        args: &Value,
        ids: Vec<String>,
    ) -> Result<Self, String> {
        for id in &ids {
            if !doc.sources.iter().any(|source| &source.id == id) {
                return Err(format!(
                    "unknown source ID {id}; recall exact sources before forgetting"
                ));
            }
        }
        let current =
            read_text(&memory.text_path(TextTarget::Profile)).map_err(|e| e.to_string())?;
        let replacement = match (
            args.get("expected_profile").and_then(Value::as_str),
            args.get("profile").and_then(Value::as_str),
        ) {
            (Some(expected), Some(body)) if expected == current => Some(body.to_owned()),
            (None, None) if current.is_empty() => None,
            _ => return Err("forget requires profile and expected_profile matching the current 档案; preserve unrelated facts in replacement".into()),
        };
        if replacement
            .as_ref()
            .is_some_and(|body| body.chars().count() > crate::TEXT_CHAR_LIMIT)
        {
            return Err("replacement profile exceeds text limit".into());
        }
        if ids.is_empty()
            && (current.is_empty() || replacement.as_ref().is_none_or(|body| body == &current))
        {
            return Err("forget requires source IDs or removal from an existing profile".into());
        }
        Ok(Self {
            source_ids: ids,
            profile: replacement,
            expected_profile: current,
        })
    }

    fn fingerprint(&self) -> Vec<u8> {
        let mut ids = self.source_ids.clone();
        ids.sort();
        let mut hasher = blake3::Hasher::new();
        hasher.update(b"ursa-explicit-memory-forget-v1");
        let count = u64::try_from(ids.len()).expect("bounded forget source IDs");
        hasher.update(&count.to_le_bytes());
        for id in ids {
            hash_part(&mut hasher, id.as_bytes());
        }
        match self
            .profile
            .as_deref()
            .filter(|body| *body != self.expected_profile)
        {
            Some(body) => {
                hasher.update(&[1]);
                hash_part(&mut hasher, self.expected_profile.as_bytes());
                hash_part(&mut hasher, body.as_bytes());
            }
            None => {
                // A source-only retry may preserve a profile changed independently
                // after an intent-save failure, without authorizing a new deletion.
                hasher.update(&[0]);
            }
        }
        hasher.finalize().as_bytes().to_vec()
    }

    /// The sole deletion transformation, shared by normal execution and recovery.
    fn apply(self, doc: &Document) -> std::io::Result<Document> {
        let ids: HashSet<_> = self.source_ids.into_iter().collect();
        let mut next = doc.clone();
        next.sources.retain(|source| !ids.contains(&source.id));
        next.observations.retain(|observation| {
            let removed = observation.source_ids.iter().any(|id| ids.contains(id));
            if removed {
                // Mixed observations are removed, but surviving sources become
                // available for extraction again rather than losing coverage.
                // Their progress is reset too: a survivor must be extracted from
                // its beginning, not from the tail after the covered prefix.
                for id in &observation.source_ids {
                    next.observed.remove(id);
                    next.coverage.remove(id);
                }
            }
            !removed
        });
        next.observed.retain(|id| !ids.contains(id));
        next.coverage.retain(|id, _| !ids.contains(id));
        // Archived 观察 are the 反思 predecessors of the active log. They stay
        // recallable for the sources that survive and disappear with the ones
        // this 遗忘 removed.
        next.archived
            .retain(|observation| !observation.source_ids.iter().any(|id| ids.contains(id)));
        next.profile_sources.retain(|id| !ids.contains(id));
        // A prepared batch or 反思 may cite a deleted source; it was generated
        // from text that no longer exists and activation would refuse it.
        next.prepared = None;
        next.prepared_reflection = None;
        next.reflection_attempt = None;
        next.reflection.clear();
        next.generation = next
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("memory generation exhausted"))?;
        next.forget_recovery_marker = true;
        next.profile_commit = self.profile.map(|body| TextCommit {
            origin: self.expected_profile,
            body,
        });
        next.pending_forget = None;
        Ok(next)
    }
}

fn hash_part(hasher: &mut blake3::Hasher, value: &[u8]) {
    hasher.update(
        &u64::try_from(value.len())
            .expect("bounded memory text")
            .to_le_bytes(),
    );
    hasher.update(value);
}

/// Finish memory/profile writes, never publish dispatch permission. In particular,
/// no pending intent does NOT prove completion: a visible deletion may still need
/// directory sync and a profile commit. DurableFile alone verifies/retries it.
pub(super) fn recover_document(
    file: &crate::durable::DurableFile,
    doc: &mut Document,
) -> std::io::Result<()> {
    file.retry()?;
    if let Some(pending) = doc.pending_forget.clone() {
        let next = pending.apply(doc)?;
        commit(file, doc, next)?;
    }
    recover_profile(file, doc)
}

pub(super) fn recover(memory: &MemoryStore, doc: &mut Document) -> std::io::Result<()> {
    let result = recover_document(&memory.file, doc);
    // Visible writes advance the fence even when durability/profile recovery fails.
    memory.epoch.store(doc.generation, Ordering::Release);
    result
}

/// Revoke process-local release hints on failure; never undo durable invalidation.
struct ReleaseHold {
    jobs: Option<Arc<crate::jobs::JobStore>>,
    previous: HashSet<String>,
}
impl ReleaseHold {
    fn new(jobs: Option<Arc<crate::jobs::JobStore>>) -> Result<Self, String> {
        let previous = match &jobs {
            Some(jobs) => jobs.begin_forget_release_hold()?,
            None => HashSet::new(),
        };
        Ok(Self { jobs, previous })
    }
    fn commit(&mut self) -> Result<(), String> {
        if let Some(jobs) = &self.jobs {
            jobs.commit_forget_release_hold()?;
            self.jobs.take();
        }
        Ok(())
    }
}
impl Drop for ReleaseHold {
    fn drop(&mut self) {
        if let Some(jobs) = self.jobs.take() {
            jobs.rollback_forget_release_hold(std::mem::take(&mut self.previous));
        }
    }
}

/// Reconstruct fail-closed availability from durable transaction state; a new
/// process having no retained direct records is not evidence of completion.
pub(super) fn open_direct(doc: &Document) -> Arc<crate::direct_calls::DirectCalls> {
    let direct = crate::direct_calls::DirectCalls::new();
    if doc.pending_forget.is_some() || doc.forget_recovery_marker {
        direct.forget();
    }
    direct
}

pub(super) fn attach_jobs(memory: &MemoryStore, jobs: Arc<crate::jobs::JobStore>) {
    // Job invalidation may have landed before any memory intent. Neither memory
    // alone nor a freshly empty direct registry can qualify reopening then.
    if jobs.has_incomplete_forget() {
        memory.direct.forget();
    }
    *memory.jobs.lock().expect("jobs") = Some(jobs);
}

pub(super) struct Transaction<'a> {
    memory: &'a MemoryStore,
    jobs: Option<Arc<crate::jobs::JobStore>>,
}
impl<'a> Transaction<'a> {
    pub(super) fn new(memory: &'a MemoryStore) -> Self {
        Self {
            memory,
            jobs: memory.jobs.lock().expect("jobs").clone(),
        }
    }

    pub(super) async fn execute(
        self,
        args: &Value,
        authority: Option<(Arc<crate::turn::TurnGate>, u64)>,
    ) -> Result<Value, String> {
        let ids = ids_arg(args, true)?;
        // Finish takes this gate before jobs.state and an authorized local text
        // commit. Acquire it BEFORE either memory lock to prevent a lock cycle.
        let _memory_commit = match &self.jobs {
            Some(jobs) => Some(jobs.lock_memory_commit().await),
            None => None,
        };
        let mut doc = self.memory.doc.lock().await;
        let apply = || {
            let _text = self.memory.text_commit.lock().expect("memory text");
            self.recover_previous(&mut doc)?;
            let deletion = PendingForget::authorize(self.memory, &doc, args, ids)?;
            self.apply(&mut doc, deletion)
        };
        // Authority is checked after async locks. Never hold it across await,
        // and never let a retired connection recover or mutate either store.
        match authority {
            Some((gate, generation)) => gate
                .commit_if_live(generation, apply)
                .unwrap_or_else(|| Err("the old answer may not forget memory".into())),
            None => apply(),
        }
    }

    fn recover_previous(&self, doc: &mut Document) -> Result<(), String> {
        let pending = doc.pending_forget.is_some();
        recover(self.memory, doc).map_err(|error| format!(
            "a previous memory deletion or profile update could not be recovered: {error}; dispatch remains paused"
        ))?;
        if doc.forget_recovery_marker {
            self.complete(doc, None)?;
        }
        if pending {
            return Err("the previous memory forget was recovered; this request was not applied, recall the current sources before retrying".into());
        }
        Ok(())
    }

    fn apply(&self, doc: &mut Document, deletion: PendingForget) -> Result<Value, String> {
        let fingerprint = deletion.fingerprint();
        if let Some(jobs) = &self.jobs {
            jobs.check_forget_retry(&fingerprint)?;
        }
        let ids = deletion.source_ids.clone();
        let mut release = ReleaseHold::new(self.jobs.clone())?;
        // Invalidate retained bodies/results/handling claims before any source
        // can disappear. Revision fences reject even already-prepared prompts.
        self.memory.direct.forget();
        let cleared = match &self.jobs {
            Some(jobs) => Some(jobs.invalidate_for_forget(fingerprint)?),
            None => None,
        };
        #[cfg(test)]
        {
            let pause = self
                .memory
                .pause_after_job_invalidation
                .lock()
                .expect("memory forget pause")
                .take();
            if let Some((entered, resume)) = pause {
                let _ = entered.send(());
                let _ = resume.recv_timeout(std::time::Duration::from_secs(5));
            }
        }
        // Jobs commit first. Persist the exact authorized intent before deleting
        // any text; a failure here cannot be presented as successful forgetting.
        let mut intent = doc.clone();
        intent.pending_forget = Some(deletion);
        commit(&self.memory.file, doc, intent).map_err(|error| format!(
            "memory persistence failed: {error}; the old text was not deleted and the forget did not succeed. Old jobs were already invalidated and that is not undone; already happened external effects stand"
        ))?;
        #[cfg(test)]
        if self.memory.pause_after_forget_intent.load(Ordering::SeqCst) == 1 {
            return Err("forget paused after the deletion intent was saved; the old text is still on disk and the forget did not succeed".into());
        }

        if let Err(error) = recover(self.memory, doc) {
            // Even a visible deletion must pass durability retry AND profile
            // recovery before paired completion. Report the original failure
            // truthfully, including when the immediate recovery succeeds.
            return Err(match recover(self.memory, doc) {
                Ok(()) => {
                    self.memory.abort_maintenance();
                    match self.complete(doc, Some(&mut release)) {
                        Ok(()) => format!(
                            "memory persistence failed: {error}; the authorized deletion was completed by recovery. Already happened external effects stand"
                        ),
                        Err(completion) => format!(
                            "memory persistence failed: {error}; the deletion completed but paired recovery remains incomplete: {completion}"
                        ),
                    }
                }
                Err(retry) => format!(
                    "memory persistence failed: {error}; a retry also failed: {retry}; the deletion or profile recovery is still pending and will finish before the old text can be read again. The forget did not succeed, and already happened external effects stand"
                ),
            });
        }
        self.memory.abort_maintenance();
        self.complete(doc, Some(&mut release))?;
        let mut result = json!({"forgotten":ids,"memory_epoch":doc.generation});
        if let Some(cleared) = cleared {
            result["jobs"] = cleared;
        }
        Ok(result)
    }

    /// A memory marker qualifies this SAME completed deletion, not an unrelated
    /// profile recovery or an empty in-memory registry. Called only with the
    /// commit gate and memory/text locks, after durable memory/profile recovery.
    fn complete(&self, doc: &mut Document, hold: Option<&mut ReleaseHold>) -> Result<(), String> {
        if !doc.forget_recovery_marker
            || doc.pending_forget.is_some()
            || doc.profile_commit.is_some()
        {
            return Err(
                "memory forget has no completed deletion to qualify; dispatch remains paused"
                    .into(),
            );
        }
        self.memory
            .file
            .retry()
            .map_err(|error| error.to_string())?;
        match hold {
            Some(hold) => hold.commit(),
            None => match &self.jobs {
                Some(jobs) => jobs.complete_forget_recovery(),
                None => Ok(()),
            },
        }.map_err(|error| format!("the memory deletion and profile recovery completed but Job dispatch remains paused: {error}"))?;
        let mut next = doc.clone();
        next.forget_recovery_marker = false;
        commit(&self.memory.file, doc, next).map_err(|error| {
            format!(
                "the forget completed but its memory recovery marker could not be saved: {error}"
            )
        })?;
        self.memory.direct.forget_completed();
        Ok(())
    }
}
