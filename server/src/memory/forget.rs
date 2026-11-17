//! Cross-store explicit forgetting. Each store commits on its own, in order.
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) markdown: Option<MarkdownForget>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct MarkdownForget {
    pub(super) expected: String,
    pub(super) replacement: String,
    pub(super) resource: String,
    pub(super) version: u64,
    pub(super) epoch: u64,
}

impl PendingForget {
    /// Whether this forget replaces the Working Memory body. The store removes
    /// every recorded snapshot carrier on this transition, not only when the
    /// forget also selects a source.
    pub(super) fn replaces_working_memory(&self) -> bool {
        self.profile.is_some() || self.markdown.is_some()
    }

    /// Selection (explicit recalled IDs) is distinct from authorizing their
    /// removal and the exact profile replacement against the current text.
    fn authorize(
        doc: &Document,
        args: &Value,
        ids: Vec<String>,
        current: String,
    ) -> Result<Self, String> {
        for id in &ids {
            if !doc.sources.iter().any(|source| &source.id == id) {
                return Err(format!(
                    "unknown source ID {id}; recall exact sources before forgetting"
                ));
            }
        }
        let replacement = match (args.get("expected_profile"), args.get("profile")) {
            (Some(Value::String(expected)), Some(Value::String(body))) if expected == &current => {
                Some(body.to_owned())
            }
            (None, None) => return Err("forget requires a bounded profile or complete Markdown replacement".into()),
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
            markdown: None,
        })
    }

    pub(super) fn fingerprint(&self) -> Vec<u8> {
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
        if let Some(markdown) = &self.markdown {
            hasher.update(&[2]);
            hash_part(&mut hasher, markdown.expected.as_bytes());
            hash_part(&mut hasher, markdown.replacement.as_bytes());
            hash_part(&mut hasher, markdown.resource.as_bytes());
            hasher.update(&markdown.version.to_le_bytes());
            hasher.update(&markdown.epoch.to_le_bytes());
        }
        hasher.finalize().as_bytes().to_vec()
    }

    /// The sole deletion transformation, shared by normal execution and recovery.
    fn apply(self, doc: &Document) -> std::io::Result<Document> {
        let ids: HashSet<_> = self.source_ids.into_iter().collect();
        let mut next = doc.clone();
        next.sources.retain(|source| !ids.contains(&source.id));
        next.observed.retain(|id| !ids.contains(id));
        next.coverage.retain(|id, _| !ids.contains(id));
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
/// directory sync and a profile commit. Only the store verifies/retries it.
pub(super) fn recover_document(store: &Store, doc: &mut Document) -> std::io::Result<()> {
    store.retry()?;
    if let Some(pending) = doc.pending_forget.clone() {
        let next = pending.apply(doc)?;
        commit(store, doc, next)?;
    }
    recover_profile(store, doc)
}

pub(super) fn recover(memory: &MemoryStore, doc: &mut Document) -> std::io::Result<()> {
    let result = recover_document(&memory.store, doc);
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

pub(super) async fn recover_attached(memory: &MemoryStore) -> std::io::Result<()> {
    let jobs = memory
        .jobs
        .lock()
        .expect("jobs")
        .clone()
        .ok_or_else(|| invalid("jobs are not attached"))?;
    let _gate = jobs.lock_memory_commit().await;
    let mut doc = memory.doc.lock().await;
    let _text = memory.text_commit.lock().expect("memory text");
    recover(memory, &mut doc)?;
    if doc.forget_recovery_marker {
        Transaction::new(memory)
            .complete(&mut doc, None)
            .map_err(invalid)?;
        bootstrap_working_memory(&memory.store, &doc)?;
    }
    Ok(())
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
        profile_scope: Option<Result<working_memory::CheckedProfileSnapshot, String>>,
        markdown_scope: Option<Result<ProfileToken, String>>,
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
            let full_requested = [
                "expected_markdown",
                "replacement_markdown",
                "working_memory_version",
                "memory_epoch",
                "working_memory_resource",
            ]
            .iter()
            .any(|key| args.get(*key).is_some());
            let (mut deletion, token, refs) = if full_requested {
                if args.get("profile").is_some() || args.get("expected_profile").is_some() {
                    return Err("forget cannot combine profile and Markdown replacements".into());
                }
                let expected = args
                    .get("expected_markdown")
                    .and_then(Value::as_str)
                    .ok_or("forget requires expected_markdown")?;
                let replacement = args
                    .get("replacement_markdown")
                    .and_then(Value::as_str)
                    .ok_or("forget requires replacement_markdown")?;
                let version = args
                    .get("working_memory_version")
                    .and_then(Value::as_u64)
                    .ok_or("forget requires working_memory_version")?;
                let epoch = args
                    .get("memory_epoch")
                    .and_then(Value::as_u64)
                    .ok_or("forget requires memory_epoch")?;
                let resource = args
                    .get("working_memory_resource")
                    .and_then(Value::as_str)
                    .ok_or("forget requires working_memory_resource")?;
                if crate::context::estimate_tokens(replacement)
                    > self.memory.budget.app_input_tokens
                {
                    return Err("replacement working memory exceeds input budget".into());
                }
                let wm = self
                    .memory
                    .store
                    .read_working_memory()
                    .map_err(|e| e.to_string())?;
                if wm.row.markdown != expected
                    || wm.row.version != version
                    || wm.epoch != epoch
                    || wm.resource != resource
                {
                    return Err(
                        "stale working memory snapshot; recall current memory before forgetting"
                            .into(),
                    );
                }
                if ids.is_empty() && expected == replacement {
                    return Err("forget requires source IDs or a Markdown deletion".into());
                }
                for id in &ids {
                    if !doc.sources.iter().any(|source| &source.id == id) {
                        return Err(format!(
                            "unknown source ID {id}; recall exact sources before forgetting"
                        ));
                    }
                }
                let deletion = PendingForget {
                    source_ids: ids,
                    profile: None,
                    expected_profile: String::new(),
                    markdown: Some(MarkdownForget {
                        expected: expected.into(),
                        replacement: replacement.into(),
                        resource: resource.into(),
                        version,
                        epoch,
                    }),
                };
                let token = ProfileToken {
                    resource: wm.resource,
                    expected: working_memory::WorkingMemoryExpectation { version, epoch },
                };
                if let Some(captured) = markdown_scope
                    && captured? != token
                {
                    return Err(
                        "working memory scope changed; recall current memory before forgetting"
                            .into(),
                    );
                }
                (deletion, Some(token), wm.row.source_ids)
            } else {
                let current = self
                    .memory
                    .store
                    .checked_profile()
                    .map_err(|e| e.to_string())?;
                if let Some(captured) = profile_scope
                    && captured?.token != current.token
                {
                    return Err(
                        "profile scope changed; recall current memory before forgetting".into(),
                    );
                }
                for id in &ids {
                    if !doc.sources.iter().any(|source| &source.id == id) {
                        return Err(format!(
                            "unknown source ID {id}; recall exact sources before forgetting"
                        ));
                    }
                }
                if args.get("profile").is_none() && !current.pristine {
                    return Err("forget requires an explicit complete Markdown replacement for nonempty working memory".into());
                }
                if args.get("profile").is_some() && !current.facts_only {
                    return Err("working memory has content outside mapped Facts; provide a complete Markdown replacement".into());
                }
                let (text, token, refs) = (current.text, Some(current.token), current.source_ids);
                let deletion = PendingForget::authorize(&doc, args, ids, text)?;
                (deletion, token, refs)
            };
            let fingerprint = deletion.fingerprint();
            let (source_ids, snapshot) = self
                .memory
                .store
                .derived_source_ids_with_snapshot(&deletion.source_ids)
                .map_err(|error| format!("could not read derived source metadata: {error}"))?;
            if source_ids
                .iter()
                .any(|id| !doc.sources.iter().any(|source| &source.id == id))
            {
                return Err("derived source is missing from memory snapshot; reopen memory before forgetting".into());
            }
            deletion.source_ids = source_ids;
            if token.is_some()
                && deletion.profile.is_none()
                && deletion.markdown.is_none()
                && refs.iter().any(|id| deletion.source_ids.contains(id))
            {
                return Err(
                    "forgetting a source linked to profile requires profile and expected_profile"
                        .into(),
                );
            }
            let remaining_refs = refs
                .into_iter()
                .filter(|id| !deletion.source_ids.contains(id))
                .collect();
            self.apply(
                &mut doc,
                deletion,
                fingerprint,
                snapshot,
                token,
                remaining_refs,
            )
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
        bootstrap_working_memory(&self.memory.store, doc).map_err(|error| error.to_string())?;
        if pending {
            return Err("the previous memory forget was recovered; this request was not applied, recall the current sources before retrying".into());
        }
        Ok(())
    }

    fn apply(
        &self,
        doc: &mut Document,
        deletion: PendingForget,
        fingerprint: Vec<u8>,
        snapshot: Option<u64>,
        token: Option<ProfileToken>,
        refs: Vec<String>,
    ) -> Result<Value, String> {
        if let Some(jobs) = &self.jobs {
            jobs.check_forget_retry(&fingerprint)?;
        }
        let ids = deletion.source_ids.clone();
        let mut release = ReleaseHold::new(self.jobs.clone())?;
        // Invalidate retained bodies/results/handling claims before any source
        // can disappear. Revision fences reject even already-prepared prompts.
        let closed = self.memory.direct.forget();
        let cleared = match &self.jobs {
            Some(jobs) => match jobs.invalidate_for_forget(fingerprint) {
                Ok(cleared) => Some(cleared),
                Err(error) => {
                    // Reopen only when the invalidation did not land. A visible
                    // but unsynced invalidation already invalidated the jobs, so
                    // its hold must keep old results and new dispatch closed.
                    // When nothing landed, no job changed and no intent was
                    // saved: keeping the registry closed would strand every
                    // later tool turn behind a forget that never started.
                    if closed && !jobs.forget_invalidation_landed() {
                        self.memory.direct.forget_completed();
                    }
                    return Err(error);
                }
            },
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
        let saved = match token {
            Some(token) => {
                let graph = snapshot.ok_or_else(|| "missing source graph snapshot".to_string())?;
                self.memory
                    .store
                    .commit_forget_token_scoped(doc, intent, graph, &token, &refs, || true)
                    .map_err(|error| error.to_string())
            }
            None => self
                .memory
                .store
                .commit_forget_intent(doc, intent, snapshot)
                .map_err(|error| error.to_string()),
        };
        saved.map_err(|error| format!(
            "memory persistence failed: {error}; the old text was not deleted and the forget did not succeed. Old jobs were already invalidated and that is not undone; already happened external effects stand"
        ))?;
        after_save_hook(self.memory.store.path());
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
            .store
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
        commit(&self.memory.store, doc, next).map_err(|error| {
            format!(
                "the forget completed but its memory recovery marker could not be saved: {error}"
            )
        })?;
        self.memory.direct.forget_completed();
        Ok(())
    }
}
