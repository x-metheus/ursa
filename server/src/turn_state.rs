//! The 应答 in flight on one connection: its finished turn, the 人格/档案 and 定时
//! writes held until the client confirms playback, and the Job reservations it
//! reports.

use std::sync::{Arc, Mutex};

use crate::jobs;
use crate::memory;
use crate::tasks::{self, TaskTools};
use crate::turn::TurnGate;
use crate::{FinishedTurn, PromptView, TEXT_CHAR_LIMIT, TextTarget, WriteOutcome};

/// The 应答 in flight on one connection: the finished turn and the text writes
/// held until the client reports that 应答 played out.
pub(crate) struct TurnSlot {
    inner: Mutex<TurnInner>,
    /// Background staging has no transport authority. Foreground staging uses
    /// the same gate as input, issued tools and output, including retirement.
    gate: Option<Arc<TurnGate>>,
}

struct TurnInner {
    /// The 应答 these staged writes belong to. A late writer from an older
    /// provider task cannot touch the current turn.
    owner: Option<u64>,
    state: TurnState,
    texts: StagedTexts,
    tasks: tasks::StagedTasks,
    /// File contents when this 应答 started, so a later edit is kept.
    origins: [String; 2],
    profile_scope_valid: bool,
    memory_epoch: u64,
    source: Option<(u64, String)>,
    /// Sole owners of the Job reservations reported by each turn. Confirmations
    /// retains/releases these through its late-ACK window; releasing a reservation
    /// never resets the durable first offering or creates an owed remainder.
    deliveries: Vec<(u64, jobs::ResultReservation)>,
}

enum TurnState {
    Idle,
    Staged(FinishedTurn),
}

/// 人格 and 档案 writes held for one 应答.
#[derive(Default)]
pub(crate) struct StagedTexts {
    pub(crate) slots: [Option<StagedText>; 2],
    pub(crate) profile_token: Option<memory::ProfileToken>,
}

impl StagedTexts {
    pub(crate) fn take(&mut self, target: TextTarget) -> Option<StagedText> {
        self.slots[target.index()].take()
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.slots.iter().all(Option::is_none)
    }

    pub(crate) fn targets(&self) -> Vec<&'static str> {
        [TextTarget::Persona, TextTarget::Profile]
            .into_iter()
            .filter(|target| self.slots[target.index()].is_some())
            .map(TextTarget::name)
            .collect()
    }
}

#[derive(Clone)]
pub(crate) struct StagedText {
    pub(crate) body: String,
    pub(crate) origin: String,
}

/// A finished 应答, if it said anything, plus the text writes that commit with it.
pub(crate) struct PendingPlayback {
    pub(crate) turn: Option<FinishedTurn>,
    pub(crate) texts: StagedTexts,
    pub(crate) tasks: tasks::StagedTasks,
    pub(crate) memory_epoch: u64,
    pub(crate) source_id: Option<String>,
}

impl PendingPlayback {
    pub(crate) fn local_commit_types(&self) -> Vec<String> {
        let mut types: Vec<String> = self
            .texts
            .targets()
            .into_iter()
            .map(str::to_owned)
            .collect();
        if !self.tasks.is_empty() {
            types.push("定时任务".into());
        }
        types
    }

    /// Commit the 人格, 档案 and 定时 changes a 独立任务 or 定时执行 staged, once
    /// that run has succeeded outside the 语音轮. A file or task that changed
    /// since the run began keeps what it has now. A failure names the changes
    /// that already took effect, so a partial commit is never reported as a
    /// rollback and never silently disappears.
    pub(crate) fn commit_background(
        &mut self,
        memory: &memory::MemoryStore,
        tasks: &tasks::TaskStore,
    ) -> Result<(), String> {
        if self.memory_epoch != memory.epoch() {
            return Err("memory changed during the run; staged changes discarded".into());
        }
        let staged_text = !self.texts.is_empty();
        memory
            .commit_texts_at(
                self.memory_epoch,
                std::mem::take(&mut self.texts),
                self.source_id.as_deref(),
            )
            .map_err(|error| {
                if staged_text {
                    format!("text commit failed: {error}; changes may be partially committed")
                } else {
                    format!("text commit failed: {error}")
                }
            })?;
        tasks
            .commit(std::mem::take(&mut self.tasks))
            .map_err(|error| {
                if staged_text {
                    format!("{error}; the 人格/档案 changes this run staged were committed first")
                } else {
                    error
                }
            })
    }
}

impl TurnSlot {
    pub(crate) fn new() -> Self {
        Self {
            gate: None,
            inner: Mutex::new(TurnInner {
                owner: None,
                state: TurnState::Idle,
                texts: StagedTexts::default(),
                tasks: tasks::StagedTasks::default(),
                origins: [String::new(), String::new()],
                profile_scope_valid: true,
                memory_epoch: 0,
                source: None,
                deliveries: Vec::new(),
            }),
        }
    }

    pub(crate) fn foreground(gate: Arc<TurnGate>) -> Self {
        Self {
            gate: Some(gate),
            ..Self::new()
        }
    }

    pub(crate) fn commit_if_live<T>(
        &self,
        generation: u64,
        commit: impl FnOnce() -> T,
    ) -> Option<T> {
        match &self.gate {
            Some(gate) => gate.commit_if_live(generation, commit),
            None => Some(commit()),
        }
    }

    /// Start this run's staging and give tools generation/epoch-scoped handles.
    /// Callers never coordinate snapshots, late writers or profile refreshes.
    pub(crate) fn prepare(
        self: &Arc<Self>,
        generation: u64,
        view: PromptView,
        memory: Arc<memory::MemoryStore>,
        tasks: Arc<tasks::TaskStore>,
    ) -> PromptView {
        let memory_epoch = view.memory_epoch();
        let profile_token = memory.profile_token_for(&view.profile);
        self.commit_if_live(generation, || {
            self.begin(
                generation,
                view.persona.clone(),
                view.profile.clone(),
                tasks.snapshot(),
                memory_epoch,
            );
            let mut inner = self.inner.lock().expect("文本");
            inner.profile_scope_valid = profile_token.is_ok();
            inner.texts.profile_token = profile_token.ok().flatten();
        });
        let task_turns = Arc::clone(self);
        let task_memory = Arc::clone(&memory);
        let view = view.with_tasks(TaskTools::new(move |args| {
            if task_memory.epoch() != memory_epoch {
                return Err(
                    "memory changed during this completion; task operation discarded".into(),
                );
            }
            task_turns
                .commit_if_live(generation, || {
                    task_turns.task_call(generation, &tasks, args)
                })
                .unwrap_or_else(|| {
                    Err("completion is no longer active; task operation discarded".into())
                })
        }));
        let turns = Arc::clone(self);
        let refresh_turns = Arc::clone(self);
        let refresh_memory = Arc::clone(&memory);
        view.with_writer(
            Arc::new(move |target, body| {
                if memory.epoch() != memory_epoch {
                    return WriteOutcome::Stale;
                }
                if body.chars().count() > TEXT_CHAR_LIMIT {
                    let actual = if target == TextTarget::Profile {
                        match memory.checked_contents(target) {
                            Ok(body) => body,
                            Err(_) => return WriteOutcome::Stale,
                        }
                    } else {
                        memory.persona_contents()
                    };
                    if target == TextTarget::Profile {
                        let current_scope = match memory.profile_token_for(&actual) {
                            Ok(scope) => scope,
                            Err(_) => return WriteOutcome::Stale,
                        };
                        let inner = turns.inner.lock().expect("文本");
                        if inner.owner != Some(generation)
                            || !inner.profile_scope_valid
                            || inner.texts.profile_token != current_scope
                        {
                            return WriteOutcome::Stale;
                        }
                    }
                    let current = turns.staged_body(generation, target).unwrap_or(actual);
                    return WriteOutcome::OverLimit { current };
                }
                turns
                    .commit_if_live(generation, || {
                        if turns.stage_text_checked(generation, target, body.to_string()) {
                            WriteOutcome::Staged
                        } else {
                            WriteOutcome::Stale
                        }
                    })
                    .unwrap_or(WriteOutcome::Stale)
            }),
            Arc::new(move |previous, current| {
                if refresh_memory.epoch() != memory_epoch {
                    return Err("memory changed during context preparation".into());
                }
                refresh_turns
                    .commit_if_live(generation, || {
                        let token = refresh_memory.profile_token_for(current)?;
                        refresh_turns.refresh_profile_origin(generation, previous, current, token)
                    })
                    .unwrap_or_else(|| {
                        Err("completion is no longer active; profile refresh discarded".into())
                    })
            }),
        )
    }

    pub(crate) fn set_source(&self, generation: u64, id: String) {
        self.inner.lock().expect("记忆").source = Some((generation, id));
    }

    /// This 应答 reports the finished answer of `job`. False when the turn it was
    /// read in already ended, so nothing of that 应答 may be said now.
    pub(crate) fn can_claim_delivery(&self, generation: u64) -> bool {
        self.inner.lock().expect("记忆").owner == Some(generation)
    }

    pub(crate) fn claim_delivery(
        &self,
        generation: u64,
        reservation: jobs::ResultReservation,
    ) -> bool {
        let mut inner = self.inner.lock().expect("记忆");
        if inner.owner != Some(generation) {
            return false;
        }
        inner.deliveries.push((generation, reservation));
        true
    }

    /// Whether this live 应答 already claimed the result of `job`.
    pub(crate) fn owns_delivery(&self, generation: u64, job: &str) -> bool {
        let inner = self.inner.lock().expect("记忆");
        inner.owner == Some(generation)
            && inner
                .deliveries
                .iter()
                .any(|(claimed, reservation)| *claimed == generation && reservation.job == job)
    }

    /// Release this reply's reservations exactly once, not just their identities.
    pub(crate) fn release_deliveries(&self, generation: u64) {
        self.release_deliveries_where(|claimed| claimed == generation)
    }

    /// The finished results this 应答 reports, so a confirmed 应答片段 of it can
    /// account for what the user actually heard.
    pub(crate) fn deliveries_of(&self, generation: u64) -> Vec<String> {
        let inner = self.inner.lock().expect("记忆");
        inner
            .deliveries
            .iter()
            .filter(|(claimed, _)| *claimed == generation)
            .map(|(_, reservation)| reservation.job.clone())
            .collect()
    }

    /// The finished results the turns older than `live` report. A 应答 the user
    /// interrupted keeps its claims readable until the client's late confirmation
    /// has had its chance to account for what was heard.
    pub(crate) fn deliveries_older_than(&self, live: u64) -> Vec<String> {
        let inner = self.inner.lock().expect("记忆");
        inner
            .deliveries
            .iter()
            .filter(|(claimed, _)| *claimed < live)
            .map(|(_, reservation)| reservation.job.clone())
            .collect()
    }

    /// Release old connection claims after the ordered late-ACK window ends.
    pub(crate) fn release_deliveries_older_than(&self, live: u64) {
        self.release_deliveries_where(|claimed| claimed < live)
    }

    fn release_deliveries_where(&self, drop_claim: impl Fn(u64) -> bool) {
        self.inner
            .lock()
            .expect("记忆")
            .deliveries
            .retain(|(generation, _)| !drop_claim(*generation));
    }

    pub(crate) fn source(&self, generation: u64) -> Option<String> {
        self.inner
            .lock()
            .expect("记忆")
            .source
            .as_ref()
            .filter(|(owner, _)| *owner == generation)
            .map(|(_, id)| id.clone())
    }

    pub(crate) fn source_epoch(&self, generation: u64) -> Option<u64> {
        let inner = self.inner.lock().expect("记忆");
        inner
            .source
            .as_ref()
            .filter(|(owner, _)| *owner == generation)
            .map(|_| inner.memory_epoch)
    }

    pub(crate) fn take_source_older_than(&self, live: u64) -> Option<String> {
        let mut inner = self.inner.lock().expect("记忆");
        if inner
            .source
            .as_ref()
            .is_some_and(|(owner, _)| *owner < live)
        {
            inner.source.take().map(|(_, id)| id)
        } else {
            None
        }
    }

    /// Start staging for `generation`. Anything left from an older 应答 is
    /// dropped here, so a failed or interrupted turn cannot commit later.
    pub(crate) fn begin(
        &self,
        generation: u64,
        persona: String,
        profile: String,
        tasks: tasks::StagedTasks,
        memory_epoch: u64,
    ) {
        let mut inner = self.inner.lock().expect("文本");
        inner.owner = Some(generation);
        inner.state = TurnState::Idle;
        inner.texts = StagedTexts::default();
        inner.tasks = tasks;
        inner.origins = [persona, profile];
        inner.profile_scope_valid = true;
        inner.memory_epoch = memory_epoch;
    }

    /// Start provisional staging for a no-input 应答. No earlier turn's writes
    /// transfer; a current model answer prepares its own scoped handles later.
    pub(crate) fn begin_delivery(&self, generation: u64, memory_epoch: u64) {
        self.begin(
            generation,
            String::new(),
            String::new(),
            tasks::StagedTasks::default(),
            memory_epoch,
        );
    }

    pub(crate) fn stage(&self, generation: u64, turn: FinishedTurn) {
        let mut inner = self.inner.lock().expect("记忆");
        if inner.owner == Some(generation) {
            inner.state = TurnState::Staged(turn);
        }
    }

    /// Last successful write for `target` this turn replaces the body.
    /// The origin stays the file from [`begin`](Self::begin).
    fn stage_text_checked(&self, generation: u64, target: TextTarget, body: String) -> bool {
        let mut inner = self.inner.lock().expect("文本");
        if inner.owner != Some(generation)
            || (target == TextTarget::Profile && !inner.profile_scope_valid)
        {
            return false;
        }
        let origin = inner.origins[target.index()].clone();
        match &mut inner.texts.slots[target.index()] {
            Some(existing) => existing.body = body,
            empty => *empty = Some(StagedText { body, origin }),
        }
        true
    }

    /// Test-only staging without the 档案 scope check; production uses
    /// [`Self::stage_text_checked`].
    #[cfg(test)]
    pub(crate) fn stage_text(&self, generation: u64, target: TextTarget, body: String) {
        let mut inner = self.inner.lock().expect("文本");
        if inner.owner != Some(generation) {
            return;
        }
        let origin = inner.origins[target.index()].clone();
        match &mut inner.texts.slots[target.index()] {
            Some(existing) => existing.body = body,
            empty => *empty = Some(StagedText { body, origin }),
        }
    }

    fn refresh_profile_origin(
        &self,
        generation: u64,
        previous: &str,
        current: &str,
        token: Option<memory::ProfileToken>,
    ) -> Result<(), String> {
        let mut inner = self.inner.lock().expect("文本");
        if inner.owner != Some(generation) {
            return Err("completion is no longer active; profile refresh discarded".into());
        }
        let index = TextTarget::Profile.index();
        if inner.origins[index] != previous || inner.texts.slots[index].is_some() {
            return Err("profile snapshot changed or already has a staged write".into());
        }
        inner.origins[index] = current.to_owned();
        inner.texts.profile_token = token;
        inner.profile_scope_valid = true;
        Ok(())
    }

    fn task_call(
        &self,
        generation: u64,
        store: &tasks::TaskStore,
        args: serde_json::Value,
    ) -> Result<serde_json::Value, String> {
        let mut inner = self.inner.lock().expect("tasks");
        if inner.owner != Some(generation) {
            return Err("completion is no longer active; task operation discarded".into());
        }
        let source_id = inner
            .source
            .as_ref()
            .filter(|(owner, _)| *owner == generation)
            .map(|(_, id)| id.clone());
        store.call_with_source(&mut inner.tasks, args, source_id.as_deref())
    }

    /// Body staged this turn, if a write already succeeded.
    pub(crate) fn staged_body(&self, generation: u64, target: TextTarget) -> Option<String> {
        let inner = self.inner.lock().expect("文本");
        if inner.owner != Some(generation) {
            return None;
        }
        inner.texts.slots[target.index()]
            .as_ref()
            .map(|text| text.body.clone())
    }

    /// The 应答 text has ended. The caller holds it until the client acks.
    /// A write still commits when the spoken 应答 was empty.
    pub(crate) fn take(&self, generation: u64) -> Option<PendingPlayback> {
        let mut inner = self.inner.lock().expect("记忆");
        if inner.owner != Some(generation) {
            return None;
        }
        inner.owner = None;
        let texts = std::mem::take(&mut inner.texts);
        let tasks = std::mem::take(&mut inner.tasks);
        let turn = match std::mem::replace(&mut inner.state, TurnState::Idle) {
            TurnState::Staged(turn) => Some(turn),
            TurnState::Idle => None,
        };
        let wrote = !texts.is_empty() || !tasks.is_empty();
        if turn.is_none() && !wrote {
            None
        } else {
            Some(PendingPlayback {
                turn,
                texts,
                tasks,
                memory_epoch: inner.memory_epoch,
                source_id: inner
                    .source
                    .as_ref()
                    .filter(|(owner, _)| *owner == generation)
                    .map(|(_, id)| id.clone()),
            })
        }
    }

    /// Drop staged work strictly older than the cancellation snapshot.
    pub(crate) fn cancel_older_than(&self, live: u64) {
        let mut inner = self.inner.lock().expect("记忆");
        if inner.owner.is_some_and(|owner| owner >= live) {
            return;
        }
        inner.owner = None;
        inner.state = TurnState::Idle;
        inner.texts = StagedTexts::default();
        inner.tasks = tasks::StagedTasks::default();
    }
}
