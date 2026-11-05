//! 应答片段 confirmation, Job accounting, compensation and retry.
//! Connection arbitration and transport stay with the caller.
use super::*;

/// The ordinary reply and a Job result cross the same confirmation seam.
/// Callers supply announced fragments; file ordering and compensation stay here.
pub(super) struct Confirmations {
    stores: Stores,
    turns: Arc<TurnSlot>,
}
impl Confirmations {
    pub(super) fn new(stores: &Stores, turns: Arc<TurnSlot>) -> Self {
        Self {
            stores: stores.clone(),
            turns,
        }
    }

    pub(super) async fn played(
        &self,
        segments: &mut std::collections::VecDeque<UnackedSegment>,
        pending: &mut Vec<PendingHeard>,
        delivery: &mut Option<ActiveDelivery>,
        id: u64,
        generation: u64,
    ) -> PlayedSegments {
        record_played_segments(
            &self.stores.memory,
            &self.stores.jobs,
            &self.turns,
            segments,
            pending,
            delivery,
            id,
            generation,
        )
        .await
    }

    pub(super) async fn after_clear(
        &self,
        segment: &UnackedSegment,
        pending: &mut Vec<PendingHeard>,
    ) -> HeardRecord {
        let outcome = record_heard_result_segment(
            &self.stores.memory,
            &self.stores.jobs,
            &self.turns,
            segment,
        )
        .await;
        if matches!(outcome, HeardRecord::Kept) {
            Self::park(pending, segment, true);
        }
        outcome
    }

    pub(super) async fn retry(
        &self,
        pending: &mut Vec<PendingHeard>,
        segments: &mut std::collections::VecDeque<UnackedSegment>,
        delivery: &mut Option<ActiveDelivery>,
    ) {
        retry_heard_segments(
            &self.stores.memory,
            &self.stores.jobs,
            &self.turns,
            pending,
            segments,
            delivery,
        )
        .await;
    }

    /// A cumulative confirmation of a dedicated Job result uses the same
    /// Job progress accounting as an ordinary reply, including withheld retry.
    pub(super) async fn heard(
        &self,
        active: &mut ActiveDelivery,
        index: usize,
        pending: &mut Vec<PendingHeard>,
    ) -> bool {
        for at in active.played..=index {
            let text = &active.sentences[at];
            if let Err(error) = self
                .stores
                .memory
                .append_heard_segment(
                    active.memory_epoch,
                    &active.source_id,
                    text,
                    std::slice::from_ref(&active.job),
                    std::slice::from_ref(text),
                )
                .await
            {
                tracing::error!(%error, job = %active.job, "打断后的应答片段保存失败");
                Self::park_confirmed(active, at, index, pending, false);
                return false;
            }
            let segment = UnackedSegment {
                id: active.announced[at],
                generation: active.generation,
                source_id: Some(active.source_id.clone()),
                memory_epoch: active.memory_epoch,
                text: text.clone(),
                failure_notice: false,
            };
            if account_result_segments(
                &self.stores.memory,
                &self.stores.jobs,
                &self.turns,
                &segment,
            )
            .await
                == HeardProgress::Pending
            {
                Self::park_confirmed(active, at, index, pending, true);
                return false;
            }
            active.played = at + 1;
        }
        true
    }

    pub(super) fn stopped(&self, unsaid: &mut Option<UnsaidDelivery>, before: u64, idle: bool) {
        unsay(unsaid, &self.turns, before, idle);
    }

    pub(super) fn interrupted_prefix(
        &self,
        interrupted: &mut Vec<UnackedSegment>,
        pending: &[PendingHeard],
        id: u64,
    ) -> Option<Vec<UnackedSegment>> {
        take_interrupted_confirmation(interrupted, pending, id)
    }

    pub(super) async fn finish(
        &self,
        gate: &TurnGate,
        unacked: &mut Option<Unacked>,
        segments: &std::collections::VecDeque<UnackedSegment>,
        pending: &[PendingHeard],
        final_played: &mut Option<(u64, u64)>,
        interrupted: &mut Vec<UnackedSegment>,
        delivery: &mut Option<ActiveDelivery>,
        connection: connections::ConnectionId,
    ) -> bool {
        finish_confirmed_playback(
            &self.stores.memory,
            &self.stores,
            &self.turns,
            gate,
            unacked,
            segments,
            pending,
            final_played,
            interrupted,
            delivery,
            connection,
        )
        .await
    }

    /// One cumulative played covers every announced fragment through `index`,
    /// even when applying an earlier fragment fails. Keep the whole confirmed
    /// suffix in order so recovery cannot turn heard text into new speech.
    fn park_confirmed(
        active: &ActiveDelivery,
        from: usize,
        index: usize,
        pending: &mut Vec<PendingHeard>,
        first_memory_kept: bool,
    ) {
        for at in from..=index {
            let segment = UnackedSegment {
                id: active.announced[at],
                generation: active.generation,
                source_id: Some(active.source_id.clone()),
                memory_epoch: active.memory_epoch,
                text: active.sentences[at].clone(),
                failure_notice: false,
            };
            Self::park(pending, &segment, at == from && first_memory_kept);
        }
    }

    fn park(pending: &mut Vec<PendingHeard>, segment: &UnackedSegment, memory_kept: bool) {
        if let Some(existing) = pending.iter_mut().find(|old| {
            old.segment.id == segment.id && old.segment.generation == segment.generation
        }) {
            existing.after_clear = true;
            existing.memory_kept |= memory_kept;
            return;
        }
        pending.push(PendingHeard {
            segment: segment.clone(),
            after_clear: true,
            memory_kept,
        });
    }
}

/// A 应答 the socket has announced and is waiting to have acknowledged.
pub(super) struct Unacked {
    pub(super) id: u64,
    pub(super) generation: u64,
    pub(super) pending: PendingPlayback,
}

#[derive(Clone)]
pub(super) struct UnackedSegment {
    pub(super) id: u64,
    pub(super) generation: u64,
    pub(super) source_id: Option<String>,
    pub(super) memory_epoch: u64,
    pub(super) text: String,
    pub(super) failure_notice: bool,
}

/// A confirmed fragment waiting for 记忆 or Job progress persistence. A
/// cumulative confirmation keeps each covered fragment here, even when an
/// earlier failure prevented saving this one's text. Once 记忆 has the sentence,
/// it stays there while the owed text catches up; unresolved results stay withheld.
pub(super) struct PendingHeard {
    pub(super) segment: UnackedSegment,
    /// Set when 打断 had already cleared playback, so the sentence belongs in
    /// the interrupted 应答 rather than the live one.
    pub(super) after_clear: bool,
    /// Whether this confirmation's memory segment is already durable.
    pub(super) memory_kept: bool,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(super) enum HeardProgress {
    Settled,
    Pending,
}

pub(super) struct FailurePlayback {
    pub(super) pcm: Vec<i16>,
    pub(super) offset: usize,
    pub(super) segment: UnackedSegment,
}

/// Finished results a voice 应答 read but the client never confirmed. They go
/// back to the job once nothing is speaking, so a later ordinary 应答 says them
/// instead of talking over the turn the user started. The claims stay on the
/// turn until then, so a `played` already on the wire can still account for the
/// sentence the user heard.
pub(super) struct UnsaidDelivery {
    /// The generation left behind when the 应答 stopped.
    pub(super) since: u64,
    /// A turn has begun since, so the results may go back at the next idle.
    pub(super) turn_seen: bool,
}

/// A 应答 stopped before the client confirmed the result it read: the results go
/// back when nothing is speaking, so they are said later instead of lost.
pub(super) fn unsay(
    unsaid: &mut Option<UnsaidDelivery>,
    turns: &TurnSlot,
    before: u64,
    idle: bool,
) {
    if turns.deliveries_older_than(before).is_empty() {
        return;
    }
    let entry = unsaid.get_or_insert_with(|| UnsaidDelivery {
        since: before,
        turn_seen: !idle,
    });
    entry.turn_seen |= !idle;
}

/// A finished result this confirmed 应答片段 actually said is heard now: the
/// stored answer no longer owes that sentence, and the 记忆 source keeps the job
/// it reported. A fragment that does not say it leaves the whole answer owed.
pub(super) async fn account_result_segments(
    memory: &Arc<memory::MemoryStore>,
    jobs: &jobs::JobStore,
    turns: &TurnSlot,
    segment: &UnackedSegment,
) -> HeardProgress {
    account_segment(memory, jobs, turns, segment, true).await
}

/// Interrupted confirmations verify existing withheld tails before writing;
/// freshly narrowed tails keep their claim until that verification retries.
async fn account_segment(
    memory: &Arc<memory::MemoryStore>,
    jobs: &jobs::JobStore,
    turns: &TurnSlot,
    segment: &UnackedSegment,
    release_after_write: bool,
) -> HeardProgress {
    if segment.source_id.is_none() {
        return HeardProgress::Settled;
    }
    let mut durable = true;
    // Jobs this fragment accounted for. Another withheld answer must not
    // keep an unrelated fragment pending.
    let mut accounted = Vec::new();
    let mut narrowed = Vec::new();
    let mut already_narrowed = Vec::new();
    for job in turns.deliveries_of(segment.generation) {
        // The owed text shrinks only after 记忆 names this sentence. If a
        // later write fails, restore any earlier narrowed Job or withhold it
        // until the two files can be reconciled.
        let Some(tail) = jobs.preview_heard_tail(&job, &segment.text) else {
            // A previous partial write may already have narrowed this withheld
            // Job. Count its durable tail as protected, but release it only
            // after every other relevant Job has caught up too.
            if jobs
                .withheld_delivery_matches_heard(memory, &job, &segment.text)
                .await
            {
                accounted.push(job.clone());
                already_narrowed.push(job);
            }
            continue;
        };
        accounted.push(job.clone());
        if jobs.update_delivery_remaining(&job, &tail) {
            narrowed.push(job);
            continue;
        }
        // The sentence was confirmed in 记忆 before either progress write.
        // Restore every earlier Job's prefix before this confirmation can be
        // handed out again. If an undo fails, 记忆 still proves it was heard;
        // withholding all affected answers lets retry or restart reconcile
        // their disk text without repeating the sentence.
        tracing::error!(%job, "已听结果进度保存失败");
        // Keep the durable memory fact even if this Job write is the first
        // cross-file progress failure. Roll back earlier Job tails, then
        // withhold every Job this segment attributed until retry/restart can
        // reconcile them from the persisted source.
        let _ = restore_result_prefixes(jobs, &narrowed, &segment.text);
        for affected in turns.deliveries_of(segment.generation) {
            if jobs.preview_heard_tail(&affected, &segment.text).is_some()
                || narrowed.contains(&affected)
                || already_narrowed.contains(&affected)
            {
                jobs.withhold_delivery(&affected);
            }
        }
        durable = false;
        break;
    }
    // Release affected withheld answers together only after every relevant Job
    // is already at its exact tail and the heard sentence still survives in 记忆.
    // An unrelated withheld answer does not hold this fragment.
    if durable && release_after_write {
        for job in &accounted {
            let _ = jobs
                .release_withheld_if_heard(memory, job, &segment.text)
                .await;
        }
    }
    if durable && !accounted.iter().any(|job| jobs.delivery_withheld_job(job)) {
        HeardProgress::Settled
    } else {
        HeardProgress::Pending
    }
}

pub(super) fn restore_result_prefixes(
    jobs: &jobs::JobStore,
    narrowed: &[String],
    text: &str,
) -> Vec<String> {
    narrowed
        .iter()
        .filter(|job| !jobs.restore_heard_prefix(job, text))
        .cloned()
        .collect()
}

/// The client confirmed, after 打断 cleared playback, one 应答片段 of the turn
/// that stopped. When the fragment said a finished result the turn reported, that
/// sentence is heard: it is kept in the interrupted source and the answer stops
/// owing it, so the result is not said again. Other fragments keep the 打断 rule
/// and stay unconfirmed. True when the fragment said such a result.
pub(super) async fn record_heard_result_segment(
    memory: &Arc<memory::MemoryStore>,
    jobs: &jobs::JobStore,
    turns: &TurnSlot,
    segment: &UnackedSegment,
) -> HeardRecord {
    let Some(source_id) = segment.source_id.as_deref() else {
        return HeardRecord::Unrelated;
    };
    let mut pending = Vec::new();
    for job in turns.deliveries_of(segment.generation) {
        let Some(tail) = jobs.preview_heard_tail(&job, &segment.text) else {
            // Already narrowed to the tail after this sentence: the withheld
            // answer agrees with 记忆. A sentence that is not this answer's
            // head does not release it.
            let _ = jobs
                .release_withheld_if_heard(memory, &job, &segment.text)
                .await;
            continue;
        };
        pending.push((job, tail));
    }
    if pending.is_empty() {
        return HeardRecord::Unrelated;
    }
    let reported: Vec<String> = pending.iter().map(|(job, _)| job.clone()).collect();
    let result_prefixes: Vec<String> = pending
        .iter()
        .map(|(job, _)| {
            jobs.preview_heard_prefix(job, &segment.text)
                .unwrap_or_else(|| segment.text.clone())
        })
        .collect();
    match memory
        .append_heard_segment(
            segment.memory_epoch,
            source_id,
            &segment.text,
            &reported,
            &result_prefixes,
        )
        .await
    {
        Ok(()) => match account_segment(memory, jobs, turns, segment, false).await {
            HeardProgress::Settled => HeardRecord::Accounted,
            HeardProgress::Pending => HeardRecord::Kept,
        },
        Err(error) => {
            tracing::error!(%error, "打断后的应答片段保存失败");
            HeardRecord::Unrelated
        }
    }
}

/// What one confirmed 应答片段 did to a finished result.
pub(super) enum HeardRecord {
    /// The fragment did not say a result this turn reported.
    Unrelated,
    /// The heard sentence and the text still owed were both saved.
    Accounted,
    /// The sentence is in 记忆, but the owed text could not be narrowed and
    /// could not be taken back either. The confirmation has to be retried, and
    /// the full answer stays withheld.
    Kept,
}

/// The announced 应答片段 of the turn 打断 stopped that this `played` names. They
/// left the live queue before the confirmation arrived, so they are taken from
/// the interrupted ones instead.
pub(super) fn heard_interrupted(
    interrupted: &mut Vec<UnackedSegment>,
    id: u64,
) -> Vec<UnackedSegment> {
    let mut heard = Vec::new();
    let mut kept = Vec::new();
    for segment in std::mem::take(interrupted) {
        if segment.id <= id {
            heard.push(segment);
        } else {
            kept.push(segment);
        }
    }
    *interrupted = kept;
    heard
}

/// A stale `played` has no generation on the wire. Filter its interrupted
/// prefix by each segment's full key so a pending prefix does not hide a later
/// unpending segment in the same confirmation.
pub(super) fn take_interrupted_confirmation(
    interrupted: &mut Vec<UnackedSegment>,
    pending_heard: &[PendingHeard],
    id: u64,
) -> Option<Vec<UnackedSegment>> {
    let mut heard = heard_interrupted(interrupted, id);
    if heard.is_empty() {
        return Some(heard);
    }
    heard.retain(|segment| {
        !pending_heard.iter().any(|pending| {
            pending.segment.id == segment.id && pending.segment.generation == segment.generation
        })
    });
    (!heard.is_empty()).then_some(heard)
}

/// A finished 独立任务's result this 连接 is saying as an ordinary 应答.
pub(super) struct ActiveDelivery {
    pub(super) generation: u64,
    pub(super) job: String,
    /// One sentence per 应答片段. Only the sentences the client confirms leave
    /// this list; a later delivery says the rest.
    pub(super) sentences: Vec<String>,
    /// Segment ids announced for `sentences`, in order. A `played` already on
    /// the wire when 打断 cleared playback still names one of these.
    pub(super) announced: Vec<u64>,
    /// Sentences confirmed played, in order.
    pub(super) played: usize,
    /// The 记忆 source this 应答 reports the result in, so a 应答片段 confirmed
    /// after 打断 is still recorded as heard.
    pub(super) source_id: String,
    pub(super) memory_epoch: u64,
    /// 打断 stopped this 应答. The tail goes back to the job only after a
    /// confirmation that was already on the wire has had its chance to name a
    /// heard sentence.
    pub(super) interrupted: bool,
    /// Generation when 打断 cleared playback. Until the turn 打断 started has
    /// begun, a confirmation the client had already sent may still be read.
    pub(super) interrupted_generation: u64,
    /// The turn 打断 started has begun, so a confirmation already on the wire
    /// has been read. Only then may the unheard tail go back.
    pub(super) new_turn_seen: bool,
}

impl ActiveDelivery {
    /// The answer nobody has confirmed hearing yet.
    pub(super) fn remaining(&self) -> String {
        self.sentences[self.played.min(self.sentences.len())..].join("")
    }

    /// The index of the newest 应答片段 a `played` confirms, when this answer has
    /// announced that `id` and has not counted it yet.
    pub(super) fn newly_heard(&self, id: u64) -> Option<usize> {
        let index = self
            .announced
            .iter()
            .position(|announced| *announced == id)?;
        (index >= self.played).then_some(index)
    }
}

pub(super) struct PlayedSegments {
    pub(super) saved: bool,
    pub(super) notice_played: bool,
    pub(super) owed_unresolved: bool,
}

/// Apply a `played` to the live segment queue, retaining a confirmed sentence
/// until its result progress can be reconciled with 记忆.
pub(super) async fn record_played_segments(
    memory: &Arc<memory::MemoryStore>,
    jobs: &jobs::JobStore,
    turns: &TurnSlot,
    segments: &mut std::collections::VecDeque<UnackedSegment>,
    pending_heard: &mut Vec<PendingHeard>,
    delivery: &mut Option<ActiveDelivery>,
    id: u64,
    current: u64,
) -> PlayedSegments {
    let mut saved = true;
    let mut notice_played = false;
    let mut confirmed = 0usize;
    let mut owed_unresolved = false;
    while segments
        .front()
        .is_some_and(|segment| segment.id <= id && segment.generation == current)
    {
        let segment = segments.front().expect("片段");
        if pending_heard.iter().any(|pending| {
            pending.segment.id == segment.id && pending.segment.generation == segment.generation
        }) {
            // Only the pending confirmation's retry may reconcile its memory
            // record with the owed answers. A second played is not a new
            // sentence and must not re-append or retract it.
            owed_unresolved = true;
            break;
        }
        let result_matches: Vec<(String, String)> = if segment.failure_notice {
            Vec::new()
        } else {
            let mut matches: Vec<(String, String)> = turns
                .deliveries_of(segment.generation)
                .into_iter()
                .filter_map(|job| {
                    jobs.preview_heard_prefix(&job, &segment.text)
                        .map(|prefix| (job, prefix))
                })
                .collect();
            if let Some(active) = delivery.as_ref()
                && active.generation == segment.generation
                && active
                    .sentences
                    .get(active.played + confirmed)
                    .is_some_and(|sentence| sentence == &segment.text)
                && !matches.iter().any(|(job, _)| job == &active.job)
            {
                matches.push((active.job.clone(), segment.text.clone()));
            }
            matches
        };
        let (result_jobs, result_prefixes): (Vec<_>, Vec<_>) = result_matches.into_iter().unzip();
        let result = match segment.source_id.as_deref() {
            Some(source_id) if segment.failure_notice => {
                memory
                    .append_failure_notice(segment.memory_epoch, source_id, &segment.text)
                    .await
            }
            Some(source_id) if !result_jobs.is_empty() => {
                memory
                    .append_result_segment(
                        segment.memory_epoch,
                        source_id,
                        &segment.text,
                        &result_jobs,
                        &result_prefixes,
                    )
                    .await
            }
            Some(source_id) => {
                memory
                    .append_segment(segment.memory_epoch, source_id, &segment.text)
                    .await
            }
            None => Ok(()),
        };
        if let Err(error) = result {
            tracing::error!(%error, "片段记录保存失败");
            saved = false;
            break;
        }
        notice_played |= segment.failure_notice;
        let progress = account_result_segments(memory, jobs, turns, segment).await;
        if progress != HeardProgress::Settled {
            // The queued sentence remains unconfirmed until its
            // memory record and all owed results agree.
            pending_heard.retain(|pending| {
                pending.segment.id != segment.id || pending.segment.generation != segment.generation
            });
            pending_heard.push(PendingHeard {
                segment: segment.clone(),
                after_clear: false,
                memory_kept: true,
            });
            owed_unresolved = true;
            break;
        }
        pending_heard.retain(|pending| {
            pending.segment.id != segment.id || pending.segment.generation != segment.generation
        });
        segments.pop_front();
        confirmed += 1;
    }
    if let Some(active) = delivery.as_mut()
        && active.generation == current
        && !jobs.is_invalid(&active.job)
    {
        active.played += confirmed;
    }
    PlayedSegments {
        saved,
        notice_played,
        owed_unresolved,
    }
}

pub(super) async fn retry_heard_segments(
    memory: &Arc<memory::MemoryStore>,
    jobs: &jobs::JobStore,
    turns: &TurnSlot,
    pending_heard: &mut Vec<PendingHeard>,
    segments: &mut std::collections::VecDeque<UnackedSegment>,
    delivery: &mut Option<ActiveDelivery>,
) {
    let retrying = std::mem::take(pending_heard);
    for mut pending in retrying {
        if pending.segment.memory_epoch != memory.epoch()
            || !turns
                .deliveries_of(pending.segment.generation)
                .iter()
                .any(|job| !jobs.is_invalid(job))
        {
            continue;
        }
        let at_front = segments.front().is_some_and(|segment| {
            segment.id == pending.segment.id && segment.generation == pending.segment.generation
        });
        if pending.after_clear || !at_front {
            // The socket already read this confirmation. Once 打断 removes its
            // segment, save it against the interrupted source and reconcile
            // the original turn's Jobs, never the new generation's queue.
            if !pending.memory_kept {
                let Some(source_id) = pending.segment.source_id.as_deref() else {
                    continue;
                };
                let reported: Vec<String> = turns
                    .deliveries_of(pending.segment.generation)
                    .into_iter()
                    .filter(|job| {
                        jobs.preview_heard_tail(job, &pending.segment.text)
                            .is_some()
                    })
                    .collect();
                let prefixes: Vec<String> = reported
                    .iter()
                    .map(|job| {
                        jobs.preview_heard_prefix(job, &pending.segment.text)
                            .unwrap_or_else(|| pending.segment.text.clone())
                    })
                    .collect();
                if reported.is_empty() {
                    let still_claimed = turns
                        .deliveries_of(pending.segment.generation)
                        .iter()
                        .any(|job| !jobs.is_invalid(job));
                    if pending.segment.memory_epoch == memory.epoch() && still_claimed {
                        // A live claim whose current tail no longer matches is
                        // unresolved, not proof that the played was irrelevant.
                        pending_heard.push(pending);
                    }
                    continue;
                }
                if memory
                    .append_heard_segment(
                        pending.segment.memory_epoch,
                        source_id,
                        &pending.segment.text,
                        &reported,
                        &prefixes,
                    )
                    .await
                    .is_err()
                {
                    if pending.segment.memory_epoch == memory.epoch()
                        && reported.iter().any(|job| !jobs.is_invalid(job))
                    {
                        pending_heard.push(pending);
                    }
                    continue;
                }
                pending.memory_kept = true;
            }
            pending.after_clear = true;
            match account_result_segments(memory, jobs, turns, &pending.segment).await {
                HeardProgress::Settled => {
                    if let Some(active) = delivery.as_mut()
                        && active.generation == pending.segment.generation
                        && !jobs.is_invalid(&active.job)
                        && let Some(index) = active.newly_heard(pending.segment.id)
                    {
                        active.played = index + 1;
                    }
                }
                HeardProgress::Pending => pending_heard.push(pending),
            }
            continue;
        }
        if !pending.memory_kept {
            // The memory append did not persist. Replay the exact confirmation
            // before narrowing the Job tail; a failed memory write keeps it pending.
            let result = record_played_segments(
                memory,
                jobs,
                turns,
                segments,
                pending_heard,
                delivery,
                pending.segment.id,
                pending.segment.generation,
            )
            .await;
            if !result.saved && pending.segment.memory_epoch == memory.epoch() {
                pending_heard.push(pending);
            }
            continue;
        }
        match account_result_segments(memory, jobs, turns, &pending.segment).await {
            HeardProgress::Pending => pending_heard.push(pending),
            HeardProgress::Settled if at_front => {
                segments.pop_front();
                if let Some(active) = delivery.as_mut()
                    && active.generation == pending.segment.generation
                    && !jobs.is_invalid(&active.job)
                {
                    active.played += 1;
                }
            }
            HeardProgress::Settled => {}
        }
    }
}

/// Consume a final played only after every sentence it covered has been
/// reconciled. Both the socket path and the retry path use this same commit.
pub(super) async fn finish_confirmed_playback(
    memory: &Arc<memory::MemoryStore>,
    stores: &Stores,
    turns: &TurnSlot,
    gate: &TurnGate,
    unacked: &mut Option<Unacked>,
    segments: &std::collections::VecDeque<UnackedSegment>,
    pending_heard: &[PendingHeard],
    final_played: &mut Option<(u64, u64)>,
    interrupted: &mut Vec<UnackedSegment>,
    delivery: &mut Option<ActiveDelivery>,
    connection: connections::ConnectionId,
) -> bool {
    let Some((id, generation)) = *final_played else {
        return false;
    };
    if gate.generation() != generation || !gate.interruptible() {
        *final_played = None;
        return false;
    }
    if unacked
        .as_ref()
        .is_none_or(|waiting| waiting.id != id || waiting.generation != generation)
        || pending_heard
            .iter()
            .any(|pending| pending.segment.generation == generation && pending.segment.id <= id)
        || segments
            .iter()
            .any(|segment| segment.generation == generation && segment.id <= id)
    {
        return false;
    }
    *final_played = None;
    interrupted.clear();
    let waiting = unacked.take().expect("应答");
    gate.end_turn(generation);
    tracing::info!(id, "播放完成");
    let pending = waiting.pending;
    let committed = match memory
        .commit_playback_at(
            pending.memory_epoch,
            pending.source_id,
            pending.turn,
            pending.texts,
        )
        .await
    {
        Ok(()) => true,
        Err(error) => {
            tracing::error!(%error, "播放记录或文本提交失败");
            false
        }
    };
    if committed
        && pending.memory_epoch == memory.epoch()
        && let Err(error) = stores.tasks.commit(pending.tasks)
    {
        tracing::error!(%error, "定时任务变更未提交");
    }
    for job in turns.take_deliveries(generation) {
        stores.jobs.settle_claimed_delivery(&job);
    }
    if delivery.as_ref().is_some_and(|active| {
        active.generation == generation && !stores.jobs.is_invalid(&active.job)
    }) && let Some(active) = delivery.take()
    {
        stores.jobs.finish_delivery(&active.job);
        stores.connections.end_delivery(connection);
    }
    true
}
