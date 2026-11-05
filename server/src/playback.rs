//! 应答片段 confirmation, heard-memory recording and final completion.
//! Connection arbitration and transport stay with the caller.
use super::*;

/// Owns the announced fragments, received confirmations, and final completion
/// conditions shared by ordinary replies and dedicated Job presentations.
pub(super) struct Confirmations {
    stores: Stores,
    turns: Arc<TurnSlot>,
    unacked: Option<Unacked>,
    segments: std::collections::VecDeque<UnackedSegment>,
    delivery: Option<ActiveDelivery>,
    stopped_claims: Option<StoppedClaims>,
    interrupted: Vec<UnackedSegment>,
    pending_heard: Vec<PendingHeard>,
    final_played: Option<(u64, u64)>,
    interrupted_final: Option<u64>,
    heard_retry_at: Option<tokio::time::Instant>,
}
impl Confirmations {
    pub(super) fn new(stores: &Stores, turns: Arc<TurnSlot>) -> Self {
        Self {
            stores: stores.clone(),
            turns,
            unacked: None,
            segments: Default::default(),
            delivery: None,
            stopped_claims: None,
            interrupted: Vec::new(),
            pending_heard: Vec::new(),
            final_played: None,
            interrupted_final: None,
            heard_retry_at: None,
        }
    }
    pub(super) fn has_reply(&self) -> bool {
        self.unacked.is_some()
    }
    pub(super) fn has_segments(&self) -> bool {
        !self.segments.is_empty()
    }
    pub(super) fn has_delivery(&self) -> bool {
        self.delivery.is_some()
    }
    pub(super) fn can_offer(&self) -> bool {
        self.delivery.is_none() && self.unacked.is_none() && self.segments.is_empty()
    }
    pub(super) fn retry_at(&self) -> Option<tokio::time::Instant> {
        self.heard_retry_at
    }
    pub(super) fn retry_woke(&mut self) {
        self.heard_retry_at = None;
    }
    pub(super) fn begin_delivery(&mut self, active: ActiveDelivery) {
        self.delivery = Some(active);
    }
    pub(super) fn announce(&mut self, segment: UnackedSegment) {
        if let Some(active) = self.delivery.as_mut()
            && active.generation == segment.generation
        {
            active.announced.push(segment.id);
        }
        self.segments.push_back(segment);
    }
    pub(super) fn audio_ended(&mut self, id: u64, generation: u64, pending: PendingPlayback) {
        self.unacked = Some(Unacked {
            id,
            generation,
            pending,
        });
    }
    async fn played(&mut self, id: u64, generation: u64) -> PlayedSegments {
        record_played_segments(
            &self.stores.memory,
            &self.stores.jobs,
            &self.turns,
            &mut self.segments,
            &mut self.pending_heard,
            &mut self.delivery,
            id,
            generation,
        )
        .await
    }
    async fn after_clear(&mut self, segment: &UnackedSegment) {
        if segment.failure_notice {
            return;
        }
        Self::park(
            &mut self.pending_heard,
            segment,
            self.turns.deliveries_of(segment.generation),
        );
        retry_heard_segments(
            &self.stores.memory,
            &self.stores.jobs,
            &self.turns,
            &mut self.pending_heard,
            &mut self.segments,
            &mut self.delivery,
        )
        .await;
    }
    fn interrupted_prefix(&mut self, id: u64) -> Option<Vec<UnackedSegment>> {
        take_interrupted_confirmation(&mut self.interrupted, &self.pending_heard, id)
    }
    async fn finish(&mut self, gate: &TurnGate, connection: connections::ConnectionId) -> bool {
        finish_confirmed_playback(
            &self.stores.memory,
            &self.stores,
            &self.turns,
            gate,
            &mut self.unacked,
            &self.segments,
            &self.pending_heard,
            &mut self.final_played,
            &mut self.interrupted,
            &mut self.delivery,
            connection,
        )
        .await
    }
    pub(super) async fn retry(
        &mut self,
        gate: &TurnGate,
        connection: connections::ConnectionId,
    ) -> bool {
        if (self.pending_heard.is_empty() && self.final_played.is_none())
            || self
                .heard_retry_at
                .is_some_and(|at| tokio::time::Instant::now() < at)
        {
            return false;
        }
        let notice_generation = self
            .pending_heard
            .iter()
            .find(|pending| pending.segment.failure_notice)
            .map(|pending| pending.segment.generation);
        retry_heard_segments(
            &self.stores.memory,
            &self.stores.jobs,
            &self.turns,
            &mut self.pending_heard,
            &mut self.segments,
            &mut self.delivery,
        )
        .await;
        if let Some(generation) = notice_generation
            && generation == gate.generation()
            && self.pending_heard.is_empty()
        {
            gate.end_turn(generation);
            return true;
        }
        if let Some((id, generation)) = self.final_played
            && self.pending_heard.is_empty()
            && generation == gate.generation()
        {
            let outcome = self.played(id, generation).await;
            if !outcome.recording_pending && self.finish(gate, connection).await {
                return true;
            }
        }
        if !self.pending_heard.is_empty() || self.final_played.is_some() {
            self.heard_retry_at =
                Some(tokio::time::Instant::now() + std::time::Duration::from_millis(200));
        }
        false
    }
    pub(super) fn settle_idle(
        &mut self,
        gate: &TurnGate,
        transport_idle: bool,
        connection: connections::ConnectionId,
    ) {
        // Keep the old attribution until in-flight confirmations and their
        // recording retries settle. Retiring it never queues another presentation.
        if let Some(active) = self.delivery.as_mut()
            && active.interrupted
            && !active.new_turn_seen
            && (gate.generation() != active.interrupted_generation || !gate.is_idle())
        {
            active.new_turn_seen = true;
        }
        let settle_interrupted = self
            .delivery
            .as_ref()
            .is_some_and(|active| active.interrupted && active.new_turn_seen)
            && self.unacked.is_none()
            && transport_idle
            && self.segments.is_empty()
            && self.pending_heard.iter().all(|pending| {
                self.delivery
                    .as_ref()
                    .is_none_or(|active| pending.segment.generation != active.generation)
            })
            && gate.is_idle();
        if settle_interrupted && let Some(active) = self.delivery.take() {
            self.stores.jobs.finish_delivery(&active.job);
            self.stores.connections.end_delivery(connection);
        }
        // Inline results retain their old turn identity for the same late ACK
        // window. They release only the claim; the presentation remains ended.
        if let Some(entry) = self.stopped_claims.as_mut()
            && !entry.turn_seen
            && (gate.generation() != entry.since || !gate.is_idle())
        {
            entry.turn_seen = true;
        }
        let release_stopped_claims = self.stopped_claims.as_ref().is_some_and(|entry| {
            entry.turn_seen
                && gate.is_idle()
                && self.unacked.is_none()
                && transport_idle
                && self.segments.is_empty()
                && self
                    .pending_heard
                    .iter()
                    .all(|pending| pending.segment.generation >= entry.since)
        });
        if release_stopped_claims {
            let entry = self.stopped_claims.take().expect("未确认的结果");
            for job in self.turns.take_deliveries_older_than(entry.since) {
                self.stores.jobs.unclaim_delivery(&job);
            }
        }
    }
    pub(super) fn invalidate(&mut self, gate: &TurnGate) -> bool {
        // 遗忘 invalidates a result this 连接 was already saying. The turn is
        // cancelled here, before another sentence can be synthesized, and a
        // played ack for the dropped audio cannot put the text back.
        if self
            .delivery
            .as_ref()
            .is_some_and(|active| self.stores.jobs.is_invalid(&active.job))
        {
            let active = self.delivery.take().expect("forgotten delivery");
            gate.fail(active.generation);
            self.unacked = None;
            self.final_played = None;
            self.segments.clear();
            self.stores.jobs.release_delivery(&active.job);
            return true;
        }
        false
    }
    pub(super) async fn cleared(
        &mut self,
        gate: &TurnGate,
        cleared: u64,
        remote_cancel: bool,
        already_read: Vec<u64>,
    ) {
        self.interrupted_final = self.unacked.take().map(|waiting| waiting.id);
        self.final_played = None;
        for pending in &mut self.pending_heard {
            pending.after_clear = true;
        }
        // What this 应答 already announced can still be named by a
        // confirmation the client had on the wire; the delivery's own
        // 应答片段 are handled with it below.
        let delivery_generation = self.delivery.as_ref().map(|active| active.generation);
        // One `played` confirms every announced 应答片段 up to that id,
        // the same rule as a live confirmation. A later id therefore
        // keeps its preface too.
        let heard_through = already_read.iter().copied().max();
        let mut kept_buffered: Vec<UnackedSegment> = Vec::new();
        self.interrupted = self
            .segments
            .drain(..)
            .filter(|segment| {
                if Some(segment.generation) == delivery_generation {
                    return false;
                }
                if remote_cancel
                    && !segment.failure_notice
                    && heard_through.is_some_and(|heard| segment.id <= heard)
                {
                    kept_buffered.push(segment.clone());
                    return false;
                }
                true
            })
            .collect();
        if remote_cancel {
            for segment in kept_buffered
                .iter()
                .filter(|segment| !segment.failure_notice)
            {
                // A result sentence uses the same heard-memory retry as a
                // confirmation that arrives after `clear`.
                self.after_clear(segment).await;
            }
        }
        if let Some(active) = self.delivery.as_mut() {
            // Keep this attempt's announced ids available for in-flight ACKs.
            // Its remaining sentences will never become another presentation.
            active.interrupted = true;
            active.interrupted_generation = gate.generation();
            active.new_turn_seen = remote_cancel || !gate.is_idle();
            for id in already_read {
                if let Some(index) = active.newly_heard(id, self.interrupted_final)
                    && record_delivery_heard(
                        &self.stores,
                        &self.turns,
                        active,
                        index,
                        &mut self.pending_heard,
                    )
                    .await
                {
                    tracing::info!(id, "远端打断时已读到的播放确认仍算已听到");
                }
            }
        }
        self.turns.cancel_older_than(cleared);
        // A remote stop has no following local utterance. A local stop keeps
        // the attribution until the ordered socket has read the next turn.
        hold_stopped_claims(
            &mut self.stopped_claims,
            &self.turns,
            cleared,
            gate.is_idle() && !remote_cancel,
        );
        if let Some(id) = self.turns.take_source_older_than(cleared)
            && let Err(error) = self
                .stores
                .memory
                .finish_source(&id, SourceState::Interrupted)
                .await
        {
            tracing::error!(%error, "打断状态保存失败");
        }
    }
    pub(super) async fn played_event(
        &mut self,
        id: u64,
        gate: &TurnGate,
        connection: connections::ConnectionId,
    ) -> bool {
        let current = gate.generation();
        let final_match = self
            .unacked
            .as_ref()
            .is_some_and(|waiting| waiting.id == id && waiting.generation == current);
        let segment_match = self
            .segments
            .iter()
            .any(|segment| segment.id == id && segment.generation == current);
        if !final_match && !segment_match {
            // On this ordered socket, confirmations from the stopped reply
            // precede the next reply's announced boundaries. An old id arriving
            // after those boundaries cannot enlarge the old heard prefix.
            if self
                .unacked
                .as_ref()
                .is_some_and(|waiting| waiting.generation == current)
                || self
                    .segments
                    .iter()
                    .any(|segment| segment.generation == current)
            {
                return false;
            }
            if !self.interrupted.iter().any(|segment| segment.id == id)
                && self.interrupted_final != Some(id)
                && !self
                    .delivery
                    .as_ref()
                    .is_some_and(|active| active.announced.contains(&id))
            {
                return false;
            }
            // A confirmation already readable when 打断 cleared
            // playback still names what the user heard in the
            // interrupted 应答: record those 应答片段 and account
            // the finished result they report.
            let Some(heard) = self.interrupted_prefix(id) else {
                tracing::info!(id, "忽略已等待重试的播放确认");
                return false;
            };
            if !heard.is_empty() {
                for segment in &heard {
                    self.after_clear(segment).await;
                }
                tracing::info!(id, "打断前后的播放确认仍算已听到");
                return false;
            }
            // A confirmation already readable when 打断 cleared
            // playback still names a sentence the user heard.
            // The fragment remains attributed to the interrupted source,
            // whichever select arm read the stop first.
            if let Some(active) = self.delivery.as_mut()
                && current != active.generation
                && !self.stores.jobs.is_invalid(&active.job)
            {
                if self.pending_heard.iter().any(|pending| {
                    pending.segment.generation == active.generation && pending.segment.id == id
                }) {
                    tracing::info!(id, "打断后的播放确认已交给重试");
                    return false;
                }
                if let Some(index) = active.newly_heard(id, self.interrupted_final) {
                    if record_delivery_heard(
                        &self.stores,
                        &self.turns,
                        active,
                        index,
                        &mut self.pending_heard,
                    )
                    .await
                    {
                        tracing::info!(id, "打断前后的播放确认仍算已听到");
                    }
                    // The stale copy can never be counted by the
                    // live path; drop it so it does not stand in
                    // front of a later 应答片段.
                    self.segments
                        .retain(|segment| !(segment.id <= id && segment.generation != current));
                    return false;
                }
            }
            tracing::info!(id, "忽略过期或重复的播放确认");
            return false;
        }
        let PlayedSegments {
            notice_played,
            recording_pending,
        } = self.played(id, current).await;
        if final_match {
            self.final_played = Some((id, current));
        }
        if recording_pending {
            // Final completion waits for the heard-memory write.
            return false;
        }
        if final_match && self.finish(gate, connection).await {
            return true;
        }
        if notice_played {
            gate.end_turn(current);
            return true;
        }
        false
    }
    pub(super) async fn superseded(&mut self, generation: u64, gate: &TurnGate) {
        self.unacked = None;
        self.final_played = None;
        for pending in &mut self.pending_heard {
            if pending.segment.generation < generation {
                pending.after_clear = true;
            }
        }
        self.segments.clear();
        self.turns.cancel_older_than(generation);
        hold_stopped_claims(
            &mut self.stopped_claims,
            &self.turns,
            generation,
            gate.is_idle(),
        );
        if let Some(id) = self.turns.take_source_older_than(generation)
            && let Err(error) = self
                .stores
                .memory
                .finish_source(&id, SourceState::Interrupted)
                .await
        {
            tracing::error!(%error, "打断状态保存失败");
        }
    }
    pub(super) fn aborted(&mut self, generation: u64, connection: connections::ConnectionId) {
        if self
            .delivery
            .as_ref()
            .is_some_and(|active| active.generation == generation)
            && let Some(active) = self.delivery.take()
        {
            self.stores.jobs.release_delivery(&active.job);
            self.stores.connections.end_delivery(connection);
        }
        for job in self.turns.take_deliveries_older_than(generation) {
            self.stores.jobs.unclaim_delivery(&job);
        }
    }
    pub(super) fn disconnected(&mut self, connection: connections::ConnectionId) {
        let facts = std::mem::take(&mut self.pending_heard)
            .into_iter()
            .filter_map(|pending| {
                let state = if pending.after_clear {
                    SourceState::Interrupted
                } else {
                    SourceState::Disconnected
                };
                pending
                    .segment
                    .confirmed(pending.jobs)
                    .map(|fact| (fact, state))
            })
            .collect();
        self.stores.memory.retain_confirmed(facts);
        if let Some(active) = self.delivery.take() {
            if active.interrupted {
                self.stores.jobs.finish_delivery(&active.job);
            } else {
                self.stores.jobs.release_delivery(&active.job);
            }
            self.stores.connections.end_delivery(connection);
        }
        for job in self.turns.take_deliveries_older_than(u64::MAX) {
            self.stores.jobs.unclaim_delivery(&job);
        }
    }
    /// One cumulative played covers every announced fragment through `index`,
    /// even when applying an earlier fragment fails. Keep the whole confirmed
    /// suffix in order so recovery cannot turn heard text into new speech.
    fn park_confirmed(
        active: &ActiveDelivery,
        from: usize,
        index: usize,
        pending: &mut Vec<PendingHeard>,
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
            Self::park(pending, &segment, vec![active.job.clone()]);
        }
    }

    fn park(pending: &mut Vec<PendingHeard>, segment: &UnackedSegment, jobs: Vec<String>) {
        if let Some(existing) = pending.iter_mut().find(|old| {
            old.segment.id == segment.id && old.segment.generation == segment.generation
        }) {
            existing.after_clear = true;
            return;
        }
        pending.push(PendingHeard {
            segment: segment.clone(),
            jobs,
            after_clear: true,
        });
    }
}
pub(super) async fn record_delivery_heard(
    stores: &Stores,
    _turns: &TurnSlot,
    active: &mut ActiveDelivery,
    index: usize,
    pending: &mut Vec<PendingHeard>,
) -> bool {
    if !pending.is_empty() {
        Confirmations::park_confirmed(active, active.played, index, pending);
        return false;
    }
    for at in active.played..=index {
        let text = &active.sentences[at];
        let fact = memory::ConfirmedFragment {
            epoch: active.memory_epoch,
            source_id: active.source_id.clone(),
            playback_id: active.announced[at],
            text: text.clone(),
            jobs: vec![active.job.clone()],
            failure_notice: false,
        };
        if let Err(error) = stores.memory.record_confirmed(&fact).await {
            tracing::error!(%error, job = %active.job, "打断后的应答片段保存失败");
            Confirmations::park_confirmed(active, at, index, pending);
            return false;
        }
        active.played = at + 1;
    }
    true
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

impl UnackedSegment {
    fn confirmed(&self, jobs: Vec<String>) -> Option<memory::ConfirmedFragment> {
        Some(memory::ConfirmedFragment {
            epoch: self.memory_epoch,
            source_id: self.source_id.clone()?,
            playback_id: self.id,
            text: self.text.clone(),
            jobs,
            failure_notice: self.failure_notice,
        })
    }
}

/// A confirmed fragment waiting only for its heard-memory write.
pub(super) struct PendingHeard {
    pub(super) segment: UnackedSegment,
    jobs: Vec<String>,
    /// Set when 打断 had already cleared playback, so the sentence belongs in
    /// the interrupted 应答 rather than the live one.
    pub(super) after_clear: bool,
}

pub(super) struct FailurePlayback {
    pub(super) pcm: Vec<i16>,
    pub(super) offset: usize,
    pub(super) segment: UnackedSegment,
}

/// Old turn claims retained only while a confirmation may still name their
/// original source. Their presentations have ended and cannot be requeued.
pub(super) struct StoppedClaims {
    /// The generation left behind when the 应答 stopped.
    pub(super) since: u64,
    /// A new turn establishes the end of the old socket confirmation window.
    pub(super) turn_seen: bool,
}

/// Keep stopped inline claims long enough to attribute already-sent ACKs.
pub(super) fn hold_stopped_claims(
    stopped_claims: &mut Option<StoppedClaims>,
    turns: &TurnSlot,
    before: u64,
    idle: bool,
) {
    if turns.deliveries_older_than(before).is_empty() {
        return;
    }
    let entry = stopped_claims.get_or_insert_with(|| StoppedClaims {
        since: before,
        turn_seen: !idle,
    });
    entry.turn_seen |= !idle;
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
    /// Sentences in this speaking attempt, used only to attribute its ACKs.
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
    /// This speaking attempt ended; only its in-flight confirmations remain valid.
    pub(super) interrupted: bool,
    /// Generation when 打断 cleared playback. Until the turn 打断 started has
    /// begun, a confirmation the client had already sent may still be read.
    pub(super) interrupted_generation: u64,
    /// The next turn has been seen, ending the old confirmation window.
    pub(super) new_turn_seen: bool,
}

impl ActiveDelivery {
    /// The newest announced fragment confirmed by a known segment or final
    /// boundary. Only the exact final id may cover all announced fragments.
    pub(super) fn newly_heard(&self, id: u64, final_id: Option<u64>) -> Option<usize> {
        let index = if final_id == Some(id) {
            self.announced.len().checked_sub(1)?
        } else {
            self.announced
                .iter()
                .position(|announced| *announced == id)?
        };
        (index >= self.played).then_some(index)
    }
}

pub(super) struct PlayedSegments {
    pub(super) notice_played: bool,
    pub(super) recording_pending: bool,
}

/// Apply a `played` to the live segment queue and record heard facts.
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
    let notice_played = segments
        .iter()
        .any(|segment| segment.id <= id && segment.generation == current && segment.failure_notice);
    // Accept the complete cumulative range before attempting any I/O. Once
    // accepted, only this queue owns retries, including duplicates and clear.
    while segments
        .front()
        .is_some_and(|segment| segment.id <= id && segment.generation == current)
    {
        let segment = segments.pop_front().expect("片段");
        let mut reported = if segment.failure_notice {
            Vec::new()
        } else {
            turns.deliveries_of(segment.generation)
        };
        if let Some(active) = delivery.as_ref()
            && active.generation == segment.generation
            && !reported.contains(&active.job)
        {
            reported.push(active.job.clone());
        }
        pending_heard.push(PendingHeard {
            segment,
            jobs: reported,
            after_clear: false,
        });
    }
    retry_heard_segments(memory, jobs, turns, pending_heard, segments, delivery).await;
    PlayedSegments {
        notice_played,
        recording_pending: pending_heard
            .iter()
            .any(|pending| pending.segment.generation == current && pending.segment.id <= id),
    }
}

pub(super) async fn retry_heard_segments(
    memory: &Arc<memory::MemoryStore>,
    jobs: &jobs::JobStore,
    _turns: &TurnSlot,
    pending_heard: &mut Vec<PendingHeard>,
    segments: &mut std::collections::VecDeque<UnackedSegment>,
    delivery: &mut Option<ActiveDelivery>,
) {
    let mut retrying = std::mem::take(pending_heard).into_iter();
    while let Some(mut pending) = retrying.next() {
        if pending.segment.memory_epoch != memory.epoch()
            || pending.jobs.iter().any(|job| jobs.is_invalid(job))
        {
            continue;
        }
        if let Some(active) = delivery.as_ref()
            && active.generation == pending.segment.generation
            && active.interrupted
        {
            pending.after_clear = true;
        }
        let result = match pending.segment.confirmed(pending.jobs.clone()) {
            Some(fact) => memory.record_confirmed(&fact).await,
            None => Ok(()),
        };
        let result = match result {
            Ok(()) if pending.after_clear => {
                memory
                    .finish_source(
                        pending.segment.source_id.as_deref().unwrap_or(""),
                        SourceState::Interrupted,
                    )
                    .await
            }
            result => result,
        };
        if let Err(error) = result {
            tracing::error!(%error, "已确认片段保存等待重试");
            pending_heard.push(pending);
            pending_heard.extend(retrying);
            break;
        }
        segments.retain(|segment| {
            segment.id != pending.segment.id || segment.generation != pending.segment.generation
        });
        if let Some(active) = delivery.as_mut()
            && active.generation == pending.segment.generation
            && let Some(index) = active.newly_heard(pending.segment.id, None)
        {
            active.played = index + 1;
        }
    }
}

/// Consume a final played only after its heard facts are saved.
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
    let pending = &mut unacked.as_mut().expect("应答").pending;
    match memory
        .commit_playback_at(
            pending.memory_epoch,
            pending.source_id.as_deref(),
            &mut pending.texts,
        )
        .await
    {
        Ok(()) => {
            if pending.memory_epoch == memory.epoch()
                && let Err(error) = stores.tasks.commit_pending(&mut pending.tasks)
            {
                tracing::error!(%error, "定时任务变更等待重试");
                return false;
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::InvalidData => {
            // A newer text version wins; discard this reply's task changes as
            // before, while preserving its successfully recorded heard facts.
            tracing::error!(%error, "播放文本提交版本冲突");
        }
        Err(error) => {
            tracing::error!(%error, "播放记录或文本提交等待重试");
            return false;
        }
    }
    *final_played = None;
    interrupted.clear();
    unacked.take();
    gate.end_turn(generation);
    tracing::info!(id, "播放完成");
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

#[cfg(test)]
mod tests;
