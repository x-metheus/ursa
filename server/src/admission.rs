//! Turns a waiting Job result/progress fact into one current, named 应答.
//!
//! Before output, this owner holds both reservations and retry eligibility.
//! A source must exist before the Job's durable first offering is consumed.
//! Success transfers the result reservation to TurnSlot and the presentation
//! to Confirmations; failure releases provisional ownership, never the offering.

use std::sync::Arc;

use flowcat_core::processor::frame::Frame;
use tokio::sync::mpsc;
use tokio::time::Instant;

use crate::connections::ConnectionId;
use crate::playback::ActiveDelivery;
use crate::turn::TurnGate;
use crate::{SourceState, Stores, TurnSlot, processors};

const RETRY: std::time::Duration = std::time::Duration::from_secs(1);

pub(crate) struct ResultAdmission {
    stores: Stores,
    turns: Arc<TurnSlot>,
    connection: ConnectionId,
    retry_at: Option<Instant>,
}

impl ResultAdmission {
    pub(crate) fn new(stores: &Stores, turns: Arc<TurnSlot>, connection: ConnectionId) -> Self {
        Self {
            stores: stores.clone(),
            turns,
            connection,
            retry_at: None,
        }
    }

    pub(crate) fn retry_at(&self) -> Option<Instant> {
        self.retry_at
    }

    pub(crate) fn retry_woke(&mut self, gate: &TurnGate) {
        // Storage recovery is not permission to write a source mid-utterance.
        self.retry_at = (!gate.is_idle()).then(|| Instant::now() + RETRY);
    }

    /// Direct facts use a fresh no-input source and the normal model/answer
    /// lifecycle, not the Job result renderer or its durable offering schema.
    /// DirectCalls alone reserves facts and ends their handling in AnswerRun.
    pub(crate) async fn offer_direct(
        &mut self,
        gate: &Arc<TurnGate>,
        queue: &mpsc::UnboundedSender<Frame>,
    ) -> bool {
        if self.retry_at.is_some() || !self.stores.memory.direct.has_ready() {
            return false;
        }
        let Some(_owner) = self.stores.connections.begin_delivery(self.connection) else {
            return false;
        };
        let Some(generation) = gate.begin_turn() else {
            return false;
        };
        gate.begin_reply(generation);
        let direct = self.stores.memory.direct.foreground(
            &self.stores.memory,
            self.stores.memory.epoch(),
            None,
            Arc::clone(gate),
            generation,
            true,
        );
        if !direct.reserve_ready() {
            gate.end_turn(generation);
            return false;
        }
        self.turns
            .begin_delivery(generation, self.stores.memory.epoch());
        // This schema already supports no-input answers. Empty heard, no Job
        // attribution, and a new source ID truthfully describe this response.
        match self.stores.memory.record_input("", gate, generation).await {
            Ok(Some(source)) => {
                self.turns.set_source(generation, source);
                if gate.commit_if_live(generation, || {
                    queue
                        .send(processors::direct_result(generation, direct.clone()))
                        .is_ok()
                }) == Some(true)
                {
                    return true;
                }
            }
            Ok(None) => {}
            Err(error) => {
                tracing::error!(%error, "直接调用结果应答来源保存失败");
                self.retry_at = Some(Instant::now() + RETRY);
            }
        }
        self.abort(gate, generation).await;
        false
    }

    /// The caller supplies an available transport, not knowledge of preparation
    /// stages. No authority lock spans source I/O. First offering and dispatch
    /// are synchronous commits under the terminal foreground authority.
    pub(crate) async fn offer(
        &mut self,
        gate: &TurnGate,
        queue: &mpsc::UnboundedSender<Frame>,
    ) -> Option<ActiveDelivery> {
        if self.retry_at.is_some() {
            return None;
        }
        let owner = self.stores.connections.begin_delivery(self.connection)?;
        let claim = self.stores.jobs.claim_delivery()?;
        let sentences = processors::delivery_sentences(&claim.text);
        if sentences.is_empty() {
            // Releasing a reservation wakes possible replacement owners. An
            // unrenderable result must not turn that wake into an idle hot loop.
            self.retry_at = Some(Instant::now() + RETRY);
            return None;
        }
        if self.stores.jobs.is_invalid(&claim.job) {
            return None;
        }
        let generation = gate.begin_turn()?;
        gate.begin_reply(generation);
        self.turns
            .begin_delivery(generation, self.stores.memory.epoch());

        let source_id = match self.stores.memory.record_delivery(&claim.job).await {
            Ok(source_id) => source_id,
            Err(error) => {
                tracing::error!(%error, job = %claim.job, "独立任务结果来源保存失败");
                self.retry_at = Some(Instant::now() + RETRY);
                self.abort(gate, generation).await;
                return None;
            }
        };
        self.turns.set_source(generation, source_id.clone());
        // A user onset or replacement during source preparation leaves a
        // never-offered result retryable. The reservation has not transferred.
        let offered = gate.commit_if_live(generation, || {
            if !claim.reservation.offer_to(&self.turns, generation) {
                return false;
            }
            for sentence in &sentences {
                let _ = queue.send(processors::delivery_text(generation, sentence));
            }
            let _ = queue.send(processors::delivery_end(generation, sentences.join("")));
            true
        });
        if offered != Some(true) {
            if offered.is_some() {
                // JobStore alone knows whether an unsuccessful durable write
                // left NeverOffered, consumed Offered, or an uncertain fence.
                self.retry_at = Some(Instant::now() + RETRY);
            }
            self.abort(gate, generation).await;
            return None;
        }
        tracing::info!(job = %claim.job, "交付独立任务结果");
        Some(ActiveDelivery {
            generation,
            job: claim.job,
            _owner: owner,
            sentences,
            announced: Vec::new(),
            played: 0,
            source_id,
            memory_epoch: self.stores.memory.epoch(),
            interrupted: false,
            interrupted_generation: generation,
            new_turn_seen: true,
        })
    }

    async fn abort(&self, gate: &TurnGate, generation: u64) {
        self.turns.cancel_older_than(generation + 1);
        self.turns.release_deliveries(generation);
        if let Some(id) = self.turns.take_source_older_than(generation + 1)
            && let Err(error) = self
                .stores
                .memory
                .finish_source(&id, SourceState::Interrupted)
                .await
        {
            tracing::error!(%error, "打断状态保存失败");
        }
        gate.end_turn(generation);
    }
}
