//! Timing for the model and tool effects inside an Agent turn.

use std::{collections::HashMap, sync::Mutex, time::Instant};

use rig::{
    agent::{AgentHook, DispatchAction, DispatchEvent, HookContext, OutcomeAction, OutcomeEvent},
    effect::{EffectId, EffectKind},
};
use tracing::Span;

pub(super) struct EffectTiming {
    span: Span,
    started: Mutex<HashMap<EffectId, Instant>>,
}

impl EffectTiming {
    pub(super) fn new() -> Self {
        Self {
            span: Span::current(),
            started: Mutex::default(),
        }
    }
}

fn effect_labels(kind: &EffectKind) -> Option<(&'static str, Option<&str>)> {
    match kind {
        EffectKind::Completion { .. } => Some(("model", None)),
        EffectKind::ToolCall { name, .. } => Some(("tool", Some(name))),
        _ => None,
    }
}

impl AgentHook for EffectTiming {
    async fn on_dispatch(&self, _: &HookContext, event: DispatchEvent<'_>) -> DispatchAction {
        if tracing::enabled!(target: "ursa::voice", tracing::Level::DEBUG)
            && let Some((stage, tool)) = effect_labels(event.kind)
        {
            self.started
                .lock()
                .expect("effect timings")
                .insert(event.id, Instant::now());
            tracing::debug!(target: "ursa::voice", parent: &self.span, stage, tool, effect = ?event.id,
                model_turn = event.turn, "Agent effect started");
        }
        DispatchAction::Proceed
    }

    async fn on_outcome(&self, _: &HookContext, event: OutcomeEvent<'_>) -> OutcomeAction {
        if tracing::enabled!(target: "ursa::voice", tracing::Level::DEBUG)
            && let Some((stage, tool)) = effect_labels(event.kind)
        {
            let started_at = self
                .started
                .lock()
                .expect("effect timings")
                .remove(&event.id);
            if let Some(started_at) = started_at {
                let outcome = if let Some(result) = event.tool_result() {
                    result.status_name()
                } else if event.outcome.is_ok() {
                    "ok"
                } else {
                    "failed"
                };
                tracing::debug!(target: "ursa::voice", parent: &self.span, stage, tool, effect = ?event.id,
                    model_turn = event.turn, outcome, elapsed_ms = started_at.elapsed().as_millis(), "Agent effect finished");
            }
        }
        OutcomeAction::Proceed
    }
}
