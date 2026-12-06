//! Generated Message History from a run that can stop before its tool batch settles.

use std::sync::{Arc, Mutex};

use rig::{
    agent::{
        AgentHook, DispatchAction, DispatchEvent, HookContext, ModelTurnAction, ModelTurnFinished,
        OutcomeAction, OutcomeEvent,
    },
    effect::{EffectId, EffectKind},
    message::{AssistantContent, AssistantMessage, CallId, Message, ToolCall, ToolResultContent},
    tool::ToolResult,
};

#[derive(Default)]
pub(super) struct PartialHistory {
    messages: Vec<Message>,
    text: String,
}

impl PartialHistory {
    pub(super) fn append_text(&mut self, text: &str) {
        self.text.push_str(text);
    }

    pub(super) fn finish_message(&mut self, observations: &ToolObservations) {
        let mut content = Vec::new();
        let text = std::mem::take(&mut self.text);
        if !text.trim().is_empty() {
            content.push(AssistantContent::text(text));
        }
        self.messages.extend(observations.take_messages(content));
    }

    pub(super) fn finish(mut self, observations: &ToolObservations) -> Vec<Message> {
        self.finish_message(observations);
        self.messages
    }
}

/// Rig commits a batch together. Keep observed effects by call occurrence until then.
#[derive(Clone, Default)]
pub(super) struct ToolObservations(Arc<Mutex<Vec<ObservedCall>>>);

struct ObservedCall {
    turn: usize,
    call: ToolCall,
    effect: Option<ObservedEffect>,
}

struct ObservedEffect {
    id: EffectId,
    result: Option<ToolResult>,
}

impl ToolObservations {
    pub(super) fn take_exchanges(&self) -> Vec<Message> {
        self.take_messages(Vec::new())
    }

    fn take_messages(&self, mut content: Vec<AssistantContent>) -> Vec<Message> {
        let calls = std::mem::take(&mut *self.0.lock().expect("run tool observations"));
        let mut results = Vec::new();
        for call in calls {
            let Some(effect) = call.effect else {
                continue;
            };
            let result = match effect.result {
                Some(outcome) => call.call.answer(&outcome),
                None => {
                    let mut result = call.call.result(vec![ToolResultContent::text(
                        "Tool outcome unknown after interruption.",
                    )]);
                    result.is_error = true;
                    result
                }
            };
            results.push(result);
            content.push(AssistantContent::ToolCall(call.call));
        }
        let mut messages = Vec::new();
        if !content.is_empty() {
            messages.push(Message::Assistant(AssistantMessage::new(content)));
        }
        if !results.is_empty() {
            messages.push(Message::tool_results(results));
        }
        messages
    }

    fn observe_calls(&self, turn: usize, calls: impl Iterator<Item = ToolCall>) {
        self.0
            .lock()
            .expect("run tool observations")
            .extend(calls.map(|call| ObservedCall {
                turn,
                call,
                effect: None,
            }));
    }

    fn dispatch(&self, turn: usize, id: &CallId, name: &str, args: &str, effect: EffectId) {
        let mut calls = self.0.lock().expect("run tool observations");
        let mut candidates = calls.iter_mut().filter(|call| {
            call.turn == turn
                && call.effect.is_none()
                && &call.call.id == id
                && call.call.function.name.as_str() == name
        });
        let Some(first) = candidates.next() else {
            return;
        };
        let matches = |call: &ObservedCall| call.call.function.arguments_json() == args;
        let call = if matches(first) {
            first
        } else if let Some(second) = candidates.next() {
            // An argument rewrite is unambiguous only if the ID and name have one match.
            let Some(matched) = std::iter::once(second)
                .chain(candidates)
                .find(|call| matches(call))
            else {
                return;
            };
            matched
        } else {
            first
        };
        call.effect = Some(ObservedEffect {
            id: effect,
            result: None,
        });
    }

    fn settle(&self, id: EffectId, result: &ToolResult) {
        if let Some(effect) = self
            .0
            .lock()
            .expect("run tool observations")
            .iter_mut()
            .filter_map(|call| call.effect.as_mut())
            .find(|effect| effect.id == id)
        {
            effect.result = Some(result.clone());
        }
    }
}

impl AgentHook for ToolObservations {
    async fn on_model_turn_finished(
        &self,
        _: &HookContext,
        event: ModelTurnFinished<'_>,
    ) -> ModelTurnAction {
        self.observe_calls(
            event.turn,
            event.content.iter().filter_map(|content| match content {
                AssistantContent::ToolCall(call) => Some(call.clone()),
                _ => None,
            }),
        );
        ModelTurnAction::Continue
    }

    async fn on_dispatch(&self, _: &HookContext, event: DispatchEvent<'_>) -> DispatchAction {
        if let (Some(call), EffectKind::ToolCall { name, args }) = (event.call_id, event.kind) {
            self.dispatch(event.turn, call, name, args, event.id);
        }
        DispatchAction::Proceed
    }

    async fn on_outcome(&self, _: &HookContext, event: OutcomeEvent<'_>) -> OutcomeAction {
        if let Some(result) = event.tool_result() {
            self.settle(event.id, result);
        }
        OutcomeAction::Proceed
    }
}

#[cfg(test)]
mod tests {
    use rig::message::{ToolFunction, ToolName};
    use serde_json::json;

    use super::*;
    use crate::agent::message_history;

    #[test]
    fn interrupted_recall_with_a_reused_call_id_keeps_only_the_other_tool_result() {
        let id = CallId::from_wire("shared");
        let station = ToolCall::from_wire(
            "shared",
            ToolFunction::new(ToolName::new("station_reading").unwrap(), json!({})),
        );
        let recall = ToolCall::from_wire(
            "shared",
            ToolFunction::new(
                ToolName::new("recall").unwrap(),
                json!({"query": "earlier"}),
            ),
        );
        let tools = ToolObservations::default();
        tools.observe_calls(1, [station.clone(), recall].into_iter());
        let reading_effect = EffectId::from_raw(1);
        let recall_effect = EffectId::from_raw(2);
        tools.dispatch(1, &id, "station_reading", "{}", reading_effect);
        tools.dispatch(1, &id, "recall", r#"{"query":"earlier"}"#, recall_effect);
        let reading = ToolResult::success("1020 hPa".into());
        tools.settle(reading_effect, &reading);
        tools.settle(
            recall_effect,
            &ToolResult::success("A recalled original".into()),
        );
        let history = PartialHistory::default().finish(&tools);
        assert_eq!(
            message_history::without_tool(history, "recall"),
            vec![
                Message::Assistant(AssistantMessage::new(vec![AssistantContent::ToolCall(
                    station.clone()
                )])),
                Message::tool_results(vec![station.answer(&reading)]),
            ]
        );
    }
}
