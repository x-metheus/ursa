//! The Agent owns the conversation and runs Rig without a device or speech dependency.

use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};

use futures::StreamExt;
use rig::{
    Agent as RigAgent,
    agent::{
        AgentHook, DispatchAction, DispatchEvent, HookContext, ModelTurnAction, ModelTurnFinished,
        MultiTurnStreamItem, OutcomeAction, OutcomeEvent,
    },
    completion::{AssistantContent, AssistantMessage, Message},
    message::{CallId, ToolCall, ToolResultContent},
    streaming::{Item, StreamEvent},
    tool::{ToolResult, rmcp::McpConnection},
};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

const PREAMBLE: &str = "You are Pipi, a voice assistant. Speak in short segments. End each spoken \
    segment with a newline so it can be delivered immediately. Use tools when needed and keep \
    the reply grounded in their results.";

#[derive(Clone, Copy)]
pub struct Delivery {
    pub segment: u64,
    pub confirmed: bool,
}

pub enum Reply {
    Segment(String),
    Failed,
}

#[derive(Clone)]
pub struct Agent(mpsc::Sender<Turn>);

struct Turn {
    input: String,
    delivery: Vec<Delivery>,
    cancel: CancellationToken,
    reply: mpsc::UnboundedSender<Reply>,
}

impl Agent {
    pub fn start(rig: RigAgent, mcp: Option<McpConnection>) -> Self {
        let (send, mut receive) = mpsc::channel::<Turn>(8);
        tokio::spawn(async move {
            let _mcp = mcp;
            let mut history = Vec::new();
            while let Some(turn) = receive.recv().await {
                run_turn(&rig, &mut history, turn).await;
            }
        });
        Self(send)
    }

    pub async fn ask(
        &self,
        input: String,
        delivery: Vec<Delivery>,
        cancel: CancellationToken,
    ) -> Result<mpsc::UnboundedReceiver<Reply>, &'static str> {
        let (reply, receive) = mpsc::unbounded_channel();
        self.0
            .send(Turn {
                input,
                delivery,
                cancel,
                reply,
            })
            .await
            .map_err(|_| "Agent is unavailable")?;
        Ok(receive)
    }
}

async fn run_turn(rig: &RigAgent, history: &mut Vec<Message>, turn: Turn) {
    let input = Message::user(turn.input);
    let mut preamble = PREAMBLE.to_owned();
    if !turn.delivery.is_empty() {
        preamble.push_str("\nDelivery of the previous spoken segments, in order:\n");
        for Delivery { segment, confirmed } in turn.delivery {
            let status = if confirmed {
                "confirmed"
            } else {
                "unconfirmed"
            };
            preamble.push_str(&format!("Segment {segment}: playback {status}\n"));
        }
    }
    let tools = ToolObservations::default();
    let mut run = rig
        .prompt(input.clone())
        .preamble(preamble)
        .history(history.iter().cloned())
        .max_turns(8)
        .max_tokens(1024)
        .add_hook(tools.clone())
        .stream();
    let mut partial = PartialHistory::default();
    let mut spoken = String::new();
    let mut model_turn_finished = false;
    loop {
        let item = tokio::select! {
            biased;
            _ = turn.cancel.cancelled() => break,
            item = run.next() => item,
        };
        match item {
            Some(Ok(MultiTurnStreamItem::StreamAssistantItem(Item::Event(event)))) => {
                if std::mem::take(&mut model_turn_finished) {
                    partial.finish_message(&tools);
                }
                if let StreamEvent::Text { text, .. } = event {
                    partial.text.push_str(&text);
                    spoken.push_str(&text);
                    while let Some(end) = spoken.find('\n') {
                        let line: String = spoken.drain(..=end).collect();
                        emit_segment(&turn.reply, &line);
                    }
                }
            }
            Some(Ok(MultiTurnStreamItem::CompletionCall(_))) => {
                model_turn_finished = true;
                emit_segment(&turn.reply, &std::mem::take(&mut spoken));
            }
            Some(Ok(MultiTurnStreamItem::FinalResponse(response))) => {
                emit_segment(&turn.reply, &spoken);
                history.extend(response.messages);
                return;
            }
            Some(Ok(_)) => {}
            Some(Err(error)) => {
                tracing::warn!(%error, "Agent run failed");
                let _ = turn.reply.send(Reply::Failed);
                break;
            }
            None => {
                let _ = turn.reply.send(Reply::Failed);
                break;
            }
        }
    }
    // The stream drives Rig directly. Drop it to cancel even if the provider is
    // stalled mid-response, then retain every fact observed before cancellation.
    drop(run);
    partial.finish_message(&tools);
    history.push(input);
    history.extend(partial.messages);
}

fn emit_segment(reply: &mpsc::UnboundedSender<Reply>, text: &str) {
    let text = text.trim();
    if !text.is_empty() {
        let _ = reply.send(Reply::Segment(text.to_owned()));
    }
}

#[derive(Default)]
struct PartialHistory {
    messages: Vec<Message>,
    text: String,
}

impl PartialHistory {
    fn finish_message(&mut self, observations: &ToolObservations) {
        let mut content = Vec::new();
        if !self.text.trim().is_empty() {
            content.push(AssistantContent::text(std::mem::take(&mut self.text)));
        } else {
            self.text.clear();
        }
        let mut observed = observations.0.lock().expect("run tool observations");
        let mut results = Vec::new();
        for call in std::mem::take(&mut observed.calls) {
            let Some(outcome) = observed.dispatched.remove(&call.id) else {
                continue;
            };
            let result = match outcome {
                Some(outcome) => call.answer(&outcome),
                None => {
                    let mut result = call.result(vec![ToolResultContent::text(
                        "Tool outcome unknown after interruption.",
                    )]);
                    result.is_error = true;
                    result
                }
            };
            results.push(result);
            content.push(AssistantContent::ToolCall(call));
        }
        if !content.is_empty() {
            self.messages
                .push(Message::Assistant(AssistantMessage::new(content)));
        }
        if !results.is_empty() {
            self.messages.push(Message::tool_results(results));
        }
    }
}

// A run can stop while a batch is still in flight. Rig projects committed
// results atomically; its hooks observe dispatch and individual results earlier.
#[derive(Clone, Default)]
struct ToolObservations(Arc<Mutex<ObservedTools>>);

#[derive(Default)]
struct ObservedTools {
    calls: Vec<ToolCall>,
    dispatched: HashMap<CallId, Option<ToolResult>>,
}

impl AgentHook for ToolObservations {
    async fn on_model_turn_finished(
        &self,
        _: &HookContext,
        event: ModelTurnFinished<'_>,
    ) -> ModelTurnAction {
        let mut observed = self.0.lock().expect("run tool observations");
        observed
            .calls
            .extend(event.content.iter().filter_map(|content| match content {
                AssistantContent::ToolCall(call) => Some(call.clone()),
                _ => None,
            }));
        ModelTurnAction::Continue
    }

    async fn on_dispatch(&self, _: &HookContext, event: DispatchEvent<'_>) -> DispatchAction {
        if let Some(id) = event.call_id {
            self.0
                .lock()
                .expect("run tool observations")
                .dispatched
                .insert(id.clone(), None);
        }
        DispatchAction::Proceed
    }

    async fn on_outcome(&self, _: &HookContext, event: OutcomeEvent<'_>) -> OutcomeAction {
        if let (Some(id), Some(result)) = (event.call_id, event.tool_result()) {
            self.0
                .lock()
                .expect("run tool observations")
                .dispatched
                .insert(id.clone(), Some(result.clone()));
        }
        OutcomeAction::Proceed
    }
}
