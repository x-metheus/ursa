use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use rig::{
    AgentBuilder, DynModel,
    agent::{AgentHook, DispatchAction, DispatchEvent, HookContext, OutcomeAction, OutcomeEvent},
    completion::Message,
    message::{CallId, UserContent},
    operation,
    tool::{DynamicTool, ToolErrorKind, rmcp::McpConnection},
};

use serde::Deserialize;

use super::Outcome;

const PREAMBLE: &str = "Execute the saved Scheduled Task now. Use configured tools when the work \
    requires external information or an external effect. Do not retry a failed or unconfirmed \
    external action. No user is present to answer questions. Finish with a JSON object containing \
    a boolean success and a concise string summary. Set success to false if work was incomplete, \
    failed, or lacked required information. Ground the summary in the observed result.";
const RUN_TIMEOUT: Duration = Duration::from_secs(120);

#[derive(Deserialize)]
struct Report {
    success: bool,
    summary: String,
}

impl Report {
    fn parse(output: &str) -> serde_json::Result<Self> {
        let output = output.trim();
        let trailing_block = output
            .strip_suffix("```")
            .and_then(|before_close| before_close.rsplit_once("```"))
            .and_then(|(_, block)| block.split_once('\n'))
            .and_then(|(language, body)| matches!(language.trim(), "" | "json").then_some(body));
        serde_json::from_str(trailing_block.unwrap_or(output))
    }
}

pub(super) async fn execute(
    instruction: &str,
    model: DynModel<operation::Completion>,
    mcp: Option<McpConnection>,
) -> Outcome {
    // This registry has no connection to the foreground registry or its history.
    let agent = AgentBuilder::new(model).preamble(PREAMBLE).build();
    if let Some(mcp) = mcp {
        let tools = match mcp.tools().await {
            Ok(tools) => tools,
            Err(error) => {
                tracing::warn!(%error, "Could not list Scheduled Task MCP tools");
                return Outcome::Failed {
                    summary: "Configured MCP tools could not be loaded.".into(),
                };
            }
        };
        for tool in tools {
            match DynamicTool::try_from(tool) {
                Ok(tool) => agent.tool_server_handle().add_dynamic_tool(tool),
                Err(error) => tracing::warn!(%error, "Invalid Scheduled Task MCP tool name"),
            }
        }
    }
    let effects = Effects::default();
    let run = agent
        .prompt(instruction)
        .max_turns(8)
        .max_tokens(1024)
        .add_hook(effects.clone())
        .run();
    let response = tokio::time::timeout(RUN_TIMEOUT, run).await;
    let state = effects.0.lock().expect("scheduled tool observations");
    if state.uncertain || !state.in_flight.is_empty() {
        return Outcome::Unknown { summary: "A dispatched tool did not return a confirmed result. External effects may have occurred.".into() };
    }
    match response {
        Ok(Ok(response)) => {
            let output = response.output();
            let Ok(report) = Report::parse(&output) else {
                return Outcome::Failed {
                    summary: "The Agent did not return a valid execution report.".into(),
                };
            };
            let summary = report.summary.trim();
            if summary.is_empty() {
                return Outcome::Failed {
                    summary: "The Agent returned an empty execution report.".into(),
                };
            }
            let summary = summary[..summary.floor_char_boundary(8192)].to_owned();
            // Rig can reject a model's tool call before dispatch, for example a name
            // absent from this registry. Check its projected tool results as well.
            let rejected = response.messages.iter().any(|message| match message {
                Message::User { content } => content
                    .iter()
                    .any(|part| matches!(part, UserContent::ToolResult(result) if result.is_error)),
                _ => false,
            });
            if state.failed || rejected {
                Outcome::Failed {
                    summary: format!("A tool call failed. {summary}"),
                }
            } else if report.success {
                Outcome::Succeeded { summary }
            } else {
                Outcome::Failed { summary }
            }
        }
        Ok(Err(_)) => Outcome::Failed {
            summary: "The Agent run failed before reporting a result.".into(),
        },
        Err(_) => Outcome::Failed {
            summary: "The Agent run timed out before reporting a result.".into(),
        },
    }
}

#[derive(Clone, Default)]
struct Effects(Arc<Mutex<EffectState>>);

#[derive(Default)]
struct EffectState {
    in_flight: HashSet<CallId>,
    failed: bool,
    uncertain: bool,
}

impl AgentHook for Effects {
    async fn on_dispatch(&self, _: &HookContext, event: DispatchEvent<'_>) -> DispatchAction {
        if let Some(id) = event.call_id {
            self.0
                .lock()
                .expect("scheduled tool observations")
                .in_flight
                .insert(id.clone());
        }
        DispatchAction::Proceed
    }

    async fn on_outcome(&self, _: &HookContext, event: OutcomeEvent<'_>) -> OutcomeAction {
        let Some(id) = event.call_id else {
            return OutcomeAction::Proceed;
        };
        let mut state = self.0.lock().expect("scheduled tool observations");
        if state.in_flight.remove(id) {
            if let Some(result) = event.tool_result() {
                state.failed |= !result.is_success();
                state.uncertain |= [
                    ToolErrorKind::Timeout,
                    ToolErrorKind::Network,
                    ToolErrorKind::Provider,
                    ToolErrorKind::Cancelled,
                ]
                .into_iter()
                .any(|kind| result.is_error_kind(kind));
            } else {
                state.uncertain = true;
            }
        }
        if state.uncertain {
            OutcomeAction::stop("Scheduled tool outcome could not be confirmed")
        } else {
            OutcomeAction::Proceed
        }
    }
}
