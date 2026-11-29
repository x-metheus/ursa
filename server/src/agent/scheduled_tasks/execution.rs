use std::{
    collections::HashSet,
    sync::{Arc, Mutex},
    time::Duration,
};

use rig::{
    AgentBuilder, DynModel,
    agent::{
        AgentHook, DispatchAction, DispatchEvent, HookContext, InvalidToolCallAction,
        InvalidToolCallContext, OutcomeAction, OutcomeEvent,
    },
    effect::EffectId,
    operation,
    tool::{DynamicTool, rmcp::McpConnection},
};

use serde::Deserialize;

use super::Outcome;
use crate::agent::mcp_receipt::McpReceipt;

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
    let failure = state.failure.and_then(McpReceipt::failure_summary);
    let report = match response {
        Ok(Ok(response)) => Report::parse(&response.output())
            .map_err(|_| "The Agent did not return a valid execution report."),
        Ok(Err(_)) => Err("The Agent run failed before reporting a result."),
        Err(_) => Err("The Agent run timed out before reporting a result."),
    };
    let report = report.and_then(|report| {
        let summary = report.summary.trim();
        if summary.is_empty() {
            return Err("The Agent returned an empty execution report.");
        }
        let summary = summary[..summary.floor_char_boundary(8192)].to_owned();
        Ok((report.success, summary))
    });
    match (report, failure) {
        (Ok((true, summary)), None) => Outcome::Succeeded { summary },
        (Ok((false, summary)), None) => Outcome::Failed { summary },
        (Ok((false, summary)), Some(reason)) => Outcome::Failed {
            summary: format!("{reason} {summary}"),
        },
        (Ok((true, _)), Some(reason)) => Outcome::Failed {
            summary: reason.into(),
        },
        (Err(error), failure) => Outcome::Failed {
            summary: failure.unwrap_or(error).into(),
        },
    }
}

#[derive(Clone, Default)]
struct Effects(Arc<Mutex<EffectState>>);

#[derive(Default)]
struct EffectState {
    in_flight: HashSet<EffectId>,
    failure: Option<McpReceipt>,
    uncertain: bool,
}

impl AgentHook for Effects {
    async fn on_invalid_tool_call(
        &self,
        _: &HookContext,
        _: &InvalidToolCallContext,
    ) -> Option<InvalidToolCallAction> {
        let mut state = self.0.lock().expect("scheduled tool observations");
        McpReceipt::NotExecuted.record_failure(&mut state.failure);
        None
    }

    async fn on_dispatch(&self, _: &HookContext, event: DispatchEvent<'_>) -> DispatchAction {
        if event.tool_name().is_some() {
            self.0
                .lock()
                .expect("scheduled tool observations")
                .in_flight
                .insert(event.id);
        }
        DispatchAction::Proceed
    }

    async fn on_outcome(&self, _: &HookContext, event: OutcomeEvent<'_>) -> OutcomeAction {
        let mut state = self.0.lock().expect("scheduled tool observations");
        if state.in_flight.remove(&event.id) {
            let receipt = McpReceipt::from_tool_outcome(&event);
            state.uncertain |= receipt == McpReceipt::Unknown;
            receipt.record_failure(&mut state.failure);
        } else if let Some(receipt) = McpReceipt::from_cut_off_calls(&event) {
            receipt.record_failure(&mut state.failure);
        }
        if state.uncertain {
            OutcomeAction::stop("Scheduled tool outcome could not be confirmed")
        } else {
            OutcomeAction::Proceed
        }
    }
}
