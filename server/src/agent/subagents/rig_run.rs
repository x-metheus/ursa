//! Rig tools and hooks for the foreground handoff and the isolated Subagent run.

use std::{
    collections::HashSet,
    io,
    sync::{Arc, Mutex, Weak},
};

use rig::{
    AgentBuilder, DynModel,
    agent::{
        AgentHook, DispatchAction, DispatchEvent, HookContext, InvalidToolCallAction,
        InvalidToolCallContext, ModelTurnAction, ModelTurnFinished, OutcomeAction, OutcomeEvent,
    },
    completion::AssistantContent,
    effect::EffectKind,
    message::CallId,
    operation,
    tool::{Tool, ToolContext, rmcp::McpConnection, server::ToolServerHandle},
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::{
    ExternalOperation, Owner, Subagent, SubagentId, SubagentOutcome, Subagents, TaskOrigin,
    TaskRequest,
};
use crate::agent::{AgentError, mcp_receipt::McpReceipt};

pub(in crate::agent) const VOICE_TASK_INSTRUCTIONS: &str = "Finish short queries in the current turn, even when several quick tool calls are needed. \
    For lengthy or deep work, delegate to a subagent using task alone with the goal, verified facts, remaining work and any already-issued external operations with unknown outcomes (tool name and exact JSON arguments). \
    The server acknowledges a saved task and ends this turn. Let the server announce acceptance. If task rejects the request, tell the user accurately. \
    Use task_status to check progress or read a subagent's report. Use task_stop only when the current user explicitly asks to stop the delegated task. \
    If the target is unclear, ask the user to identify the task. Subagents continue after an interruption, disconnection or topic change. \
    Use the stored outcome kind when explaining a report. Report unknown external outcomes as unknown, including after stopping the subagent.";

const BACKGROUND_INSTRUCTIONS: &str = "Complete the remaining work in this delegated task, reusing the verified facts. \
    Never retry an external operation whose outcome is unknown. Use only the listed tools and report verified information. \
    Reply with exactly one JSON object with keys kind and summary. The kind must be success, failed, \
    insufficient_information or uncertain_external_outcome. Use a concise summary in the language of the goal, including any missing information or unknown effects.";

#[derive(Deserialize, Serialize, rig::ContextValue)]
#[context(key = "ursa.task_origin")]
pub(in crate::agent) struct TaskToolOrigin(pub TaskOrigin);

#[derive(Deserialize, Serialize, rig::ContextValue)]
#[context(key = "ursa.task_accepted")]
struct Accepted(SubagentId);

pub(super) fn register(
    tools: &ToolServerHandle,
    owner: Weak<Owner>,
    model: DynModel<operation::Completion>,
    mcp: Option<McpConnection>,
) {
    tools.add_tool(Submit {
        owner: owner.clone(),
        model,
        mcp,
    });
    tools.add_tool(Status(owner.clone()));
    tools.add_tool(Stop(owner));
}

struct Submit {
    owner: Weak<Owner>,
    model: DynModel<operation::Completion>,
    mcp: Option<McpConnection>,
}

impl Tool for Submit {
    const NAME: &'static str = "task";
    type Args = TaskRequest;
    type Output = Value;
    type Error = io::Error;

    fn description(&self) -> String {
        "Delegate the remaining work of a lengthy query to a subagent and receive its ID. Call alone. Use an empty list for verified facts or unknown operations when there are none.".into()
    }

    fn parameters(&self) -> Value {
        schema::<Self::Args>()
    }

    async fn call(&self, context: &mut ToolContext, request: TaskRequest) -> io::Result<Value> {
        let origin = context
            .require::<TaskToolOrigin>()
            .map_err(io::Error::other)?
            .0;
        let subagents = owner(&self.owner)?;
        if request.goal.trim().is_empty()
            || request.remaining_work.trim().is_empty()
            || request
                .unknown_operations
                .iter()
                .any(|operation| operation.tool.trim().is_empty())
        {
            return Ok(
                json!({"status":"rejected","reason":"Supply a goal, remaining work and tool names for any unknown operations."}),
            );
        }
        let id = match subagents
            .accept_and_start(origin, request, self.model.clone(), self.mcp.clone())
            .await
        {
            Ok(id) => id,
            Err(error) => {
                tracing::warn!(%error, "Task acceptance failed");
                return Ok(if super::UncertainWrite::is(&error) {
                    json!({"status":"unknown","reason":"Could not determine whether task acceptance was saved."})
                } else {
                    json!({"status":"rejected","reason":"Task acceptance could not be saved."})
                });
            }
        };
        context
            .insert_result(Accepted(id.clone()))
            .map_err(io::Error::other)?;
        Ok(json!({"status":"accepted","subagent_id":id}))
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct StatusArgs {
    /// Omit to list recent subagents and their IDs.
    subagent_id: Option<SubagentId>,
}

struct Status(Weak<Owner>);

impl Tool for Status {
    const NAME: &'static str = "task_status";
    type Args = StatusArgs;
    type Output = Value;
    type Error = io::Error;

    fn description(&self) -> String {
        "Look up a subagent by ID for its task status and saved report, or list recent subagents when no ID was given.".into()
    }

    fn parameters(&self) -> Value {
        schema::<Self::Args>()
    }

    async fn call(&self, context: &mut ToolContext, args: StatusArgs) -> io::Result<Value> {
        context
            .require::<TaskToolOrigin>()
            .map_err(io::Error::other)?;
        let subagents = owner(&self.0)?;
        Ok(match args.subagent_id {
            Some(id) => subagent_status(subagents.lookup(&id), id),
            None => json!({"subagents":subagents.recent()}),
        })
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct StopArgs {
    subagent_id: SubagentId,
}

struct Stop(Weak<Owner>);

impl Tool for Stop {
    const NAME: &'static str = "task_stop";
    type Args = StopArgs;
    type Output = Value;
    type Error = io::Error;

    fn description(&self) -> String {
        "Stop a subagent by exact ID after an explicit current request. A finished subagent keeps its report. Identify unknown remote effects when reporting the stop.".into()
    }

    fn parameters(&self) -> Value {
        schema::<Self::Args>()
    }

    async fn call(&self, context: &mut ToolContext, args: StopArgs) -> io::Result<Value> {
        context
            .require::<TaskToolOrigin>()
            .map_err(io::Error::other)?;
        match owner(&self.0)?.stop(&args.subagent_id) {
            Ok(subagent) => Ok(subagent_status(subagent, args.subagent_id)),
            Err(error) => {
                tracing::warn!(subagent = %args.subagent_id, %error, "Could not stop subagent");
                Ok(if super::UncertainWrite::is(&error) {
                    json!({"status":"unknown","subagent_id":args.subagent_id,"reason":"Could not determine whether the stop was saved."})
                } else {
                    json!({"status":"rejected","subagent_id":args.subagent_id,"reason":"The stop could not be saved."})
                })
            }
        }
    }
}

fn subagent_status(subagent: Option<Subagent>, id: SubagentId) -> Value {
    subagent.map_or_else(
        || json!({"status":"not_found","subagent_id":id}),
        |subagent| json!(subagent),
    )
}

fn schema<T: JsonSchema>() -> Value {
    json!(schemars::schema_for!(T))
}

fn owner(owner: &Weak<Owner>) -> io::Result<Subagents> {
    owner
        .upgrade()
        .map(Subagents)
        .ok_or_else(|| io::Error::other("Subagent owner is unavailable"))
}

#[derive(Default)]
struct DelegationState {
    submit: Option<CallId>,
    submit_dispatched: bool,
    accepted: Option<SubagentId>,
    unknown: Vec<ExternalOperation>,
}

/// Select the sole permitted call before Rig starts dispatching the batch,
/// including when `task` follows another call.
#[derive(Clone, Default)]
pub(in crate::agent) struct ForegroundDelegation(Arc<Mutex<DelegationState>>);

impl ForegroundDelegation {
    pub(in crate::agent) fn accepted(&self) -> Option<SubagentId> {
        self.0
            .lock()
            .expect("foreground delegation")
            .accepted
            .clone()
    }

    pub(in crate::agent) fn acknowledgment(subagent: &SubagentId, input: &str) -> String {
        if input
            .chars()
            .any(|character| ('\u{4e00}'..='\u{9fff}').contains(&character))
        {
            format!("已将任务交给 {subagent} 在后台继续处理。")
        } else {
            format!("I’ve handed this task to {subagent} to continue in the background.")
        }
    }
}

impl AgentHook for ForegroundDelegation {
    async fn on_model_turn_finished(
        &self,
        _: &HookContext,
        event: ModelTurnFinished<'_>,
    ) -> ModelTurnAction {
        let mut state = self.0.lock().expect("foreground delegation");
        state.submit = event.content.iter().find_map(|content| match content {
            AssistantContent::ToolCall(call) if call.function.name.as_str() == Submit::NAME => {
                Some(call.id.clone())
            }
            _ => None,
        });
        state.submit_dispatched = false;
        ModelTurnAction::Continue
    }

    async fn on_dispatch(&self, _: &HookContext, event: DispatchEvent<'_>) -> DispatchAction {
        let mut state = self.0.lock().expect("foreground delegation");
        if state.accepted.is_some() && matches!(event.kind, EffectKind::Completion { .. }) {
            return DispatchAction::stop("Task durably accepted");
        }
        let (Some(submit), Some(name)) = (&state.submit, event.tool_name()) else {
            return DispatchAction::Proceed;
        };
        if event.call_id != Some(submit) || name != Submit::NAME || state.submit_dispatched {
            return DispatchAction::skip("No other tools dispatch in a task batch.");
        }
        state.submit_dispatched = true;
        if !state.unknown.is_empty()
            && let Ok(mut request) =
                serde_json::from_str::<TaskRequest>(event.tool_args().unwrap_or_default())
        {
            for operation in &state.unknown {
                if !request.unknown_operations.contains(operation) {
                    request.unknown_operations.push(operation.clone());
                }
            }
            return DispatchAction::rewrite_tool_args(event.kind, json!(request));
        }
        DispatchAction::Proceed
    }

    async fn on_outcome(&self, _: &HookContext, event: OutcomeEvent<'_>) -> OutcomeAction {
        let mut state = self.0.lock().expect("foreground delegation");
        if let Some(Accepted(id)) = event
            .tool_context()
            .and_then(|context| context.result::<Accepted>().ok().flatten())
        {
            state.accepted = Some(id);
        } else if let (Some(tool), Some(args)) = (event.tool_name(), event.tool_args())
            && event
                .tool_result()
                .and_then(|result| result.error())
                .is_some_and(|error| error.is::<rmcp::ServiceError>())
            && McpReceipt::from_tool_outcome(&event) == McpReceipt::Unknown
            && let Ok(arguments) = serde_json::from_str(args)
        {
            // Retain uncertain provider effects observed in this turn even if the
            // model omits them when it constructs the handoff.
            let operation = ExternalOperation {
                tool: tool.into(),
                arguments,
            };
            if !state.unknown.contains(&operation) {
                state.unknown.push(operation);
            }
        }
        OutcomeAction::Proceed
    }
}

pub(super) async fn execute(
    subagents: Subagents,
    subagent: Subagent,
    cancel: CancellationToken,
    model: DynModel<operation::Completion>,
    mcp: Option<McpConnection>,
) {
    match subagents.mark_running(&subagent.id).await {
        Ok(Some(())) => {}
        Ok(None) => return,
        Err(error) => {
            tracing::warn!(subagent = %subagent.id, %error, "Subagent could not enter running state");
            subagents.persist_report(
                &subagent.id,
                cancel,
                SubagentOutcome::Failed {
                    summary: "The subagent could not be started because its state could not be saved."
                        .into(),
                },
            )
            .await;
            return;
        }
    }
    let id = subagent.id.clone();
    let outcome = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        run = run_subagent(subagents.clone(), subagent, model, mcp) => match run {
            Ok(outcome) => outcome,
            Err(error) => {
                tracing::warn!(subagent = %id, %error, "Subagent run failed");
                SubagentOutcome::Failed { summary: "The subagent run failed before returning a usable report.".into() }
            }
        },
    };
    subagents.persist_report(&id, cancel, outcome).await;
}

async fn run_subagent(
    subagents: Subagents,
    subagent: Subagent,
    model: DynModel<operation::Completion>,
    mcp: Option<McpConnection>,
) -> Result<SubagentOutcome, AgentError> {
    let mut builder = AgentBuilder::new(model).name(subagent.id.to_string());
    let mut external = HashSet::new();
    if let Some(mcp) = mcp {
        // Build a dedicated registry from the configured MCP connection. Never
        // clone the foreground tool registry or snapshot its management tools.
        for tool in mcp.tools().await? {
            external.insert(tool.name().to_owned());
            builder = builder.dynamic_tool(tool.try_into()?);
        }
    }
    let failure = Arc::new(Mutex::new(None));
    let hook = ExternalEffects {
        subagents,
        id: subagent.id,
        external,
        failure: failure.clone(),
    };
    let conclusion = builder
        .build()
        .prompt(serde_json::to_string(&subagent.request)?)
        .preamble(BACKGROUND_INSTRUCTIONS)
        .tool_concurrency(1)
        .max_tokens(2048)
        .max_turns(16)
        .add_hook(hook)
        .await
        .map_err(AgentError::from)
        .and_then(|response| Ok(serde_json::from_str::<Conclusion>(&response.output())?));
    let reason = failure
        .lock()
        .expect("subagent MCP failure")
        .and_then(McpReceipt::failure_summary);
    let mut outcome = match (conclusion, reason) {
        (Err(error), Some(summary)) => {
            tracing::warn!(%error, "Subagent run failed after a tool call failure");
            return Ok(SubagentOutcome::Failed {
                summary: summary.into(),
            });
        }
        (conclusion, _) => SubagentOutcome::from(conclusion?),
    };
    if let Some(reason) = reason {
        match &mut outcome {
            SubagentOutcome::Success { .. } => {
                outcome = SubagentOutcome::Failed {
                    summary: reason.into(),
                };
            }
            SubagentOutcome::Failed { summary }
            | SubagentOutcome::InsufficientInformation { summary }
            | SubagentOutcome::UncertainExternalOutcome { summary } => {
                *summary = format!("{reason} {summary}");
            }
            SubagentOutcome::Cancelled { .. } => {}
        }
    }
    Ok(outcome)
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Conclusion {
    Success { summary: Summary },
    Failed { summary: Summary },
    InsufficientInformation { summary: Summary },
    UncertainExternalOutcome { summary: Summary },
}

#[derive(Deserialize)]
#[serde(try_from = "String")]
struct Summary(String);

impl TryFrom<String> for Summary {
    type Error = &'static str;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        if text.trim().is_empty() {
            return Err("Subagent summary is empty");
        }
        Ok(Self(text))
    }
}

impl From<Conclusion> for SubagentOutcome {
    fn from(value: Conclusion) -> Self {
        match value {
            Conclusion::Success { summary } => Self::Success { summary: summary.0 },
            Conclusion::Failed { summary } => Self::Failed { summary: summary.0 },
            Conclusion::InsufficientInformation { summary } => {
                Self::InsufficientInformation { summary: summary.0 }
            }
            Conclusion::UncertainExternalOutcome { summary } => {
                Self::UncertainExternalOutcome { summary: summary.0 }
            }
        }
    }
}

struct ExternalEffects {
    subagents: Subagents,
    id: SubagentId,
    external: HashSet<String>,
    failure: Arc<Mutex<Option<McpReceipt>>>,
}

impl ExternalEffects {
    fn observe_failure(&self, receipt: McpReceipt) {
        receipt.record_failure(&mut self.failure.lock().expect("subagent MCP failure"));
    }
}

impl AgentHook for ExternalEffects {
    async fn on_invalid_tool_call(
        &self,
        _: &HookContext,
        _: &InvalidToolCallContext,
    ) -> Option<InvalidToolCallAction> {
        self.observe_failure(McpReceipt::NotExecuted);
        None
    }

    async fn on_dispatch(&self, _: &HookContext, event: DispatchEvent<'_>) -> DispatchAction {
        let Some(tool) = event.tool_name() else {
            return DispatchAction::Proceed;
        };
        if !self.external.contains(tool) {
            return DispatchAction::skip("This tool is not configured for background execution.");
        }
        let arguments = match serde_json::from_str(event.tool_args().unwrap_or_default()) {
            Ok(arguments @ (Value::Object(_) | Value::Null)) => arguments,
            _ => return DispatchAction::skip("MCP arguments must be a JSON object or null."),
        };
        let operation = ExternalOperation {
            tool: tool.into(),
            arguments,
        };
        match self
            .subagents
            .fence_dispatch(&self.id, event.id.as_u64(), operation)
            .await
        {
            Ok(Some(())) => DispatchAction::Proceed,
            Ok(None) => DispatchAction::skip(
                "Subagent inactive or the tool has an unknown earlier outcome. Do not retry.",
            ),
            Err(error) => {
                tracing::warn!(subagent = %self.id, %error, "Subagent could not record external dispatch");
                DispatchAction::stop("External dispatch could not be saved")
            }
        }
    }

    async fn on_outcome(&self, _: &HookContext, event: OutcomeEvent<'_>) -> OutcomeAction {
        if event.tool_name().is_none() {
            if let Some(receipt) = McpReceipt::from_cut_off_calls(&event) {
                self.observe_failure(receipt);
            }
            return OutcomeAction::Proceed;
        }
        let receipt = McpReceipt::from_tool_outcome(&event);
        if receipt == McpReceipt::Unknown {
            return OutcomeAction::Proceed;
        }
        self.observe_failure(receipt);
        if let Err(error) = self
            .subagents
            .confirm_effect(&self.id, event.id.as_u64())
            .await
        {
            tracing::warn!(subagent = %self.id, %error, "Subagent could not save confirmed external outcome");
            return OutcomeAction::stop("External outcome could not be saved");
        }
        OutcomeAction::Proceed
    }
}
