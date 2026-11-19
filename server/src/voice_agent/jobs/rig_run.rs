//! Rig tools and hooks for the foreground handoff and the isolated Job run.

use std::{
    collections::HashSet,
    io,
    sync::{Arc, Mutex, Weak},
};

use rig::{
    AgentBuilder, DynModel,
    agent::{
        AgentHook, DispatchAction, DispatchEvent, HookContext, ModelTurnAction, ModelTurnFinished,
        OutcomeAction, OutcomeEvent,
    },
    completion::AssistantContent,
    message::CallId,
    operation,
    tool::{
        Tool, ToolContext, ToolErrorKind,
        rmcp::{McpCallToolResult, McpConnection},
        server::ToolServerHandle,
    },
};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

use super::{ExternalOperation, Job, JobHandoff, JobId, JobOrigin, JobOutcome, Jobs, Owner};
use crate::voice_agent::AgentError;

pub(in crate::voice_agent) const VOICE_JOB_INSTRUCTIONS: &str = "Finish short queries in the current turn, even when several quick tool calls are needed. \
    For lengthy or deep work, call job_submit alone with the goal, verified facts, remaining work and any already-issued external operations with unknown outcomes (tool name and exact JSON arguments). \
    Never announce acceptance yourself. The server acknowledges a saved handoff and ends this turn. If job_submit rejects the handoff, tell the user accurately. \
    Use job_lookup for status or results, and job_cancel only when the current user explicitly asks to cancel. \
    If the target is unclear, ask the user to identify the Job. Interruption, disconnection and topic changes do not authorize cancellation. \
    Use the stored outcome kind when explaining a result. Report unknown external outcomes as unknown, including after cancellation.";

const BACKGROUND_INSTRUCTIONS: &str = "Complete the remaining work in this Job handoff, reusing the verified facts. \
    Never retry an external operation whose outcome is unknown. Use only the listed tools and report verified information. \
    Reply with exactly one JSON object with keys kind and summary. The kind must be success, failed, \
    insufficient_information or uncertain_external_outcome. Use a concise summary in the language of the goal, including any missing information or unknown effects.";

#[derive(Deserialize, Serialize, rig::ContextValue)]
#[context(key = "ursa.job_origin")]
pub(in crate::voice_agent) struct JobToolOrigin(pub JobOrigin);

#[derive(Deserialize, Serialize, rig::ContextValue)]
#[context(key = "ursa.job_accepted")]
struct Accepted(JobId);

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
    tools.add_tool(Lookup(owner.clone()));
    tools.add_tool(Cancel(owner));
}

struct Submit {
    owner: Weak<Owner>,
    model: DynModel<operation::Completion>,
    mcp: Option<McpConnection>,
}

impl Tool for Submit {
    const NAME: &'static str = "job_submit";
    type Args = JobHandoff;
    type Output = Value;
    type Error = io::Error;

    fn description(&self) -> String {
        "Hand the remaining work of a lengthy query to a durable background Job. Call alone. Use an empty list for verified facts or unknown operations when there are none.".into()
    }

    fn parameters(&self) -> Value {
        schema::<Self::Args>()
    }

    async fn call(&self, context: &mut ToolContext, handoff: JobHandoff) -> io::Result<Value> {
        let origin = context
            .require::<JobToolOrigin>()
            .map_err(io::Error::other)?
            .0;
        let jobs = owner(&self.owner)?;
        if handoff.goal.trim().is_empty()
            || handoff.remaining_work.trim().is_empty()
            || handoff
                .unknown_operations
                .iter()
                .any(|operation| operation.tool.trim().is_empty())
        {
            return Ok(
                json!({"status":"rejected","reason":"Supply a goal, remaining work and tool names for any unknown operations."}),
            );
        }
        let (job, cancel) = match jobs.accept(origin, handoff) {
            Ok(accepted) => accepted,
            Err(error) => {
                tracing::warn!(%error, "Job admission failed");
                return Ok(
                    json!({"status":"rejected","reason":"Job acceptance could not be saved. Background execution did not start."}),
                );
            }
        };
        let id = job.id.clone();
        let model = self.model.clone();
        let mcp = self.mcp.clone();
        tokio::spawn(execute(jobs, job, cancel, model, mcp));
        context
            .insert_result(Accepted(id.clone()))
            .map_err(io::Error::other)?;
        Ok(json!({"status":"accepted","job_id":id}))
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct LookupArgs {
    /// Omit to list recent Jobs and their IDs.
    job_id: Option<JobId>,
}

struct Lookup(Weak<Owner>);

impl Tool for Lookup {
    const NAME: &'static str = "job_lookup";
    type Args = LookupArgs;
    type Output = Value;
    type Error = io::Error;

    fn description(&self) -> String {
        "Look up a Job by ID for its status and durable result, or list recent Jobs when no ID was given.".into()
    }

    fn parameters(&self) -> Value {
        schema::<Self::Args>()
    }

    async fn call(&self, context: &mut ToolContext, args: LookupArgs) -> io::Result<Value> {
        context
            .require::<JobToolOrigin>()
            .map_err(io::Error::other)?;
        let jobs = owner(&self.0)?;
        Ok(match args.job_id {
            Some(id) => job_reply(jobs.lookup(&id), id),
            None => json!({"jobs":jobs.recent()}),
        })
    }
}

#[derive(Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
struct CancelArgs {
    job_id: JobId,
}

struct Cancel(Weak<Owner>);

impl Tool for Cancel {
    const NAME: &'static str = "job_cancel";
    type Args = CancelArgs;
    type Output = Value;
    type Error = io::Error;

    fn description(&self) -> String {
        "Cancel a Job by exact ID after an explicit current request. An already finished Job keeps its result. Report unknown remote effects separately from local cancellation.".into()
    }

    fn parameters(&self) -> Value {
        schema::<Self::Args>()
    }

    async fn call(&self, context: &mut ToolContext, args: CancelArgs) -> io::Result<Value> {
        context
            .require::<JobToolOrigin>()
            .map_err(io::Error::other)?;
        match owner(&self.0)?.cancel(&args.job_id) {
            Ok(job) => Ok(job_reply(job, args.job_id)),
            Err(error) => {
                tracing::warn!(job = %args.job_id, %error, "Job cancellation failed");
                Ok(
                    json!({"status":"rejected","job_id":args.job_id,"reason":"Cancellation could not be saved."}),
                )
            }
        }
    }
}

fn job_reply(job: Option<Job>, id: JobId) -> Value {
    job.map_or_else(
        || json!({"status":"not_found","job_id":id}),
        |job| json!(job),
    )
}

fn schema<T: JsonSchema>() -> Value {
    json!(schemars::schema_for!(T))
}

fn owner(owner: &Weak<Owner>) -> io::Result<Jobs> {
    owner
        .upgrade()
        .map(Jobs)
        .ok_or_else(|| io::Error::other("Job owner is unavailable"))
}

#[derive(Default)]
struct HandoffState {
    submit: Option<CallId>,
    submit_dispatched: bool,
    accepted: Option<JobId>,
    unknown: Vec<ExternalOperation>,
}

/// Rig dispatches tool batches concurrently. Select the sole permitted call
/// before *any* member can dispatch, even when job_submit is ordered last.
#[derive(Clone, Default)]
pub(in crate::voice_agent) struct ForegroundHandoff(Arc<Mutex<HandoffState>>);

impl ForegroundHandoff {
    pub(in crate::voice_agent) fn accepted(&self) -> Option<JobId> {
        self.0
            .lock()
            .expect("foreground Job handoff")
            .accepted
            .clone()
    }

    pub(in crate::voice_agent) fn acknowledgment(job: &JobId, input: &str) -> String {
        if input
            .chars()
            .any(|character| ('\u{4e00}'..='\u{9fff}').contains(&character))
        {
            format!("已接下 {job}，我会在后台继续处理。")
        } else {
            format!("I’ve accepted {job} and will work on it in the background.")
        }
    }
}

impl AgentHook for ForegroundHandoff {
    async fn on_model_turn_finished(
        &self,
        _: &HookContext,
        event: ModelTurnFinished<'_>,
    ) -> ModelTurnAction {
        let mut state = self.0.lock().expect("foreground Job handoff");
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
        let mut state = self.0.lock().expect("foreground Job handoff");
        if state.accepted.is_some() && event.completion_request().is_some() {
            return DispatchAction::stop("Job durably accepted");
        }
        let (Some(submit), Some(name)) = (&state.submit, event.tool_name()) else {
            return DispatchAction::Proceed;
        };
        if event.call_id != Some(submit) || name != Submit::NAME || state.submit_dispatched {
            return DispatchAction::skip("No other tools dispatch in a job_submit batch.");
        }
        state.submit_dispatched = true;
        if !state.unknown.is_empty()
            && let Ok(mut handoff) =
                serde_json::from_str::<JobHandoff>(event.tool_args().unwrap_or_default())
        {
            for operation in &state.unknown {
                if !handoff.unknown_operations.contains(operation) {
                    handoff.unknown_operations.push(operation.clone());
                }
            }
            return DispatchAction::rewrite_tool_args(event.kind, json!(handoff));
        }
        DispatchAction::Proceed
    }

    async fn on_outcome(&self, _: &HookContext, event: OutcomeEvent<'_>) -> OutcomeAction {
        let mut state = self.0.lock().expect("foreground Job handoff");
        if let Some(Accepted(id)) = event
            .tool_context()
            .and_then(|context| context.result::<Accepted>().ok().flatten())
        {
            state.accepted = Some(id);
        } else if let (Some(tool), Some(args), Some(result)) =
            (event.tool_name(), event.tool_args(), event.tool_result())
            && [
                ToolErrorKind::Provider,
                ToolErrorKind::Network,
                ToolErrorKind::Timeout,
            ]
            .iter()
            .any(|kind| result.is_error_kind(*kind))
            && !has_mcp_reply(&event)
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

async fn execute(
    jobs: Jobs,
    job: Job,
    cancel: CancellationToken,
    model: DynModel<operation::Completion>,
    mcp: Option<McpConnection>,
) {
    match jobs.mark_running(&job.id) {
        Ok(Some(())) => {}
        Ok(None) => return,
        Err(error) => {
            tracing::warn!(job = %job.id, %error, "Job could not enter running state");
            jobs.persist_result(
                &job.id,
                cancel,
                JobOutcome::Failed {
                    summary: "The Job could not be started because its state could not be saved."
                        .into(),
                },
            )
            .await;
            return;
        }
    }
    let id = job.id.clone();
    let outcome = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        run = run_job(jobs.clone(), job, model, mcp) => match run {
            Ok(outcome) => outcome,
            Err(error) => {
                tracing::warn!(job = %id, %error, "Job run failed");
                JobOutcome::Failed { summary: "The Job run failed before returning a usable result.".into() }
            }
        },
    };
    jobs.persist_result(&id, cancel, outcome).await;
}

async fn run_job(
    jobs: Jobs,
    job: Job,
    model: DynModel<operation::Completion>,
    mcp: Option<McpConnection>,
) -> Result<JobOutcome, AgentError> {
    let mut builder = AgentBuilder::new(model);
    let mut external = HashSet::new();
    if let Some(mcp) = mcp {
        // Build a dedicated registry from the configured MCP connection. Never
        // clone the foreground tool registry or snapshot its management tools.
        for tool in mcp.tools().await? {
            external.insert(tool.name().to_owned());
            builder = builder.dynamic_tool(tool.try_into()?);
        }
    }
    let hook = ExternalEffects {
        jobs,
        id: job.id,
        external,
    };
    let response = builder
        .build()
        .prompt(serde_json::to_string(&job.handoff)?)
        .preamble(BACKGROUND_INSTRUCTIONS)
        .tool_concurrency(1)
        .max_tokens(2048)
        .max_turns(16)
        .add_hook(hook)
        .await?;
    let conclusion = serde_json::from_str::<Conclusion>(&response.output())?;
    Ok(conclusion.into())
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
            return Err("Job summary is empty");
        }
        Ok(Self(text))
    }
}

impl From<Conclusion> for JobOutcome {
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
    jobs: Jobs,
    id: JobId,
    external: HashSet<String>,
}

impl AgentHook for ExternalEffects {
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
            .jobs
            .fence_dispatch(&self.id, event.id.as_u64(), operation)
        {
            Ok(Some(())) => DispatchAction::Proceed,
            Ok(None) => DispatchAction::skip(
                "Job inactive or the tool has an unknown earlier outcome. Do not retry.",
            ),
            Err(error) => {
                tracing::warn!(job = %self.id, %error, "Job could not record external dispatch");
                DispatchAction::stop("External dispatch could not be saved")
            }
        }
    }

    async fn on_outcome(&self, _: &HookContext, event: OutcomeEvent<'_>) -> OutcomeAction {
        // Rig publishes the raw MCP reply even for an explicit remote error.
        // A transport/provider error without that reply leaves the fence intact.
        if has_mcp_reply(&event)
            && let Err(error) = self.jobs.confirm_effect(&self.id, event.id.as_u64())
        {
            tracing::warn!(job = %self.id, %error, "Job could not save confirmed external outcome");
            return OutcomeAction::stop("External outcome could not be saved");
        }
        OutcomeAction::Proceed
    }
}

fn has_mcp_reply(event: &OutcomeEvent<'_>) -> bool {
    event
        .tool_context()
        .and_then(|context| context.result::<McpCallToolResult>().ok().flatten())
        .is_some()
}
