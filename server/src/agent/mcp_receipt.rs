use rig::{
    ErrorKind,
    agent::OutcomeEvent,
    tool::{ToolErrorKind, rmcp::McpCallToolResult},
};

/// Evidence for a call through Rig's native MCP adapter.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum McpReceipt {
    Succeeded,
    Failed,
    NotExecuted,
    Unknown,
}

impl McpReceipt {
    pub(super) fn from_tool_outcome(event: &OutcomeEvent<'_>) -> Self {
        // The adapter publishes the receipt even when the remote tool failed
        // or Rig could not project its output for the model.
        if let Some(McpCallToolResult(result)) = event
            .tool_context()
            .and_then(|context| context.result::<McpCallToolResult>().ok().flatten())
        {
            return if result.is_error == Some(true) {
                Self::Failed
            } else {
                Self::Succeeded
            };
        }

        // Rig creates these results before MCP sends the request. MCP service
        // errors, including remote JSON-RPC errors, are provider errors here.
        if event.tool_result().is_some_and(|result| {
            result.is_skipped()
                || result.is_refused()
                || result.is_error_kind(ToolErrorKind::NotFound)
                || result.is_error_kind(ToolErrorKind::InvalidArgs)
        }) || matches!(event.outcome, Err(report) if matches!(report.kind, ErrorKind::HandlerUnavailable | ErrorKind::Denied))
        {
            return Self::NotExecuted;
        }

        Self::Unknown
    }
}
