use axum::{
    Json,
    response::{IntoResponse, Response},
};
use serde_json::{Value, json};

/// Dismiss automatic profile maintenance in fixtures testing a different model workflow.
pub(crate) fn no_profile_edits(request: &Value) -> Option<Response> {
    let is_extraction = request["tools"].as_array().is_some_and(|tools| {
        tools
            .iter()
            .any(|tool| tool["function"]["name"] == "submit")
    });
    is_extraction.then(|| {
        Json(json!({
            "id": "profile",
            "object": "chat.completion",
            "created": 1,
            "model": "fixture",
            "choices": [{
                "index": 0,
                "message": {"role": "assistant", "tool_calls": [{
                    "id": "profile_fixture",
                    "type": "function",
                    "function": {"name": "submit", "arguments": "{\"edits\":[]}"}
                }]},
                "finish_reason": "tool_calls"
            }]
        }))
        .into_response()
    })
}
