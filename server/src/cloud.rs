//! OpenAI-compatible 听写 and 合成, and a Rig agent that streams the 应答.
//!
//! Obsolete model, 听写 and 合成 waits cancel promptly. Actual issued direct
//! tool bodies instead transfer to the session owner, independently of the
//! disposable Rig continuation and its output.
//!
//! The text model returns a stream and lets Rig pull chat-completion chunks.
//! 记忆 lives in the server data directory. This module only turns the loaded
//! view into a Rig prompt. A 应答 is stored after the client reports it played.
//! Rig handles text completion and tools; 听写 and 合成 use reqwest.

use std::sync::Arc;

#[path = "prompts.rs"]
pub(crate) mod prompts;

mod budget;
mod catalog;
mod session;
mod speech;
mod text;
mod tools;

use session::agent_session;
use speech::{synthesize, transcribe};
use text::{complete, summarize};

use crate::config::Config;

pub async fn doubles(config: &Config) -> Result<server::SessionDoubles, String> {
    let http = reqwest::Client::builder()
        .timeout(config.http_timeout)
        .build()
        .map_err(|err| format!("http client: {err}"))?;
    let session = Arc::new(agent_session(config).await?);
    Ok(server::SessionDoubles {
        transcribe: transcribe(http.clone(), config.transcribe.clone()),
        complete: complete(Arc::clone(&session)),
        synthesize: synthesize(
            http,
            config.synthesize.clone(),
            config.synthesize_voice.clone(),
        ),
        summarize: summarize(Arc::clone(&session)),
    })
}

/// The optional chunked 合成 seam for the production entry.
///
/// Only the Volcengine unidirectional HTTP route streams. Every other route
/// returns `None`, so the session keeps [`server::SessionDoubles::synthesize`]
/// adapted to a one-chunk stream.
pub fn synthesize_streaming(
    config: &Config,
) -> Result<Option<server::StreamingSynthesize>, String> {
    if !speech::streams_volc_http(&config.synthesize) {
        return Ok(None);
    }
    let http = reqwest::Client::builder()
        .timeout(config.http_timeout)
        .build()
        .map_err(|err| format!("http client: {err}"))?;
    Ok(Some(speech::synthesize_streaming(
        http,
        config.synthesize.clone(),
        config.synthesize_voice.clone(),
    )))
}

#[cfg(test)]
#[path = "job_control_live.rs"]
mod job_control_live;

#[cfg(test)]
#[path = "session_execution_live.rs"]
mod session_execution_live;

#[cfg(test)]
mod tests;
