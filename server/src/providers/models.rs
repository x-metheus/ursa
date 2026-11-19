//! Text completion, Recall embeddings and service-provided MCP tools.

use std::path::Path;

use rig::{
    AgentBuilder,
    http_client::ReqwestClient,
    providers::openai::wire::OpenAIConfig,
    tool::{rmcp::McpClientHandler, server::ToolServer},
};
use rmcp::{
    model::{ClientCapabilities, ClientConfig, Implementation},
    transport::{
        StreamableHttpClientTransport, streamable_http_client::StreamableHttpClientTransportConfig,
    },
};

use crate::agent::{Agent, AgentError, Persona};

use crate::config;

pub async fn build_agent(
    endpoint: config::Endpoint,
    recall: config::Endpoint,
    data_dir: &Path,
    persona: Persona,
    timeout: std::time::Duration,
    mcp_url: Option<String>,
    mcp_token: Option<String>,
) -> Result<Agent, AgentError> {
    let http = ReqwestClient::from(
        rig::rig_reqwest::reqwest::Client::builder()
            .timeout(timeout)
            .build()?,
    );
    let model = OpenAIConfig::new(endpoint.api_key)
        .with_base_url(endpoint.base_url)
        .connect(http.clone())
        .chat(endpoint.model)
        .erase();
    let embeddings = OpenAIConfig::new(recall.api_key)
        .with_base_url(recall.base_url)
        .connect(http)
        .embedding(recall.model, None)
        .erase();
    let tools = ToolServer::new().run();
    let mut mcp = None;
    if let Some(url) = mcp_url {
        let mut transport = StreamableHttpClientTransportConfig::with_uri(url);
        if let Some(token) = mcp_token {
            transport = transport.auth_header(token);
        }
        let info = ClientConfig::new(
            ClientCapabilities::default(),
            Implementation::new("ursa", "0.1.0"),
        );
        mcp = Some(
            tokio::time::timeout(
                timeout,
                McpClientHandler::new(info, tools.clone())
                    .connect(StreamableHttpClientTransport::from_config(transport)),
            )
            .await??,
        );
    }
    let rig = AgentBuilder::new(model.clone())
        .tool_server_handle(tools)
        .build();
    Agent::start_with_persona(rig, model, embeddings, data_dir, mcp, persona)
}
