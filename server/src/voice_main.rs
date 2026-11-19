//! Independent entry for the Agent and Voice Server.

use std::{env, fs, path::Path};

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
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

use server::voice_agent::{Agent, AgentError, ConversationId, Persona, Reply};

// Reuse the legacy route validation and provider adapters without starting its session.
#[allow(dead_code)]
mod config;
#[allow(dead_code)]
mod prompts;
#[allow(dead_code)]
#[path = "cloud/speech.rs"]
mod speech;
mod voice_server;

#[tokio::main]
async fn main() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .init();
    if let Err(error) = run().await {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), AgentError> {
    let mut args = env::args().skip(1).peekable();
    let usage = "usage: voice [--conversation ID] [--agent-only [TEXT]]";
    let conversation = if args.peek().is_some_and(|flag| flag == "--conversation") {
        args.next();
        args.next().ok_or(usage)?.parse()?
    } else {
        ConversationId::default()
    };
    let (agent_only, text) = match (args.next(), args.next(), args.next()) {
        (None, None, None) => (false, None),
        (Some(flag), text, None) if flag == "--agent-only" => (true, text),
        _ => return Err(usage.into()),
    };
    let dotenv = fs::read_to_string(".env").unwrap_or_default();
    let env_value = |name: &str| {
        env::var(name).ok().or_else(|| {
            config::dotenv_entries(&dotenv)
                .find_map(|(key, value)| (key == name).then(|| value.to_owned()))
        })
    };
    let (model, speech_routes) = if agent_only {
        (
            config::route_endpoint(&config::ROUTES[1], &env_value)?,
            None,
        )
    } else {
        let (transcribe, model, synthesize) = config::resolve_routes(&env_value)?;
        (model, Some((transcribe, synthesize)))
    };
    let timeout = config::parse_positive_seconds(
        "URSA_HTTP_TIMEOUT_SECS",
        env_value("URSA_HTTP_TIMEOUT_SECS").as_deref(),
        config::DEFAULT_HTTP_TIMEOUT_SECS,
    )?;
    let recall = config::voice_recall_endpoint(&model, &env_value)?;
    let data_dir = config::parse_data_dir(env_value("URSA_DATA_DIR").as_deref());
    let persona = match config::optional_trimmed(env_value("URSA_PERSONA_FILE")) {
        Some(path) => Persona::load(Path::new(&path))
            .map_err(|error| format!("URSA_PERSONA_FILE: {error}"))?,
        None => Persona::default(),
    };
    let agent = rig_agent(
        model,
        recall,
        &data_dir,
        persona,
        timeout,
        config::optional_trimmed(env_value("URSA_MCP_URL")),
        config::optional_trimmed(env_value("URSA_MCP_TOKEN")),
    )
    .await?;
    let speech_routes = match (text, speech_routes) {
        (Some(text), None) => {
            let mut reply = agent
                .ask(conversation, text, Vec::new(), CancellationToken::new())
                .await?;
            while let Some(event) = reply.recv().await {
                match event {
                    Reply::Segment(text) => println!("{text}"),
                    Reply::Background(segment) => println!("{}", segment.text),
                    Reply::Failed => return Err("Agent turn failed".into()),
                }
            }
            agent.wait_for_jobs().await;
            return Ok(());
        }
        (None, None) => {
            tokio::signal::ctrl_c().await?;
            return Ok(());
        }
        (None, Some(routes)) => routes,
        _ => unreachable!("Agent-only mode is selected before resolving speech routes"),
    };

    let http = reqwest::Client::builder().timeout(timeout).build()?;
    let (transcribe, synthesize) = speech_routes;
    let transcribe = speech::transcribe(http.clone(), transcribe);
    let synthesize = speech::synthesize_streaming(
        http,
        synthesize,
        config::optional_trimmed(env_value("URSA_SYNTHESIZE_VOICE")),
    );
    let listener = TcpListener::bind(config::parse_bind_addr(
        env_value("URSA_BIND_ADDR").as_deref(),
    )?)
    .await?;
    println!("ws://{}", listener.local_addr()?);
    tokio::select! {
        result = voice_server::serve(listener, agent, conversation, transcribe, synthesize) => result?,
        signal = tokio::signal::ctrl_c() => signal?,
    }
    Ok(())
}

async fn rig_agent(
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
