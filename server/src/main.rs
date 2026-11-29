//! Assemble the Agent and, in normal mode, its Voice Server.

use std::env;

use server::{
    agent::{Agent, AgentError, ConversationId, Persona, Reply},
    config::Config,
    providers::{models, speech},
};
use tokio::net::TcpListener;
use tokio_util::sync::CancellationToken;

#[tokio::main]
async fn main() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,ursa::voice=debug"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
    if let Err(error) = run().await {
        eprintln!("{error}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), AgentError> {
    let mut args = env::args().skip(1).peekable();
    let usage = "usage: server [--conversation ID] [--agent-only [TEXT]]";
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
    let config = Config::load(agent_only)?;
    let persona = match config.persona_file {
        Some(path) => {
            Persona::load(&path).map_err(|error| format!("URSA_PERSONA_FILE: {error}"))?
        }
        None => Persona::default(),
    };
    let agent = models::build_agent(
        config.text,
        config.recall,
        &config.data_dir,
        persona,
        config.http_timeout,
        config.mcp_url,
        config.mcp_token,
    )
    .await?;
    let Some(voice) = config.voice else {
        return run_agent_only(agent, conversation, text).await;
    };

    let http = reqwest::Client::builder()
        .timeout(config.http_timeout)
        .build()?;
    let transcribe = speech::transcribe(http.clone(), voice.transcribe);
    let synthesize = speech::synthesize_streaming(http, voice.synthesize, voice.synthesis_voice);
    let listener = TcpListener::bind(voice.bind_addr).await?;
    println!("ws://{}", listener.local_addr()?);
    tokio::select! {
        result = server::voice_server::serve(listener, agent, conversation, transcribe, synthesize) => result?,
        signal = tokio::signal::ctrl_c() => signal?,
    }
    Ok(())
}

async fn run_agent_only(
    agent: Agent,
    conversation: ConversationId,
    text: Option<String>,
) -> Result<(), AgentError> {
    let Some(text) = text else {
        tokio::signal::ctrl_c().await?;
        return Ok(());
    };
    let mut replies = agent
        .ask(conversation, text, Vec::new(), CancellationToken::new())
        .await?;
    while let Some(reply) = replies.recv().await {
        match reply {
            Reply::Segment(text) => println!("{text}"),
            Reply::Background(segment) => println!("{}", segment.text),
            Reply::Failed => return Err("Agent turn failed".into()),
        }
    }
    agent.wait_for_profile_updates().await?;
    agent.wait_for_subagents().await;
    Ok(())
}
