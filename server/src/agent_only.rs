//! Run the Agent from the command line without a Voice Server.

use server::agent::{Agent, AgentError, ConversationId, Reply, SpokenTurn};
use tokio_util::sync::CancellationToken;

pub(super) async fn run_agent_only(
    agent: Agent,
    conversation: ConversationId,
    text: Option<String>,
) -> Result<(), AgentError> {
    let Some(text) = text else {
        tokio::signal::ctrl_c().await?;
        return Ok(());
    };
    let mut replies = agent
        .ask(SpokenTurn::new(
            conversation,
            text,
            Vec::new(),
            CancellationToken::new(),
        ))
        .await?;
    while let Some(reply) = replies.recv().await {
        match reply {
            Reply::Segment { text, .. } => print!("{text}"),
            Reply::SegmentEnd => println!(),
            Reply::Working => {}
            Reply::Background(segment) => println!("{}", segment.text),
            Reply::Failed => return Err("Agent turn failed".into()),
        }
    }
    agent.wait_for_profile_updates().await?;
    agent.wait_for_subagents().await?;
    Ok(())
}
