//! Run the 客户端 against a 会话 URL from the environment.

#[tokio::main]
async fn main() {
    init_tracing();
    let url = match std::env::var("URSA_SESSION_URL") {
        Ok(url) if !url.trim().is_empty() => url,
        _ => {
            tracing::error!("missing configuration: URSA_SESSION_URL");
            std::process::exit(1);
        }
    };
    if let Err(err) = client::run(url.trim()).await {
        tracing::error!("{err}");
        std::process::exit(1);
    }
}

fn init_tracing() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("client=info,server=info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
}
