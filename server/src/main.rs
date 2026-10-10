//! 服务端 binary. Configuration comes from the environment; `server::bind`
//! is the session entry.

mod cloud;
mod config;

#[tokio::main]
async fn main() {
    let config = match config::load() {
        Ok(config) => config,
        Err(message) => {
            eprintln!("{message}");
            std::process::exit(1);
        }
    };
    if let Err(message) = run(config).await {
        eprintln!("{message}");
        std::process::exit(1);
    }
}

async fn run(config: config::Config) -> Result<(), String> {
    eprintln!("听写 {}", config.transcribe.base_url);
    eprintln!("text model {}", config.text.base_url);
    eprintln!("合成 {}", config.synthesize.base_url);
    let doubles = cloud::doubles(&config);
    let bound = server::bind(doubles)
        .await
        .map_err(|err| format!("session socket failed: {err}"))?;
    eprintln!("listening on ws://{}", bound.local_addr);
    let _ = tokio::signal::ctrl_c().await;
    bound.shutdown().await;
    Ok(())
}
