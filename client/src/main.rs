//! Run the 客户端 against a 会话 URL from the environment.

#[tokio::main]
async fn main() {
    let url = match std::env::var("URSA_SESSION_URL") {
        Ok(url) if !url.trim().is_empty() => url,
        _ => {
            eprintln!("missing configuration: URSA_SESSION_URL");
            std::process::exit(1);
        }
    };
    if let Err(err) = client::run(url.trim()).await {
        eprintln!("{err}");
        std::process::exit(1);
    }
}
