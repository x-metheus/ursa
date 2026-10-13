//! 客户端. The 会话 loop is platform-agnostic. This crate ships the host
//! platform: this computer's microphone, speakers, and the session socket.
//! There is no acoustic echo cancellation.

mod host;
mod platform;
mod resample;
mod session;

/// Connect to `url`, then capture and play on this computer until the socket drops.
pub async fn run(url: &str) -> std::io::Result<()> {
    tracing::info!(%url, "连接");
    let socket = host::HostSocket::connect(url).await?;
    tracing::info!("会话已连接");
    let capture = host::HostCapture::open()?;
    let playback = host::HostPlayback::open()?;
    let result = session::run(capture, playback, socket).await;
    tracing::info!("会话结束");
    result
}
