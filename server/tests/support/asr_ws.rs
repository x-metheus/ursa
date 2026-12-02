use std::sync::Arc;

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::{
    net::{TcpListener, TcpStream},
    task::{JoinHandle, JoinSet},
};
use tokio_tungstenite::{
    WebSocketStream, accept_async,
    tungstenite::{self, Message},
};

pub struct Fixture {
    pub url: String,
    task: JoinHandle<()>,
}

impl Fixture {
    pub async fn start(transcript: impl Fn(&[u8]) -> &'static str + Send + Sync + 'static) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "ws://{}/api/v3/plan/sauc/bigmodel_async",
            listener.local_addr().unwrap()
        );
        let transcript = Arc::new(transcript);
        let task = tokio::spawn(async move {
            let mut sessions = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (tcp, _) = accepted.unwrap();
                        let transcript = transcript.clone();
                        sessions.spawn(async move {
                            // Abandoned recordings can disconnect before the final packet.
                            let _ = serve(tcp, &*transcript).await;
                        });
                    }
                    Some(result) = sessions.join_next(), if !sessions.is_empty() => {
                        result.expect("loopback ASR session failed");
                    }
                }
            }
        });
        Self { url, task }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.task.abort();
    }
}

type Socket = WebSocketStream<TcpStream>;
type SocketResult<T> = Result<T, Box<tungstenite::Error>>;

async fn serve(tcp: TcpStream, transcript: &impl Fn(&[u8]) -> &'static str) -> SocketResult<()> {
    let mut socket = accept_async(tcp).await?;
    let Some(config) = next_packet(&mut socket).await? else {
        return Ok(());
    };
    assert_eq!(&config[..4], &[0x11, 0x10, 0x10, 0]);
    let config: Value = serde_json::from_slice(payload(&config)).unwrap();
    assert_eq!(
        config["audio"],
        json!({"format":"pcm","rate":16_000,"bits":16,"channel":1})
    );

    let mut pcm = Vec::new();
    while let Some(packet) = next_packet(&mut socket).await? {
        assert_eq!(&packet[..4], &[0x11, packet[1], 0, 0]);
        let audio = payload(&packet);
        match packet[1] {
            0x20 => assert_eq!(audio.len(), protocol::MAX_UPLINK_PCM_BYTES),
            0x22 => assert!((1..=protocol::MAX_UPLINK_PCM_BYTES).contains(&audio.len())),
            flag => panic!("unexpected client ASR flags {flag:#04x}"),
        }
        pcm.extend_from_slice(audio);
        if packet[1] == 0x22 {
            socket.send(response(transcript(&pcm), true)).await?;
            return Ok(());
        }
    }
    Ok(())
}

async fn next_packet(
    socket: &mut Socket,
) -> SocketResult<Option<tokio_tungstenite::tungstenite::Bytes>> {
    match socket.next().await.transpose()? {
        Some(Message::Binary(frame)) => Ok(Some(frame)),
        None | Some(Message::Close(_)) => Ok(None),
        other => panic!("unexpected ASR message {other:?}"),
    }
}

fn payload(packet: &[u8]) -> &[u8] {
    let len = u32::from_be_bytes(packet[4..8].try_into().unwrap()) as usize;
    assert_eq!(packet.len(), len + 8);
    &packet[8..]
}

pub fn response(text: &str, last: bool) -> Message {
    let payload = json!({"result":{"text":text}}).to_string();
    let mut frame = vec![0x11, if last { 0x92 } else { 0x90 }, 0x10, 0];
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload.as_bytes());
    Message::Binary(frame.into())
}
