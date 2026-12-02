use std::sync::Arc;

use futures::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Notify, mpsc},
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

pub struct Reply {
    pub pcm: [u8; 4],
    pub tail: Option<Tail>,
}

pub struct Tail {
    pub release: Arc<Notify>,
    pub pcm: Option<[u8; 4]>,
}

impl Fixture {
    pub async fn start(
        text_increments: mpsc::UnboundedSender<String>,
        reply: impl Fn(&str) -> Reply + Send + Sync + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "ws://{}/api/v3/plan/tts/bidirection",
            listener.local_addr().unwrap()
        );
        let reply = Arc::new(reply);
        let task = tokio::spawn(async move {
            let mut sessions = JoinSet::new();
            loop {
                tokio::select! {
                    accepted = listener.accept() => {
                        let (tcp, _) = accepted.unwrap();
                        let text_increments = text_increments.clone();
                        let reply = reply.clone();
                        sessions.spawn(async move {
                            // Interruption can close the socket at any point in synthesis.
                            let _ = serve(tcp, text_increments, &*reply).await;
                        });
                    }
                    Some(result) = sessions.join_next(), if !sessions.is_empty() => {
                        result.expect("loopback TTS session failed");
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

async fn serve(
    tcp: TcpStream,
    text_increments: mpsc::UnboundedSender<String>,
    reply: &impl Fn(&str) -> Reply,
) -> SocketResult<()> {
    let mut socket = accept_async(tcp).await?;
    let Some(frame) = next_request(&mut socket).await? else {
        return Ok(());
    };
    assert_eq!((frame.event, frame.id.as_deref()), (1, None));
    send(&mut socket, 50, "fixture-connection", b"{}").await?;
    while let Some(frame) = next_request(&mut socket).await? {
        assert_eq!(frame.event, 100);
        let id = frame.id.expect("StartSession session ID");
        assert!(!id.is_empty(), "empty StartSession session ID");
        send(&mut socket, 150, &id, b"{}").await?;

        let mut tails = Vec::new();
        loop {
            let Some(frame) = next_request(&mut socket).await? else {
                return Ok(());
            };
            assert_eq!(frame.id.as_deref(), Some(id.as_str()));
            match frame.event {
                200 => {
                    let text = frame.body["req_params"]["text"]
                        .as_str()
                        .expect("TaskRequest text");
                    let reply = reply(text);
                    if text_increments.send(text.to_owned()).is_err() {
                        return Ok(());
                    }
                    send(&mut socket, 352, &id, &reply.pcm).await?;
                    tails.extend(reply.tail);
                }
                102 => {
                    for tail in tails {
                        tokio::select! {
                            () = tail.release.notified() => {}
                            next = next_request(&mut socket) => {
                                assert!(next?.is_none(), "unexpected request after FinishSession");
                                return Ok(());
                            }
                        }
                        if let Some(pcm) = tail.pcm {
                            send(&mut socket, 352, &id, &pcm).await?;
                        }
                    }
                    send(&mut socket, 152, &id, b"{}").await?;
                    break;
                }
                event => panic!("unexpected client TTS event {event}"),
            }
        }
    }
    Ok(())
}

struct Request {
    event: u32,
    id: Option<String>,
    body: Value,
}

async fn next_request(socket: &mut Socket) -> SocketResult<Option<Request>> {
    match socket.next().await.transpose()? {
        Some(Message::Binary(frame)) => {
            assert_eq!(&frame[..4], &[0x11, 0x14, 0x10, 0]);
            let event = u32::from_be_bytes(frame[4..8].try_into().unwrap());
            let (id, payload) = if event == 1 {
                (None, &frame[8..])
            } else {
                let len = u32::from_be_bytes(frame[8..12].try_into().unwrap()) as usize;
                let id = std::str::from_utf8(&frame[12..12 + len]).unwrap();
                (Some(id.to_owned()), &frame[12 + len..])
            };
            let len = u32::from_be_bytes(payload[..4].try_into().unwrap()) as usize;
            assert_eq!(payload.len(), len + 4);
            Ok(Some(Request {
                event,
                id,
                body: serde_json::from_slice(&payload[4..]).unwrap(),
            }))
        }
        None | Some(Message::Close(_)) => Ok(None),
        other => panic!("unexpected TTS message {other:?}"),
    }
}

async fn send(socket: &mut Socket, event: u32, id: &str, payload: &[u8]) -> SocketResult<()> {
    let mut frame = if event == 352 {
        vec![0x11, 0xb4, 0, 0]
    } else {
        vec![0x11, 0x94, 0x10, 0]
    };
    frame.extend(event.to_be_bytes());
    frame.extend((id.len() as u32).to_be_bytes());
    frame.extend(id.bytes());
    frame.extend((payload.len() as u32).to_be_bytes());
    frame.extend(payload);
    socket
        .send(Message::Binary(frame.into()))
        .await
        .map_err(Box::new)
}
