//! WebSocket transport shared by the Volcengine speech adapters.

use std::{future::pending, io::ErrorKind, time::Duration};

use futures::{Sink, SinkExt, Stream, StreamExt};
use tokio::{
    net::TcpStream,
    time::{Instant, sleep_until, timeout_at},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{
        Error, Message,
        client::IntoClientRequest,
        error::ProtocolError,
        http::HeaderValue,
        protocol::{CloseFrame, frame::coding::CloseCode},
    },
};

use crate::voice_server::{SpeechError, SpeechErrorKind};

pub(super) type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(in crate::providers::speech) struct Connection {
    pub url: String,
    pub api_key: String,
    pub resource_id: String,
}

impl Connection {
    pub(super) async fn connect(&self) -> Result<Socket, SpeechError> {
        let url = if let Some(rest) = self.url.strip_prefix("https://") {
            format!("wss://{rest}")
        } else if let Some(rest) = self.url.strip_prefix("http://") {
            format!("ws://{rest}")
        } else {
            self.url.clone()
        };
        let mut request = url.into_client_request().map_err(|error| {
            SpeechError::new(
                SpeechErrorKind::Permanent,
                format!("invalid WebSocket URL: {error}"),
            )
        })?;
        for (name, value) in [
            ("x-api-key", &self.api_key),
            ("x-api-resource-id", &self.resource_id),
        ] {
            let mut value = HeaderValue::from_str(value).map_err(|_| {
                SpeechError::new(SpeechErrorKind::Permanent, format!("invalid {name} header"))
            })?;
            value.set_sensitive(true);
            request.headers_mut().insert(name, value);
        }
        connect_async(request)
            .await
            .map(|(socket, _)| socket)
            .map_err(|error| {
                classify(
                    error,
                    SpeechErrorKind::Connect,
                    "WebSocket connection failed",
                )
            })
    }
}

pub(super) async fn send(
    write: &mut (impl Sink<Message, Error = Error> + Unpin),
    frame: Vec<u8>,
    context: &str,
) -> Result<(), SpeechError> {
    write
        .send(Message::Binary(frame.into()))
        .await
        .map_err(|error| classify(error, SpeechErrorKind::Truncated, context))
}

pub(super) async fn read(
    read: &mut (impl Stream<Item = Result<Message, Error>> + Unpin),
    context: &str,
    closed: &str,
) -> Result<Message, SpeechError> {
    match read.next().await.transpose() {
        Ok(Some(Message::Close(frame))) => Err(classify_close(frame, closed)),
        Ok(None) => Err(classify_close(None, closed)),
        Ok(Some(message)) => Ok(message),
        Err(error) => Err(classify(error, SpeechErrorKind::Truncated, context)),
    }
}

fn classify(error: Error, interrupted: SpeechErrorKind, context: &str) -> SpeechError {
    let kind = match &error {
        Error::Io(error) => match error.kind() {
            ErrorKind::TimedOut => SpeechErrorKind::Timeout,
            ErrorKind::ConnectionRefused
            | ErrorKind::ConnectionReset
            | ErrorKind::ConnectionAborted
            | ErrorKind::NotConnected
            | ErrorKind::NetworkUnreachable
            | ErrorKind::HostUnreachable
            | ErrorKind::BrokenPipe
            | ErrorKind::UnexpectedEof => interrupted,
            _ => SpeechErrorKind::Permanent,
        },
        Error::Http(response) if matches!(response.status().as_u16(), 408 | 429 | 500..=599) => {
            interrupted
        }
        Error::ConnectionClosed | Error::Protocol(ProtocolError::ResetWithoutClosingHandshake) => {
            interrupted
        }
        Error::Protocol(_) | Error::Utf8 | Error::Capacity(_) => SpeechErrorKind::Protocol,
        _ => SpeechErrorKind::Permanent,
    };
    SpeechError::new(kind, format!("{context}: {error}"))
}

fn classify_close(frame: Option<CloseFrame>, context: &str) -> SpeechError {
    let Some(frame) = frame else {
        return SpeechError::new(SpeechErrorKind::Truncated, context);
    };
    let kind = match frame.code {
        CloseCode::Normal
        | CloseCode::Away
        | CloseCode::Error
        | CloseCode::Restart
        | CloseCode::Again => SpeechErrorKind::Truncated,
        CloseCode::Protocol => SpeechErrorKind::Protocol,
        _ => SpeechErrorKind::Permanent,
    };
    SpeechError::new(
        kind,
        format!(
            "{context}: code={}, {}",
            u16::from(frame.code),
            frame.reason
        ),
    )
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Deadline {
    at: Instant,
    expected: &'static str,
}

impl Deadline {
    pub(super) fn new(budget: Duration, expected: &'static str) -> Self {
        Self {
            at: Instant::now() + budget,
            expected,
        }
    }

    pub(super) async fn run<T>(self, future: impl Future<Output = T>) -> Result<T, SpeechError> {
        timeout_at(self.at, future).await.map_err(|_| self.error())
    }

    pub(super) async fn wait(deadline: Option<Self>) -> SpeechError {
        let Some(deadline) = deadline else {
            return pending().await;
        };
        sleep_until(deadline.at).await;
        deadline.error()
    }

    fn error(self) -> SpeechError {
        SpeechError::new(
            SpeechErrorKind::Timeout,
            format!("timed out waiting for {}", self.expected),
        )
    }
}
