//! Volcengine Seed-TTS 2.0 bidirectional WebSocket synthesis.

use std::{
    future::pending,
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::{FutureExt, SinkExt, StreamExt};
use reqwest::header::{HeaderMap, HeaderValue};
use serde_json::{Value, json};
use tokio::{
    net::TcpStream,
    sync::mpsc,
    time::{Instant, sleep_until, timeout, timeout_at},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{Message, client::IntoClientRequest},
};

use crate::voice_server::{
    SynthesisContext, SynthesisError, SynthesisErrorKind, SynthesisInput, SynthesisOutput,
    SynthesisSession,
};

use super::protocol::{TtsClientEvent, TtsServerEvent, build_tts_request, parse_tts_response};

pub(in crate::providers::speech) const DEFAULT_VOLC_TTS_VOICE: &str = "zh_female_vv_uranus_bigtts";

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(in crate::providers::speech) struct VolcTtsEndpoint {
    pub url: String,
    pub api_key: String,
    pub resource_id: String,
    pub voice_type: String,
}

/// Time budgets for synthesis and idle WebSocket reuse.
#[derive(Clone, Debug)]
pub(in crate::providers::speech) struct SynthesisTimeouts {
    pub connect: Duration,
    pub first_audio: Duration,
    pub stall: Duration,
    pub finish: Duration,
    pub idle_ttl: Duration,
}

impl Default for SynthesisTimeouts {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(5),
            first_audio: Duration::from_secs(10),
            stall: Duration::from_secs(10),
            finish: Duration::from_secs(10),
            idle_ttl: Duration::from_secs(30),
        }
    }
}

/// Shared Volcengine synthesis client with room for one idle WebSocket.
pub(in crate::providers::speech) struct VolcTtsClient {
    endpoint: VolcTtsEndpoint,
    timeouts: SynthesisTimeouts,
    idle: Mutex<Option<IdleConnection>>,
}

struct IdleConnection {
    socket: Socket,
    returned_at: Instant,
}

impl VolcTtsClient {
    pub(in crate::providers::speech) fn new(
        endpoint: VolcTtsEndpoint,
        timeouts: SynthesisTimeouts,
    ) -> Self {
        Self {
            endpoint,
            timeouts,
            idle: Mutex::new(None),
        }
    }

    fn take_idle(&self) -> Option<Socket> {
        let mut idle = self
            .idle
            .lock()
            .expect("idle TTS connection lock poisoned")
            .take()?;
        // A frame or disconnect may have arrived since the last session returned the socket.
        if idle.returned_at.elapsed() > self.timeouts.idle_ttl
            || idle.socket.next().now_or_never().is_some()
        {
            return None;
        }
        Some(idle.socket)
    }

    fn return_idle(&self, mut socket: Socket, audio: &SynthesisOutput) {
        // A ready read includes EOF, errors, and control frames as well as residual TTS frames.
        if socket.next().now_or_never().is_some() {
            return;
        }
        let mut idle = self.idle.lock().expect("idle TTS connection lock poisoned");
        if idle.is_none() && !audio.is_closed() {
            *idle = Some(IdleConnection {
                socket,
                returned_at: Instant::now(),
            });
        }
    }

    async fn begin_session(&self) -> Result<(Socket, String), SynthesisError> {
        // Retry a failed hot handshake before taking ownership of any text or emitting PCM.
        if let Some(mut socket) = self.take_idle()
            && let Ok(id) = self.start_session(&mut socket).await
        {
            return Ok((socket, id));
        }

        let mut socket = timeout(self.timeouts.connect, connect(&self.endpoint))
            .await
            .map_err(|_| {
                SynthesisError::new(
                    SynthesisErrorKind::Connect,
                    "timed out waiting for ConnectionStarted",
                )
            })??;
        let id = self.start_session(&mut socket).await?;
        Ok((socket, id))
    }

    async fn start_session(&self, socket: &mut Socket) -> Result<String, SynthesisError> {
        let id = uuid::Uuid::new_v4().to_string();
        let deadline = Deadline::new(SynthesisErrorKind::FirstAudio, self.timeouts.first_audio);
        deadline
            .run(async {
                let event = TtsClientEvent::StartSession(&id);
                send(
                    socket,
                    event,
                    &synthesis_payload(event, &self.endpoint.voice_type, None),
                )
                .await?;
                expect_event(socket, Some(&id), TtsServerEvent::SessionStarted).await
            })
            .await?;
        Ok(id)
    }
}

/// Build the required headers for Volcengine OpenSpeech V3 API.
fn build_volc_headers(api_key: &str, resource_id: &str) -> Result<HeaderMap, SynthesisError> {
    let mut headers = HeaderMap::new();
    for (name, value) in [("x-api-key", api_key), ("x-api-resource-id", resource_id)] {
        let mut value = HeaderValue::from_str(value).map_err(|_| {
            SynthesisError::new(
                SynthesisErrorKind::Connect,
                format!("invalid {name} header"),
            )
        })?;
        value.set_sensitive(true);
        headers.insert(name, value);
    }
    Ok(headers)
}

/// Open a logical synthesis session on the shared Volcengine client.
pub(in crate::providers::speech) fn open(
    client: Arc<VolcTtsClient>,
    context: SynthesisContext,
) -> SynthesisSession {
    SynthesisSession::spawn(move |input, audio| async move {
        tracing::debug!(
            segment = context.segment,
            "opening Volcengine synthesis session"
        );
        let (mut socket, session_id) = client.begin_session().await?;
        let end = stream_session(
            &mut socket,
            &session_id,
            &client.endpoint.voice_type,
            input,
            &audio,
            &client.timeouts,
        )
        .await?;
        if let SessionEnd::Finished = end {
            client.return_idle(socket, &audio);
        }
        Ok(())
    })
}

async fn connect(endpoint: &VolcTtsEndpoint) -> Result<Socket, SynthesisError> {
    let url = if let Some(rest) = endpoint.url.strip_prefix("https://") {
        format!("wss://{rest}")
    } else if let Some(rest) = endpoint.url.strip_prefix("http://") {
        format!("ws://{rest}")
    } else {
        endpoint.url.clone()
    };
    let connect_error = |message: String| SynthesisError::new(SynthesisErrorKind::Connect, message);
    let mut request = url
        .into_client_request()
        .map_err(|error| connect_error(error.to_string()))?;
    request.headers_mut().extend(build_volc_headers(
        &endpoint.api_key,
        &endpoint.resource_id,
    )?);
    let (mut socket, _) = connect_async(request)
        .await
        .map_err(|error| connect_error(error.to_string()))?;
    send(&mut socket, TtsClientEvent::StartConnection, &json!({})).await?;
    expect_event(&mut socket, None, TtsServerEvent::ConnectionStarted).await?;
    Ok(socket)
}

async fn expect_event(
    socket: &mut Socket,
    session_id: Option<&str>,
    expected: TtsServerEvent,
) -> Result<(), SynthesisError> {
    let received = receive_event(socket, session_id).await?;
    if received != expected {
        return Err(SynthesisError::new(
            SynthesisErrorKind::Protocol,
            format!("expected {expected:?} during synthesis setup"),
        ));
    }
    Ok(())
}

async fn send(
    socket: &mut Socket,
    event: TtsClientEvent<'_>,
    payload: &Value,
) -> Result<(), SynthesisError> {
    let frame = build_tts_request(event, payload.to_string().as_bytes())?;
    socket
        .send(Message::Binary(frame.into()))
        .await
        .map_err(|error| {
            SynthesisError::new(
                SynthesisErrorKind::Protocol,
                format!("failed to send synthesis request: {error}"),
            )
        })
}

async fn receive_event(
    socket: &mut Socket,
    session_id: Option<&str>,
) -> Result<TtsServerEvent, SynthesisError> {
    loop {
        match socket.next().await.transpose() {
            Ok(Some(Message::Binary(bytes))) => match parse_tts_response(&bytes, session_id)? {
                TtsServerEvent::Unknown(event) => {
                    tracing::debug!(event, "ignored unknown Volcengine synthesis event")
                }
                event => return Ok(event),
            },
            Ok(Some(Message::Ping(_) | Message::Pong(_))) => {}
            Ok(Some(Message::Close(_)) | None) => {
                return Err(SynthesisError::new(
                    SynthesisErrorKind::Protocol,
                    "synthesis socket closed before SessionFinished",
                ));
            }
            Ok(Some(_)) => {
                return Err(SynthesisError::new(
                    SynthesisErrorKind::Protocol,
                    "expected binary synthesis frame",
                ));
            }
            Err(error) => {
                return Err(SynthesisError::new(
                    SynthesisErrorKind::Protocol,
                    format!("failed to receive synthesis frame: {error}"),
                ));
            }
        }
    }
}

fn synthesis_payload(event: TtsClientEvent<'_>, voice: &str, text: Option<String>) -> Value {
    let mut payload = json!({
        "user": { "uid": "ursa" },
        "event": event.number(),
        "namespace": "BidirectionalTTS",
        "req_params": {
            "speaker": voice,
            "audio_params": { "format": "pcm", "sample_rate": ::protocol::SAMPLE_RATE_HZ },
        },
    });
    if let Some(text) = text {
        payload["req_params"]["text"] = Value::String(text);
    }
    payload
}

enum SessionEnd {
    Finished,
    Cancelled,
}

async fn stream_session(
    socket: &mut Socket,
    id: &str,
    voice: &str,
    mut input: mpsc::UnboundedReceiver<SynthesisInput>,
    audio: &SynthesisOutput,
    timeouts: &SynthesisTimeouts,
) -> Result<SessionEnd, SynthesisError> {
    let mut input_finished = false;
    let mut heard_audio = false;
    let mut deadline = None;
    loop {
        tokio::select! {
            error = wait_for_deadline(deadline) => return Err(error),
            text = input.recv(), if !input_finished => {
                match text {
                    Some(SynthesisInput::Text(text)) => {
                        let write_deadline = deadline.unwrap_or_else(|| Deadline::new(SynthesisErrorKind::FirstAudio, timeouts.first_audio));
                        let event = TtsClientEvent::TaskRequest(id);
                        write_deadline.run(send(socket, event, &synthesis_payload(event, voice, Some(text)))).await?;
                    }
                    Some(SynthesisInput::Finish) => {
                        let finish = Deadline::new(SynthesisErrorKind::Finish, timeouts.finish);
                        finish.run(send(socket, TtsClientEvent::FinishSession(id), &json!({}))).await?;
                        input_finished = true;
                        deadline = Some(if heard_audio {
                            finish
                        } else {
                            Deadline::new(SynthesisErrorKind::FirstAudio, timeouts.first_audio)
                        });
                    }
                    None => return Err(SynthesisError::new(SynthesisErrorKind::Protocol, "synthesis input closed before finish")),
                }
            }
            event = receive_event(socket, Some(id)) => match event? {
                TtsServerEvent::Audio(pcm) => {
                    if audio.send(Ok(pcm)).await.is_err() {
                        return Ok(SessionEnd::Cancelled);
                    }
                    heard_audio = true;
                    deadline = Some(if input_finished {
                        Deadline::new(SynthesisErrorKind::Finish, timeouts.finish)
                    } else {
                        Deadline::new(SynthesisErrorKind::Stall, timeouts.stall)
                    });
                }
                TtsServerEvent::SentenceBoundary => {}
                TtsServerEvent::SessionFinished if input_finished => return Ok(SessionEnd::Finished),
                _ => return Err(SynthesisError::new(SynthesisErrorKind::Protocol, "unexpected synthesis event before session completion")),
            }
        }
    }
}

#[derive(Clone, Copy)]
struct Deadline {
    kind: SynthesisErrorKind,
    at: Instant,
}

impl Deadline {
    fn new(kind: SynthesisErrorKind, budget: Duration) -> Self {
        Self {
            kind,
            at: Instant::now() + budget,
        }
    }

    async fn run<T>(
        self,
        future: impl Future<Output = Result<T, SynthesisError>>,
    ) -> Result<T, SynthesisError> {
        timeout_at(self.at, future)
            .await
            .map_err(|_| self.error())?
    }

    fn error(self) -> SynthesisError {
        let expected = match self.kind {
            SynthesisErrorKind::FirstAudio => "session setup or first PCM chunk",
            SynthesisErrorKind::Stall => "next PCM chunk while input is open",
            SynthesisErrorKind::Finish => "more PCM or SessionFinished after ending input",
            _ => "synthesis progress",
        };
        SynthesisError::new(self.kind, format!("timed out waiting for {expected}"))
    }
}

async fn wait_for_deadline(deadline: Option<Deadline>) -> SynthesisError {
    let Some(deadline) = deadline else {
        return pending().await;
    };
    sleep_until(deadline.at).await;
    deadline.error()
}

#[cfg(test)]
mod tests;
