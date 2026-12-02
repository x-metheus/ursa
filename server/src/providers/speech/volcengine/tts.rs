//! Volcengine Seed-TTS 2.0 bidirectional WebSocket synthesis.

use std::{sync::Arc, time::Duration};

use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

use crate::voice_server::{
    SynthesisContext, SynthesisError, SynthesisErrorKind, SynthesisInput, SynthesisOutput,
    SynthesisSession,
};

use super::protocol::{TtsClientEvent, TtsServerEvent, build_tts_request, parse_tts_response};

use super::transport::{self, Connection, Socket};

pub(in crate::providers::speech) const DEFAULT_VOLC_TTS_VOICE: &str = "zh_female_vv_uranus_bigtts";

pub(in crate::providers::speech) struct VolcTtsEndpoint {
    pub connection: Connection,
    pub voice_type: String,
}

/// Independent time budgets for a bidirectional synthesis session.
#[derive(Clone, Debug)]
pub(in crate::providers::speech) struct SynthesisTimeouts {
    pub connect: Duration,
    pub first_audio: Duration,
    pub stall: Duration,
    pub finish: Duration,
}

impl Default for SynthesisTimeouts {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(5),
            first_audio: Duration::from_secs(10),
            stall: Duration::from_secs(10),
            finish: Duration::from_secs(10),
        }
    }
}

pub(in crate::providers::speech) fn open(
    endpoint: Arc<VolcTtsEndpoint>,
    context: SynthesisContext,
    timeouts: SynthesisTimeouts,
) -> SynthesisSession {
    SynthesisSession::spawn(move |input, audio| async move {
        tracing::debug!(
            segment = context.segment,
            "opening Volcengine synthesis session"
        );
        // Each spoken segment opens a fresh connection until #65 adds reuse.
        let mut socket = Deadline::new(SynthesisErrorKind::Connect, timeouts.connect)
            .run(connect(&endpoint.connection))
            .await?;
        let session_id = uuid::Uuid::new_v4().to_string();
        let deadline = Deadline::new(SynthesisErrorKind::FirstAudio, timeouts.first_audio);
        deadline
            .run(async {
                let event = TtsClientEvent::StartSession(&session_id);
                send(
                    &mut socket,
                    event,
                    &synthesis_payload(event, &endpoint.voice_type, None),
                )
                .await?;
                expect_event(
                    &mut socket,
                    Some(&session_id),
                    TtsServerEvent::SessionStarted,
                )
                .await
            })
            .await?;
        stream_session(
            &mut socket,
            &session_id,
            &endpoint.voice_type,
            input,
            &audio,
            &timeouts,
        )
        .await?;
        // SessionFinished is already confirmed, so closing the physical socket is best effort.
        let _ = transport::Deadline::new(timeouts.finish, "the synthesis socket to close")
            .run(socket.close(None))
            .await;
        Ok(())
    })
}

async fn connect(connection: &Connection) -> Result<Socket, SynthesisError> {
    let mut socket = connection
        .connect()
        .await
        .map_err(|error| SynthesisError::new(SynthesisErrorKind::Connect, error.message))?;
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
    transport::send(socket, frame, "failed to send synthesis request")
        .await
        .map_err(|error| SynthesisError::new(SynthesisErrorKind::Protocol, error.message))
}

async fn receive_event(
    socket: &mut Socket,
    session_id: Option<&str>,
) -> Result<TtsServerEvent, SynthesisError> {
    loop {
        let message = transport::read(
            socket,
            "failed to receive synthesis frame",
            "synthesis socket closed before SessionFinished",
        )
        .await
        .map_err(|error| SynthesisError::new(SynthesisErrorKind::Protocol, error.message))?;
        match message {
            Message::Binary(bytes) => match parse_tts_response(&bytes, session_id)? {
                TtsServerEvent::Unknown(event) => {
                    tracing::debug!(event, "ignored unknown Volcengine synthesis event")
                }
                event => return Ok(event),
            },
            Message::Ping(_) | Message::Pong(_) => {}
            _ => {
                return Err(SynthesisError::new(
                    SynthesisErrorKind::Protocol,
                    "expected binary synthesis frame",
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

async fn stream_session(
    socket: &mut Socket,
    id: &str,
    voice: &str,
    mut input: mpsc::UnboundedReceiver<SynthesisInput>,
    audio: &SynthesisOutput,
    timeouts: &SynthesisTimeouts,
) -> Result<(), SynthesisError> {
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
                        return Ok(());
                    }
                    heard_audio = true;
                    deadline = Some(if input_finished {
                        Deadline::new(SynthesisErrorKind::Finish, timeouts.finish)
                    } else {
                        Deadline::new(SynthesisErrorKind::Stall, timeouts.stall)
                    });
                }
                TtsServerEvent::SentenceBoundary => {}
                TtsServerEvent::SessionFinished if input_finished => return Ok(()),
                _ => return Err(SynthesisError::new(SynthesisErrorKind::Protocol, "unexpected synthesis event before session completion")),
            }
        }
    }
}

#[derive(Clone, Copy)]
struct Deadline {
    kind: SynthesisErrorKind,
    transport: transport::Deadline,
}

impl Deadline {
    fn new(kind: SynthesisErrorKind, budget: Duration) -> Self {
        let expected = match kind {
            SynthesisErrorKind::Connect => "ConnectionStarted",
            SynthesisErrorKind::FirstAudio => "session setup or first PCM chunk",
            SynthesisErrorKind::Stall => "next PCM chunk while input is open",
            SynthesisErrorKind::Finish => "more PCM or SessionFinished after ending input",
            _ => "synthesis progress",
        };
        Self {
            kind,
            transport: transport::Deadline::new(budget, expected),
        }
    }

    async fn run<T>(
        self,
        future: impl Future<Output = Result<T, SynthesisError>>,
    ) -> Result<T, SynthesisError> {
        self.transport
            .run(future)
            .await
            .map_err(|error| SynthesisError::new(self.kind, error.message))?
    }
}

async fn wait_for_deadline(deadline: Option<Deadline>) -> SynthesisError {
    let error = transport::Deadline::wait(deadline.map(|deadline| deadline.transport)).await;
    SynthesisError::new(
        deadline.expect("only an armed deadline can expire").kind,
        error.message,
    )
}

#[cfg(test)]
mod tests;
