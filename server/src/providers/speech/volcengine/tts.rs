//! Volcengine Seed-TTS 2.0 bidirectional WebSocket synthesis.

use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

use futures::{FutureExt, StreamExt};
use protocol::voice::TurnEpoch;
use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, oneshot},
    time::{Instant, sleep_until},
};
use tokio_tungstenite::tungstenite::Message;

use crate::{
    agent::ConnectionId,
    voice_server::{
        AlignmentBoundary, AlignmentKind, SynthesisContext, SynthesisError, SynthesisErrorKind,
        SynthesisInput, SynthesisOutput, SynthesisSession,
    },
};

use super::protocol::{TtsClientEvent, TtsServerEvent, build_tts_request, parse_tts_response};

use super::transport::{self, Connection, Socket};

pub(in crate::providers::speech) const DEFAULT_VOLC_TTS_VOICE: &str = "zh_female_vv_uranus_bigtts";

pub(in crate::providers::speech) struct VolcTtsEndpoint {
    pub connection: Connection,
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
    expires_at: Instant,
    // Dropping the idle entry wakes its expiration task, including on checkout.
    _cancel_expiration: oneshot::Sender<()>,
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
        if Instant::now() >= idle.expires_at || idle.socket.next().now_or_never().is_some() {
            return None;
        }
        Some(idle.socket)
    }

    fn return_idle(self: &Arc<Self>, mut socket: Socket, audio: &SynthesisOutput) {
        // A ready read includes EOF, errors, and control frames as well as residual TTS frames.
        if socket.next().now_or_never().is_some() {
            return;
        }
        let mut idle = self.idle.lock().expect("idle TTS connection lock poisoned");
        if idle.is_some() || audio.is_closed() {
            return;
        }
        let expires_at = Instant::now() + self.timeouts.idle_ttl;
        let (cancel_expiration, expiration_cancelled) = oneshot::channel();
        *idle = Some(IdleConnection {
            socket,
            expires_at,
            _cancel_expiration: cancel_expiration,
        });
        drop(idle);

        let client = Arc::downgrade(self);
        tokio::spawn(async move {
            tokio::select! {
                _ = sleep_until(expires_at) => {}
                _ = expiration_cancelled => return,
            }
            let Some(client) = client.upgrade() else {
                return;
            };
            let mut idle = client
                .idle
                .lock()
                .expect("idle TTS connection lock poisoned");
            // Checkout may have removed the entry or returned a socket with a new deadline.
            drop(idle.take_if(|idle| idle.expires_at <= Instant::now()));
        });
    }

    async fn begin_session(&self) -> Result<(Socket, String, bool), SynthesisError> {
        // Retry a failed hot handshake before taking ownership of any text or emitting PCM.
        if let Some(mut socket) = self.take_idle()
            && let Ok(id) = self.start_session(&mut socket).await
        {
            return Ok((socket, id, true));
        }

        let mut socket = Deadline::new(SynthesisErrorKind::Connect, self.timeouts.connect)
            .run(connect(&self.endpoint.connection))
            .await?;
        let id = self.start_session(&mut socket).await?;
        Ok((socket, id, false))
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

#[derive(Clone, Copy)]
struct SynthesisTiming {
    connection: Option<ConnectionId>,
    epoch: Option<TurnEpoch>,
    segment: u64,
    started: Instant,
}

impl SynthesisTiming {
    fn connection<'a>(&self, buffer: &'a mut [u8; uuid::fmt::Hyphenated::LENGTH]) -> &'a str {
        self.connection
            .as_ref()
            .map_or("none", |id| id.0.hyphenated().encode_lower(buffer))
    }
}

/// Open a logical synthesis session on the shared Volcengine client.
pub(in crate::providers::speech) fn open(
    client: Arc<VolcTtsClient>,
    context: SynthesisContext,
) -> SynthesisSession {
    let timing = SynthesisTiming {
        connection: context.connection,
        epoch: context.epoch,
        segment: context.segment,
        started: Instant::now(),
    };
    SynthesisSession::spawn(move |input, audio| async move {
        let mut buffer = [0; uuid::fmt::Hyphenated::LENGTH];
        let connection = timing.connection(&mut buffer);
        tracing::debug!(connection = %connection, epoch = timing.epoch.map(u64::from), segment = timing.segment,
            "opening Volcengine synthesis session");
        let connect_started = Instant::now();
        let (mut socket, session_id, reused) = client.begin_session().await?;
        tracing::debug!(target: "ursa::voice", connection = %connection, epoch = timing.epoch.map(u64::from), segment = timing.segment,
            reused, connect_ms = connect_started.elapsed().as_millis(), "TTS session started");
        let end = stream_session(
            &mut socket,
            &session_id,
            &client.endpoint.voice_type,
            input,
            &audio,
            &client.timeouts,
            timing,
        )
        .await?;
        if let SessionEnd::Finished = end {
            client.return_idle(socket, &audio);
        }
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

enum SessionEnd {
    Finished,
    Cancelled,
}

#[derive(Default)]
struct SentenceAlignment {
    submitted: String,
    text_end: usize,
    sample_end: u64,
    sentence_start: Option<u64>,
}

impl SentenceAlignment {
    fn finish_sentence(&mut self, metadata: &Value) -> Option<Vec<AlignmentBoundary>> {
        let sample_start = self.sentence_start.take()?;
        let sentence = metadata.get("text")?.as_str()?;
        if self.sample_end <= sample_start || !sentence.chars().any(char::is_alphanumeric) {
            return None;
        }
        exact_prefix(&self.submitted[self.text_end..], sentence)?;
        let mut boundaries = Vec::new();
        if let Some(words) = metadata.get("words").and_then(Value::as_array) {
            let mut word_text_end = 0;
            let mut word_sample_end = sample_start;
            for word in words {
                let Some(boundary) = word_boundary(
                    word,
                    sentence,
                    word_text_end,
                    word_sample_end,
                    self.sample_end,
                ) else {
                    break;
                };
                word_text_end = boundary.text_end;
                word_sample_end = boundary.sample_end;
                boundaries.push(AlignmentBoundary {
                    text_end: self.text_end + boundary.text_end,
                    ..boundary
                });
            }
        }
        self.text_end += sentence.len();
        boundaries.push(AlignmentBoundary {
            kind: AlignmentKind::Sentence,
            text_end: self.text_end,
            sample_end: self.sample_end,
        });
        Some(boundaries)
    }
}

fn exact_prefix(source: &str, text: &str) -> Option<()> {
    let rest = source.strip_prefix(text)?;
    // A normalized token can coincide with the beginning of a longer source word.
    let splits_ascii_word = text.ends_with(|ch: char| ch.is_ascii_alphanumeric())
        && rest.starts_with(|ch: char| ch.is_ascii_alphanumeric() || matches!(ch, '\'' | '’'));
    (!splits_ascii_word).then_some(())
}

fn word_boundary(
    metadata: &Value,
    sentence: &str,
    previous_text_end: usize,
    previous_sample_end: u64,
    sentence_sample_end: u64,
) -> Option<AlignmentBoundary> {
    let word = metadata.get("word")?.as_str()?;
    if !word.chars().any(char::is_alphanumeric) {
        return None;
    }
    let remaining =
        sentence[previous_text_end..].trim_start_matches(|ch: char| !ch.is_alphanumeric());
    exact_prefix(remaining, word)?;
    // The documented timestamps are seconds from the start of the session.
    // https://www.volcengine.com/docs/6561/1329505
    let start = timestamp_sample(metadata.get("startTime")?)?;
    let end = timestamp_sample(metadata.get("endTime")?)?;
    (previous_sample_end <= start && start < end && end <= sentence_sample_end).then_some(
        AlignmentBoundary {
            kind: AlignmentKind::Word,
            text_end: sentence.len() - remaining.len() + word.len(),
            sample_end: end,
        },
    )
}

fn timestamp_sample(value: &Value) -> Option<u64> {
    let seconds = Duration::try_from_secs_f64(value.as_f64()?).ok()?;
    let scaled = seconds.as_nanos() * u128::from(protocol::SAMPLE_RATE_HZ);
    u64::try_from(scaled.div_ceil(1_000_000_000)).ok()
}

async fn stream_session(
    socket: &mut Socket,
    id: &str,
    voice: &str,
    mut input: mpsc::Receiver<SynthesisInput>,
    audio: &SynthesisOutput,
    timeouts: &SynthesisTimeouts,
    timing: SynthesisTiming,
) -> Result<SessionEnd, SynthesisError> {
    let mut input_finished = false;
    let mut heard_audio = false;
    let mut deadline = None;
    let mut alignment = Some(SentenceAlignment::default());
    loop {
        tokio::select! {
            error = wait_for_deadline(deadline) => return Err(error),
            text = input.recv(), if !input_finished => {
                match text {
                    Some(SynthesisInput::Text(text)) => {
                        let write_deadline = deadline.unwrap_or_else(|| Deadline::new(SynthesisErrorKind::FirstAudio, timeouts.first_audio));
                        let event = TtsClientEvent::TaskRequest(id);
                        if let Some(tracker) = &mut alignment {
                            tracker.submitted.push_str(&text);
                        }
                        write_deadline.run(send(socket, event, &synthesis_payload(event, voice, Some(text)))).await?;
                        if deadline.is_none() {
                            deadline = Some(write_deadline);
                        }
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
                    if !heard_audio {
                        let mut buffer = [0; uuid::fmt::Hyphenated::LENGTH];
                        tracing::debug!(target: "ursa::voice", connection = %timing.connection(&mut buffer),
                            epoch = timing.epoch.map(u64::from), segment = timing.segment,
                            ttfa_ms = timing.started.elapsed().as_millis(), "first TTS audio received");
                    }
                    if let Some(tracker) = &mut alignment {
                        if tracker.sentence_start.is_some() {
                            tracker.sample_end += pcm.len() as u64;
                        } else {
                            alignment = None;
                        }
                    }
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
                TtsServerEvent::SentenceStarted => {
                    if let Some(tracker) = &mut alignment
                        && tracker.sentence_start.replace(tracker.sample_end).is_some()
                    {
                        alignment = None;
                    }
                }
                TtsServerEvent::SentenceEnded(metadata) => {
                    let boundaries = alignment.as_mut().zip(metadata.as_ref())
                        .and_then(|(tracker, metadata)| tracker.finish_sentence(metadata));
                    if let Some(boundaries) = boundaries {
                        for boundary in boundaries {
                            if audio.send_alignment(boundary).await.is_err() {
                                return Ok(SessionEnd::Cancelled);
                            }
                        }
                    } else {
                        // Without a matched sentence, a later repeated phrase has no provable offset.
                        alignment = None;
                    }
                }
                TtsServerEvent::SessionFinished if input_finished => return Ok(SessionEnd::Finished),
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
