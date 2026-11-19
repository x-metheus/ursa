//! Voice Server owns push-to-talk, speech I/O and playback acknowledgment.

use std::{future::pending, time::Duration};

use futures::{SinkExt, StreamExt, future::BoxFuture, stream};
use serde::{Deserialize, Serialize};
use server::{StreamingSynthesize, SynthesisStream, Transcribe};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{
    WebSocketStream, accept_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};
use tokio_util::sync::{CancellationToken, DropGuard};

use server::voice_agent::{Agent, ConnectionId, ConversationId, Delivery, Reply};

const MAX_RECORDING_SAMPLES: usize = 60 * protocol::SAMPLE_RATE_HZ as usize;
const SOCKET_TIMEOUT: Duration = Duration::from_secs(5);
type Socket = WebSocketStream<TcpStream>;

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum DeviceEvent {
    ButtonDown,
    ButtonUp,
    PlaybackAck { segment: u64 },
}

#[derive(Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum VoiceEvent {
    Recording,
    Audio { segment: u64, samples: Vec<i16> },
    SegmentEnd { segment: u64 },
    PlaybackConfirmed { segment: u64 },
    PlaybackAckIgnored { segment: u64 },
    Interrupted { unconfirmed: Vec<u64> },
    TurnFailed,
}

pub async fn serve(
    listener: TcpListener,
    agent: Agent,
    conversation: ConversationId,
    transcribe: Transcribe,
    synthesize: StreamingSynthesize,
) -> std::io::Result<()> {
    let mut next_segment = 1;
    loop {
        let (tcp, _) = listener.accept().await?;
        let config = WebSocketConfig::default()
            .max_message_size(Some(64 * 1024))
            .max_frame_size(Some(64 * 1024));
        let Ok(Ok(socket)) =
            tokio::time::timeout(SOCKET_TIMEOUT, accept_async_with_config(tcp, Some(config))).await
        else {
            continue;
        };
        if let Err(error) = session(
            socket,
            &agent,
            &conversation,
            &transcribe,
            &synthesize,
            &mut next_segment,
        )
        .await
        {
            tracing::debug!(%error, "voice device disconnected");
        }
    }
}

enum Phase {
    Idle,
    Recording(Vec<i16>),
    Transcribing(BoxFuture<'static, Result<String, String>>),
    Reply(Playback),
}

struct Playback {
    replies: tokio::sync::mpsc::UnboundedReceiver<Reply>,
    _cancel_on_drop: DropGuard,
    heard: String,
    facts: Vec<Delivery>,
    segment: SegmentPlayback,
}

enum SegmentPlayback {
    Idle,
    Streaming {
        audio: SynthesisStream,
        sent_audio: bool,
    },
    AwaitingAcknowledgment,
}

impl Playback {
    fn acknowledge(&mut self, segment: u64) -> bool {
        if let Some(fact) = self.facts.last_mut()
            && matches!(self.segment, SegmentPlayback::AwaitingAcknowledgment)
            && fact.segment == segment
        {
            fact.confirmed = true;
            self.segment = SegmentPlayback::Idle;
            return true;
        }
        false
    }
}

enum Work {
    Transcript(Result<String, String>),
    Segment(String),
    Audio(Vec<i16>),
    AudioEnded,
    Done,
    Failed,
}

impl Phase {
    async fn next(&mut self) -> Work {
        match self {
            Phase::Idle | Phase::Recording(_) => pending().await,
            Phase::Transcribing(task) => Work::Transcript(task.await),
            Phase::Reply(playback) => match &mut playback.segment {
                SegmentPlayback::Idle => match playback.replies.recv().await {
                    Some(Reply::Segment(text)) => Work::Segment(text),
                    Some(Reply::Failed) => Work::Failed,
                    None => Work::Done,
                },
                SegmentPlayback::Streaming { audio, sent_audio } => match audio.next().await {
                    Some(Ok(samples)) => {
                        *sent_audio = true;
                        Work::Audio(samples)
                    }
                    Some(Err(error)) => {
                        tracing::warn!(%error, "speech synthesis failed");
                        Work::Failed
                    }
                    None if *sent_audio => Work::AudioEnded,
                    None => Work::Failed,
                },
                SegmentPlayback::AwaitingAcknowledgment => pending().await,
            },
        }
    }
}

async fn session(
    mut socket: Socket,
    agent: &Agent,
    conversation: &ConversationId,
    transcribe: &Transcribe,
    synthesize: &StreamingSynthesize,
    next_segment: &mut u64,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let connection = ConnectionId(uuid::Uuid::new_v4());
    let mut phase = Phase::Idle;
    let mut previous_delivery = Vec::new();
    let mut utterance = 0;
    loop {
        tokio::select! {
            biased;
            wire = socket.next() => match wire.transpose()? {
                Some(Message::Text(text)) => match serde_json::from_str(&text) {
                    Ok(DeviceEvent::ButtonDown) if !matches!(phase, Phase::Recording(_)) => {
                        if let Phase::Reply(mut playback) = std::mem::replace(&mut phase, Phase::Idle) {
                            previous_delivery = std::mem::take(&mut playback.facts);
                            drop(playback);
                            let unconfirmed = previous_delivery.iter()
                                .filter(|fact| !fact.confirmed).map(|fact| fact.segment).collect();
                            send(&mut socket, VoiceEvent::Interrupted { unconfirmed }).await?;
                        }
                        phase = Phase::Recording(Vec::new());
                        send(&mut socket, VoiceEvent::Recording).await?;
                    }
                    Ok(DeviceEvent::ButtonUp) if matches!(phase, Phase::Recording(_)) => {
                        let Phase::Recording(samples) = std::mem::replace(&mut phase, Phase::Idle) else {
                            unreachable!();
                        };
                        if !samples.is_empty() {
                            phase = Phase::Transcribing(transcribe(samples.into()));
                        }
                    }
                    Ok(DeviceEvent::PlaybackAck { segment }) => {
                        let confirmed = match &mut phase {
                            Phase::Reply(playback) => playback.acknowledge(segment),
                            _ => false,
                        };
                        let event = if confirmed { VoiceEvent::PlaybackConfirmed { segment } }
                            else { VoiceEvent::PlaybackAckIgnored { segment } };
                        send(&mut socket, event).await?;
                    }
                    _ => {}
                },
                Some(Message::Binary(bytes)) => {
                    if let Phase::Recording(samples) = &mut phase
                        && let Some(audio) = protocol::decode_pcm(&bytes)
                    {
                        if audio.len() > MAX_RECORDING_SAMPLES - samples.len() {
                            phase = Phase::Idle;
                            send(&mut socket, VoiceEvent::TurnFailed).await?;
                        } else {
                            samples.extend(audio);
                        }
                    }
                }
                Some(Message::Ping(_)) => tokio::time::timeout(SOCKET_TIMEOUT, socket.flush()).await??,
                Some(Message::Close(_)) | None => return Ok(()),
                _ => {}
            },
            work = phase.next() => match work {
                Work::Transcript(Ok(text)) if !text.trim().is_empty() => {
                    utterance += 1;
                    let cancel = CancellationToken::new();
                    let replies = agent.ask_with_connection(
                        conversation.clone(), text.clone(), previous_delivery.clone(), cancel.clone(), Some(connection),
                    ).await?;
                    phase = Phase::Reply(Playback {
                        replies, _cancel_on_drop: cancel.drop_guard(), heard: text, facts: Vec::new(),
                        segment: SegmentPlayback::Idle,
                    });
                }
                Work::Transcript(Ok(_)) => phase = Phase::Idle,
                Work::Transcript(Err(error)) => {
                    tracing::warn!(%error, "speech transcription failed");
                    phase = Phase::Idle;
                    send(&mut socket, VoiceEvent::TurnFailed).await?;
                }
                Work::Segment(text) => {
                    let Phase::Reply(playback) = &mut phase else { unreachable!() };
                    playback.facts.push(Delivery { segment: *next_segment, confirmed: false });
                    *next_segment += 1;
                    let audio = synthesize(text, playback.heard.clone(), utterance)
                        .flat_map(|block| stream::iter(match block {
                            Ok(pcm) => pcm.chunks(protocol::SAMPLES_PER_FRAME)
                                .map(|samples| Ok(samples.to_vec())).collect(),
                            Err(error) => vec![Err(error)],
                        }));
                    playback.segment = SegmentPlayback::Streaming {
                        audio: Box::pin(audio), sent_audio: false,
                    };
                }
                Work::Audio(samples) => {
                    let Phase::Reply(playback) = &mut phase else { unreachable!() };
                    let segment = playback.facts.last().expect("active segment").segment;
                    send(&mut socket, VoiceEvent::Audio { segment, samples }).await?;
                }
                Work::AudioEnded => {
                    let Phase::Reply(playback) = &mut phase else { unreachable!() };
                    playback.segment = SegmentPlayback::AwaitingAcknowledgment;
                    let segment = playback.facts.last().expect("active segment").segment;
                    send(&mut socket, VoiceEvent::SegmentEnd { segment }).await?;
                }
                Work::Done | Work::Failed => {
                    if let Phase::Reply(mut playback) = std::mem::replace(&mut phase, Phase::Idle) {
                        previous_delivery = std::mem::take(&mut playback.facts);
                    }
                    if matches!(work, Work::Failed) {
                        send(&mut socket, VoiceEvent::TurnFailed).await?;
                    }
                }
            }
        }
    }
}

async fn send(
    socket: &mut Socket,
    event: VoiceEvent,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let text = serde_json::to_string(&event)?;
    tokio::time::timeout(SOCKET_TIMEOUT, socket.send(Message::Text(text.into()))).await??;
    Ok(())
}
