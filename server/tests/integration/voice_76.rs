//! Playout truncation through the firmware session, production WebSocket and Message History.

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use protocol::{
    SAMPLES_PER_FRAME,
    voice::{DeviceEvent, PlayoutCursor, TurnEpoch, TurnOrigin, VoiceEvent},
};
use rig::completion::Message;
use serde_json::json;
use server::{
    agent::ConversationId,
    voice_server::{
        AlignmentBoundary, AlignmentKind, OpenSynthesis, SynthesisInput, SynthesisSession,
        Transcribe, serve,
    },
};
use tokio::{net::TcpListener, sync::mpsc, task::JoinSet, time::timeout};
use tokio_tungstenite::tungstenite::Message as WebSocketMessage;
use uuid::Uuid;

use crate::{
    support::fixture::{Device, Fixture},
    voice::{DownlinkMessage, Session, Uplink},
};

const SPEECH: &str = "你好， one two.";

#[derive(Clone, Copy, Debug)]
enum Synthesis {
    Complete,
    Unfinished,
    SentenceAligned,
    WordAligned,
}

#[tokio::test]
async fn barge_in_settles_only_the_played_prefix_before_the_next_model_request() {
    for (synthesis, samples, expected) in [
        (Synthesis::Complete, 0, None),
        (Synthesis::Complete, 1, None),
        (Synthesis::Complete, 160, Some("你好…")),
        (Synthesis::Complete, 320, Some(SPEECH)),
        (Synthesis::Unfinished, 320, None),
        (Synthesis::SentenceAligned, 160, Some("你好…")),
        (Synthesis::WordAligned, 160, Some("你…")),
    ] {
        timeout(
            Duration::from_secs(10),
            check_barge_in(synthesis, samples, expected),
        )
        .await
        .unwrap_or_else(|_| {
            panic!("playout truncation stalled for {synthesis:?} at {samples} samples")
        });
    }
}

async fn check_barge_in(synthesis: Synthesis, samples: u64, expected: Option<&str>) {
    let mut fixture = Fixture::start().await;
    let agent = fixture.agent().await;
    let conversation = ConversationId::default();
    let (recorded, mut asr) = mpsc::unbounded_channel();
    let transcribe: Transcribe = Arc::new(move |mut audio| {
        let recorded = recorded.clone();
        Box::pin(async move {
            let pcm = audio.recv().await.unwrap();
            recorded.send(pcm.clone()).unwrap();
            assert!(audio.recv().await.is_none());
            Ok(if pcm == [1, 0] {
                "What happened?"
            } else {
                "Continue."
            }
            .to_owned())
        })
    });
    let synthesize: OpenSynthesis = Arc::new(move |_| {
        SynthesisSession::spawn(move |mut input, output| async move {
            let Some(SynthesisInput::Text(text)) = input.recv().await else {
                panic!("expected segment text")
            };
            assert_eq!(text, SPEECH);
            if matches!(
                synthesis,
                Synthesis::SentenceAligned | Synthesis::WordAligned
            ) {
                output
                    .send_alignment(AlignmentBoundary {
                        kind: AlignmentKind::Sentence,
                        text_end: text.len(),
                        sample_end: 300,
                    })
                    .await
                    .unwrap();
            }
            if matches!(synthesis, Synthesis::WordAligned) {
                for (text_end, sample_end) in [("你".len(), 80), ("你好".len(), 200)] {
                    output
                        .send_alignment(AlignmentBoundary {
                            kind: AlignmentKind::Word,
                            text_end,
                            sample_end,
                        })
                        .await
                        .unwrap();
                }
            }
            output.send(Ok(vec![42; SAMPLES_PER_FRAME])).await.unwrap();
            assert!(matches!(input.recv().await, Some(SynthesisInput::Finish)));
            if !matches!(synthesis, Synthesis::Complete) {
                std::future::pending::<()>().await;
            }
            Ok(())
        })
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("ws://{}", listener.local_addr().unwrap());
    let mut server = JoinSet::new();
    server.spawn(serve(
        listener,
        agent.clone(),
        conversation.clone(),
        transcribe,
        synthesize,
    ));

    let correlation = Uuid::new_v4();
    let mut device = Device::connect_with_id(&address, correlation).await;
    let mut session = Session::new();
    let connection = session.begin_connection(correlation, || {});
    assert!(session.connected(connection));
    let previous = TurnEpoch::FIRST_USER;
    let next = previous.next().unwrap();
    assert!(session.button(true, || 0));
    flush_uplink(&mut session, connection, &mut device).await;
    assert_eq!(
        receive_control(&mut session, connection, &mut device).await,
        (
            VoiceEvent::TurnStarted {
                epoch: previous,
                origin: TurnOrigin::User
            },
            true
        )
    );
    assert!(session.push_capture(session.capture_token().unwrap(), &[1]));
    flush_uplink(&mut session, connection, &mut device).await;
    assert_eq!(asr.recv().await.unwrap(), [1, 0]);
    assert!(session.button(false, || 0));
    flush_uplink(&mut session, connection, &mut device).await;
    fixture
        .models
        .recv()
        .await
        .unwrap()
        .answer(json!({"content": SPEECH}));

    let audio = device.receive_audio().await;
    let segment = audio.segment;
    assert!(session.receive(
        connection,
        DownlinkMessage::Audio(audio),
        Instant::now(),
        || {}
    ));
    if matches!(synthesis, Synthesis::Complete) {
        assert_eq!(
            receive_control(&mut session, connection, &mut device).await,
            (
                VoiceEvent::SegmentEnd {
                    epoch: previous,
                    segment
                },
                true
            )
        );
    }
    let now = session.playback_deadline().unwrap();
    let frame = session.playback_frame(now, 0, false).unwrap();
    assert!(session.output_written(frame, 0..SAMPLES_PER_FRAME as u64));
    // In the full-drain case the firmware has queued its ACK but the writer has not taken it.
    let _ = session.playback_frame(now, samples, samples != 0);
    assert!(session.button(true, || samples));
    flush_uplink(&mut session, connection, &mut device).await;
    assert_eq!(
        receive_control(&mut session, connection, &mut device).await,
        (VoiceEvent::TurnEnded { epoch: previous }, false)
    );
    assert_eq!(
        receive_control(&mut session, connection, &mut device).await,
        (
            VoiceEvent::TurnStarted {
                epoch: next,
                origin: TurnOrigin::User
            },
            true
        )
    );

    device
        .send_event(DeviceEvent::PlaybackAck {
            epoch: previous,
            segment,
        })
        .await;
    device
        .send_event(DeviceEvent::AcquireFloor {
            epoch: next,
            interrupted: Some(PlayoutCursor {
                segment,
                played_samples: SAMPLES_PER_FRAME as u64,
            }),
        })
        .await;
    assert!(session.push_capture(session.capture_token().unwrap(), &[2]));
    flush_uplink(&mut session, connection, &mut device).await;
    assert_eq!(
        asr.recv().await.unwrap(),
        [2, 0],
        "ASR starts while the button is held"
    );
    assert!(
        fixture.models.try_recv().is_err(),
        "the model must wait for CommitFloor"
    );
    assert!(session.button(false, || 0));
    flush_uplink(&mut session, connection, &mut device).await;
    let request = fixture.models.recv().await.unwrap();
    let messages = request.body["messages"].as_array().unwrap();
    let assistant: Vec<_> = messages
        .iter()
        .filter(|message| message["role"] == "assistant")
        .collect();
    assert_eq!(assistant.len(), usize::from(expected.is_some()));
    if let Some(expected) = expected {
        assert!(assistant[0]["content"].to_string().contains(expected));
    }
    assert!(
        messages.last().unwrap()["content"]
            .to_string()
            .contains("Continue.")
    );

    let history = agent.history(&conversation).await.unwrap();
    let spoken: Vec<_> = history
        .into_iter()
        .filter_map(|entry| match entry.message {
            message @ Message::Assistant { .. } => Some(message),
            _ => None,
        })
        .collect();
    assert_eq!(
        spoken,
        expected
            .map(Message::assistant)
            .into_iter()
            .collect::<Vec<_>>()
    );
}

async fn receive_control(
    session: &mut Session,
    connection: u64,
    device: &mut Device,
) -> (VoiceEvent, bool) {
    let event = device.receive().await;
    let accepted = session.receive(
        connection,
        DownlinkMessage::Control(event.clone()),
        Instant::now(),
        || {},
    );
    (event, accepted)
}

async fn flush_uplink(session: &mut Session, connection: u64, device: &mut Device) {
    while let Some(frame) = session.begin_send(connection) {
        device
            .send_frame(match frame {
                Uplink::Text(text) => WebSocketMessage::Text(text.into()),
                Uplink::Binary(pcm) => WebSocketMessage::Binary(pcm.into()),
            })
            .await;
    }
}
