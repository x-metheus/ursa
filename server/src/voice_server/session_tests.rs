use std::{
    future::{pending, ready},
    path::Path,
    sync::Arc,
    time::Duration,
};

use futures::{SinkExt, StreamExt, stream};
use protocol::voice::{DeviceEvent, DownlinkAudio, VoiceEvent};
use rig::{
    AgentBuilder,
    http_client::{
        self, Bytes, HttpClientExt, LazyBody, MultipartForm, Request, Response, StreamingResponse,
    },
    providers::openai::wire::OpenAIConfig,
};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{Notify, mpsc},
    time,
};
use tokio_tungstenite::{connect_async, tungstenite::Message};
use tokio_util::sync::CancellationToken;

use super::{
    OpenSynthesis, Playback, SegmentAudio, SpeechError, SpeechErrorKind, SynthesisInput,
    SynthesisSession, Transcribe, Work,
    memory_transport::{MemoryDevice, pair},
    serve, session,
    transport::{DownlinkFrame, UplinkFrame},
};
use crate::agent::{
    Agent, BackgroundResultId, ConnectionId, ConversationId, Delivery, DeliveryPoint,
    DeliverySource, ResultSegment, SourceRef, SubagentReportId,
};

#[tokio::test]
async fn read_silent_websocket_releases_the_listener_for_the_next_device() {
    let directory = tempfile::tempdir().unwrap();
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let transcribe: Transcribe = Arc::new(|_| Box::pin(pending()));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("ws://{}", listener.local_addr().unwrap());
    let server = tokio::spawn(serve(
        listener,
        agent,
        ConversationId::default(),
        transcribe,
        no_synthesis(),
    ));
    let (mut silent, _) = time::timeout(Duration::from_secs(5), connect_async(&address))
        .await
        .unwrap()
        .unwrap();
    silent
        .send(Message::Text(
            DeviceEvent::ButtonDown.encode_text().unwrap().into(),
        ))
        .await
        .unwrap();
    let recording = time::timeout(Duration::from_secs(5), silent.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        VoiceEvent::decode_text(recording.to_text().unwrap().as_bytes()).unwrap(),
        VoiceEvent::Recording
    );

    // Leave the first TCP connection open without reading or replying to Ping.
    time::pause();
    time::advance(Duration::from_secs(31)).await;
    time::resume();
    let next = time::timeout(Duration::from_secs(5), connect_async(&address)).await;
    drop(silent);
    server.abort();
    assert!(
        next.expect("the idle peer must release the listener")
            .is_ok()
    );
}

#[tokio::test]
async fn paused_recording_signal_holds_the_session_until_the_device_accepts_it() {
    let directory = tempfile::tempdir().unwrap();
    let (started, mut recordings) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let transcribe: Transcribe = Arc::new(move |audio| {
        started.send(audio).unwrap();
        Box::pin(pending())
    });
    let synthesis = no_synthesis();
    let (transport, mut device) = pair(2, 1);
    let mut next_segment = 1;
    let conversation = ConversationId::default();
    let session = session(
        transport,
        &agent,
        &conversation,
        &transcribe,
        &synthesis,
        &mut next_segment,
    );
    tokio::pin!(session);

    device.pause_writes();
    device
        .send(UplinkFrame::Control(DeviceEvent::ButtonDown))
        .await;
    device.send(UplinkFrame::Audio(vec![0x34, 0x12])).await;
    assert!(futures::poll!(&mut session).is_pending());
    let mut recording = recordings.try_recv().expect("transcription was opened");
    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    assert_eq!(recording.try_recv(), Err(mpsc::error::TryRecvError::Empty));

    device.resume_writes();
    assert!(futures::poll!(&mut session).is_pending());
    assert_eq!(
        device.try_recv(),
        Ok(DownlinkFrame::Control(VoiceEvent::Recording))
    );
    assert_eq!(recording.try_recv(), Ok(vec![0x34, 0x12]));
    drop(device);
    session.await.unwrap();
}

#[tokio::test]
async fn spoken_segments_stream_in_order_and_only_accept_acknowledgments_after_end() {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let agent = test_agent_with_model(
        directory.path(),
        ModelHttp {
            requests,
            tool_boundary: true,
        },
    );
    let (heard, mut pcm) = mpsc::unbounded_channel();
    let transcribe: Transcribe = Arc::new(move |mut audio| {
        let heard = heard.clone();
        Box::pin(async move {
            while let Some(frame) = audio.recv().await {
                heard.send(frame).unwrap();
            }
            Ok("What is the station reading?".into())
        })
    });
    let finish_first = Arc::new(Notify::new());
    let synthesis: OpenSynthesis = {
        let finish_first = finish_first.clone();
        Arc::new(move |context| {
            let finish_first = finish_first.clone();
            SynthesisSession::spawn(move |mut input, output| async move {
                let text = match input.recv().await.unwrap() {
                    SynthesisInput::Text(text) => text,
                    SynthesisInput::Finish => panic!("synthesis received no text"),
                };
                assert!(matches!(input.recv().await, Some(SynthesisInput::Finish)));
                if context.segment == 1 {
                    assert_eq!(text, "First reading.");
                    let mut samples = vec![-123; protocol::SAMPLES_PER_FRAME];
                    samples.extend([456, -789]);
                    output.send(Ok(samples)).await.unwrap();
                    finish_first.notified().await;
                } else {
                    assert_eq!(text, "Second reading.");
                    output.send(Ok(vec![32, -64])).await.unwrap();
                }
                Ok(())
            })
        })
    };

    with_session(&agent, &transcribe, &synthesis, async |mut device| {
        control(&device, DeviceEvent::ButtonDown).await;
        expect_control(&mut device, VoiceEvent::Recording).await;
        device.send(UplinkFrame::Audio(vec![0x34, 0x12])).await;
        assert_eq!(pcm.recv().await.unwrap(), [0x34, 0x12]);
        assert!(model.try_recv().is_err(), "no model input while recording");
        control(&device, DeviceEvent::ButtonUp).await;
        let request = model.recv().await.unwrap();
        assert!(
            request["messages"]
                .to_string()
                .contains("What is the station reading?")
        );

        expect_audio(&mut device, 1, vec![-123; protocol::SAMPLES_PER_FRAME]).await;
        expect_audio(&mut device, 1, vec![456, -789]).await;
        control(&device, DeviceEvent::PlaybackAck { segment: 1 }).await;
        expect_control(&mut device, VoiceEvent::PlaybackAckIgnored { segment: 1 }).await;
        finish_first.notify_one();
        expect_control(&mut device, VoiceEvent::SegmentEnd { segment: 1 }).await;
        control(&device, DeviceEvent::PlaybackAck { segment: 99 }).await;
        expect_control(&mut device, VoiceEvent::PlaybackAckIgnored { segment: 99 }).await;
        control(&device, DeviceEvent::PlaybackAck { segment: 1 }).await;
        expect_control(&mut device, VoiceEvent::PlaybackConfirmed { segment: 1 }).await;

        expect_audio(&mut device, 2, vec![32, -64]).await;
        expect_control(&mut device, VoiceEvent::SegmentEnd { segment: 2 }).await;
        control(&device, DeviceEvent::PlaybackAck { segment: 1 }).await;
        expect_control(&mut device, VoiceEvent::PlaybackAckIgnored { segment: 1 }).await;
        control(&device, DeviceEvent::ButtonDown).await;
        expect_control(
            &mut device,
            VoiceEvent::Interrupted {
                unconfirmed: vec![2],
            },
        )
        .await;
        expect_control(&mut device, VoiceEvent::Recording).await;
        control(&device, DeviceEvent::PlaybackAck { segment: 2 }).await;
        expect_control(&mut device, VoiceEvent::PlaybackAckIgnored { segment: 2 }).await;
    })
    .await;
}

#[tokio::test]
async fn unusable_transcripts_leave_the_device_ready_for_the_next_recording() {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), requests);
    let conversation = ConversationId::default();
    let synthesis = no_synthesis();
    let mut next_segment = 1;
    for transcript in [
        Ok("  ".into()),
        Err(SpeechError::new(
            SpeechErrorKind::Connect,
            "fixture ASR failure",
        )),
    ] {
        let failed = transcript.is_err();
        let transcribe: Transcribe = Arc::new(move |mut recording| {
            let transcript = transcript.clone();
            Box::pin(async move {
                assert_eq!(recording.recv().await, Some(vec![1, 0]));
                assert_eq!(recording.recv().await, None);
                transcript
            })
        });
        let (transport, mut device) = pair(3, 2);
        let run = session(
            transport,
            &agent,
            &conversation,
            &transcribe,
            &synthesis,
            &mut next_segment,
        );
        tokio::pin!(run);
        control(&device, DeviceEvent::ButtonDown).await;
        device.send(UplinkFrame::Audio(vec![1, 0])).await;
        control(&device, DeviceEvent::ButtonUp).await;
        assert!(futures::poll!(&mut run).is_pending());
        assert_eq!(
            device.try_recv(),
            Ok(DownlinkFrame::Control(VoiceEvent::Recording))
        );
        if failed {
            assert_eq!(
                device.try_recv(),
                Ok(DownlinkFrame::Control(VoiceEvent::TurnFailed))
            );
        }
        assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));

        control(&device, DeviceEvent::ButtonDown).await;
        assert!(futures::poll!(&mut run).is_pending());
        assert_eq!(
            device.try_recv(),
            Ok(DownlinkFrame::Control(VoiceEvent::Recording))
        );
        drop(device);
        run.await.unwrap();
    }
    assert!(
        model.try_recv().is_err(),
        "unusable transcript submitted to the model"
    );
}

#[tokio::test]
async fn recording_beyond_sixty_seconds_sends_turn_failed_and_allows_a_new_press() {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), requests);
    let (heard, mut accepted) = mpsc::channel(1);
    let transcribe: Transcribe = Arc::new(move |mut recording| {
        let heard = heard.clone();
        Box::pin(async move {
            while let Some(frame) = recording.recv().await {
                heard.send(frame.len()).await.unwrap();
            }
            Err(SpeechError::new(
                SpeechErrorKind::Protocol,
                "this recording must never be submitted",
            ))
        })
    });
    with_session(&agent, &transcribe, &no_synthesis(), async |mut device| {
        control(&device, DeviceEvent::ButtonDown).await;
        expect_control(&mut device, VoiceEvent::Recording).await;
        for _ in 0..600 {
            device.send(UplinkFrame::Audio(vec![0; 3_200])).await;
            assert_eq!(accepted.recv().await, Some(3_200));
        }
        device.send(UplinkFrame::Audio(vec![0, 0])).await;
        expect_control(&mut device, VoiceEvent::TurnFailed).await;
        control(&device, DeviceEvent::ButtonUp).await;
        control(&device, DeviceEvent::ButtonDown).await;
        expect_control(&mut device, VoiceEvent::Recording).await;
        assert!(
            model.try_recv().is_err(),
            "failed recording submitted to the model"
        );
    })
    .await;
}

#[tokio::test]
async fn a_spoken_segment_advances_through_its_four_lifecycle_points() {
    let source = DeliverySource::Reply(SourceRef {
        conversation: ConversationId::default(),
        message_id: "m1".parse().unwrap(),
    });
    let mut next_segment = 1;
    let audio = SegmentAudio::new(
        &mut next_segment,
        "First reading.".into(),
        source.clone(),
        "turn",
        &stub_open_synthesis(),
    );
    assert_eq!(audio.point, DeliveryPoint::Selected);

    let (_, replies) = mpsc::unbounded_channel();
    let mut playback = Playback::new(replies, CancellationToken::new(), String::new());
    playback.first_audio_written();
    assert!(playback.facts.is_empty());
    playback.play(audio);
    assert_eq!(
        playback.facts,
        [Delivery {
            segment: 1,
            source,
            point: DeliveryPoint::Delivering,
        }]
    );
    playback.first_audio_written();
    playback.first_audio_written();
    assert_eq!(playback.facts[0].point, DeliveryPoint::FirstAudioWritten);
    assert!(playback.acknowledge(1).is_none());
    assert_eq!(playback.facts[0].point, DeliveryPoint::FirstAudioWritten);
    assert_eq!(playback.streaming_segment(), Some(1));
    playback.end_segment();
    assert!(matches!(playback.acknowledge(1), Some((_, None))));
    assert_eq!(playback.facts[0].point, DeliveryPoint::Acknowledged);
    assert!(playback.acknowledge(1).is_none());
}

#[tokio::test]
async fn a_report_is_claimed_and_names_its_result_only_when_it_starts() {
    let directory = tempfile::tempdir().unwrap();
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let conversation = ConversationId::default();
    let results = agent.result_delivery(conversation.clone(), ConnectionId(uuid::Uuid::nil()));
    let id = BackgroundResultId::SubagentReport(SubagentReportId("subagent-7".into()));
    // The queued Report remembers that its history was saved, even though that
    // entry is now absent from Message History.
    let report = ResultSegment::for_test(id.clone(), "The reading is 12.");
    results.offer_for_test(&report);
    let pending = results.next_idle().expect("pending Report is eligible");
    assert_eq!(pending.id, id);

    let cancel = CancellationToken::new();
    let replies = agent
        .announce_background_result(&results, pending, cancel.clone())
        .await
        .unwrap();
    let mut playback = Playback::new(replies, cancel, String::new());
    let Work::PlayReport(segment) = playback.next(&results).await else {
        panic!("expected playback work for the pending Report");
    };
    assert_eq!(segment.id, id);
    assert!(playback.facts.is_empty());
    assert_eq!(results.next_idle().unwrap().id, id);
    assert!(
        agent.history(&conversation).await.unwrap().is_empty(),
        "announcing a previously saved Report must not recreate absent history"
    );

    let claimed = results.take_for_segment(&segment.id).expect("claim Report");
    assert!(results.next_idle().is_none());
    let mut next_segment = 1;
    let mut audio = SegmentAudio::new(
        &mut next_segment,
        segment.text,
        DeliverySource::Result(claimed),
        "turn",
        &stub_open_synthesis(),
    );
    audio.end_input();
    playback.play(audio);
    assert_eq!(
        playback.facts,
        [Delivery {
            segment: 1,
            source: DeliverySource::Result(id),
            point: DeliveryPoint::Delivering,
        }]
    );
}

#[tokio::test]
async fn interrupting_before_the_first_audio_frame_keeps_the_whole_segment_unconfirmed() {
    assert_interrupted_delivery(InterruptAfter::Text).await;
}

#[tokio::test]
async fn interrupting_after_the_first_audio_frame_before_segment_end_keeps_the_whole_segment_unconfirmed()
 {
    assert_interrupted_delivery(InterruptAfter::FirstAudio).await;
}

#[tokio::test]
async fn interrupting_after_segment_end_before_a_valid_acknowledgment_keeps_the_whole_segment_unconfirmed()
 {
    assert_interrupted_delivery(InterruptAfter::SegmentEnd).await;
}

#[derive(Clone, Copy)]
enum InterruptAfter {
    Text,
    FirstAudio,
    SegmentEnd,
}

async fn assert_interrupted_delivery(after: InterruptAfter) {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), requests);
    let text_arrived = Arc::new(Notify::new());
    let synthesis: OpenSynthesis = {
        let text_arrived = text_arrived.clone();
        Arc::new(move |context| {
            let text_arrived = text_arrived.clone();
            SynthesisSession::spawn(move |mut input, output| async move {
                assert!(matches!(input.recv().await, Some(SynthesisInput::Text(_))));
                if context.segment != 1 {
                    // The follow-up segment finishes normally so the test can close the turn.
                    output.send(Ok(reading_frame())).await.unwrap();
                    while let Some(SynthesisInput::Text(_)) = input.recv().await {}
                    return Ok(());
                }
                text_arrived.notify_one();
                match after {
                    InterruptAfter::Text => pending().await,
                    InterruptAfter::FirstAudio => {
                        output.send(Ok(reading_frame())).await.unwrap();
                        pending().await
                    }
                    InterruptAfter::SegmentEnd => {
                        output.send(Ok(reading_frame())).await.unwrap();
                        while let Some(SynthesisInput::Text(_)) = input.recv().await {}
                        Ok(())
                    }
                }
            })
        })
    };

    with_session(&agent, &reading_transcription(), &synthesis, async |mut device| {
        control(&device, DeviceEvent::ButtonDown).await;
        expect_control(&mut device, VoiceEvent::Recording).await;
        submit_recording(&device).await;
        model.recv().await.expect("initial foreground request");
        match after {
            InterruptAfter::Text => text_arrived.notified().await,
            InterruptAfter::FirstAudio => expect_audio(&mut device, 1, reading_frame()).await,
            InterruptAfter::SegmentEnd => {
                expect_audio(&mut device, 1, reading_frame()).await;
                expect_control(&mut device, VoiceEvent::SegmentEnd { segment: 1 }).await;
            }
        }

        interrupt_recording(&mut device, 1).await;
        submit_recording(&device).await;
        let request = model.recv().await.expect("follow-up foreground request");
        let prompt = request["messages"].to_string();
        // The reply source is the first turn's saved user message; its exact
        // message ID depends on the conversation log.
        assert!(
            prompt.contains(
                "Segment 1: playback unconfirmed; the whole segment is unconfirmed and the device may have heard part of it (source: reply to m"
            ),
            "{prompt}"
        );
        assert_eq!(prompt.matches("Segment 1: playback").count(), 1, "{prompt}");

        // Close the follow-up turn so the session ends without an in-flight write.
        expect_audio(&mut device, 2, reading_frame()).await;
        expect_control(&mut device, VoiceEvent::SegmentEnd { segment: 2 }).await;
        control(&device, DeviceEvent::PlaybackAck { segment: 2 }).await;
        expect_control(&mut device, VoiceEvent::PlaybackConfirmed { segment: 2 }).await;
    })
    .await;
}

#[tokio::test]
async fn late_and_duplicate_acknowledgments_are_ignored_and_confirm_nothing() {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let agent = test_agent(directory.path(), requests);
    let finish_first = Arc::new(Notify::new());
    let synthesis: OpenSynthesis = {
        let finish_first = finish_first.clone();
        Arc::new(move |context| {
            let finish_first = finish_first.clone();
            SynthesisSession::spawn(move |mut input, output| async move {
                assert!(matches!(input.recv().await, Some(SynthesisInput::Text(_))));
                output.send(Ok(reading_frame())).await.unwrap();
                if context.segment == 1 {
                    finish_first.notified().await;
                }
                while let Some(SynthesisInput::Text(_)) = input.recv().await {}
                Ok(())
            })
        })
    };

    with_session(
        &agent,
        &reading_transcription(),
        &synthesis,
        async |mut device| {
            control(&device, DeviceEvent::ButtonDown).await;
            expect_control(&mut device, VoiceEvent::Recording).await;
            submit_recording(&device).await;
            model.recv().await.expect("initial foreground request");
            expect_audio(&mut device, 1, reading_frame()).await;
            expect_ignored_ack(&mut device, 1).await;
            expect_ignored_ack(&mut device, 99).await;
            finish_first.notify_one();
            expect_control(&mut device, VoiceEvent::SegmentEnd { segment: 1 }).await;
            control(&device, DeviceEvent::PlaybackAck { segment: 1 }).await;
            expect_control(&mut device, VoiceEvent::PlaybackConfirmed { segment: 1 }).await;
            expect_ignored_ack(&mut device, 1).await;

            control(&device, DeviceEvent::ButtonDown).await;
            let event = device.recv().await;
            // Recording may interrupt the turn after its last segment is already confirmed.
            if event
                == Some(DownlinkFrame::Control(VoiceEvent::Interrupted {
                    unconfirmed: vec![],
                }))
            {
                expect_control(&mut device, VoiceEvent::Recording).await;
            } else {
                assert_eq!(event, Some(DownlinkFrame::Control(VoiceEvent::Recording)));
            }
            submit_recording(&device).await;
            let request = model.recv().await.expect("second foreground request");
            let prompt = request["messages"].to_string();
            assert!(prompt.contains("Segment 1: playback confirmed (source: reply to m"));
            assert_eq!(prompt.matches("playback confirmed").count(), 1);

            expect_audio(&mut device, 2, reading_frame()).await;
            expect_control(&mut device, VoiceEvent::SegmentEnd { segment: 2 }).await;
            expect_ignored_ack(&mut device, 1).await;
            interrupt_recording(&mut device, 2).await;
            submit_recording(&device).await;
            let request = model.recv().await.expect("third foreground request");
            let prompt = request["messages"].to_string();
            assert!(prompt.contains("Segment 2: playback unconfirmed"));
            assert_eq!(prompt.matches("playback confirmed").count(), 0);

            // Close the last turn so the session ends without an in-flight write.
            expect_audio(&mut device, 3, reading_frame()).await;
            expect_control(&mut device, VoiceEvent::SegmentEnd { segment: 3 }).await;
            control(&device, DeviceEvent::PlaybackAck { segment: 3 }).await;
            expect_control(&mut device, VoiceEvent::PlaybackConfirmed { segment: 3 }).await;
        },
    )
    .await;
}

async fn expect_ignored_ack(device: &mut MemoryDevice, segment: u64) {
    control(device, DeviceEvent::PlaybackAck { segment }).await;
    expect_control(device, VoiceEvent::PlaybackAckIgnored { segment }).await;
}

async fn interrupt_recording(device: &mut MemoryDevice, segment: u64) {
    control(device, DeviceEvent::ButtonDown).await;
    expect_control(
        device,
        VoiceEvent::Interrupted {
            unconfirmed: vec![segment],
        },
    )
    .await;
    expect_control(device, VoiceEvent::Recording).await;
}

async fn submit_recording(device: &MemoryDevice) {
    device.send(UplinkFrame::Audio(vec![0x34, 0x12])).await;
    control(device, DeviceEvent::ButtonUp).await;
}

fn reading_frame() -> Vec<i16> {
    vec![-123; protocol::SAMPLES_PER_FRAME]
}

fn reading_transcription() -> Transcribe {
    Arc::new(|mut audio| {
        Box::pin(async move {
            assert_eq!(audio.recv().await, Some(vec![0x34, 0x12]));
            assert_eq!(audio.recv().await, None);
            Ok("What is the station reading?".into())
        })
    })
}

fn stub_open_synthesis() -> OpenSynthesis {
    Arc::new(|_| SynthesisSession::spawn(|_, _| pending()))
}

async fn with_session(
    agent: &Agent,
    transcribe: &Transcribe,
    synthesis: &OpenSynthesis,
    exercise: impl AsyncFnOnce(MemoryDevice),
) {
    let (transport, device) = pair(2, 1);
    let conversation = ConversationId::default();
    let mut next_segment = 1;
    let run = session(
        transport,
        agent,
        &conversation,
        transcribe,
        synthesis,
        &mut next_segment,
    );
    let (result, ()) = time::timeout(Duration::from_secs(5), async {
        tokio::join!(run, exercise(device))
    })
    .await
    .expect("the Voice turn should finish within the test timeout");
    result.unwrap();
}

async fn control(device: &MemoryDevice, event: DeviceEvent) {
    device.send(UplinkFrame::Control(event)).await;
}

async fn expect_control(device: &mut MemoryDevice, event: VoiceEvent) {
    assert_eq!(device.recv().await, Some(DownlinkFrame::Control(event)));
}

async fn expect_audio(device: &mut MemoryDevice, segment: u64, samples: Vec<i16>) {
    assert_eq!(
        device.recv().await,
        Some(DownlinkFrame::Audio(DownlinkAudio { segment, samples }))
    );
}

fn no_synthesis() -> OpenSynthesis {
    Arc::new(|_| panic!("no voice turn was submitted"))
}

fn test_agent(directory: &Path, requests: mpsc::UnboundedSender<Value>) -> Agent {
    test_agent_with_model(
        directory,
        ModelHttp {
            requests,
            tool_boundary: false,
        },
    )
}

fn test_agent_with_model(directory: &Path, model: ModelHttp) -> Agent {
    let client = OpenAIConfig::new("fixture").connect(model);
    let model = client.chat("fixture").erase();
    Agent::start(
        AgentBuilder::new(model.clone()).build(),
        model,
        client.embedding("fixture", None).erase(),
        directory,
        None,
    )
    .unwrap()
}

struct ModelHttp {
    requests: mpsc::UnboundedSender<Value>,
    tool_boundary: bool,
}

impl HttpClientExt for ModelHttp {
    fn send(
        &self,
        _: Request<Bytes>,
    ) -> impl Future<Output = http_client::Result<Response<LazyBody>>> + Send + 'static {
        ready(Err(http_client::Error::permanent(
            "unexpected unary model request",
        )))
    }

    fn send_multipart(
        &self,
        _: Request<MultipartForm>,
    ) -> impl Future<Output = http_client::Result<Response<LazyBody>>> + Send + 'static {
        ready(Err(http_client::Error::permanent(
            "unexpected multipart model request",
        )))
    }

    async fn send_streaming(
        &self,
        request: Request<Bytes>,
    ) -> http_client::Result<StreamingResponse> {
        let request: Value = serde_json::from_slice(request.body()).unwrap();
        let after_tool = request["messages"]
            .as_array()
            .and_then(|messages| messages.last())
            .is_some_and(|message| message["role"] == "tool");
        let _ = self.requests.send(request);
        // A tool call, which ends the model completion, gives the ordering test
        // two Spoken segments in one turn. Newlines stay within a segment.
        let (delta, finish) = match (self.tool_boundary, after_tool) {
            (true, false) => (
                json!({"role":"assistant","content":"First reading.","tool_calls":[{
                    "index":0,"id":"fixture-list","type":"function",
                    "function":{"name":"manage_scheduled_tasks","arguments":"{\"action\":\"list\"}"}
                }]}),
                "tool_calls",
            ),
            (true, true) => (
                json!({"role":"assistant","content":"Second reading."}),
                "stop",
            ),
            (false, _) => (
                json!({"role":"assistant","content":"First reading.\nSecond reading.\n"}),
                "stop",
            ),
        };
        let chunk = |delta: Value, finish: Option<&str>| {
            format!(
                "data: {}\n\n",
                json!({
                    "id":"fixture","model":"fixture","created":1,"object":"chat.completion.chunk",
                    "choices":[{"index":0,"delta":delta,"finish_reason":finish}]
                })
            )
        };
        let body = format!(
            "{}{}data: [DONE]\n\n",
            chunk(delta, None),
            chunk(json!({}), Some(finish))
        );
        let stream: http_client::BoxedStream = Box::pin(stream::iter([Ok(Bytes::from(body))]));
        Ok(Response::builder()
            .header("content-type", "text/event-stream")
            .body(stream)?)
    }
}

#[tokio::test]
async fn memory_transport_backpressures_both_directions_and_preserves_a_canceled_send() {
    use futures::FutureExt;

    use super::transport::DeviceTransport;

    let (mut transport, mut device) = pair(1, 1);
    control(&device, DeviceEvent::ButtonDown).await;
    assert!(
        control(&device, DeviceEvent::ButtonUp)
            .now_or_never()
            .is_none()
    );
    assert_eq!(
        transport.recv().await.unwrap(),
        Some(UplinkFrame::Control(DeviceEvent::ButtonDown))
    );
    assert!(transport.recv().now_or_never().is_none());
    control(&device, DeviceEvent::ButtonUp).await;
    assert_eq!(
        transport.recv().await.unwrap(),
        Some(UplinkFrame::Control(DeviceEvent::ButtonUp))
    );

    transport
        .send(&mut Some(DownlinkFrame::Control(VoiceEvent::Recording)))
        .await
        .unwrap();
    let mut next = Some(DownlinkFrame::Control(VoiceEvent::TurnFailed));
    assert!(transport.send(&mut next).now_or_never().is_none());
    assert_eq!(next, Some(DownlinkFrame::Control(VoiceEvent::TurnFailed)));

    device.pause_writes();
    expect_control(&mut device, VoiceEvent::Recording).await;
    assert!(transport.send(&mut next).now_or_never().is_none());
    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
    device.resume_writes();
    transport.send(&mut next).await.unwrap();
    assert_eq!(next, None);
    expect_control(&mut device, VoiceEvent::TurnFailed).await;
    transport.close().await.unwrap();
    assert_eq!(device.recv().await, None);
}
