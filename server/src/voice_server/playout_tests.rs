use std::{
    io,
    pin::Pin,
    sync::atomic::AtomicBool,
    task::{Context, Poll},
};

use futures::task::AtomicWaker;
use protocol::voice::TurnPhase;
use rig::tool::{Tool, ToolContext};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::TcpStream,
};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use super::super::websocket_transport::WebSocketTransport;
use super::*;

#[derive(Clone, Default)]
struct HeldTool {
    entered: Arc<Notify>,
    release: Arc<Notify>,
}

impl Tool for HeldTool {
    const NAME: &'static str = "read_station";
    type Args = Value;
    type Output = String;
    type Error = io::Error;

    fn description(&self) -> String {
        "Read the current station value.".into()
    }

    fn parameters(&self) -> Value {
        json!({"type": "object", "properties": {"action": {"type": "string"}}})
    }

    async fn call(&self, _: &mut ToolContext, _: Value) -> io::Result<String> {
        self.entered.notify_one();
        self.release.notified().await;
        Ok("The station is ready.".into())
    }
}

#[tokio::test]
async fn a_held_tool_reports_working_between_streamed_segments() {
    let directory = tempfile::tempdir().unwrap();
    let held = HeldTool::default();
    let permit_tool_call = Arc::new(Notify::new());
    let client = OpenAIConfig::new("fixture").connect(ModelHttp {
        requests: mpsc::unbounded_channel().0,
        tool: Some(HeldTool::NAME),
        permit_tool_call: Some(permit_tool_call.clone()),
    });
    let model = client.chat("fixture").erase();
    let rig = AgentBuilder::new(model.clone()).build();
    rig.tool_server_handle().add_tool(held.clone());
    let agent = Agent::start(
        rig,
        model,
        client.embedding("fixture", None).erase(),
        directory.path(),
        None,
    )
    .unwrap();
    let synthesis: OpenSynthesis = Arc::new(|_| {
        SynthesisSession::spawn(|mut input, output| async move {
            let Some(SynthesisInput::Text(_)) = input.recv().await else {
                panic!("synthesis should start with a readable increment");
            };
            output.send(Ok(reading_frame())).await.unwrap();
            assert!(matches!(input.recv().await, Some(SynthesisInput::Finish)));
            Ok(())
        })
    });

    with_session(
        &agent,
        &reading_transcription(),
        &synthesis,
        async |mut device| {
            control(&device, acquire(USER)).await;
            expect_control(&mut device, started(USER)).await;
            submit_recording(&device, USER).await;
            expect_audio(&mut device, USER, 1, reading_frame()).await;
            permit_tool_call.notify_one();
            held.entered.notified().await;
            let mut ended = false;
            let mut working = false;
            for _ in 0..2 {
                match device.recv().await.expect("progress or segment end") {
                    DownlinkFrame::Control(VoiceEvent::SegmentEnd {
                        epoch: USER,
                        segment: 1,
                    }) => ended = true,
                    frame if is_working(&frame, USER) => working = true,
                    frame => panic!("unexpected frame while ACK is held: {frame:?}"),
                }
            }
            assert!(
                ended && working,
                "Working reaches the device before it releases the ACK"
            );
            assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
            send_ack(&device, USER, 1).await;
            held.release.notify_one();
            expect_audio(&mut device, USER, 2, reading_frame()).await;
            expect_control(
                &mut device,
                VoiceEvent::SegmentEnd {
                    epoch: USER,
                    segment: 2,
                },
            )
            .await;
            send_ack(&device, USER, 2).await;
            expect_control(&mut device, VoiceEvent::TurnEnded { epoch: USER }).await;
        },
    )
    .await;
}

struct WakeOnDrop(Arc<Notify>);

impl Drop for WakeOnDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

#[tokio::test]
async fn barge_in_cancels_prefetched_audio_before_the_next_user_turn() {
    let directory = tempfile::tempdir().unwrap();
    let agent = test_agent_with_model(
        directory.path(),
        ModelHttp {
            requests: mpsc::unbounded_channel().0,
            tool: Some("manage_scheduled_tasks"),
            permit_tool_call: None,
        },
    );
    let prefetched = Arc::new(Notify::new());
    let dropped = Arc::new(Notify::new());
    let synthesis: OpenSynthesis = {
        let prefetched = prefetched.clone();
        let dropped = dropped.clone();
        Arc::new(move |context| {
            let prefetched = prefetched.clone();
            let dropped = dropped.clone();
            SynthesisSession::spawn(move |mut input, output| async move {
                while let Some(SynthesisInput::Text(_)) = input.recv().await {}
                if context.segment == 2 {
                    let _probe = WakeOnDrop(dropped);
                    output.send(Ok(vec![99])).await.unwrap();
                    prefetched.notify_one();
                    pending().await
                } else {
                    output.send(Ok(reading_frame())).await.unwrap();
                    Ok(())
                }
            })
        })
    };

    with_session(
        &agent,
        &reading_transcription(),
        &synthesis,
        async |mut device| {
            control(&device, acquire(USER)).await;
            expect_control(&mut device, started(USER)).await;
            submit_recording(&device, USER).await;
            expect_audio(&mut device, USER, 1, reading_frame()).await;
            assert_eq!(
                next_playback_frame(&mut device, USER).await,
                Some(DownlinkFrame::Control(VoiceEvent::SegmentEnd {
                    epoch: USER,
                    segment: 1
                }))
            );
            prefetched.notified().await;
            assert_no_playback(&mut device, USER);
            interrupt_recording(&mut device, USER, NEXT_USER).await;
            dropped.notified().await;
            send_ack(&device, USER, 1).await;
            submit_recording(&device, NEXT_USER).await;
            expect_audio(&mut device, NEXT_USER, 3, reading_frame()).await;
        },
    )
    .await;
}

#[tokio::test]
async fn lookahead_input_failure_preserves_the_current_segment_until_its_ack() {
    let directory = tempfile::tempdir().unwrap();
    let agent = test_agent_with_model(
        directory.path(),
        ModelHttp {
            requests: mpsc::unbounded_channel().0,
            tool: Some("manage_scheduled_tasks"),
            permit_tool_call: None,
        },
    );
    let attempted = Arc::new(Notify::new());
    let synthesis: OpenSynthesis = {
        let attempted = attempted.clone();
        Arc::new(move |context| {
            if context.segment == 2 {
                let (input, receiver) = mpsc::channel(1);
                drop(receiver);
                attempted.notify_one();
                return SynthesisSession {
                    input: super::super::SynthesisText(input),
                    audio: Box::pin(futures::stream::empty()),
                };
            }
            SynthesisSession::spawn(|mut input, output| async move {
                while let Some(SynthesisInput::Text(_)) = input.recv().await {}
                output.send(Ok(reading_frame())).await.unwrap();
                Ok(())
            })
        })
    };
    with_session(
        &agent,
        &reading_transcription(),
        &synthesis,
        async |mut device| {
            control(&device, acquire(USER)).await;
            expect_control(&mut device, started(USER)).await;
            submit_recording(&device, USER).await;
            expect_audio(&mut device, USER, 1, reading_frame()).await;
            assert_eq!(
                next_playback_frame(&mut device, USER).await,
                Some(DownlinkFrame::Control(VoiceEvent::SegmentEnd {
                    epoch: USER,
                    segment: 1
                }))
            );
            attempted.notified().await;
            assert_no_playback(&mut device, USER);
            send_ack(&device, USER, 1).await;
            expect_control(&mut device, VoiceEvent::TurnFailed { epoch: USER }).await;
        },
    )
    .await;
    time::timeout(Duration::from_secs(2), async {
        loop {
            let history = agent.history(&ConversationId::default()).await.unwrap();
            if history
                .iter()
                .any(|entry| entry.message == RigMessage::assistant("First reading."))
            {
                assert!(
                    history
                        .iter()
                        .all(|entry| entry.message != RigMessage::assistant("Second reading."))
                );
                break;
            }
            time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the acknowledged first segment should be persisted");
}

#[derive(Default)]
struct WriteGate {
    paused: AtomicBool,
    blocked: Notify,
    writer: AtomicWaker,
}

struct GatedSocket(TcpStream, Arc<WriteGate>);

impl AsyncRead for GatedSocket {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for GatedSocket {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.1.writer.register(cx.waker());
        if self.1.paused.load(Ordering::Acquire) {
            self.1.blocked.notify_one();
            return Poll::Pending;
        }
        Pin::new(&mut self.0).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

type Peer = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn send_event(peer: &mut Peer, event: DeviceEvent) {
    peer.send(Message::Text(event.encode_text().unwrap().into()))
        .await
        .unwrap();
}

async fn wire_frame(peer: &mut Peer) -> DownlinkFrame {
    match peer.next().await.unwrap().unwrap() {
        Message::Text(text) => {
            DownlinkFrame::Control(VoiceEvent::decode_text(text.as_bytes()).unwrap())
        }
        Message::Binary(bytes) => DownlinkFrame::Audio(DownlinkAudio::decode(&bytes).unwrap()),
        message => panic!("unexpected downlink message {message:?}"),
    }
}

async fn wire_control(peer: &mut Peer, expected: VoiceEvent) {
    assert_eq!(wire_frame(peer).await, DownlinkFrame::Control(expected));
}

async fn wire_segment(peer: &mut Peer, epoch: TurnEpoch, segment: u64) {
    assert_eq!(
        wire_frame(peer).await,
        DownlinkFrame::Audio(DownlinkAudio {
            epoch,
            segment,
            samples: reading_frame(),
        })
    );
    wire_control(peer, VoiceEvent::SegmentEnd { epoch, segment }).await;
}

#[tokio::test]
async fn loopback_websocket_reads_barge_in_under_backpressure_and_recovers_after_ack_timeout() {
    let directory = tempfile::tempdir().unwrap();
    let agent = test_agent(directory.path(), mpsc::unbounded_channel().0);
    let (heard, mut captured) = mpsc::unbounded_channel();
    let transcribe: Transcribe = Arc::new(move |mut recording| {
        let heard = heard.clone();
        Box::pin(async move {
            while let Some(frame) = recording.recv().await {
                heard.send(frame).unwrap();
            }
            Ok("What is the station reading?".into())
        })
    });
    let synthesis: OpenSynthesis = Arc::new(|context| {
        SynthesisSession::spawn(move |mut input, output| async move {
            while let Some(SynthesisInput::Text(_)) = input.recv().await {}
            let frames = if context.epoch == Some(USER) { 3 } else { 1 };
            for _ in 0..frames {
                output.send(Ok(reading_frame())).await.unwrap();
            }
            Ok(())
        })
    });
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("ws://{}", listener.local_addr().unwrap());
    let gate = Arc::new(WriteGate::default());
    let socket_gate = gate.clone();
    let server = tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.unwrap();
        let transport = WebSocketTransport::accept(GatedSocket(tcp, socket_gate))
            .await
            .unwrap();
        session(
            transport,
            &agent,
            &ConversationId::default(),
            &transcribe,
            &synthesis,
        )
        .await
    });

    let result = time::timeout(Duration::from_secs(10), async {
        let (mut device, _) = connect_async(upgrade_request(&address)).await.unwrap();
        send_event(&mut device, acquire(USER)).await;
        wire_control(&mut device, started(USER)).await;
        gate.paused.store(true, Ordering::Release);
        device
            .send(Message::Binary(uplink(USER, &[1, 0]).into()))
            .await
            .unwrap();
        assert_eq!(captured.recv().await.unwrap(), [1, 0]);
        send_event(&mut device, DeviceEvent::CommitFloor { epoch: USER }).await;
        gate.blocked.notified().await;

        send_event(&mut device, acquire(NEXT_USER)).await;
        device
            .send(Message::Binary(uplink(NEXT_USER, &[2, 0]).into()))
            .await
            .unwrap();
        assert_eq!(
            captured.recv().await.unwrap(),
            [2, 0],
            "the write is still stalled"
        );
        gate.paused.store(false, Ordering::Release);
        gate.writer.wake();

        // Tungstenite may finish the one frame that entered the writer before the press.
        let mut frame = wire_frame(&mut device).await;
        if let DownlinkFrame::Audio(audio) = &frame {
            assert_eq!((audio.epoch, audio.segment), (USER, 1));
            frame = wire_frame(&mut device).await;
        }
        assert_eq!(
            frame,
            DownlinkFrame::Control(VoiceEvent::TurnEnded { epoch: USER })
        );
        wire_control(&mut device, started(NEXT_USER)).await;
        send_event(
            &mut device,
            DeviceEvent::PlaybackAck {
                epoch: USER,
                segment: 1,
            },
        )
        .await;
        send_event(&mut device, DeviceEvent::CommitFloor { epoch: NEXT_USER }).await;
        wire_segment(&mut device, NEXT_USER, 2).await;
        wire_control(&mut device, VoiceEvent::TurnFailed { epoch: NEXT_USER }).await;

        send_event(&mut device, acquire(THIRD_USER)).await;
        wire_control(&mut device, started(THIRD_USER)).await;
        send_event(
            &mut device,
            DeviceEvent::PlaybackAck {
                epoch: NEXT_USER,
                segment: 2,
            },
        )
        .await;
        device
            .send(Message::Binary(uplink(THIRD_USER, &[3, 0]).into()))
            .await
            .unwrap();
        assert_eq!(captured.recv().await.unwrap(), [3, 0]);
        send_event(&mut device, DeviceEvent::CommitFloor { epoch: THIRD_USER }).await;
        wire_segment(&mut device, THIRD_USER, 3).await;
        send_event(
            &mut device,
            DeviceEvent::PlaybackAck {
                epoch: THIRD_USER,
                segment: 3,
            },
        )
        .await;
        wire_control(&mut device, VoiceEvent::TurnEnded { epoch: THIRD_USER }).await;
        device.close(None).await.unwrap();
    })
    .await;
    if result.is_err() {
        server.abort();
    }
    result.expect("loopback recording stays responsive while the writer is stalled");
    time::timeout(Duration::from_secs(5), server)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
}
