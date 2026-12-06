use protocol::voice::PlayoutCursor;

use super::*;
use crate::voice_server::{AlignmentBoundary, AlignmentKind, memory_transport::MemoryTransport};

const PROACTIVE: TurnEpoch = TurnEpoch::FIRST_PROACTIVE;
const ID: BackgroundResultId = BackgroundResultId::ScheduledExecution(17);
const SPEECH: &str = "The reading is 12.";

#[tokio::test]
async fn synthesis_failures_before_and_after_pcm_retry_only_on_an_idle_floor() {
    for after_pcm in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let (agent, _) = offer(directory.path(), mpsc::unbounded_channel().0);
        let fail = Arc::new(Notify::new());
        let synthesis: OpenSynthesis = {
            let fail = fail.clone();
            Arc::new(move |context| {
                let fail = fail.clone();
                SynthesisSession::spawn(move |mut input, output| async move {
                    assert!(
                        matches!(input.recv().await, Some(SynthesisInput::Text(text)) if text == SPEECH)
                    );
                    if context.segment == 1 {
                        if after_pcm {
                            output.send(Ok(reading_frame())).await.unwrap();
                            fail.notified().await;
                        }
                        return Err(SynthesisError::new(
                            SynthesisErrorKind::Stall,
                            "fixture synthesis failure",
                        ));
                    }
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
                expect_control(&mut device, proactive(PROACTIVE)).await;
                if after_pcm {
                    expect_audio(&mut device, PROACTIVE, 1, reading_frame()).await;
                    fail.notify_one();
                }
                expect_control(&mut device, VoiceEvent::TurnFailed { epoch: PROACTIVE }).await;

                time::pause();
                control(&device, acquire(USER)).await;
                expect_control(&mut device, started(USER)).await;
                time::advance(Duration::from_secs(1)).await;
                assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
                control(&device, DeviceEvent::CancelFloor { epoch: USER }).await;
                expect_control(&mut device, VoiceEvent::TurnEnded { epoch: USER }).await;
                time::resume();

                assert_eq!(
                    agent
                        .history(&ConversationId::default())
                        .await
                        .unwrap()
                        .len(),
                    1
                );
                finish_retry(&mut device, PROACTIVE.next().unwrap(), 2).await;
            },
        )
        .await;
        wait_for_history(&agent, SPEECH).await;
    }
}

#[tokio::test]
async fn ack_timeout_wakes_a_delayed_retry_and_late_events_cannot_settle_it() {
    let directory = tempfile::tempdir().unwrap();
    let (agent, _) = offer(directory.path(), mpsc::unbounded_channel().0);
    let retry = PROACTIVE.next().unwrap();
    with_session(
        &agent,
        &reading_transcription(),
        &reading_synthesis(),
        async |mut device| {
            expect_control(&mut device, proactive(PROACTIVE)).await;
            expect_audio(&mut device, PROACTIVE, 1, reading_frame()).await;
            expect_control(
                &mut device,
                VoiceEvent::SegmentEnd {
                    epoch: PROACTIVE,
                    segment: 1,
                },
            )
            .await;

            time::pause();
            expect_control(&mut device, VoiceEvent::TurnFailed { epoch: PROACTIVE }).await;
            send_ack(&device, PROACTIVE, 1).await;
            control(&device, acquire_with_cursor(USER, 1, 80)).await;
            expect_control(&mut device, started(USER)).await;
            control(&device, DeviceEvent::CancelFloor { epoch: USER }).await;
            expect_control(&mut device, VoiceEvent::TurnEnded { epoch: USER }).await;
            time::advance(Duration::from_millis(100)).await;
            assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
            // No further completions or uplink events are needed to wake the idle session.
            expect_control(&mut device, proactive(retry)).await;
            time::resume();

            assert_eq!(
                agent
                    .history(&ConversationId::default())
                    .await
                    .unwrap()
                    .len(),
                1
            );
            expect_audio(&mut device, retry, 2, reading_frame()).await;
            expect_control(
                &mut device,
                VoiceEvent::SegmentEnd {
                    epoch: retry,
                    segment: 2,
                },
            )
            .await;
            send_ack(&device, PROACTIVE, 1).await;
            send_ack(&device, retry, 2).await;
            expect_control(&mut device, VoiceEvent::TurnEnded { epoch: retry }).await;
        },
    )
    .await;
    wait_for_history(&agent, SPEECH).await;
}

#[tokio::test]
async fn an_unacknowledged_disconnect_retries_on_the_replacement() {
    let directory = tempfile::tempdir().unwrap();
    let (agent, _) = offer(directory.path(), mpsc::unbounded_channel().0);
    with_session(
        &agent,
        &reading_transcription(),
        &reading_synthesis(),
        async |mut device| {
            expect_control(&mut device, proactive(PROACTIVE)).await;
            expect_audio(&mut device, PROACTIVE, 1, reading_frame()).await;
        },
    )
    .await;
    assert_eq!(
        agent
            .history(&ConversationId::default())
            .await
            .unwrap()
            .len(),
        1
    );
    with_session(
        &agent,
        &reading_transcription(),
        &reading_synthesis(),
        async |mut device| {
            finish_retry(&mut device, PROACTIVE, 1).await;
        },
    )
    .await;
    wait_for_history(&agent, SPEECH).await;
}

#[tokio::test]
async fn an_ack_settles_before_a_later_transport_failure() {
    let directory = tempfile::tempdir().unwrap();
    let (agent, _) = offer(directory.path(), mpsc::unbounded_channel().0);
    let (transport, mut device) = pair(2, 1);
    let transport = FailAfterAck {
        inner: transport,
        ack_received: false,
    };
    let conversation = ConversationId::default();
    let transcribe = reading_transcription();
    let synthesis = reading_synthesis();
    let run = session(transport, &agent, &conversation, &transcribe, &synthesis);
    let exercise = async {
        expect_control(&mut device, proactive(PROACTIVE)).await;
        expect_audio(&mut device, PROACTIVE, 1, reading_frame()).await;
        expect_control(
            &mut device,
            VoiceEvent::SegmentEnd {
                epoch: PROACTIVE,
                segment: 1,
            },
        )
        .await;
        send_ack(&device, PROACTIVE, 1).await;
    };
    let (result, ()) = time::timeout(Duration::from_secs(5), async {
        tokio::join!(run, exercise)
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap_err().to_string(), "device read idle timeout");
    wait_for_history(&agent, SPEECH).await;
    let live = agent.result_delivery(conversation, ConnectionId(uuid::Uuid::new_v4()));
    assert!(live.next_idle().is_none());
}

#[tokio::test]
async fn an_ack_already_read_before_the_deadline_survives_a_late_session_wake() {
    for buffered in [true, false] {
        let directory = tempfile::tempdir().unwrap();
        let (agent, _) = offer(directory.path(), mpsc::unbounded_channel().0);
        let (transport, mut device) = pair(16, 16);
        let transport = DeadlineWake {
            inner: transport,
            buffered,
            read_ack: None,
        };
        let conversation = ConversationId::default();
        let transcribe = reading_transcription();
        let synthesis = reading_synthesis();
        let run = session(transport, &agent, &conversation, &transcribe, &synthesis);
        let exercise = async {
            expect_control(&mut device, proactive(PROACTIVE)).await;
            expect_audio(&mut device, PROACTIVE, 1, reading_frame()).await;
            expect_control(
                &mut device,
                VoiceEvent::SegmentEnd {
                    epoch: PROACTIVE,
                    segment: 1,
                },
            )
            .await;
            time::pause();
            if !buffered {
                control(&device, DeviceEvent::CancelFloor { epoch: USER }).await;
            }
            send_ack(&device, PROACTIVE, 1).await;
            let terminal = if buffered {
                VoiceEvent::TurnEnded { epoch: PROACTIVE }
            } else {
                VoiceEvent::TurnFailed { epoch: PROACTIVE }
            };
            expect_control(&mut device, terminal).await;
            time::resume();
            if buffered {
                wait_for_history(&agent, SPEECH).await;
            } else {
                assert_eq!(agent.history(&conversation).await.unwrap().len(), 1);
            }
            drop(device);
        };
        let (result, ()) = time::timeout(Duration::from_secs(5), async {
            tokio::join!(run, exercise)
        })
        .await
        .unwrap();
        result.unwrap();
    }
}

struct DeadlineWake {
    inner: MemoryTransport,
    buffered: bool,
    read_ack: Option<(DeviceEvent, time::Instant)>,
}

impl DeviceTransport for DeadlineWake {
    fn correlation_id(&self) -> uuid::Uuid {
        self.inner.correlation_id()
    }

    async fn recv(&mut self) -> Result<Option<UplinkEvent>, TransportError> {
        let event = self.inner.recv().await?;
        match event {
            Some(UplinkEvent::Frame(UplinkFrame::Control(
                ack @ DeviceEvent::PlaybackAck { .. },
            ))) if self.buffered => {
                self.read_ack = Some((ack, time::Instant::now()));
            }
            Some(UplinkEvent::Frame(UplinkFrame::Control(DeviceEvent::CancelFloor {
                epoch: USER,
            }))) if !self.buffered => {}
            event => return Ok(event),
        }
        // Jump the clock before returning the write completion, in the same poll that read
        // the uplink. Tokio advances time on the first poll, then yields to wake its timers.
        let _ = time::advance(Duration::from_millis(2100)).now_or_never();
        Ok(Some(UplinkEvent::Writable))
    }

    fn take_buffered_ack(&mut self) -> Option<(DeviceEvent, time::Instant)> {
        self.read_ack.take()
    }

    fn write(&mut self, frame: DownlinkFrame) -> Result<(), TransportError> {
        self.inner.write(frame)
    }

    fn playback_room(&self) -> bool {
        self.inner.playback_room()
    }

    fn discard_queued_playback(&mut self, epoch: TurnEpoch) {
        self.inner.discard_queued_playback(epoch);
    }

    async fn close(self) -> Result<(), TransportError> {
        self.inner.close().await
    }
}

struct FailAfterAck {
    inner: MemoryTransport,
    ack_received: bool,
}

impl DeviceTransport for FailAfterAck {
    fn correlation_id(&self) -> uuid::Uuid {
        self.inner.correlation_id()
    }

    async fn recv(&mut self) -> Result<Option<UplinkEvent>, TransportError> {
        if self.ack_received {
            return Err(TransportError::ReadIdle);
        }
        let event = self.inner.recv().await?;
        self.ack_received = matches!(
            event,
            Some(UplinkEvent::Frame(UplinkFrame::Control(
                DeviceEvent::PlaybackAck { .. }
            )))
        );
        Ok(event)
    }

    fn write(&mut self, frame: DownlinkFrame) -> Result<(), TransportError> {
        self.inner.write(frame)
    }

    fn playback_room(&self) -> bool {
        self.inner.playback_room()
    }

    fn discard_queued_playback(&mut self, epoch: TurnEpoch) {
        self.inner.discard_queued_playback(epoch);
    }

    async fn close(self) -> Result<(), TransportError> {
        self.inner.close().await
    }
}

#[tokio::test]
async fn a_zero_cursor_retries_but_positive_progress_without_words_consumes() {
    for played_samples in [0, 1] {
        let directory = tempfile::tempdir().unwrap();
        let (agent, origin) = offer(directory.path(), mpsc::unbounded_channel().0);
        let synthesis: OpenSynthesis = Arc::new(|context| {
            SynthesisSession::spawn(move |mut input, output| async move {
                while let Some(SynthesisInput::Text(_)) = input.recv().await {}
                output.send(Ok(reading_frame())).await.unwrap();
                if context.segment == 1 {
                    pending().await
                } else {
                    Ok(())
                }
            })
        });
        with_session(
            &agent,
            &reading_transcription(),
            &synthesis,
            async |mut device| {
                expect_control(&mut device, proactive(PROACTIVE)).await;
                expect_audio(&mut device, PROACTIVE, 1, reading_frame()).await;
                control(&device, acquire_with_cursor(USER, 1, played_samples)).await;
                expect_control(&mut device, VoiceEvent::TurnEnded { epoch: PROACTIVE }).await;
                expect_control(&mut device, started(USER)).await;
                send_ack(&device, PROACTIVE, 1).await;
                interrupt_recording(&mut device, USER, NEXT_USER).await;
                control(&device, DeviceEvent::CancelFloor { epoch: NEXT_USER }).await;
                expect_control(&mut device, VoiceEvent::TurnEnded { epoch: NEXT_USER }).await;
                assert_eq!(
                    agent
                        .history(&ConversationId::default())
                        .await
                        .unwrap()
                        .len(),
                    1
                );
                if played_samples == 0 {
                    finish_retry(&mut device, PROACTIVE.next().unwrap(), 2).await;
                } else {
                    agent.offer_result_for_test(origin, ID, SPEECH);
                    time::pause();
                    time::advance(Duration::from_secs(1)).await;
                    assert_eq!(device.try_recv(), Err(mpsc::error::TryRecvError::Empty));
                    time::resume();
                }
            },
        )
        .await;
    }
}

#[tokio::test]
async fn acknowledged_background_text_retries_writeback_across_reconnect() {
    assert_writeback_retries(false, SPEECH).await;
}

#[tokio::test]
async fn an_aligned_cursor_survives_later_synthesis_failure_and_retries_writeback_across_reconnect()
{
    assert_writeback_retries(true, "The reading…").await;
}

async fn assert_writeback_retries(partial: bool, expected: &str) {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let (agent, origin) = offer(directory.path(), requests);
    let lock = directory.path().join("voice-sessions/.rig-memory.lock");
    let fail = Arc::new(Notify::new());
    let synthesis: OpenSynthesis = {
        let fail = fail.clone();
        Arc::new(move |_| {
            let fail = fail.clone();
            SynthesisSession::spawn(move |mut input, output| async move {
                while let Some(SynthesisInput::Text(_)) = input.recv().await {}
                output
                    .send_alignment(AlignmentBoundary {
                        kind: AlignmentKind::Word,
                        text_end: "The reading".len(),
                        sample_end: 80,
                    })
                    .await
                    .unwrap();
                output.send(Ok(reading_frame())).await.unwrap();
                if partial {
                    fail.notified().await;
                    return Err(SynthesisError::new(
                        SynthesisErrorKind::Stall,
                        "fixture synthesis failure",
                    ));
                }
                Ok(())
            })
        })
    };
    with_session(
        &agent,
        &reading_transcription(),
        &synthesis,
        async |mut device| {
            expect_control(&mut device, proactive(PROACTIVE)).await;
            expect_audio(&mut device, PROACTIVE, 1, reading_frame()).await;
            fs::remove_file(&lock).unwrap();
            fs::create_dir(&lock).unwrap();
            if partial {
                control(&device, acquire_with_cursor(USER, 1, 80)).await;
                fail.notify_one();
                expect_control(&mut device, VoiceEvent::TurnEnded { epoch: PROACTIVE }).await;
                expect_control(&mut device, started(USER)).await;
                send_ack(&device, PROACTIVE, 1).await;
                interrupt_recording(&mut device, USER, NEXT_USER).await;
                control(&device, DeviceEvent::CancelFloor { epoch: NEXT_USER }).await;
                expect_control(&mut device, VoiceEvent::TurnEnded { epoch: NEXT_USER }).await;
            } else {
                expect_control(
                    &mut device,
                    VoiceEvent::SegmentEnd {
                        epoch: PROACTIVE,
                        segment: 1,
                    },
                )
                .await;
                send_ack(&device, PROACTIVE, 1).await;
                send_ack(&device, PROACTIVE, 1).await;
                expect_control(&mut device, VoiceEvent::TurnEnded { epoch: PROACTIVE }).await;
            }
        },
    )
    .await;
    assert_eq!(agent.history(&origin.conversation).await.unwrap().len(), 1);
    agent.offer_result_for_test(origin.clone(), ID, SPEECH);

    with_session(
        &agent,
        &reading_transcription(),
        &no_synthesis(),
        async |mut device| {
            assert!(
                time::timeout(Duration::from_millis(550), device.recv())
                    .await
                    .is_err(),
                "the replacement cannot replay a result pending writeback"
            );
            control(&device, acquire(USER)).await;
            expect_control(&mut device, started(USER)).await;
            submit_recording(&device, USER).await;
            expect_control(&mut device, VoiceEvent::TurnFailed { epoch: USER }).await;
            assert!(
                model.try_recv().is_err(),
                "the pending settlement still gates the model"
            );
            assert_eq!(agent.history(&origin.conversation).await.unwrap().len(), 1);

            fs::remove_dir(&lock).unwrap();
            wait_for_history(&agent, expected).await;
            agent.offer_result_for_test(origin, ID, SPEECH);
            assert!(
                time::timeout(Duration::from_millis(30), device.recv())
                    .await
                    .is_err()
            );
        },
    )
    .await;
    wait_for_history(&agent, expected).await;
}

#[tokio::test]
async fn a_second_agent_reads_confirmed_playback_before_calling_the_model() {
    let directory = tempfile::tempdir().unwrap();
    let (first, origin) = offer(directory.path(), mpsc::unbounded_channel().0);
    let (requests, mut model) = mpsc::unbounded_channel();
    let alias = directory.path().join("alias");
    fs::create_dir(&alias).unwrap();
    let second = test_agent(&alias.join(".."), requests);
    let lock = directory.path().join("voice-sessions/.rig-memory.lock");
    let delivery = first.result_delivery(
        origin.conversation.clone(),
        ConnectionId(uuid::Uuid::new_v4()),
    );
    let (text, lease) = claim_idle_result(&first, &delivery).await;
    fs::remove_file(&lock).unwrap();
    fs::create_dir(&lock).unwrap();
    assert_eq!(lease.accept(Some(text)), Some(ID));
    delivery.close();

    let mut replies = second
        .ask(SpokenTurn::new(
            origin.conversation,
            "What was the reading?",
            CancellationToken::new(),
        ))
        .await
        .unwrap();
    assert!(
        time::timeout(Duration::from_millis(150), replies.recv())
            .await
            .is_err()
    );
    assert!(model.try_recv().is_err());
    fs::remove_dir(&lock).unwrap();

    let request = time::timeout(Duration::from_secs(2), model.recv())
        .await
        .unwrap()
        .unwrap();
    assert!(request["messages"].to_string().contains(SPEECH));
    let history = first.history(&ConversationId::default()).await.unwrap();
    assert_eq!(history[1].message, RigMessage::assistant(SPEECH));
    assert_eq!(
        history[2].message,
        RigMessage::user("What was the reading?")
    );
}

#[tokio::test]
async fn a_deleted_origin_retires_a_pending_result_without_restoring_its_history() {
    let directory = tempfile::tempdir().unwrap();
    let (requests, mut model) = mpsc::unbounded_channel();
    let (agent, origin) = offer(directory.path(), requests);
    let lock = directory.path().join("voice-sessions/.rig-memory.lock");
    let delivery = agent.result_delivery(
        origin.conversation.clone(),
        ConnectionId(uuid::Uuid::new_v4()),
    );
    let (text, lease) = claim_idle_result(&agent, &delivery).await;
    fs::remove_file(&lock).unwrap();
    fs::create_dir(&lock).unwrap();
    assert_eq!(lease.accept(Some(text)), Some(ID));
    delivery.close();

    time::timeout(Duration::from_secs(2), async {
        loop {
            let error = agent
                .delete_message(&origin)
                .await
                .expect_err("storage is unavailable");
            if !error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::WouldBlock)
            {
                break;
            }
            time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    assert!(
        agent.history(&origin.conversation).await.is_err(),
        "deletion fences visibility"
    );
    fs::remove_dir(&lock).unwrap();
    time::timeout(Duration::from_secs(2), async {
        loop {
            match agent.delete_message(&origin).await {
                Ok(deleted) => {
                    assert!(deleted);
                    break;
                }
                Err(error)
                    if error
                        .downcast_ref::<std::io::Error>()
                        .is_some_and(|error| error.kind() == std::io::ErrorKind::WouldBlock) =>
                {
                    time::sleep(Duration::from_millis(5)).await
                }
                Err(error) => panic!("deletion recovery failed: {error}"),
            }
        }
    })
    .await
    .unwrap();
    agent.offer_result_for_test(origin.clone(), ID, SPEECH);

    with_session(
        &agent,
        &reading_transcription(),
        &stub_open_synthesis(),
        async |mut device| {
            control(&device, acquire(USER)).await;
            expect_control(&mut device, started(USER)).await;
            submit_recording(&device, USER).await;
            let request = model
                .recv()
                .await
                .expect("the deleted settlement no longer gates the model");
            assert!(!request["messages"].to_string().contains(SPEECH));
            let history = agent.history(&origin.conversation).await.unwrap();
            assert_eq!(history.len(), 1);
            assert!(history[0].background_result.is_none());
        },
    )
    .await;
}

fn offer(path: &Path, requests: mpsc::UnboundedSender<Value>) -> (Agent, SourceRef) {
    let conversation = ConversationId::default();
    let (_, history) = seed_prewarm_history(
        path,
        &conversation,
        [RigMessage::user("Check the reading.")],
    );
    let origin = SourceRef {
        conversation,
        message_id: history.entries().next().unwrap().id,
    };
    let agent = test_agent(path, requests);
    agent.offer_result_for_test(origin.clone(), ID, SPEECH);
    (agent, origin)
}

fn proactive(epoch: TurnEpoch) -> VoiceEvent {
    VoiceEvent::TurnStarted {
        epoch,
        origin: TurnOrigin::Proactive,
    }
}

fn acquire_with_cursor(epoch: TurnEpoch, segment: u64, played_samples: u64) -> DeviceEvent {
    DeviceEvent::AcquireFloor {
        epoch,
        interrupted: Some(PlayoutCursor {
            segment,
            played_samples,
        }),
    }
}

async fn finish_retry(device: &mut MemoryDevice, epoch: TurnEpoch, segment: u64) {
    expect_control(device, proactive(epoch)).await;
    expect_audio(device, epoch, segment, reading_frame()).await;
    expect_control(device, VoiceEvent::SegmentEnd { epoch, segment }).await;
    send_ack(device, epoch, segment).await;
    expect_control(device, VoiceEvent::TurnEnded { epoch }).await;
}

async fn wait_for_history(agent: &Agent, expected: &str) {
    time::timeout(Duration::from_secs(2), async {
        loop {
            let history = agent.history(&ConversationId::default()).await.unwrap();
            if history.len() > 1 {
                assert_eq!(history.len(), 2);
                assert_eq!(history[1].background_result.as_ref(), Some(&ID));
                assert_eq!(history[1].message, RigMessage::assistant(expected));
                return;
            }
            time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("confirmed background result is persisted");
}
