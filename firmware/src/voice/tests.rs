use std::ops::Range;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use super::{Device, DownlinkMessage, MessageReassembly, Session, Uplink};
use crate::audio::PlaybackFrame;
use protocol::voice::MAX_DOWNLINK_AUDIO_BYTES;
use protocol::voice::{DeviceEvent, DownlinkAudio, TurnEpoch, TurnPhase, UplinkAudio, VoiceEvent};
use protocol::{BusinessState, SAMPLES_PER_FRAME};
use uuid::Uuid;

const WRITE_DEADLINE: Duration = Duration::from_secs(3);
const USER: TurnEpoch = TurnEpoch::FIRST_USER;
const PROACTIVE: TurnEpoch = TurnEpoch::FIRST_PROACTIVE;

fn acquire(epoch: TurnEpoch) -> Uplink {
    uplink(DeviceEvent::AcquireFloor {
        epoch,
        interrupted: None,
    })
}

fn uplink(event: DeviceEvent) -> Uplink {
    Uplink::Text(event.encode_text().unwrap())
}

fn captured(epoch: TurnEpoch, pcm: &[u8]) -> Uplink {
    Uplink::Binary(UplinkAudio { epoch, pcm }.encode().unwrap())
}

fn started(epoch: TurnEpoch) -> VoiceEvent {
    VoiceEvent::TurnStarted {
        epoch,
        origin: epoch.origin(),
    }
}

struct PausedWire {
    started: mpsc::Receiver<()>,
    resume: mpsc::Sender<()>,
    frames: mpsc::Receiver<Uplink>,
}

impl PausedWire {
    fn new() -> (Self, impl FnMut(Uplink) -> bool) {
        let (started, waiting) = mpsc::channel();
        let (resume, resumed) = mpsc::channel();
        let (sent, frames) = mpsc::channel();
        let mut first_write = Some((started, resumed));
        let send = move |uplink| {
            if let Some((started, resumed)) = first_write.take() {
                if started.send(()).is_err() || resumed.recv_timeout(WRITE_DEADLINE * 2).is_err() {
                    return false;
                }
            }
            sent.send(uplink).is_ok()
        };
        (
            Self {
                started: waiting,
                resume,
                frames,
            },
            send,
        )
    }

    fn wait_for_write(&self, device: &Device, connection: u64) {
        let started = self.started.recv_timeout(WRITE_DEADLINE);
        if started.is_err() {
            device.update(|session, mute| session.disconnect(connection, mute));
        }
        started.expect("writer took the first frame");
    }
}

fn receive(session: &mut Session, connection: u64, event: VoiceEvent) -> bool {
    receive_wire(
        session,
        connection,
        1,
        event.encode_text().unwrap().as_bytes(),
    )
}

fn receive_audio(
    session: &mut Session,
    connection: u64,
    epoch: TurnEpoch,
    segment: u64,
    samples: Vec<i16>,
) -> bool {
    let bytes = DownlinkAudio {
        epoch,
        segment,
        samples,
    }
    .encode()
    .unwrap();
    receive_wire(session, connection, 2, &bytes)
}

fn receive_wire(session: &mut Session, connection: u64, opcode: u8, bytes: &[u8]) -> bool {
    let message = MessageReassembly::default()
        .receive(opcode, true, 0, bytes.len(), bytes)
        .expect("complete downlink message");
    session.receive(connection, message, Instant::now(), || 0)
}

fn segment(session: &mut Session, connection: u64, epoch: TurnEpoch, segment: u64) {
    assert!(receive_audio(
        session,
        connection,
        epoch,
        segment,
        vec![1234; SAMPLES_PER_FRAME]
    ));
    assert!(receive(
        session,
        connection,
        VoiceEvent::SegmentEnd { epoch, segment }
    ));
}

fn drain(session: &mut Session, accepted: Range<u64>) {
    let frame = session
        .playback_frame(Instant::now(), 0, false)
        .expect("queued Spoken segment PCM");
    assert!(session.output_written(frame, accepted));
}

fn eof(session: &mut Session, completed: u64) {
    let frame = session.playback_frame(Instant::now(), completed, false);
    assert!(frame.is_none());
}

fn assert_playback_ack(session: &mut Session, connection: u64, epoch: TurnEpoch, segment: u64) {
    assert_eq!(
        session
            .begin_send(connection)
            .expect("Playback acknowledgment after FIFO drain"),
        uplink(DeviceEvent::PlaybackAck { epoch, segment })
    );
}

#[test]
fn parses_json_only_after_all_tcp_chunks_and_websocket_fragments() {
    let mut message = MessageReassembly::default();
    let first = br#"{"type":"segment_end","epoch":2,"segment":1"#;
    let last = b"23}";
    assert_eq!(message.receive(1, false, 0, first.len(), &first[..8]), None);
    assert_eq!(message.receive(1, false, 8, first.len(), &first[8..]), None);
    assert_eq!(message.receive(9, true, 0, 0, b""), None); // ping between fragments
    assert_eq!(
        message.receive(0, true, 0, last.len(), last),
        Some(DownlinkMessage::Control(VoiceEvent::SegmentEnd {
            epoch: PROACTIVE,
            segment: 123
        }))
    );
    assert_eq!(
        message.receive(2, true, 0, 9, &[0; 9]),
        Some(DownlinkMessage::MalformedAudio { identity: None })
    );
    assert_eq!(message.receive(1, true, 0, 70_000, b""), None);
    let text = br#"{"type":"turn_ended","epoch":1}"#;
    assert_eq!(
        message.receive(1, true, 0, text.len(), text),
        Some(DownlinkMessage::Control(VoiceEvent::TurnEnded {
            epoch: USER
        }))
    );
}

const SHORT_SPOKEN_SEGMENT: [u8; 20] = [
    2, 0, 0, 0, 0, 0, 0, 0, 8, 7, 6, 5, 4, 3, 2, 1, 0x85, 0xff, 0xc8, 0x01,
];

fn short_spoken_segment() -> Option<DownlinkMessage> {
    Some(DownlinkMessage::Audio(DownlinkAudio {
        epoch: PROACTIVE,
        segment: 0x0102_0304_0506_0708,
        samples: vec![-123, 456],
    }))
}

#[test]
fn binary_spoken_segment_decodes_a_short_block() {
    let mut message = MessageReassembly::default();
    assert_eq!(
        message.receive(
            2,
            true,
            0,
            SHORT_SPOKEN_SEGMENT.len(),
            &SHORT_SPOKEN_SEGMENT
        ),
        short_spoken_segment()
    );
}

#[test]
fn binary_spoken_segment_header_can_cross_callbacks_and_ping_between_fragments() {
    let mut message = MessageReassembly::default();
    let (first, last) = SHORT_SPOKEN_SEGMENT.split_at(6);
    assert_eq!(message.receive(2, false, 0, first.len(), &first[..3]), None);
    assert_eq!(message.receive(2, false, 3, first.len(), &first[3..]), None);
    assert_eq!(message.receive(9, true, 0, 1, b"?"), None);
    assert_eq!(
        message.receive(0, true, 0, last.len(), last),
        short_spoken_segment()
    );
}

#[test]
fn disconnect_discards_a_partial_binary_spoken_segment() {
    let mut message = MessageReassembly::default();
    let (first, last) = SHORT_SPOKEN_SEGMENT.split_at(6);
    assert_eq!(message.receive(2, false, 0, first.len(), first), None);
    message.reset();
    assert_eq!(message.receive(0, true, 0, last.len(), last), None);
    assert_eq!(
        message.receive(2, true, first.len(), SHORT_SPOKEN_SEGMENT.len(), last),
        None
    );
    assert_eq!(
        message.receive(
            2,
            true,
            0,
            SHORT_SPOKEN_SEGMENT.len(),
            &SHORT_SPOKEN_SEGMENT
        ),
        short_spoken_segment()
    );
}

#[test]
fn binary_reassembly_reports_complete_oversized_messages_and_discards_misaligned_offsets() {
    let mut message = MessageReassembly::default();
    let bytes = &SHORT_SPOKEN_SEGMENT;
    let oversized_payload = vec![0; MAX_DOWNLINK_AUDIO_BYTES];
    assert_eq!(message.receive(2, false, 0, bytes.len(), bytes), None);
    assert_eq!(
        message.receive(0, true, 0, oversized_payload.len(), &oversized_payload),
        Some(DownlinkMessage::MalformedAudio {
            identity: Some((PROACTIVE, Some(0x0102_0304_0506_0708)))
        })
    );
    assert_eq!(message.receive(2, false, 0, bytes.len(), bytes), None);
    assert_eq!(
        message.receive(0, true, 0, MAX_DOWNLINK_AUDIO_BYTES - bytes.len() + 1, b""),
        None
    );
    assert_eq!(message.receive(0, true, 0, 0, b""), None);
    for offset in [0, 3, 5] {
        assert_eq!(message.receive(2, true, 0, bytes.len(), &bytes[..4]), None);
        assert_eq!(
            message.receive(2, true, offset, bytes.len(), &bytes[offset..]),
            None
        );
        assert_eq!(message.receive(2, true, 4, bytes.len(), &bytes[4..]), None);
    }
    assert_eq!(
        message.receive(2, true, 0, bytes.len(), bytes),
        short_spoken_segment()
    );
}

#[test]
fn idle_playback_has_no_frame_to_write() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    session.connected(connection);
    for completed in [0, 160, 320] {
        eof(&mut session, completed);
        assert_eq!(session.playback_deadline(), None);
    }
    assert!(session.begin_send(connection).is_none());
}

#[test]
fn slow_packets_do_not_postpone_the_first_packet_open_deadline() {
    let t0 = Instant::now();
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    assert!(session.connected(connection));
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    for ms in [0, 70] {
        assert!(session.receive(
            connection,
            DownlinkMessage::Audio(DownlinkAudio {
                epoch: PROACTIVE,
                segment: 7,
                samples: vec![3000; SAMPLES_PER_FRAME],
            }),
            t0 + Duration::from_millis(ms),
            || panic!("audio within capacity must not mute"),
        ));
    }
    let early_frame = session.playback_frame(t0 + Duration::from_millis(99), 0, false);
    assert!(early_frame.is_none());
    let deadline = t0 + Duration::from_millis(100);
    assert_eq!(session.playback_deadline(), Some(deadline));
    assert!(session.playback_frame(deadline, 0, false).is_some());
}

#[test]
fn odd_pcm_after_valid_audio_invalidates_the_segment_and_its_end() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    assert!(session.connected(connection));
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    let now = Instant::now();
    receive_audio(
        &mut session,
        connection,
        PROACTIVE,
        7,
        vec![1234; SAMPLES_PER_FRAME],
    );
    let mut odd = [2_u64.to_le_bytes(), 7_u64.to_le_bytes()].concat();
    odd.push(1);
    let (header, payload) = odd.split_at(16);
    let mut message = MessageReassembly::default();
    assert_eq!(message.receive(2, false, 0, header.len(), header), None);
    let malformed = message.receive(0, true, 0, payload.len(), payload).unwrap();
    let mut muted = false;
    assert!(session.receive(connection, malformed, now, || {
        muted = true;
        0
    }));
    assert!(muted);
    receive(
        &mut session,
        connection,
        VoiceEvent::SegmentEnd {
            epoch: PROACTIVE,
            segment: 7,
        },
    );
    let frame = session.playback_frame(now + Duration::from_secs(1), 0, false);
    assert!(frame.is_none());
    assert!(session.begin_send(connection).is_none());

    segment(&mut session, connection, PROACTIVE, 8);
    drain(&mut session, 0..320);
    eof(&mut session, 320);
    assert_playback_ack(&mut session, connection, PROACTIVE, 8);
}

#[test]
fn malformed_audio_for_an_older_segment_does_not_poison_current_audio() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    assert!(session.connected(connection));
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    segment(&mut session, connection, PROACTIVE, 7);
    drain(&mut session, 0..320);
    eof(&mut session, 320);
    assert_playback_ack(&mut session, connection, PROACTIVE, 7);
    receive_audio(
        &mut session,
        connection,
        PROACTIVE,
        8,
        vec![1234; SAMPLES_PER_FRAME],
    );
    let empty = [2_u64.to_le_bytes(), 7_u64.to_le_bytes()].concat();
    let malformed = MessageReassembly::default()
        .receive(2, true, 0, empty.len(), &empty)
        .unwrap();
    assert!(!session.receive(connection, malformed, Instant::now(), || {
        panic!("stale audio must not mute the current segment")
    }));
    receive(
        &mut session,
        connection,
        VoiceEvent::SegmentEnd {
            epoch: PROACTIVE,
            segment: 8,
        },
    );
    drain(&mut session, 320..640);
    eof(&mut session, 640);
    assert_playback_ack(&mut session, connection, PROACTIVE, 8);
}

#[test]
fn missing_segment_identity_in_current_pcm_invalidates_unconfirmed_playback() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    assert!(session.connected(connection));
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    segment(&mut session, connection, PROACTIVE, 7);
    drain(&mut session, 0..320);
    let malformed = MessageReassembly::default()
        .receive(2, true, 0, 8, &2_u64.to_le_bytes())
        .unwrap();
    let mut muted = false;
    assert!(session.receive(connection, malformed, Instant::now(), || {
        muted = true;
        0
    }));
    assert!(muted);
    assert!(!session.is_current(connection));
    eof(&mut session, 320);
    assert!(session.begin_send(connection).is_none());
}

#[test]
fn short_press_fences_proactive_audio_until_the_matching_terminal() {
    let first_id = Uuid::from_u128(1);
    let second_id = Uuid::from_u128(2);
    let mut session = Session::new();
    let first = session.begin_connection(first_id, || 0);
    assert!(session.button(true, || 0));
    assert!(session.connected(first));
    assert!(session.button(false, || 0));
    assert!(session.begin_send(first).is_none());

    assert!(session.button(true, || 0));
    // The writer has not taken AcquireFloor, but the physical down edge already fences PCM.
    assert!(!receive(&mut session, first, started(PROACTIVE)));
    assert!(!receive_audio(
        &mut session,
        first,
        PROACTIVE,
        7,
        vec![1234]
    ));
    assert!(session.button(false, || 0));
    assert_eq!(session.status(), BusinessState::Idle);

    let (frame, milestone) = session.begin_send_milestone(first).unwrap();
    assert_eq!(frame, acquire(USER));
    assert_eq!((milestone.connection, milestone.epoch), (first_id, 1));
    assert_eq!(
        session.begin_send(first),
        Some(uplink(DeviceEvent::CancelFloor { epoch: USER }))
    );
    let second_proactive = PROACTIVE.next().unwrap();
    assert!(!receive(&mut session, first, started(second_proactive)));
    assert!(!receive_audio(
        &mut session,
        first,
        second_proactive,
        8,
        vec![1234]
    ));
    eof(&mut session, 0);

    assert!(receive(
        &mut session,
        first,
        VoiceEvent::TurnEnded { epoch: USER }
    ));
    assert!(!receive(&mut session, first, started(PROACTIVE)));
    assert!(!receive(&mut session, first, started(second_proactive)));
    assert!(!receive_audio(
        &mut session,
        first,
        second_proactive,
        8,
        vec![1234]
    ));
    let new_proactive = second_proactive.next().unwrap();
    assert!(receive(&mut session, first, started(new_proactive)));
    segment(&mut session, first, new_proactive, 9);
    drain(&mut session, 0..320);
    eof(&mut session, 320);
    assert_playback_ack(&mut session, first, new_proactive, 9);

    let second = session.begin_connection(second_id, || 0);
    assert!(session.connected(second));
    assert!(!receive(&mut session, first, started(PROACTIVE)));
    assert!(session.button(true, || 0));
    let (frame, milestone) = session.begin_send_milestone(second).unwrap();
    assert_eq!(frame, acquire(USER));
    assert_eq!((milestone.connection, milestone.epoch), (second_id, 1));
}

#[test]
fn overflow_fails_the_whole_segment_and_never_acknowledges_it() {
    let t0 = Instant::now();
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    assert!(session.connected(connection));
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    let audio = |segment| {
        DownlinkMessage::Audio(DownlinkAudio {
            epoch: PROACTIVE,
            segment,
            samples: vec![3000; SAMPLES_PER_FRAME],
        })
    };
    let end = |segment| {
        DownlinkMessage::Control(VoiceEvent::SegmentEnd {
            epoch: PROACTIVE,
            segment,
        })
    };
    for _ in 0..(crate::audio::CAPACITY_SAMPLES / SAMPLES_PER_FRAME) {
        assert!(session.receive(connection, audio(7), t0, || {
            panic!("audio within capacity must not mute")
        }));
    }
    let mut muted = false;
    let overflow_at = t0 + Duration::from_millis(1);
    assert!(session.receive(connection, audio(7), overflow_at, || {
        muted = true;
        0
    }));
    assert!(muted);
    assert_eq!(session.playback_deadline(), None);
    assert!(!session.receive(connection, audio(7), overflow_at, || {
        panic!("audio from the failed segment must be ignored")
    }));
    assert!(!session.receive(connection, end(7), overflow_at, || {
        panic!("end of the failed segment must be ignored")
    }));
    assert!(session.playback_frame(overflow_at, 0, false).is_none());
    eof(&mut session, 320);
    assert!(session.begin_send(connection).is_none());

    let next_at = t0 + Duration::from_millis(20);
    assert!(session.receive(connection, audio(8), next_at, || 0));
    assert!(session.receive(connection, end(8), next_at, || 0));
    let frame = session
        .playback_frame(next_at, 320, false)
        .expect("next Spoken segment plays");
    assert!(session.output_written(frame, 320..640));
    assert!(session.begin_send(connection).is_none());
    eof(&mut session, 639);
    assert!(session.begin_send(connection).is_none());
    eof(&mut session, 640);
    assert_playback_ack(&mut session, connection, PROACTIVE, 8);
    assert!(session.begin_send(connection).is_none());
}

#[test]
fn stack_frame_playback_hot_path_reuses_fixed_buffers() {
    let t0 = Instant::now();
    // 帧只有内联 PCM 和计数，取帧热路径不另行分配 PCM 空间。
    let frame_size_bound =
        SAMPLES_PER_FRAME * size_of::<i16>() + 2 * size_of::<usize>() + size_of::<u64>();
    assert!(!std::mem::needs_drop::<PlaybackFrame>());
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    assert!(session.connected(connection));
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    let audio = || {
        DownlinkMessage::Audio(DownlinkAudio {
            epoch: PROACTIVE,
            segment: 7,
            samples: vec![1234; SAMPLES_PER_FRAME],
        })
    };
    for _ in 0..4 {
        assert!(session.receive(connection, audio(), t0, || 0));
    }
    for index in 0..64 {
        let now = t0 + Duration::from_millis(index * 20);
        let start = index * SAMPLES_PER_FRAME as u64;
        let frame = session
            .playback_frame(now, start, false)
            .expect("one fixed frame per pull");
        assert!(size_of_val(&frame) <= frame_size_bound);
        assert_eq!(frame.samples().len(), SAMPLES_PER_FRAME);
        assert!(session.output_written(frame, start..start + SAMPLES_PER_FRAME as u64));
        assert!(session.receive(connection, audio(), now, || 0));
    }
}

#[test]
fn each_spoken_segment_waits_for_its_own_dma_drain_after_submit() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    session.connected(connection);
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    segment(&mut session, connection, PROACTIVE, 7);
    drain(&mut session, 1000..1320);
    assert!(session.begin_send(connection).is_none());
    eof(&mut session, 1319);
    assert!(session.begin_send(connection).is_none());
    eof(&mut session, 1320);
    assert_playback_ack(&mut session, connection, PROACTIVE, 7);
    segment(&mut session, connection, PROACTIVE, 8);
    drain(&mut session, 1320..1640);
    eof(&mut session, 1639);
    assert!(session.begin_send(connection).is_none());
    eof(&mut session, 1640);
    assert_playback_ack(&mut session, connection, PROACTIVE, 8);
    assert!(session.begin_send(connection).is_none());
}

#[test]
fn final_fifo_eof_without_network_input_sends_one_playback_ack() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    session.connected(connection);
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    segment(&mut session, connection, PROACTIVE, 7);
    drain(&mut session, 0..320);

    // 冻结网络输入。前两个 EOF 尚未证明段尾已离开硬件 FIFO。
    for completed in [0, 160] {
        eof(&mut session, completed);
        assert!(session.begin_send(connection).is_none());
    }
    eof(&mut session, 320);
    assert_playback_ack(&mut session, connection, PROACTIVE, 7);
    eof(&mut session, 320);
    assert!(session.begin_send(connection).is_none());
}

#[test]
fn late_segment_end_still_waits_for_the_submitted_audio() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    session.connected(connection);
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    receive_audio(
        &mut session,
        connection,
        PROACTIVE,
        7,
        vec![3000; SAMPLES_PER_FRAME],
    );
    let deadline = session.playback_deadline().expect("pending prebuffer");
    let before_deadline = deadline - Duration::from_millis(1);
    assert!(session.playback_frame(before_deadline, 0, false).is_none());
    let pcm = session
        .playback_frame(deadline, 0, false)
        .expect("existing prebuffer deadline starts playback");
    assert!(session.output_written(pcm, 2000..2320));

    let tail = session
        .playback_frame(deadline, 0, false)
        .expect("underrun submits a single fade-out");
    assert_eq!(tail.samples().len(), 240);
    assert!(tail.samples()[0] > 0);
    assert_eq!(tail.samples()[239], 0);
    let tail_start = 2320;
    let tail_end = tail_start + 240;
    assert!(session.output_written(tail, tail_start..tail_end));
    assert!(session.playback_frame(deadline, tail_start, true).is_none());
    assert_eq!(session.playback_deadline(), None);
    receive(
        &mut session,
        connection,
        VoiceEvent::SegmentEnd {
            epoch: PROACTIVE,
            segment: 7,
        },
    );
    eof(&mut session, tail_end - 1);
    assert!(session.begin_send(connection).is_none());
    eof(&mut session, tail_end);
    assert_playback_ack(&mut session, connection, PROACTIVE, 7);
    eof(&mut session, tail_end);
    assert!(session.begin_send(connection).is_none());
}

#[test]
fn segment_end_after_fifo_drain_is_acknowledged_at_the_next_playback_check() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    session.connected(connection);
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    session.receive(
        connection,
        DownlinkMessage::Audio(DownlinkAudio {
            epoch: PROACTIVE,
            segment: 7,
            samples: vec![3000; 320],
        }),
        Instant::now(),
        || 0,
    );
    let deadline = session.playback_deadline().expect("pending prebuffer");
    let pcm = session.playback_frame(deadline, 0, false).expect("PCM");
    assert!(session.output_written(pcm, 0..320));
    let tail = session
        .playback_frame(deadline, 0, false)
        .expect("fade-out");
    assert!(session.output_written(tail, 320..560));
    eof(&mut session, 560);
    assert!(session.begin_send(connection).is_none());

    assert!(session.receive(
        connection,
        DownlinkMessage::Control(VoiceEvent::SegmentEnd {
            epoch: PROACTIVE,
            segment: 7
        }),
        Instant::now(),
        || 0,
    ));
    eof(&mut session, 560);
    assert_playback_ack(&mut session, connection, PROACTIVE, 7);
    assert!(!session.receive(
        connection,
        DownlinkMessage::Control(VoiceEvent::SegmentEnd {
            epoch: PROACTIVE,
            segment: 7
        }),
        Instant::now(),
        || 0,
    ));
    eof(&mut session, 560);
    assert!(session.begin_send(connection).is_none());
}

#[test]
fn partial_write_cleared_during_submission_cannot_acknowledge_a_spoken_segment() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    session.connected(connection);
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    segment(&mut session, connection, PROACTIVE, 7);
    let frame = session
        .playback_frame(Instant::now(), 0, false)
        .expect("Spoken segment ready to be written");
    let mut muted = false;
    session.receive(
        connection,
        DownlinkMessage::Control(VoiceEvent::TurnFailed { epoch: PROACTIVE }),
        Instant::now(),
        || {
            muted = true;
            0
        },
    );
    assert!(muted);
    assert!(!session.frame_is_current(&frame));
    assert!(!session.output_written(frame, 0..160));
    eof(&mut session, 960);
    assert!(
        session.begin_send(connection).is_none(),
        "TurnFailed clears queued and pending Playback acknowledgments"
    );
}

#[test]
fn incomplete_board_write_mutes_and_keeps_the_link_for_the_failure_terminal() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    session.connected(connection);
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    segment(&mut session, connection, PROACTIVE, 7);
    let frame = session
        .playback_frame(Instant::now(), 0, false)
        .expect("Spoken segment PCM");
    assert!(session.frame_is_current(&frame));
    assert!(!session.output_written(frame, 0..160));
    let mut muted = false;
    session.output_failed(|| {
        muted = true;
        0
    });
    assert!(muted);
    assert_eq!(session.status(), BusinessState::Error);
    assert!(session.is_current(connection));
    eof(&mut session, 320);
    assert!(session.begin_send(connection).is_none());
    assert!(receive(
        &mut session,
        connection,
        VoiceEvent::TurnFailed { epoch: PROACTIVE }
    ));
}

#[test]
fn old_terminal_and_pcm_cannot_reopen_the_floor_or_clear_a_newer_press() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    assert!(session.connected(connection));
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    segment(&mut session, connection, PROACTIVE, 7);
    let old_frame = session.playback_frame(Instant::now(), 0, false).unwrap();
    let mut muted = false;
    assert!(session.button(true, || {
        muted = true;
        0
    }));
    assert!(muted);
    assert!(!session.frame_is_current(&old_frame));
    assert!(!session.output_written(old_frame, 0..320));
    assert!(session.button(false, || 0));
    assert!(session.button(true, || 0));
    let epoch = USER.next().unwrap();

    for event in [
        VoiceEvent::TurnEnded { epoch: USER },
        VoiceEvent::TurnFailed { epoch: USER },
        VoiceEvent::TurnEnded { epoch: PROACTIVE },
    ] {
        assert!(!receive(&mut session, connection, event));
    }
    let during_press = PROACTIVE.next().unwrap();
    assert!(!receive(&mut session, connection, started(during_press)));
    assert!(!receive_audio(
        &mut session,
        connection,
        during_press,
        8,
        vec![1234]
    ));
    assert_eq!(session.status(), BusinessState::Listening);
    assert!(session.push_capture(session.capture_token().unwrap(), &[42]));
    assert!(session.button(false, || 0));
    assert_eq!(session.status(), BusinessState::Thinking);
    assert_eq!(
        session.begin_send(connection),
        Some(uplink(DeviceEvent::AcquireFloor {
            epoch: USER,
            interrupted: Some(protocol::voice::PlayoutCursor {
                segment: 7,
                played_samples: 0
            }),
        }))
    );
    assert_eq!(
        session.begin_send(connection),
        Some(uplink(DeviceEvent::CancelFloor { epoch: USER }))
    );
    assert_eq!(session.begin_send(connection), Some(acquire(epoch)));
    assert_eq!(
        session.begin_send(connection),
        Some(captured(epoch, &[42, 0]))
    );
    assert_eq!(
        session.begin_send(connection),
        Some(uplink(DeviceEvent::CommitFloor { epoch }))
    );
    assert!(!receive_audio(
        &mut session,
        connection,
        USER,
        9,
        vec![1234]
    ));
    eof(&mut session, 320);
    segment(&mut session, connection, epoch, 10);
    drain(&mut session, 320..640);
    eof(&mut session, 640);
    assert_playback_ack(&mut session, connection, epoch, 10);
    assert!(receive(
        &mut session,
        connection,
        VoiceEvent::TurnEnded { epoch }
    ));
    assert_eq!(session.status(), BusinessState::Idle);
}

#[test]
fn working_is_visible_between_audible_segments_and_terminals_settle_immediately() {
    for failed in [false, true] {
        let mut session = Session::new();
        let connection = session.begin_connection(Uuid::nil(), || 0);
        assert!(session.connected(connection));
        assert!(session.button(true, || 0));
        assert_eq!(session.status(), BusinessState::Listening);
        assert!(session.push_capture(session.capture_token().unwrap(), &[42]));
        assert!(session.button(false, || 0));
        assert_eq!(session.status(), BusinessState::Thinking);
        for _ in 0..3 {
            assert!(session.begin_send(connection).is_some());
        }

        segment(&mut session, connection, USER, 1);
        drain(&mut session, 0..SAMPLES_PER_FRAME as u64);
        assert!(session.playback_frame(Instant::now(), 0, true).is_none());
        assert_eq!(session.status(), BusinessState::Speaking);
        assert!(receive(
            &mut session,
            connection,
            VoiceEvent::TurnState {
                epoch: USER,
                phase: TurnPhase::Working,
            }
        ));
        assert_eq!(session.status(), BusinessState::Speaking);
        let playing = session.presentation_serial();
        assert!(session.playback_frame(Instant::now(), 0, false).is_none());
        assert_eq!(session.presentation_serial(), playing, "only an underrun");
        assert!(session.playback_frame(Instant::now(), 0, true).is_none());
        let frame = session.playback_frame(Instant::now(), SAMPLES_PER_FRAME as u64, true);
        assert!(frame.is_none());
        assert_ne!(
            session.presentation_serial(),
            playing,
            "confirmed drain settles the face"
        );
        assert_eq!(session.status(), BusinessState::Working);
        assert_playback_ack(&mut session, connection, USER, 1);

        segment(&mut session, connection, USER, 2);
        drain(
            &mut session,
            SAMPLES_PER_FRAME as u64..(2 * SAMPLES_PER_FRAME) as u64,
        );
        let frame = session.playback_frame(Instant::now(), SAMPLES_PER_FRAME as u64, true);
        assert!(frame.is_none());
        assert_eq!(session.status(), BusinessState::Speaking);
        let playing = session.presentation_serial();
        let (event, state) = if failed {
            (VoiceEvent::TurnFailed { epoch: USER }, BusinessState::Error)
        } else {
            (VoiceEvent::TurnEnded { epoch: USER }, BusinessState::Idle)
        };
        assert!(receive(&mut session, connection, event));
        assert_eq!(session.status(), state);
        assert_ne!(session.presentation_serial(), playing);
    }
}

#[test]
fn failure_while_held_stops_capture_until_a_fresh_press() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    assert!(session.connected(connection));
    assert!(session.button(true, || 0));
    assert_eq!(session.begin_send(connection), Some(acquire(USER)));
    let token = session.capture_token().unwrap();
    assert!(session.push_capture(token, &[42]));
    assert!(receive(
        &mut session,
        connection,
        VoiceEvent::TurnFailed { epoch: USER }
    ));
    assert_eq!(session.status(), BusinessState::Error);
    assert_eq!(session.capture_token(), None);
    assert!(!session.push_capture(token, &[1]));
    assert!(!session.button(true, || 0));
    assert!(session.button(false, || 0));
    assert!(session.begin_send(connection).is_none());
    assert!(session.button(true, || 0));
    assert_eq!(session.status(), BusinessState::Listening);
    assert_eq!(
        session.begin_send(connection),
        Some(acquire(USER.next().unwrap()))
    );
}

#[test]
fn disconnect_clears_output_and_requires_a_fresh_press_even_if_held() {
    let mut session = Session::new();
    let first = session.begin_connection(Uuid::nil(), || 0);
    session.connected(first);
    assert!(receive(&mut session, first, started(PROACTIVE)));
    segment(&mut session, first, PROACTIVE, 7);
    drain(&mut session, 0..320);
    eof(&mut session, 320);
    assert_playback_ack(&mut session, first, PROACTIVE, 7);
    session.button(true, || 0);
    let old_capture = session.capture_token().unwrap();
    assert_eq!(session.begin_send(first), Some(acquire(USER)));
    session.push_capture(old_capture, &[555]);
    let mut muted = false;
    assert!(session.disconnect(first, || {
        muted = true;
        0
    }));
    assert!(muted);
    assert_eq!(session.status(), BusinessState::Offline);
    let second = session.begin_connection(Uuid::nil(), || 0);
    assert!(!session.connected(first));
    assert_eq!(session.status(), BusinessState::Connecting);
    assert!(session.connected(second));
    assert!(!session.disconnect(first, || panic!("late old disconnect muted new socket")));
    assert!(!session.connected(first));
    assert_eq!(session.capture_token(), None);
    assert!(!session.receive(
        first,
        DownlinkMessage::Control(VoiceEvent::TurnFailed { epoch: PROACTIVE }),
        Instant::now(),
        || panic!("late old downlink muted new socket")
    ));
    assert_eq!(session.status(), BusinessState::Idle);
    session.button(false, || 0);
    assert!(session.begin_send(second).is_none());
    session.button(true, || 0);
    session.push_capture(old_capture, &[444]);
    let capture = session.capture_token().unwrap();
    session.push_capture(capture, &[333]);
    assert_eq!(session.begin_send(first), None);
    session.button(false, || 0);
    receive(&mut session, second, started(USER));
    assert_eq!(session.begin_send(second).unwrap(), acquire(USER));
    assert_eq!(
        session.begin_send(second).unwrap(),
        captured(USER, &[0x4d, 0x01])
    );
    assert_eq!(
        session.begin_send(second).unwrap(),
        uplink(DeviceEvent::CommitFloor { epoch: USER })
    );
    segment(&mut session, second, USER, 7); // ID reuse on a new socket is valid
    drain(&mut session, 700..1020);
    eof(&mut session, 1020);
    assert_playback_ack(&mut session, second, USER, 7);
    assert!(session.begin_send(second).is_none());
}

#[test]
fn rapid_presses_discard_queued_audio_in_wire_order() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    assert!(session.connected(connection));
    for _ in 0..3 {
        assert!(session.button(true, || 0));
        let token = session.capture_token().unwrap();
        session.push_capture(token, &[1; SAMPLES_PER_FRAME * 2]);
        assert!(session.button(false, || 0));
    }
    assert!(session.button(true, || 0));
    assert!(session.button(false, || 0));

    let mut epoch = USER;
    for index in 0..4 {
        assert_eq!(session.begin_send(connection), Some(acquire(epoch)));
        let release = if index == 3 {
            DeviceEvent::CancelFloor { epoch }
        } else {
            DeviceEvent::CommitFloor { epoch }
        };
        assert_eq!(session.begin_send(connection), Some(uplink(release)));
        epoch = epoch.next().unwrap();
    }
    assert!(session.begin_send(connection).is_none());
}

#[test]
fn press_during_paused_write_keeps_the_in_flight_ack_first() {
    let device = Device::new(|| 0);
    let connection = device.begin_connection(Uuid::nil());
    device.update(|session, _| session.connected(connection));
    device.with_session(|session| {
        assert!(receive(session, connection, started(PROACTIVE)));
        segment(session, connection, PROACTIVE, 7);
        drain(session, 0..320);
        eof(session, 320);
    });

    thread::scope(|scope| {
        let (wire, send) = PausedWire::new();
        let writer = scope.spawn(|| device.run_link(connection, Instant::now(), || true, send));
        wire.wait_for_write(&device, connection);
        let (pressed, press_result) = mpsc::channel();
        let device = &device;
        scope.spawn(move || {
            let changed = device.update(|session, _| session.button(true, || 0));
            pressed.send(changed).unwrap();
        });
        let changed = press_result.recv_timeout(WRITE_DEADLINE);
        if changed == Ok(true) {
            let old_token = device.with_session(|session| session.capture_token().unwrap());
            device
                .update(|session, _| session.push_capture(old_token, &[1; SAMPLES_PER_FRAME * 2]));
            device.update(|session, _| session.button(false, || 0));
            device.update(|session, _| session.button(true, || 0));
            device.update(|session, _| session.push_capture(old_token, &[0x1234]));
            let token = device.with_session(|session| session.capture_token().unwrap());
            device.update(|session, _| session.push_capture(token, &[-2]));
            device.update(|session, _| session.button(false, || 0));
        }
        wire.resume.send(()).unwrap();
        // 即使断言失败也先让写线程退出，避免把错误变成测试挂起。
        let frames: Vec<_> = (0..6)
            .map_while(|_| wire.frames.recv_timeout(WRITE_DEADLINE).ok())
            .collect();
        device.update(|session, mute| session.disconnect(connection, mute));
        writer.join().unwrap();

        assert!(changed.expect("press completed before resuming the socket write"));
        assert_eq!(
            frames,
            [
                uplink(DeviceEvent::PlaybackAck {
                    epoch: PROACTIVE,
                    segment: 7
                }),
                acquire(USER),
                uplink(DeviceEvent::CommitFloor { epoch: USER }),
                acquire(USER.next().unwrap()),
                captured(USER.next().unwrap(), &[0xfe, 0xff]),
                uplink(DeviceEvent::CommitFloor {
                    epoch: USER.next().unwrap()
                }),
            ]
        );
        assert!(
            wire.frames.try_recv().is_err(),
            "only the current turn's PCM is sent"
        );
    });
}

#[test]
fn callbacks_from_a_paused_socket_cannot_use_the_replacement_connection() {
    let device = Device::new(|| 0);
    let old = device.begin_connection(Uuid::nil());
    assert!(device.update(|session, _| session.connected(old)));
    assert!(device.update(|session, _| session.button(true, || 0)));

    thread::scope(|scope| {
        let (wire, send) = PausedWire::new();
        let writer = scope.spawn(|| device.run_link(old, Instant::now(), || true, send));
        wire.wait_for_write(&device, old);
        assert!(device.update(|session, mute| session.disconnect(old, mute)));
        let connection = device.begin_connection(Uuid::nil());
        assert!(device.update(|session, _| session.connected(connection)));
        assert!(device.update(|session, _| session.button(false, || 0)));
        assert!(device.update(|session, _| session.button(true, || 0)));
        assert!(!device.update(|session, _| session.connected(old)));
        assert!(!device.update(|session, mute| session.disconnect(old, mute)));
        assert!(!device.update(|session, mute| {
            session.receive(
                old,
                DownlinkMessage::Control(started(USER)),
                Instant::now(),
                mute,
            )
        }));
        assert_eq!(device.with_session(|session| session.begin_send(old)), None);
        wire.resume.send(()).unwrap();
        writer.join().unwrap();

        let down = acquire(USER);
        assert_eq!(wire.frames.try_recv().unwrap(), down);
        assert!(wire.frames.try_recv().is_err());
        assert_eq!(
            device.with_session(|session| session.begin_send(connection)),
            Some(down)
        );
    });
}

#[test]
fn microphone_read_crossing_release_and_press_is_discarded() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    assert!(session.connected(connection));
    assert!(session.button(true, || 0));
    let old_token = session.capture_token().unwrap();
    assert!(session.button(false, || 0));
    assert!(session.button(true, || 0));
    let token = session.capture_token().unwrap();
    session.push_capture(old_token, &[0x1234]);
    session.push_capture(token, &[-2]);
    assert!(session.button(false, || 0));

    assert_eq!(
        std::iter::from_fn(|| session.begin_send(connection)).collect::<Vec<_>>(),
        [
            acquire(USER),
            uplink(DeviceEvent::CancelFloor { epoch: USER }),
            acquire(USER.next().unwrap()),
            captured(USER.next().unwrap(), &[0xfe, 0xff]),
            uplink(DeviceEvent::CommitFloor {
                epoch: USER.next().unwrap()
            }),
        ]
    );
}

#[test]
fn physical_edges_publish_immediate_listening_and_thinking() {
    let mut session = Session::new();
    let initial_serial = session.presentation_serial();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    assert!(session.connected(connection));
    assert_eq!(session.presentation_serial(), initial_serial);
    assert!(session.button(true, || 0));
    let pressed = session.presentation_serial();
    assert_ne!(pressed, initial_serial);
    assert_eq!(session.status(), BusinessState::Listening);
    assert!(!session.button(true, || 0));
    assert_eq!(session.presentation_serial(), pressed);
    let token = session.capture_token().unwrap();
    session.push_capture(token, &[42]);
    assert!(session.button(false, || 0));
    assert_ne!(session.presentation_serial(), pressed);
    assert_eq!(session.status(), BusinessState::Thinking);
}

#[test]
fn only_physical_press_sends_little_endian_mono_between_down_and_up() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    session.connected(connection);
    // Neither a remote state nor speaker activity can start the microphone uplink.
    receive(&mut session, connection, started(USER));
    assert!(session.playback_frame(Instant::now(), 0, true).is_none());
    assert_eq!(session.status(), BusinessState::Idle);
    assert_eq!(session.capture_token(), None);
    assert!(session.begin_send(connection).is_none());

    let mut muted = false;
    assert!(session.button(true, || {
        muted = true;
        0
    }));
    assert!(muted);
    assert!(session.is_active());
    let token = session
        .capture_token()
        .expect("capture before server replies");
    session.push_capture(token, &[0x1234, -2]);
    receive(&mut session, connection, started(USER));
    assert!(!receive_audio(
        &mut session,
        connection,
        USER,
        6,
        vec![1234]
    ));
    eof(&mut session, 320);
    assert!(session.button(false, || panic!("release must not clear playback")));
    session.push_capture(token, &[1]);
    assert_eq!(session.capture_token(), None);
    assert_eq!(session.status(), BusinessState::Thinking);

    assert_eq!(session.begin_send(connection).unwrap(), acquire(USER),);
    assert_eq!(
        session.begin_send(connection).unwrap(),
        captured(USER, &[0x34, 0x12, 0xfe, 0xff]),
    );
    assert_eq!(
        session.begin_send(connection).unwrap(),
        uplink(DeviceEvent::CommitFloor { epoch: USER }),
    );
    assert!(session.begin_send(connection).is_none());
}

#[test]
fn barge_in_reports_only_current_segment_pcm_at_mute() {
    for (completed, ack_queued, expected) in [(320, false, 0), (480, false, 160), (640, true, 320)]
    {
        let mut session = Session::new();
        let connection = session.begin_connection(Uuid::nil(), || 0);
        assert!(session.connected(connection));
        assert!(receive(&mut session, connection, started(PROACTIVE)));

        // The first segment is already acknowledged. The board's PCM count keeps increasing.
        segment(&mut session, connection, PROACTIVE, 7);
        drain(&mut session, 0..320);
        eof(&mut session, 320);
        assert_playback_ack(&mut session, connection, PROACTIVE, 7);

        segment(&mut session, connection, PROACTIVE, 8);
        drain(&mut session, 320..640);
        if ack_queued {
            eof(&mut session, 640);
        } else {
            assert!(session.playback_frame(Instant::now(), 320, true).is_none());
            assert_eq!(session.status(), BusinessState::Speaking);
        }
        assert!(session.button(true, || completed));
        assert_eq!(session.status(), BusinessState::Listening);
        assert_eq!(
            session.begin_send(connection),
            Some(uplink(DeviceEvent::AcquireFloor {
                epoch: USER,
                interrupted: Some(protocol::voice::PlayoutCursor {
                    segment: 8,
                    played_samples: expected,
                }),
            }))
        );
        assert!(session.begin_send(connection).is_none());
    }
}

#[test]
fn barge_in_after_output_failure_reports_the_latched_cursor_without_acknowledging() {
    for terminal_before_press in [false, true] {
        let mut session = Session::new();
        let connection = session.begin_connection(Uuid::nil(), || 0);
        assert!(session.connected(connection));
        assert!(receive(&mut session, connection, started(PROACTIVE)));
        segment(&mut session, connection, PROACTIVE, 7);
        drain(&mut session, 0..320);
        session.output_failed(|| 160);
        eof(&mut session, 320);
        assert!(session.begin_send(connection).is_none());
        assert!(!receive(
            &mut session,
            connection,
            VoiceEvent::SegmentEnd {
                epoch: PROACTIVE,
                segment: 7,
            }
        ));
        if terminal_before_press {
            assert!(receive(
                &mut session,
                connection,
                VoiceEvent::TurnFailed { epoch: PROACTIVE }
            ));
        }
        assert!(session.button(true, || 0));
        assert_eq!(
            session.begin_send(connection),
            Some(uplink(DeviceEvent::AcquireFloor {
                epoch: USER,
                interrupted: (!terminal_before_press).then_some(protocol::voice::PlayoutCursor {
                    segment: 7,
                    played_samples: 160,
                }),
            }))
        );
    }
}

#[test]
fn overflow_of_next_segment_preserves_prior_drained_segment_ack() {
    let mut session = Session::new();
    let connection = session.begin_connection(Uuid::nil(), || 0);
    session.connected(connection);
    assert!(receive(&mut session, connection, started(PROACTIVE)));
    let t0 = Instant::now();
    segment(&mut session, connection, PROACTIVE, 7);
    drain(&mut session, 0..320);
    eof(&mut session, 320);

    // Segment 7's ACK is queued in uplink, not sent yet; segment 8 then overflows.
    let mut muted = false;
    let chunks = crate::audio::CAPACITY_SAMPLES / SAMPLES_PER_FRAME + 1;
    for _ in 0..chunks {
        session.receive(
            connection,
            DownlinkMessage::Audio(DownlinkAudio {
                epoch: PROACTIVE,
                segment: 8,
                samples: vec![1000; SAMPLES_PER_FRAME],
            }),
            t0,
            || {
                muted = true;
                0
            },
        );
    }
    assert!(muted);
    session.receive(
        connection,
        DownlinkMessage::Control(VoiceEvent::SegmentEnd {
            epoch: PROACTIVE,
            segment: 8,
        }),
        t0,
        || 0,
    );
    eof(&mut session, 10_000);
    assert_playback_ack(&mut session, connection, PROACTIVE, 7);
    assert!(session.begin_send(connection).is_none());
}
