use std::ops::Range;
use std::time::Instant;

use super::{DownlinkMessage, MessageReassembly, Session, Uplink};
use protocol::voice::{DownlinkAudio, VoiceEvent, MAX_DOWNLINK_AUDIO_BYTES};
use protocol::{BusinessState, SAMPLES_PER_FRAME};

fn receive(session: &mut Session, connection: u64, text: &str) {
    receive_wire(session, connection, 1, text.as_bytes());
}

fn receive_audio(session: &mut Session, connection: u64, segment: u64, samples: Vec<i16>) {
    let bytes = DownlinkAudio { segment, samples }.encode().unwrap();
    receive_wire(session, connection, 2, &bytes);
}

fn receive_wire(session: &mut Session, connection: u64, opcode: u8, bytes: &[u8]) {
    let message = MessageReassembly::default()
        .receive(opcode, true, 0, bytes.len(), bytes)
        .expect("complete downlink message");
    session.receive(connection, message, || {});
}

fn segment(session: &mut Session, connection: u64, segment: u64) {
    receive_audio(session, connection, segment, vec![1234; SAMPLES_PER_FRAME]);
    receive(
        session,
        connection,
        &format!(r#"{{"type":"segment_end","segment":{segment}}}"#),
    );
}

fn drain(session: &mut Session, accepted: Range<u64>) {
    let frame = session
        .playback_frame(Instant::now(), 0, false)
        .expect("queued Spoken segment PCM");
    assert!(session.output_written(frame, accepted));
}

fn eof(session: &mut Session, completed: u64) {
    assert!(session
        .playback_frame(Instant::now(), completed, false)
        .is_none());
}

fn assert_playback_ack(session: &mut Session, connection: u64, segment: u64) {
    assert_eq!(
        session
            .next_uplink(connection)
            .expect("Playback acknowledgment after FIFO drain")
            .wire(),
        Uplink::Text(format!(r#"{{"type":"playback_ack","segment":{segment}}}"#))
    );
}

#[test]
fn parses_json_only_after_all_tcp_chunks_and_websocket_fragments() {
    let mut message = MessageReassembly::default();
    let first = br#"{"type":"segment_end","segment":1"#;
    let last = b"23}";
    assert_eq!(message.receive(1, false, 0, first.len(), &first[..8]), None);
    assert_eq!(message.receive(1, false, 8, first.len(), &first[8..]), None);
    assert_eq!(message.receive(9, true, 0, 0, b""), None); // ping between fragments
    assert_eq!(
        message.receive(0, true, 0, last.len(), last),
        Some(DownlinkMessage::Control(VoiceEvent::SegmentEnd {
            segment: 123
        }))
    );
    assert_eq!(message.receive(2, true, 0, 9, &[0; 9]), None);
    assert_eq!(message.receive(1, true, 0, 70_000, b""), None);
    assert_eq!(
        message.receive(1, true, 0, 20, br#"{"type":"recording"}"#),
        Some(DownlinkMessage::Control(VoiceEvent::Recording))
    );
}

const SHORT_SPOKEN_SEGMENT: [u8; 12] = [8, 7, 6, 5, 4, 3, 2, 1, 0x85, 0xff, 0xc8, 0x01];

fn short_spoken_segment() -> Option<DownlinkMessage> {
    Some(DownlinkMessage::Audio(DownlinkAudio {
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
fn binary_reassembly_discards_oversized_messages_and_misaligned_offsets() {
    let mut message = MessageReassembly::default();
    let bytes = &SHORT_SPOKEN_SEGMENT;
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
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    for completed in [0, 160, 320] {
        eof(&mut session, completed);
        assert_eq!(session.playback_deadline(), None);
    }
    assert!(session.next_uplink(connection).is_none());
}

#[test]
fn each_spoken_segment_waits_for_its_own_dma_drain_after_submit() {
    let mut session = Session::new();
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    segment(&mut session, connection, 7);
    segment(&mut session, connection, 8);
    drain(&mut session, 1000..1320);
    drain(&mut session, 1320..1640);
    assert!(session.next_uplink(connection).is_none());
    eof(&mut session, 1319);
    assert!(session.next_uplink(connection).is_none());
    eof(&mut session, 1320);
    assert_playback_ack(&mut session, connection, 7);
    assert!(session.next_uplink(connection).is_none());
    eof(&mut session, 1640);
    assert_playback_ack(&mut session, connection, 8);
    assert!(session.next_uplink(connection).is_none());
}

#[test]
fn two_spoken_segments_in_one_write_have_distinct_hardware_endpoints() {
    let mut session = Session::new();
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    for segment in [7, 8] {
        session.receive(
            connection,
            DownlinkMessage::Audio(DownlinkAudio {
                segment,
                samples: vec![3000; 160],
            }),
            || {},
        );
        session.receive(
            connection,
            DownlinkMessage::Control(VoiceEvent::SegmentEnd { segment }),
            || {},
        );
    }
    drain(&mut session, 7000..7320);
    eof(&mut session, 7159);
    assert!(session.next_uplink(connection).is_none());
    eof(&mut session, 7160);
    assert_playback_ack(&mut session, connection, 7);
    eof(&mut session, 7319);
    assert!(session.next_uplink(connection).is_none());
    eof(&mut session, 7320);
    assert_playback_ack(&mut session, connection, 8);
    assert!(session.next_uplink(connection).is_none());
}

#[test]
fn final_fifo_eof_without_network_input_sends_one_playback_ack() {
    let mut session = Session::new();
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    segment(&mut session, connection, 7);
    drain(&mut session, 0..320);

    // 冻结网络输入。前两个 EOF 尚未证明段尾已离开硬件 FIFO。
    for completed in [0, 160] {
        eof(&mut session, completed);
        assert!(session.next_uplink(connection).is_none());
    }
    eof(&mut session, 320);
    assert_playback_ack(&mut session, connection, 7);
    eof(&mut session, 320);
    assert!(session.next_uplink(connection).is_none());
}

#[test]
fn late_segment_end_still_waits_for_the_submitted_audio() {
    let mut session = Session::new();
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    receive_audio(&mut session, connection, 7, vec![3000; SAMPLES_PER_FRAME]);
    let before_deadline = Instant::now();
    assert!(session.playback_frame(before_deadline, 0, false).is_none());
    let deadline = session.playback_deadline().expect("pending prebuffer");
    assert!(deadline > before_deadline);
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
        r#"{"type":"segment_end","segment":7}"#,
    );
    eof(&mut session, tail_end - 1);
    assert!(session.next_uplink(connection).is_none());
    eof(&mut session, tail_end);
    assert_playback_ack(&mut session, connection, 7);
    eof(&mut session, tail_end);
    assert!(session.next_uplink(connection).is_none());
}

#[test]
fn segment_end_after_fifo_drain_is_acknowledged_at_the_next_playback_check() {
    let mut session = Session::new();
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    session.receive(
        connection,
        DownlinkMessage::Audio(DownlinkAudio {
            segment: 7,
            samples: vec![3000; 320],
        }),
        || {},
    );
    let deadline = session.playback_deadline().expect("pending prebuffer");
    let pcm = session.playback_frame(deadline, 0, false).expect("PCM");
    assert!(session.output_written(pcm, 0..320));
    let tail = session
        .playback_frame(deadline, 0, false)
        .expect("fade-out");
    assert!(session.output_written(tail, 320..560));
    eof(&mut session, 560);
    assert!(session.next_uplink(connection).is_none());

    assert!(session.receive(
        connection,
        DownlinkMessage::Control(VoiceEvent::SegmentEnd { segment: 7 }),
        || {},
    ));
    eof(&mut session, 560);
    assert_playback_ack(&mut session, connection, 7);
    assert!(!session.receive(
        connection,
        DownlinkMessage::Control(VoiceEvent::SegmentEnd { segment: 7 }),
        || {},
    ));
    eof(&mut session, 560);
    assert!(session.next_uplink(connection).is_none());
}

#[test]
fn partial_write_cleared_during_submission_cannot_acknowledge_a_spoken_segment() {
    let mut session = Session::new();
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    for id in [7, 8, 9] {
        segment(&mut session, connection, id);
    }
    drain(&mut session, 0..320);
    drain(&mut session, 320..640);
    let frame = session
        .playback_frame(Instant::now(), 320, false)
        .expect("third Spoken segment");
    let mut muted = false;
    session.receive(
        connection,
        DownlinkMessage::Control(VoiceEvent::TurnFailed),
        || muted = true,
    );
    assert!(muted);
    assert!(!session.frame_is_current(&frame));
    assert!(!session.output_written(frame, 640..800));
    eof(&mut session, 960);
    assert!(
        session.next_uplink(connection).is_none(),
        "TurnFailed clears queued and pending Playback acknowledgments"
    );
}

#[test]
fn short_accepted_range_without_clear_cannot_register_an_unwritten_endpoint() {
    let mut session = Session::new();
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    segment(&mut session, connection, 7);
    let frame = session
        .playback_frame(Instant::now(), 0, false)
        .expect("Spoken segment PCM");
    assert!(session.frame_is_current(&frame));
    assert!(!session.output_written(frame, 0..160));
    let _ = session.playback_frame(Instant::now(), 320, false);
    assert!(session.next_uplink(connection).is_none());
}

#[test]
fn rapid_presses_wait_for_latest_recording_and_invalidate_old_playback() {
    let mut session = Session::new();
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    for id in [7, 8, 9] {
        segment(&mut session, connection, id);
    }
    drain(&mut session, 0..320);
    drain(&mut session, 320..640);
    let old_frame = session
        .playback_frame(Instant::now(), 640, false)
        .expect("third Spoken segment");
    let old_ack = session
        .next_uplink(connection)
        .expect("queued segment 7 Playback acknowledgment");
    assert!(session.can_send(&old_ack));
    let mut muted = false;
    session.button(true, || muted = true);
    assert!(muted);
    assert_eq!(session.status(), BusinessState::Listening);
    assert!(session.capture_token().is_some());
    assert!(!session.frame_is_current(&old_frame));
    assert!(!session.output_written(old_frame, 640..960));
    assert!(!session.can_send(&old_ack));
    session.button(false, || {});
    session.button(true, || {});
    session.button(false, || {});

    segment(&mut session, connection, 10);
    receive(&mut session, connection, r#"{"type":"recording"}"#);
    segment(&mut session, connection, 11);
    receive(
        &mut session,
        connection,
        r#"{"type":"interrupted","unconfirmed":[11]}"#,
    );
    let expected = ["button_down", "button_up", "button_down", "button_up"];
    for kind in expected {
        assert_eq!(
            session.next_uplink(connection).unwrap().wire(),
            Uplink::Text(format!(r#"{{"type":"{kind}"}}"#))
        );
    }
    eof(&mut session, 960);
    assert!(session.next_uplink(connection).is_none());
    receive(&mut session, connection, r#"{"type":"recording"}"#);
    segment(&mut session, connection, 8); // prior ID remains invalid
    segment(&mut session, connection, 12);
    drain(&mut session, 960..1280);
    eof(&mut session, 1280);
    assert_playback_ack(&mut session, connection, 12);
    assert!(session.next_uplink(connection).is_none());
}

#[test]
fn disconnect_clears_output_and_requires_a_fresh_press_even_if_held() {
    let mut session = Session::new();
    let first = session.begin_connection(|| {});
    session.connected(first);
    segment(&mut session, first, 7);
    drain(&mut session, 0..320);
    eof(&mut session, 320);
    let old_ack = session.next_uplink(first).unwrap();
    session.button(true, || {});
    let old_capture = session.capture_token().unwrap();
    let old_down = session.next_uplink(first).unwrap();
    session.push_capture(old_capture, &[555]);
    let mut muted = false;
    assert!(session.disconnect(first, || muted = true));
    assert!(muted);
    assert_eq!(session.status(), BusinessState::Offline);
    let second = session.begin_connection(|| {});
    assert!(session.connected(second));
    assert!(!session.disconnect(first, || panic!("late old disconnect muted new socket")));
    assert!(!session.connected(first));
    assert!(!session.can_send(&old_ack));
    assert!(!session.can_send(&old_down));
    assert_eq!(session.capture_token(), None);
    receive(&mut session, first, r#"{"type":"turn_failed"}"#);
    assert_eq!(session.status(), BusinessState::Listening);
    session.button(false, || {});
    assert!(session.next_uplink(second).is_none());
    session.button(true, || {});
    session.push_capture(old_capture, &[444]);
    let capture = session.capture_token().unwrap();
    session.push_capture(capture, &[333]);
    session.button(false, || {});
    receive(&mut session, second, r#"{"type":"recording"}"#);
    assert_eq!(
        session.next_uplink(second).unwrap().wire(),
        Uplink::Text(r#"{"type":"button_down"}"#.into())
    );
    assert_eq!(
        session.next_uplink(second).unwrap().wire(),
        Uplink::Binary(vec![0x4d, 0x01])
    );
    assert_eq!(
        session.next_uplink(second).unwrap().wire(),
        Uplink::Text(r#"{"type":"button_up"}"#.into())
    );
    segment(&mut session, second, 7); // ID reuse on a new socket is valid
    drain(&mut session, 700..1020);
    eof(&mut session, 1020);
    assert_playback_ack(&mut session, second, 7);
    assert!(session.next_uplink(second).is_none());
}

#[test]
fn only_physical_press_sends_little_endian_mono_between_down_and_up() {
    let mut session = Session::new();
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    // Neither a remote state nor speaker activity can start the microphone uplink.
    receive(&mut session, connection, r#"{"type":"recording"}"#);
    assert!(session.playback_frame(Instant::now(), 0, true).is_none());
    assert_eq!(session.status(), BusinessState::Speaking);
    assert_eq!(session.capture_token(), None);
    assert!(session.next_uplink(connection).is_none());

    let mut muted = false;
    assert!(session.button(true, || muted = true));
    assert!(muted);
    assert!(session.is_active());
    let token = session
        .capture_token()
        .expect("capture before server replies");
    session.push_capture(token, &[0x1234, -2]);
    receive(&mut session, connection, r#"{"type":"recording"}"#);
    segment(&mut session, connection, 6);
    eof(&mut session, 320);
    assert!(session.button(false, || panic!("release must not clear playback")));
    session.push_capture(token, &[1]);
    assert_eq!(session.capture_token(), None);
    assert_eq!(session.status(), BusinessState::Thinking);

    assert_eq!(
        session.next_uplink(connection).unwrap().wire(),
        Uplink::Text(r#"{"type":"button_down"}"#.into()),
    );
    assert_eq!(
        session.next_uplink(connection).unwrap().wire(),
        Uplink::Binary(vec![0x34, 0x12, 0xfe, 0xff]),
    );
    assert_eq!(
        session.next_uplink(connection).unwrap().wire(),
        Uplink::Text(r#"{"type":"button_up"}"#.into()),
    );
    assert!(session.next_uplink(connection).is_none());
}
