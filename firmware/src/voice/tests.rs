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

fn drain(session: &mut Session, start: &mut u64, drained: u64) -> Vec<i16> {
    let frame = session.playback_frame();
    session.output_progress(&frame, *start, drained, false);
    *start += frame.samples.len() as u64;
    frame.samples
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
fn playback_acknowledgment_for_each_spoken_segment_waits_for_its_own_dma_drain() {
    let mut session = Session::new();
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    segment(&mut session, connection, 7);
    segment(&mut session, connection, 8);
    let mut written = 1000;
    let mut played = 0;
    let mut first_end = 0;
    let mut second_end = 0;
    for _ in 0..20 {
        let frame_start = written;
        let samples = drain(&mut session, &mut written, 0);
        if samples.iter().any(|&sample| sample != 0) {
            played += 1;
            match played {
                1 => first_end = frame_start + SAMPLES_PER_FRAME as u64,
                2 => second_end = frame_start + SAMPLES_PER_FRAME as u64,
                _ => panic!("unexpected audio outside the two segments"),
            }
            if played == 2 {
                break;
            }
        }
    }
    assert_eq!(played, 2);
    assert!(
        session.next_uplink(connection).is_none(),
        "submit alone cannot acknowledge"
    );
    drain(&mut session, &mut written, first_end - 1);
    assert!(session.next_uplink(connection).is_none());
    drain(&mut session, &mut written, first_end);
    assert_eq!(
        session.next_uplink(connection).unwrap().wire(),
        Uplink::Text(r#"{"type":"playback_ack","segment":7}"#.into())
    );
    assert!(session.next_uplink(connection).is_none());
    drain(&mut session, &mut written, second_end);
    assert_eq!(
        session.next_uplink(connection).unwrap().wire(),
        Uplink::Text(r#"{"type":"playback_ack","segment":8}"#.into())
    );
    assert!(session.next_uplink(connection).is_none());
}

#[test]
fn late_segment_end_still_waits_for_the_submitted_audio() {
    let mut session = Session::new();
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    receive_audio(&mut session, connection, 7, vec![3000; SAMPLES_PER_FRAME]);
    let mut written = 0;
    for _ in 0..15 {
        drain(&mut session, &mut written, 0);
    }
    let last_pcm = written;
    let tail = drain(&mut session, &mut written, 0);
    assert!(tail.iter().any(|&sample| sample != 0));
    let last_audible_frame = last_pcm + 240;
    drain(&mut session, &mut written, 0);
    receive(
        &mut session,
        connection,
        r#"{"type":"segment_end","segment":7}"#,
    );
    drain(&mut session, &mut written, last_audible_frame - 1);
    assert!(session.next_uplink(connection).is_none());
    drain(&mut session, &mut written, last_audible_frame);
    assert_eq!(
        session.next_uplink(connection).unwrap().wire(),
        Uplink::Text(r#"{"type":"playback_ack","segment":7}"#.into())
    );
}

#[test]
fn rapid_presses_wait_for_latest_recording_and_invalidate_old_playback() {
    let mut session = Session::new();
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    for id in [7, 8] {
        segment(&mut session, connection, id);
    }
    let mut written = 0;
    for _ in 0..20 {
        let drained = written;
        drain(&mut session, &mut written, drained);
    }
    let old_ack = session
        .next_uplink(connection)
        .expect("queued segment 7 acknowledgment");
    assert!(session.can_send(&old_ack));
    let old_frame = session.playback_frame();
    let mut muted = false;
    session.button(true, || muted = true);
    assert!(muted);
    assert_eq!(session.status(), BusinessState::Listening);
    assert!(session.capture_token().is_some());
    assert!(!session.frame_is_current(&old_frame));
    session.output_progress(&old_frame, written, written + 320, true);
    assert!(!session.can_send(&old_ack));
    session.button(false, || {});
    session.button(true, || {});
    session.button(false, || {});

    segment(&mut session, connection, 9);
    receive(&mut session, connection, r#"{"type":"recording"}"#);
    segment(&mut session, connection, 10);
    receive(
        &mut session,
        connection,
        r#"{"type":"interrupted","unconfirmed":[10]}"#,
    );
    let expected = ["button_down", "button_up", "button_down", "button_up"];
    for kind in expected {
        assert_eq!(
            session.next_uplink(connection).unwrap().wire(),
            Uplink::Text(format!(r#"{{"type":"{kind}"}}"#))
        );
    }
    for _ in 0..20 {
        let drained = written;
        assert!(drain(&mut session, &mut written, drained)
            .iter()
            .all(|&sample| sample == 0));
    }
    assert!(session.next_uplink(connection).is_none());
    receive(&mut session, connection, r#"{"type":"recording"}"#);
    segment(&mut session, connection, 8); // prior ID remains invalid
    segment(&mut session, connection, 11);
    for _ in 0..20 {
        let drained = written;
        drain(&mut session, &mut written, drained);
    }
    assert_eq!(
        session.next_uplink(connection).unwrap().wire(),
        Uplink::Text(r#"{"type":"playback_ack","segment":11}"#.into())
    );
    assert!(session.next_uplink(connection).is_none());
}

#[test]
fn disconnect_clears_output_and_requires_a_fresh_press_even_if_held() {
    let mut session = Session::new();
    let first = session.begin_connection(|| {});
    session.connected(first);
    segment(&mut session, first, 7);
    let mut written = 0;
    for _ in 0..20 {
        let drained = written;
        drain(&mut session, &mut written, drained);
    }
    let old_ack = session.next_uplink(first).unwrap();
    session.button(true, || {});
    let old_capture = session.capture_token().unwrap();
    let old_down = session.next_uplink(first).unwrap();
    session.microphone_read(old_capture, &[0, 555, 0, 0]);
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
    session.microphone_read(old_capture, &[0, 444, 0, 0]);
    let capture = session.capture_token().unwrap();
    session.microphone_read(capture, &[0, 333, 0, 0]);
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
    for _ in 0..20 {
        let drained = written;
        drain(&mut session, &mut written, drained);
    }
    assert_eq!(
        session.next_uplink(second).unwrap().wire(),
        Uplink::Text(r#"{"type":"playback_ack","segment":7}"#.into())
    );
    assert!(session.next_uplink(second).is_none());
}

#[test]
fn only_physical_press_sends_little_endian_mono_between_down_and_up() {
    let mut session = Session::new();
    let connection = session.begin_connection(|| {});
    session.connected(connection);
    // Neither a remote state nor speaker activity can start the microphone uplink.
    receive(&mut session, connection, r#"{"type":"recording"}"#);
    let idle = session.playback_frame();
    session.output_progress(&idle, 0, 0, true);
    assert_eq!(session.capture_token(), None);
    assert!(session.next_uplink(connection).is_none());

    let mut muted = false;
    assert!(session.button(true, || muted = true));
    assert!(muted);
    assert!(session.is_active());
    let token = session
        .capture_token()
        .expect("capture before server replies");
    // Four interleaved slots: speaker reference, microphone, unused, microphone.
    session.microphone_read(token, &[99, 0x1234, 88, 77, 66, -2, 55, 44]);
    receive(&mut session, connection, r#"{"type":"recording"}"#);
    segment(&mut session, connection, 6);
    let mut written = 320;
    assert!(drain(&mut session, &mut written, 320)
        .iter()
        .all(|&sample| sample == 0));
    assert!(session.button(false, || panic!("release must not clear playback")));
    session.microphone_read(token, &[1, 2, 3, 4]);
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
