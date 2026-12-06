//! Connection-local floor decisions. The session owns all I/O and supplies elapsed time.

use std::time::Duration;

use protocol::voice::{DeviceEvent, PlayoutCursor, TurnEpoch, TurnOrigin, VoiceEvent};

use super::transport::pcm_duration;

/// Time for a device to drain buffered audio and return its acknowledgment.
const ACK_DRAIN_MARGIN: Duration = Duration::from_secs(2);

const MAX_RECORDING_BYTES: usize = 60 * protocol::SAMPLE_RATE_HZ as usize * size_of::<i16>();

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TranscriptOutcome {
    Text,
    Empty,
    Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Terminal {
    Ended,
    Failed,
}

impl Terminal {
    pub(super) fn event(self, epoch: TurnEpoch) -> VoiceEvent {
        match self {
            Self::Ended => VoiceEvent::TurnEnded { epoch },
            Self::Failed => VoiceEvent::TurnFailed { epoch },
        }
    }
}

pub(super) enum Event {
    Control(DeviceEvent),
    RecordingAudio {
        epoch: TurnEpoch,
        bytes: Option<usize>,
    },
    Transcript {
        epoch: TurnEpoch,
        outcome: TranscriptOutcome,
    },
    StartProactive,
    StartSegment {
        epoch: TurnEpoch,
        segment: u64,
    },
    PrepareSegment {
        epoch: TurnEpoch,
        segment: u64,
    },
    SegmentEndWritten {
        epoch: TurnEpoch,
        segment: u64,
        samples: u64,
    },
    Finish {
        epoch: TurnEpoch,
        terminal: Terminal,
    },
    Tick,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Decision {
    Ignore,
    StartRecording {
        epoch: TurnEpoch,
        preempted: Option<TurnEpoch>,
        interrupted: Option<PlayoutCursor>,
    },
    PushRecording,
    SubmitRecording {
        bytes: usize,
    },
    StartReply,
    StartProactive {
        epoch: TurnEpoch,
    },
    StartSegment,
    PrepareSegment,
    AwaitAcknowledgment,
    Acknowledge {
        segment: u64,
    },
    End {
        epoch: TurnEpoch,
        terminal: Terminal,
    },
}

struct ActiveTurn {
    epoch: TurnEpoch,
    phase: Phase,
}

enum Phase {
    Recording {
        bytes: usize,
    },
    Transcribing,
    Reply {
        segment: Option<Segment>,
        lookahead: Option<u64>,
    },
}

struct Segment {
    id: u64,
    ack_deadline: Option<Duration>,
}

#[derive(Default)]
pub(super) struct TurnCoordinator {
    last_user: Option<TurnEpoch>,
    last_proactive: Option<TurnEpoch>,
    active: Option<ActiveTurn>,
}

impl TurnCoordinator {
    pub(super) fn ack_deadline(&self) -> Option<Duration> {
        match &self.active.as_ref()?.phase {
            Phase::Reply {
                segment: Some(segment),
                ..
            } => segment.ack_deadline,
            _ => None,
        }
    }

    pub(super) fn apply(&mut self, event: Event, now: Duration) -> Decision {
        match event {
            Event::Control(DeviceEvent::AcquireFloor { epoch, interrupted })
                if epoch.origin() == TurnOrigin::User
                    && self.last_user.is_none_or(|last| epoch > last) =>
            {
                self.last_user = Some(epoch);
                let previous = self.active.replace(ActiveTurn {
                    epoch,
                    phase: Phase::Recording { bytes: 0 },
                });
                let interrupted = interrupted.filter(|cursor| {
                    matches!(previous.as_ref().map(|turn| &turn.phase),
                        Some(Phase::Reply { segment: Some(segment), .. }) if segment.id == cursor.segment)
                });
                Decision::StartRecording {
                    epoch,
                    preempted: previous.map(|turn| turn.epoch),
                    interrupted,
                }
            }
            Event::StartProactive if self.active.is_none() => {
                let epoch = match self.last_proactive {
                    Some(last) => last.next(),
                    None => Some(TurnEpoch::FIRST_PROACTIVE),
                };
                let Some(epoch) = epoch else {
                    return Decision::Ignore;
                };
                self.last_proactive = Some(epoch);
                self.active = Some(ActiveTurn {
                    epoch,
                    phase: Phase::Reply {
                        segment: None,
                        lookahead: None,
                    },
                });
                Decision::StartProactive { epoch }
            }
            Event::Tick => match self.ack_deadline() {
                Some(deadline) if now >= deadline => self.end(Terminal::Failed),
                _ => Decision::Ignore,
            },
            event => self.apply_to_active(event, now),
        }
    }

    fn apply_to_active(&mut self, event: Event, now: Duration) -> Decision {
        let Some(turn) = &mut self.active else {
            return Decision::Ignore;
        };
        match (&mut turn.phase, event) {
            (
                Phase::Recording { bytes },
                Event::RecordingAudio {
                    epoch,
                    bytes: incoming,
                },
            ) if epoch == turn.epoch => {
                let Some(incoming) =
                    incoming.filter(|incoming| *incoming <= MAX_RECORDING_BYTES - *bytes)
                else {
                    return self.end(Terminal::Failed);
                };
                *bytes += incoming;
                Decision::PushRecording
            }
            (Phase::Recording { bytes }, Event::Control(DeviceEvent::CommitFloor { epoch }))
                if epoch == turn.epoch =>
            {
                let bytes = *bytes;
                if bytes == 0 {
                    return self.end(Terminal::Ended);
                }
                turn.phase = Phase::Transcribing;
                Decision::SubmitRecording { bytes }
            }
            (Phase::Recording { .. }, Event::Control(DeviceEvent::CancelFloor { epoch }))
                if epoch == turn.epoch =>
            {
                self.end(Terminal::Ended)
            }
            (Phase::Recording { .. }, Event::Transcript { epoch, .. }) if epoch == turn.epoch => {
                self.end(Terminal::Failed)
            }
            (Phase::Transcribing, Event::Transcript { epoch, outcome }) if epoch == turn.epoch => {
                match outcome {
                    TranscriptOutcome::Text => {
                        turn.phase = Phase::Reply {
                            segment: None,
                            lookahead: None,
                        };
                        Decision::StartReply
                    }
                    TranscriptOutcome::Empty => self.end(Terminal::Ended),
                    TranscriptOutcome::Failed => self.end(Terminal::Failed),
                }
            }
            (
                Phase::Reply {
                    segment: Some(current),
                    lookahead,
                },
                Event::PrepareSegment { epoch, segment },
            ) if epoch == turn.epoch && segment > current.id && lookahead.is_none() => {
                *lookahead = Some(segment);
                Decision::PrepareSegment
            }
            (
                Phase::Reply {
                    segment: slot,
                    lookahead,
                },
                Event::StartSegment { epoch, segment },
            ) if epoch == turn.epoch
                && slot.is_none()
                && lookahead.is_none_or(|prepared| prepared == segment) =>
            {
                *lookahead = None;
                *slot = Some(Segment {
                    id: segment,
                    ack_deadline: None,
                });
                Decision::StartSegment
            }
            (
                Phase::Reply {
                    segment: Some(active),
                    ..
                },
                Event::SegmentEndWritten {
                    epoch,
                    segment,
                    samples,
                },
            ) if epoch == turn.epoch && active.id == segment && active.ack_deadline.is_none() => {
                active.ack_deadline = Some(now + pcm_duration(samples) + ACK_DRAIN_MARGIN);
                Decision::AwaitAcknowledgment
            }
            (
                Phase::Reply { segment: slot, .. },
                Event::Control(DeviceEvent::PlaybackAck { epoch, segment }),
            ) if epoch == turn.epoch
                && slot.as_ref().is_some_and(|active| {
                    active.id == segment
                        && active.ack_deadline.is_some_and(|deadline| now < deadline)
                }) =>
            {
                *slot = None;
                Decision::Acknowledge { segment }
            }
            (_, Event::Finish { epoch, terminal }) if epoch == turn.epoch => self.end(terminal),
            _ => Decision::Ignore,
        }
    }

    fn end(&mut self, terminal: Terminal) -> Decision {
        let epoch = self
            .active
            .take()
            .expect("terminal requires an active turn")
            .epoch;
        Decision::End { epoch, terminal }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: Duration = Duration::ZERO;
    const USER: TurnEpoch = TurnEpoch::FIRST_USER;

    fn control(event: DeviceEvent) -> Event {
        Event::Control(event)
    }

    fn acquire(epoch: TurnEpoch) -> Event {
        control(DeviceEvent::AcquireFloor {
            epoch,
            interrupted: None,
        })
    }

    #[test]
    fn a_fresh_user_epoch_preempts_a_numerically_higher_proactive_epoch() {
        let mut turns = TurnCoordinator::default();
        let epoch = TurnEpoch::FIRST_PROACTIVE;
        assert_eq!(
            turns.apply(Event::StartProactive, NOW),
            Decision::StartProactive { epoch }
        );
        assert_eq!(turns.apply(acquire(epoch), NOW), Decision::Ignore);
        assert_eq!(
            turns.apply(acquire(USER), NOW),
            Decision::StartRecording {
                epoch: USER,
                preempted: Some(epoch),
                interrupted: None,
            }
        );
        assert_eq!(turns.apply(Event::StartProactive, NOW), Decision::Ignore);
        assert_eq!(turns.apply(acquire(USER), NOW), Decision::Ignore);
        assert_eq!(
            turns.apply(control(DeviceEvent::CancelFloor { epoch: USER }), NOW),
            Decision::End {
                epoch: USER,
                terminal: Terminal::Ended
            }
        );
        assert_eq!(
            turns.apply(control(DeviceEvent::CancelFloor { epoch: USER }), NOW),
            Decision::Ignore
        );
        assert_eq!(
            turns.apply(Event::StartProactive, NOW),
            Decision::StartProactive {
                epoch: epoch.next().unwrap()
            }
        );
    }

    #[test]
    fn recording_ignores_old_pcm_and_requires_commit_and_final_text_to_start_reply() {
        let mut turns = TurnCoordinator::default();
        turns.apply(acquire(USER), NOW);
        let epoch = USER.next().unwrap();
        turns.apply(acquire(epoch), NOW);
        assert_eq!(
            turns.apply(
                Event::RecordingAudio {
                    epoch: USER,
                    bytes: Some(2)
                },
                NOW
            ),
            Decision::Ignore
        );
        assert_eq!(
            turns.apply(control(DeviceEvent::CommitFloor { epoch: USER }), NOW),
            Decision::Ignore
        );
        assert_eq!(
            turns.apply(
                Event::RecordingAudio {
                    epoch,
                    bytes: Some(2)
                },
                NOW
            ),
            Decision::PushRecording
        );
        assert_eq!(
            turns.apply(control(DeviceEvent::CommitFloor { epoch }), NOW),
            Decision::SubmitRecording { bytes: 2 }
        );
        assert_eq!(
            turns.apply(control(DeviceEvent::CommitFloor { epoch }), NOW),
            Decision::Ignore
        );
        assert_eq!(
            turns.apply(
                Event::Transcript {
                    epoch,
                    outcome: TranscriptOutcome::Text
                },
                NOW
            ),
            Decision::StartReply
        );
    }

    #[test]
    fn zero_pcm_empty_final_transcript_and_recording_failure_each_close_the_floor() {
        let mut turns = TurnCoordinator::default();
        let mut epoch = USER;
        turns.apply(acquire(epoch), NOW);
        assert_eq!(
            turns.apply(control(DeviceEvent::CommitFloor { epoch }), NOW),
            Decision::End {
                epoch,
                terminal: Terminal::Ended
            }
        );
        epoch = epoch.next().unwrap();
        turns.apply(acquire(epoch), NOW);
        turns.apply(
            Event::RecordingAudio {
                epoch,
                bytes: Some(2),
            },
            NOW,
        );
        turns.apply(control(DeviceEvent::CommitFloor { epoch }), NOW);
        assert_eq!(
            turns.apply(
                Event::Transcript {
                    epoch,
                    outcome: TranscriptOutcome::Empty
                },
                NOW
            ),
            Decision::End {
                epoch,
                terminal: Terminal::Ended
            }
        );
        epoch = epoch.next().unwrap();
        turns.apply(acquire(epoch), NOW);
        assert_eq!(
            turns.apply(
                Event::RecordingAudio {
                    epoch,
                    bytes: Some(MAX_RECORDING_BYTES)
                },
                NOW
            ),
            Decision::PushRecording
        );
        assert_eq!(
            turns.apply(
                Event::RecordingAudio {
                    epoch,
                    bytes: Some(2)
                },
                NOW
            ),
            Decision::End {
                epoch,
                terminal: Terminal::Failed
            }
        );
        assert_eq!(
            turns.apply(control(DeviceEvent::CommitFloor { epoch }), NOW),
            Decision::Ignore
        );
        epoch = epoch.next().unwrap();
        turns.apply(acquire(epoch), NOW);
        assert_eq!(
            turns.apply(
                Event::Transcript {
                    epoch,
                    outcome: TranscriptOutcome::Text
                },
                NOW
            ),
            Decision::End {
                epoch,
                terminal: Terminal::Failed
            }
        );
    }

    #[test]
    fn only_one_lookahead_can_start_after_the_current_segment_is_acknowledged() {
        let mut turns = TurnCoordinator::default();
        let epoch = TurnEpoch::FIRST_PROACTIVE;
        turns.apply(Event::StartProactive, NOW);
        assert_eq!(
            turns.apply(Event::StartSegment { epoch, segment: 1 }, NOW),
            Decision::StartSegment
        );
        assert_eq!(
            turns.apply(Event::PrepareSegment { epoch, segment: 2 }, NOW),
            Decision::PrepareSegment
        );
        assert_eq!(
            turns.apply(Event::PrepareSegment { epoch, segment: 3 }, NOW),
            Decision::Ignore
        );
        assert_eq!(
            turns.apply(Event::StartSegment { epoch, segment: 2 }, NOW),
            Decision::Ignore
        );
        assert_eq!(
            turns.apply(control(DeviceEvent::PlaybackAck { epoch, segment: 1 }), NOW),
            Decision::Ignore
        );

        assert_eq!(
            turns.apply(
                Event::SegmentEndWritten {
                    epoch,
                    segment: 1,
                    samples: 320
                },
                NOW
            ),
            Decision::AwaitAcknowledgment
        );
        assert_eq!(
            turns.apply(control(DeviceEvent::PlaybackAck { epoch, segment: 1 }), NOW),
            Decision::Acknowledge { segment: 1 }
        );
        assert_eq!(
            turns.apply(Event::StartSegment { epoch, segment: 3 }, NOW),
            Decision::Ignore
        );
        assert_eq!(
            turns.apply(Event::StartSegment { epoch, segment: 2 }, NOW),
            Decision::StartSegment
        );
        assert_eq!(
            turns.apply(Event::PrepareSegment { epoch, segment: 3 }, NOW),
            Decision::PrepareSegment
        );

        assert_eq!(
            turns.apply(acquire(USER), NOW),
            Decision::StartRecording {
                epoch: USER,
                preempted: Some(epoch),
                interrupted: None,
            }
        );
        assert_eq!(
            turns.apply(Event::StartSegment { epoch, segment: 3 }, NOW),
            Decision::Ignore
        );
    }

    #[test]
    fn only_a_written_current_segment_can_be_acknowledged_once_before_its_deadline() {
        let mut turns = TurnCoordinator::default();
        let epoch = TurnEpoch::FIRST_PROACTIVE;
        turns.apply(Event::StartProactive, NOW);
        let ack = |epoch, segment| control(DeviceEvent::PlaybackAck { epoch, segment });
        assert_eq!(
            turns.apply(Event::StartSegment { epoch, segment: 1 }, NOW),
            Decision::StartSegment
        );
        assert_eq!(turns.apply(ack(epoch, 1), NOW), Decision::Ignore);
        let written_at = Duration::from_secs(8);
        assert_eq!(
            turns.apply(
                Event::SegmentEndWritten {
                    epoch,
                    segment: 1,
                    samples: 16_000
                },
                written_at
            ),
            Decision::AwaitAcknowledgment
        );
        assert_eq!(turns.ack_deadline(), Some(Duration::from_secs(11)));
        assert_eq!(turns.apply(ack(USER, 1), written_at), Decision::Ignore);
        assert_eq!(
            turns.apply(ack(epoch, 1), written_at),
            Decision::Acknowledge { segment: 1 }
        );
        assert_eq!(turns.apply(ack(epoch, 1), written_at), Decision::Ignore);
        turns.apply(Event::StartSegment { epoch, segment: 2 }, written_at);
        turns.apply(
            Event::SegmentEndWritten {
                epoch,
                segment: 2,
                samples: 16_000,
            },
            written_at,
        );
        let deadline = Duration::from_secs(11);
        assert_eq!(
            turns.apply(Event::Tick, deadline - Duration::from_nanos(1)),
            Decision::Ignore
        );
        assert_eq!(turns.apply(ack(epoch, 2), deadline), Decision::Ignore);
        assert_eq!(
            turns.apply(Event::Tick, deadline),
            Decision::End {
                epoch,
                terminal: Terminal::Failed
            }
        );
        assert_eq!(turns.apply(Event::Tick, deadline), Decision::Ignore);
    }
}
