use std::{collections::VecDeque, error::Error, fmt, io, time::Duration};

use protocol::voice::{DeviceEvent, DownlinkAudio, PlayoutCursor, TurnEpoch, VoiceEvent};
use tokio::time::Instant;

/// Leave room in the device's jitter buffer for its prebuffer and network jitter.
pub(super) const PLAYBACK_HEADROOM: Duration = Duration::from_millis(200);

pub(super) fn pcm_duration(samples: u64) -> Duration {
    let rate = u64::from(protocol::SAMPLE_RATE_HZ);
    let nanos = (samples % rate) * 1_000_000_000 / rate;
    Duration::new(samples / rate, nanos as u32)
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum UplinkFrame {
    Control(DeviceEvent),
    Audio(Vec<u8>),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum DownlinkFrame {
    Control(VoiceEvent),
    Audio(DownlinkAudio),
}

impl DownlinkFrame {
    pub(super) fn write_class(&self) -> WriteClass {
        match self {
            Self::Audio(audio) => WriteClass::Playback(PlaybackWrite::Audio {
                epoch: audio.epoch,
                segment: audio.segment,
                samples: audio.samples.len(),
            }),
            Self::Control(VoiceEvent::SegmentEnd { epoch, segment }) => {
                WriteClass::Playback(PlaybackWrite::SegmentEnd {
                    epoch: *epoch,
                    segment: *segment,
                })
            }
            Self::Control(VoiceEvent::TurnState { epoch, .. }) => WriteClass::Progress(*epoch),
            Self::Control(_) => WriteClass::Control,
        }
    }
}

/// Segment frames whose completed writes advance playback.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PlaybackWrite {
    Audio {
        epoch: TurnEpoch,
        segment: u64,
        samples: usize,
    },
    SegmentEnd {
        epoch: TurnEpoch,
        segment: u64,
    },
}

/// A positive cursor cannot cover queued audio. One staged frame can already be on the peer
/// before the local flush completes, so include it only for the matching epoch and segment.
pub(super) fn confirmed_cursor_samples(
    cursor: PlayoutCursor,
    epoch: TurnEpoch,
    segment: u64,
    written: u64,
    staged: Option<PlaybackWrite>,
) -> Option<u64> {
    let pending = staged_audio_samples(staged, epoch, segment);
    (cursor.segment == segment && (1..=written + pending).contains(&cursor.played_samples))
        .then_some(cursor.played_samples)
}

pub(super) fn staged_audio_samples(
    staged: Option<PlaybackWrite>,
    epoch: TurnEpoch,
    segment: u64,
) -> u64 {
    match staged {
        Some(PlaybackWrite::Audio {
            epoch: writing_epoch,
            segment: writing_segment,
            samples,
        }) if epoch == writing_epoch && segment == writing_segment => samples as u64,
        _ => 0,
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum UplinkEvent {
    Frame(UplinkFrame),
    Written(PlaybackWrite),
    /// A control frame was written and the queue may have room again.
    Writable,
}

/// Maximum number of frames queued for a device that is not draining.
/// A session waits for each PCM write to complete before queuing another.
pub(super) const WRITE_QUEUE_FRAMES: usize = 56;

/// Reserve room for floor transitions and terminal signals. A slow device
/// throttles synthesis before these control frames exhaust the queue.
pub(super) const WRITE_CONTROL_HEADROOM: usize = 6;

#[derive(Clone, Copy)]
pub(super) enum WriteClass {
    Control,
    Progress(TurnEpoch),
    Playback(PlaybackWrite),
}

impl WriteClass {
    fn obsolete_for(self, epoch: TurnEpoch) -> bool {
        match self {
            Self::Control => false,
            Self::Progress(written)
            | Self::Playback(
                PlaybackWrite::Audio { epoch: written, .. }
                | PlaybackWrite::SegmentEnd { epoch: written, .. },
            ) => written == epoch,
        }
    }

    pub(super) fn completion(self) -> Option<PlaybackWrite> {
        match self {
            Self::Playback(write) => Some(write),
            _ => None,
        }
    }
}

/// Bounded FIFO shared by the WebSocket and simulated device adapters.
pub(super) struct WriteQueue<T> {
    frames: VecDeque<(T, WriteClass)>,
    tail: Option<(TurnEpoch, u64, Instant)>,
}

impl<T> WriteQueue<T> {
    pub(super) fn new() -> Self {
        Self {
            frames: VecDeque::new(),
            tail: None,
        }
    }

    pub(super) fn push(&mut self, frame: T, class: WriteClass) -> Result<(), TransportError> {
        let reserved = matches!(class, WriteClass::Playback(PlaybackWrite::Audio { .. }))
            && !self.playback_room();
        if reserved || self.frames.len() == WRITE_QUEUE_FRAMES {
            return Err(TransportError::Overflow);
        }
        self.frames.push_back((frame, class));
        Ok(())
    }

    pub(super) fn playback_room(&self) -> bool {
        self.frames.len() < WRITE_QUEUE_FRAMES - WRITE_CONTROL_HEADROOM
    }

    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.frames.is_empty()
    }

    /// An audio frame becomes eligible when sending it would fit the playback lead.
    pub(super) fn ready_at(&self) -> Option<Instant> {
        let (
            _,
            WriteClass::Playback(PlaybackWrite::Audio {
                epoch,
                segment,
                samples,
            }),
        ) = self.frames.front()?
        else {
            return None;
        };
        let (tail_epoch, tail_segment, tail) = self.tail?;
        if (*epoch, *segment) != (tail_epoch, tail_segment) {
            return None;
        }
        (tail + pcm_duration(*samples as u64)).checked_sub(PLAYBACK_HEADROOM)
    }

    pub(super) fn pop(&mut self) -> Option<(T, WriteClass)> {
        self.frames.pop_front()
    }

    pub(super) fn written(&mut self, write: PlaybackWrite, now: Instant) {
        if let PlaybackWrite::Audio {
            epoch,
            segment,
            samples,
        } = write
        {
            // A stalled write drains the previous lead. Completions cannot build a backlog.
            let start = match self.tail {
                Some((previous_epoch, previous_segment, tail))
                    if (epoch, segment) == (previous_epoch, previous_segment) =>
                {
                    tail.max(now)
                }
                _ => now,
            };
            self.tail = Some((epoch, segment, start + pcm_duration(samples as u64)));
        }
    }

    pub(super) fn discard_playback(&mut self, epoch: TurnEpoch) {
        self.frames.retain(|(_, class)| !class.obsolete_for(epoch));
        if self.tail.is_some_and(|(played, _, _)| played == epoch) {
            self.tail = None;
        }
    }
}

/// The device side of a Voice Server session, including connection liveness.
pub(super) trait DeviceTransport: Send {
    /// Device-offered UUID for this socket.
    fn correlation_id(&self) -> uuid::Uuid;

    /// Wait for the next device event, writing queued frames while it waits.
    /// `Written` reports a playback frame flushed to the connection, before any
    /// uplink that follows that write. `None` is a clean disconnect.
    /// Cancellation preserves any partially received frame and queued writes.
    fn recv(&mut self) -> impl Future<Output = Result<Option<UplinkEvent>, TransportError>> + Send;

    /// Take an ACK the adapter already read while reporting a write completion.
    /// This cannot read the socket or advance its write queue.
    fn take_buffered_ack(&mut self) -> Option<(DeviceEvent, Instant)> {
        None
    }

    /// Queue one frame without waiting. `Err(TransportError::Overflow)` means the
    /// device has not accepted enough frames to keep up with this turn.
    fn write(&mut self, frame: DownlinkFrame) -> Result<(), TransportError>;

    /// Whether playback can advance while keeping capacity for floor and terminal signals.
    fn playback_room(&self) -> bool;

    /// A playback frame staged in the socket that the peer may have read before we report `Written`.
    fn in_flight_playback(&self) -> Option<PlaybackWrite> {
        None
    }

    /// Drop an epoch's queued audio, segment ends and progress. A frame already
    /// writing must finish in wire order. Floor and terminal signals stay queued.
    fn discard_queued_playback(&mut self, epoch: TurnEpoch);

    /// Finish closing the connection. Cancellation drops the connection.
    fn close(self) -> impl Future<Output = Result<(), TransportError>> + Send;
}

#[derive(Debug)]
pub(super) enum TransportError {
    ReadIdle,
    WriteTimeout,
    Overflow,
    Io(io::Error),
    Encode(Box<dyn Error + Send + Sync>),
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReadIdle => f.write_str("device read idle timeout"),
            Self::WriteTimeout => f.write_str("device write timeout"),
            Self::Overflow => f.write_str("device write queue is full"),
            Self::Io(error) => write!(f, "device transport: {error}"),
            Self::Encode(error) => write!(f, "encoding a downlink frame: {error}"),
        }
    }
}

impl Error for TransportError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Encode(error) => Some(error.as_ref()),
            Self::ReadIdle | Self::WriteTimeout | Self::Overflow => None,
        }
    }
}

impl From<io::Error> for TransportError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cursor_can_cover_only_written_pcm_and_the_matching_staged_write() {
        let epoch = TurnEpoch::FIRST_USER;
        let segment = 7;
        let cursor = |played_samples| PlayoutCursor {
            segment,
            played_samples,
        };
        let staged = |epoch, segment| {
            Some(PlaybackWrite::Audio {
                epoch,
                segment,
                samples: 20,
            })
        };
        assert_eq!(
            confirmed_cursor_samples(cursor(0), epoch, segment, 10, None),
            None
        );
        assert_eq!(
            confirmed_cursor_samples(cursor(10), epoch, segment, 10, None),
            Some(10)
        );
        assert_eq!(
            confirmed_cursor_samples(cursor(11), epoch, segment, 10, None),
            None
        );
        assert_eq!(
            confirmed_cursor_samples(cursor(30), epoch, segment, 10, staged(epoch, segment)),
            Some(30)
        );
        assert_eq!(
            confirmed_cursor_samples(cursor(31), epoch, segment, 10, staged(epoch, segment)),
            None
        );
        assert_eq!(
            confirmed_cursor_samples(
                cursor(30),
                epoch,
                segment,
                10,
                staged(epoch.next().unwrap(), segment)
            ),
            None
        );
        assert_eq!(
            confirmed_cursor_samples(cursor(30), epoch, segment, 10, staged(epoch, segment + 1)),
            None
        );
    }
}
