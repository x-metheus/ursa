use std::{error::Error, fmt, io};

use protocol::voice::{DeviceEvent, DownlinkAudio, TurnEpoch, VoiceEvent};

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
    pub(super) fn playback_write(&self) -> Option<PlaybackWrite> {
        match self {
            Self::Audio(audio) => Some(PlaybackWrite::Audio {
                epoch: audio.epoch,
                segment: audio.segment,
                samples: audio.samples.len(),
            }),
            Self::Control(VoiceEvent::SegmentEnd { epoch, segment }) => {
                Some(PlaybackWrite::SegmentEnd {
                    epoch: *epoch,
                    segment: *segment,
                })
            }
            Self::Control(_) => None,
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

/// The device side of a Voice Server session, including connection liveness.
pub(super) trait DeviceTransport: Send {
    /// Device-offered UUID for this socket.
    fn correlation_id(&self) -> uuid::Uuid;

    /// Wait for the next device event, writing queued frames while it waits.
    /// `Written` reports a playback frame flushed to the connection, before any
    /// uplink that follows that write. `None` is a clean disconnect.
    /// Cancellation preserves any partially received frame and queued writes.
    fn recv(&mut self) -> impl Future<Output = Result<Option<UplinkEvent>, TransportError>> + Send;

    /// Queue one frame without waiting. `Err(TransportError::Overflow)` means the
    /// device has not accepted enough frames to keep up with this turn.
    fn write(&mut self, frame: DownlinkFrame) -> Result<(), TransportError>;

    /// Frames the queue still accepts.
    fn write_room(&self) -> usize;

    /// Drop PCM and segment end frames that have not started writing. Keep other
    /// control frames in order. A frame already writing must finish in wire order.
    fn discard_queued_playback(&mut self);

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
