use std::{error::Error, fmt, io};

use protocol::voice::{DeviceEvent, DownlinkAudio, VoiceEvent};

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

#[cfg(test)]
impl DownlinkFrame {
    /// Audio can be discarded before the device accepts it.
    pub(super) fn is_audio(&self) -> bool {
        matches!(self, Self::Audio(_))
    }
}

/// A device event or a wake-up that the bounded write queue has room again.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum UplinkEvent {
    Frame(UplinkFrame),
    /// The device accepted queued frames, so a producer throttled on `write_room`
    /// may continue.
    Writable,
}

/// Frames the transport may hold for a device that is not draining.
/// An audio frame is `protocol::FRAME_MS` (20 ms) of PCM, so this is
/// 50 frames (1 s) of audio plus `WRITE_CONTROL_HEADROOM` control frames.
pub(super) const WRITE_QUEUE_FRAMES: usize = 56;

/// Room kept for the control frames one turn needs (Interrupted, Recording,
/// SegmentEnd, TurnFailed, PlaybackConfirmed, PlaybackAckIgnored). Audio is only
/// produced while the queue still has more room than this, so a slow device
/// throttles synthesis instead of racing the queue.
pub(super) const WRITE_CONTROL_HEADROOM: usize = 6;

/// The device side of a Voice Server session, including connection liveness.
pub(super) trait DeviceTransport: Send {
    /// Device-offered trace ID for this socket, when correlation is supported.
    fn correlation_id(&self) -> Option<uuid::Uuid> {
        None
    }

    /// Wait for the next device event, writing queued frames while it waits.
    /// `Writable` reports progress draining the write queue. `None` is a clean disconnect.
    /// Cancellation preserves any partially received frame and queued writes.
    fn recv(&mut self) -> impl Future<Output = Result<Option<UplinkEvent>, TransportError>> + Send;

    /// Queue one frame without waiting. `Err(TransportError::Overflow)` means the
    /// device has not accepted enough frames to keep up with this turn.
    fn write(&mut self, frame: DownlinkFrame) -> Result<(), TransportError>;

    /// Frames the queue still accepts.
    fn write_room(&self) -> usize;

    /// Drop queued audio frames the device has not accepted yet, keeping queued
    /// control frames in order. Used when a turn is interrupted or failed so the
    /// device never plays audio from a segment the server gave up on.
    fn discard_queued_audio(&mut self);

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
