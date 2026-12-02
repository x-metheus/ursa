use std::{error::Error, fmt, io};

use protocol::voice::{DeviceEvent, DownlinkAudio, VoiceEvent};

#[derive(Debug, PartialEq, Eq)]
pub(super) enum UplinkFrame {
    Control(DeviceEvent),
    Audio(Vec<u8>),
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum DownlinkFrame {
    Control(VoiceEvent),
    Audio(DownlinkAudio),
}

/// The device side of a Voice Server session, including connection liveness.
pub(super) trait DeviceTransport: Send {
    /// Wait for the next device frame or return `None` on a clean disconnect.
    /// Cancellation preserves any partially received frame.
    fn recv(&mut self) -> impl Future<Output = Result<Option<UplinkFrame>, TransportError>> + Send;

    /// Accept the frame from its slot and finish writing it. Before acceptance,
    /// cancellation leaves the slot intact. After acceptance, the transport owns
    /// any remaining write, and resuming this call with the empty slot drains it.
    fn send(
        &mut self,
        frame: &mut Option<DownlinkFrame>,
    ) -> impl Future<Output = Result<(), TransportError>> + Send;

    /// Finish closing the connection. Cancellation drops the connection.
    fn close(self) -> impl Future<Output = Result<(), TransportError>> + Send;
}

#[derive(Debug)]
pub(super) enum TransportError {
    ReadIdle,
    WriteTimeout,
    Io(io::Error),
    Encode(Box<dyn Error + Send + Sync>),
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReadIdle => f.write_str("device read idle timeout"),
            Self::WriteTimeout => f.write_str("device write timeout"),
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
            Self::ReadIdle | Self::WriteTimeout => None,
        }
    }
}

impl From<io::Error> for TransportError {
    fn from(error: io::Error) -> Self {
        Self::Io(error)
    }
}
