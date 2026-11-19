//! Push-to-talk messages for the Voice Server and its device.
//!
//! The device sends [`DeviceEvent`] as JSON text and sends 16 kHz signed
//! little-endian mono PCM in binary messages between `button_down` and
//! `button_up`. It may use the nominal [`crate::SAMPLES_PER_FRAME`] batch size.
//! The server sends [`VoiceEvent`] as JSON text, including PCM in `audio`
//! messages of up to one nominal batch. A `segment_end` follows that Spoken
//! segment's PCM. The device sends `playback_ack` only after playing all of it.
//! Segment IDs are strictly increasing within a connection. A new press or
//! disconnect invalidates unconfirmed playback and pending acknowledgments.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DeviceEvent {
    ButtonDown,
    ButtonUp,
    PlaybackAck { segment: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum VoiceEvent {
    Recording,
    Audio { segment: u64, samples: Vec<i16> },
    SegmentEnd { segment: u64 },
    PlaybackConfirmed { segment: u64 },
    PlaybackAckIgnored { segment: u64 },
    Interrupted { unconfirmed: Vec<u64> },
    TurnFailed,
}
