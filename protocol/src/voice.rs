//! Push-to-talk messages for the Voice Server and its device.
//!
//! The device sends [`DeviceEvent`] as JSON text and sends 16 kHz signed
//! little-endian mono PCM in binary messages between `button_down` and
//! `button_up`. The server sends [`VoiceEvent`] as JSON text and Spoken segment
//! PCM as binary [`DownlinkAudio`] messages of up to one nominal batch. A
//! `segment_end` follows that Spoken segment's PCM. The device sends its Playback
//! acknowledgment (`playback_ack`) after playing all of it. Segment IDs increase
//! strictly within a connection. A new press or disconnect invalidates unconfirmed
//! playback and pending acknowledgments.
//!
//! A device can offer a fresh connection UUID in the WebSocket upgrade. On that
//! connection, foreground turn IDs are the one-based ordinal of ButtonDown
//! messages in socket order. Idle announcement turns use a separate ID range
//! and are announced before their audio. Control messages and PCM otherwise keep
//! their existing wire format.

use std::{error::Error, fmt, mem::size_of};

use serde::{Deserialize, Serialize};

use crate::{SAMPLES_PER_FRAME, decode_pcm, encode_pcm};

const SEGMENT_HEADER_BYTES: usize = size_of::<u64>();
const MAX_DOWNLINK_PCM_BYTES: usize = SAMPLES_PER_FRAME * size_of::<i16>();

/// Maximum total size of one binary downlink message, including its segment ID.
pub const MAX_DOWNLINK_AUDIO_BYTES: usize = SEGMENT_HEADER_BYTES + MAX_DOWNLINK_PCM_BYTES;

/// Maximum size of an uplink PCM message, matching the server socket's limit.
pub const MAX_UPLINK_AUDIO_BYTES: usize = 64 * 1024;

/// WebSocket request header carrying a fresh device-generated UUID v4.
pub const CONNECTION_ID_HEADER: &str = "x-ursa-connection-id";

/// The high bit distinguishes idle announcement turns from foreground presses.
pub const IDLE_TURN_BIT: u64 = 1 << 63;

/// Text control events sent by the device.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DeviceEvent {
    ButtonDown,
    ButtonUp,
    PlaybackAck { segment: u64 },
}

impl DeviceEvent {
    /// Encodes one JSON text message.
    pub fn encode_text(&self) -> serde_json::Result<String> {
        serde_json::to_string(self)
    }

    /// Decodes one complete JSON text message.
    pub fn decode_text(bytes: &[u8]) -> serde_json::Result<Self> {
        serde_json::from_slice(bytes)
    }
}

/// Text control events sent by the Voice Server.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum VoiceEvent {
    Recording,
    /// Begins an idle announcement on a connection that offered a UUID.
    TurnStarted {
        turn: u64,
    },
    SegmentEnd {
        segment: u64,
    },
    PlaybackConfirmed {
        segment: u64,
    },
    PlaybackAckIgnored {
        segment: u64,
    },
    Interrupted {
        unconfirmed: Vec<u64>,
    },
    TurnFailed,
}

impl VoiceEvent {
    /// Encodes one JSON text message.
    pub fn encode_text(&self) -> serde_json::Result<String> {
        serde_json::to_string(self)
    }

    /// Decodes one complete JSON text message.
    pub fn decode_text(bytes: &[u8]) -> serde_json::Result<Self> {
        serde_json::from_slice(bytes)
    }
}

/// One block of PCM belonging to a Spoken segment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownlinkAudio {
    pub segment: u64,
    pub samples: Vec<i16>,
}

impl DownlinkAudio {
    /// Encodes the little-endian segment ID followed by the PCM samples.
    ///
    /// # Errors
    /// Returns an error for an empty block or one exceeding a nominal batch.
    pub fn encode(&self) -> Result<Vec<u8>, AudioFrameError> {
        if self.samples.len() > SAMPLES_PER_FRAME {
            return Err(AudioFrameError::PayloadTooLong);
        }
        if self.samples.is_empty() {
            return Err(AudioFrameError::EmptyPayload);
        }
        let pcm = encode_pcm(&self.samples);
        let mut bytes = Vec::with_capacity(SEGMENT_HEADER_BYTES + pcm.len());
        bytes.extend_from_slice(&self.segment.to_le_bytes());
        bytes.extend_from_slice(&pcm);
        Ok(bytes)
    }

    /// Reads the segment ID even when the PCM payload is invalid.
    pub fn segment_id(bytes: &[u8]) -> Option<u64> {
        bytes.first_chunk().copied().map(u64::from_le_bytes)
    }

    /// Decodes a complete binary WebSocket message.
    ///
    /// # Errors
    /// Returns an error for a truncated header or an invalid PCM payload.
    pub fn decode(bytes: &[u8]) -> Result<Self, AudioFrameError> {
        let (header, pcm) = bytes
            .split_first_chunk()
            .ok_or(AudioFrameError::TruncatedHeader)?;
        validate_pcm(pcm, MAX_DOWNLINK_PCM_BYTES)?;
        Ok(Self {
            segment: u64::from_le_bytes(*header),
            samples: decode_pcm(pcm).ok_or(AudioFrameError::OddPayloadLength)?,
        })
    }
}

/// Why a binary voice message cannot be interpreted as a PCM frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioFrameError {
    TruncatedHeader,
    EmptyPayload,
    OddPayloadLength,
    PayloadTooLong,
}

impl fmt::Display for AudioFrameError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::TruncatedHeader => "truncated Spoken segment header",
            Self::EmptyPayload => "empty PCM payload",
            Self::OddPayloadLength => "odd PCM payload length",
            Self::PayloadTooLong => "PCM payload exceeds the frame limit",
        })
    }
}

impl Error for AudioFrameError {}

/// Validates the device's raw PCM message without allocating or decoding samples.
///
/// Shares the single uplink PCM frame bound ([`crate::MAX_UPLINK_PCM_BYTES`]) with
/// [`crate::validate_uplink_pcm`].
///
/// # Errors
/// Returns an error for an empty, odd-length, or oversized PCM payload.
pub fn validate_uplink_audio(bytes: &[u8]) -> Result<(), AudioFrameError> {
    validate_pcm(bytes, crate::MAX_UPLINK_PCM_BYTES)
}

fn validate_pcm(bytes: &[u8], limit: usize) -> Result<(), AudioFrameError> {
    if bytes.is_empty() {
        Err(AudioFrameError::EmptyPayload)
    } else if bytes.len() > limit {
        Err(AudioFrameError::PayloadTooLong)
    } else if !bytes.len().is_multiple_of(size_of::<i16>()) {
        Err(AudioFrameError::OddPayloadLength)
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SAMPLES_PER_FRAME;

    const SHORT_FRAME: [u8; 12] = [8, 7, 6, 5, 4, 3, 2, 1, 0x85, 0xff, 0xc8, 0x01];

    #[test]
    fn spoken_segment_round_trips_a_nominal_pcm_batch() {
        let frame = DownlinkAudio {
            segment: 0x0102_0304_0506_0708,
            samples: (0..SAMPLES_PER_FRAME as i16)
                .map(|sample| -sample)
                .collect(),
        };
        let bytes = frame.encode().unwrap();
        assert_eq!(bytes.len(), 648);
        assert_eq!(&bytes[..8], &SHORT_FRAME[..8]);
        assert_eq!(DownlinkAudio::decode(&bytes), Ok(frame));
    }

    #[test]
    fn spoken_segment_accepts_a_short_tail_block() {
        let frame = DownlinkAudio {
            segment: 0x0102_0304_0506_0708,
            samples: vec![-123, 456],
        };
        assert_eq!(frame.encode().unwrap(), SHORT_FRAME);
        assert_eq!(DownlinkAudio::decode(&SHORT_FRAME), Ok(frame));
    }

    #[test]
    fn spoken_segment_requires_a_complete_header_before_decoding() {
        let (first, last) = SHORT_FRAME.split_at(5);
        assert_eq!(
            DownlinkAudio::decode(first),
            Err(AudioFrameError::TruncatedHeader)
        );
        assert_eq!(
            DownlinkAudio::decode(&[first, last].concat())
                .unwrap()
                .samples,
            [-123, 456]
        );
    }

    #[test]
    fn spoken_segment_id_can_be_read_from_malformed_pcm() {
        assert_eq!(DownlinkAudio::segment_id(&SHORT_FRAME[..7]), None);
        for length in [8, 9] {
            assert_eq!(
                DownlinkAudio::segment_id(&SHORT_FRAME[..length]),
                Some(0x0102_0304_0506_0708)
            );
        }
    }

    #[test]
    fn idle_turn_signal_round_trips_its_reserved_id() {
        let event = VoiceEvent::TurnStarted {
            turn: IDLE_TURN_BIT | 1,
        };
        let wire = r#"{"type":"turn_started","turn":9223372036854775809}"#;
        assert_eq!(event.encode_text().unwrap(), wire);
        assert_eq!(VoiceEvent::decode_text(wire.as_bytes()).unwrap(), event);
    }

    #[test]
    fn spoken_segment_rejects_empty_odd_and_over_limit_payloads() {
        assert_eq!(
            DownlinkAudio::decode(&SHORT_FRAME[..8]),
            Err(AudioFrameError::EmptyPayload)
        );
        assert_eq!(
            DownlinkAudio::decode(&SHORT_FRAME[..9]),
            Err(AudioFrameError::OddPayloadLength)
        );
        let oversized = DownlinkAudio {
            segment: 7,
            samples: vec![0; SAMPLES_PER_FRAME + 1],
        };
        assert_eq!(oversized.encode(), Err(AudioFrameError::PayloadTooLong));
        assert_eq!(
            DownlinkAudio::decode(&[0; 650]),
            Err(AudioFrameError::PayloadTooLong)
        );
        let empty = DownlinkAudio {
            segment: 7,
            samples: vec![],
        };
        assert_eq!(empty.encode(), Err(AudioFrameError::EmptyPayload));
    }

    #[test]
    fn spoken_segment_pcm_is_rejected_as_a_text_event() {
        assert!(
            VoiceEvent::decode_text(br#"{"type":"audio","segment":7,"samples":[1,2]}"#).is_err()
        );
    }

    #[test]
    fn uplink_pcm_has_no_segment_header_and_is_bounded() {
        assert_eq!(validate_uplink_audio(&SHORT_FRAME[8..]), Ok(()));
        assert_eq!(
            validate_uplink_audio(&[]),
            Err(AudioFrameError::EmptyPayload)
        );
        assert_eq!(
            validate_uplink_audio(&[0]),
            Err(AudioFrameError::OddPayloadLength)
        );
        assert_eq!(
            validate_uplink_audio(&[0; crate::MAX_UPLINK_PCM_BYTES]),
            Ok(())
        );
        assert_eq!(
            validate_uplink_audio(&[0; crate::MAX_UPLINK_PCM_BYTES + 2]),
            Err(AudioFrameError::PayloadTooLong)
        );
    }
}
