//! Epoch-fenced control and 16 kHz mono signed little-endian PCM for push-to-talk.

use std::{error::Error, fmt, mem::size_of};

use serde::{Deserialize, Serialize};

use crate::{SAMPLE_RATE_HZ, SAMPLES_PER_FRAME, decode_pcm};

const EPOCH_BYTES: usize = size_of::<u64>();
const SEGMENT_BYTES: usize = size_of::<u64>();
const DOWNLINK_HEADER_BYTES: usize = EPOCH_BYTES + SEGMENT_BYTES;
// A device message can hold up to one 100 ms ASR upload unit.
const MAX_UPLINK_PCM_BYTES: usize = (SAMPLE_RATE_HZ as usize / 10) * size_of::<i16>();
const MAX_DOWNLINK_PCM_BYTES: usize = SAMPLES_PER_FRAME * size_of::<i16>();

/// Maximum downlink binary message length including epoch and segment headers.
pub const MAX_DOWNLINK_AUDIO_BYTES: usize = DOWNLINK_HEADER_BYTES + MAX_DOWNLINK_PCM_BYTES;
/// Maximum uplink binary message length including the epoch header.
pub const MAX_UPLINK_AUDIO_BYTES: usize = EPOCH_BYTES + MAX_UPLINK_PCM_BYTES;
/// WebSocket upgrade header containing the fresh connection UUID.
pub const CONNECTION_ID_HEADER: &str = "x-ursa-connection-id";
/// Maximum epoch that can be represented exactly as a JSON integer.
pub const MAX_TURN_EPOCH: u64 = (1 << 53) - 1;

/// A connection-local turn identifier within the exact JSON integer range.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Deserialize, Serialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct TurnEpoch(u64);

impl TurnEpoch {
    pub const FIRST_USER: Self = Self(1);
    pub const FIRST_PROACTIVE: Self = Self(2);

    pub const fn new(value: u64) -> Option<Self> {
        if value > 0 && value <= MAX_TURN_EPOCH {
            Some(Self(value))
        } else {
            None
        }
    }

    pub fn next(self) -> Option<Self> {
        Self::new(self.0 + 2)
    }

    pub fn origin(self) -> TurnOrigin {
        if self.0 & 1 == 1 {
            TurnOrigin::User
        } else {
            TurnOrigin::Proactive
        }
    }

    fn decode(bytes: &[u8]) -> Result<(Self, &[u8]), AudioFrameError> {
        let (epoch, rest) = bytes
            .split_first_chunk()
            .ok_or(AudioFrameError::TruncatedHeader)?;
        Ok((Self::try_from(u64::from_le_bytes(*epoch))?, rest))
    }
}

impl TryFrom<u64> for TurnEpoch {
    type Error = AudioFrameError;

    fn try_from(value: u64) -> Result<Self, Self::Error> {
        Self::new(value).ok_or(AudioFrameError::InvalidEpoch)
    }
}

impl From<TurnEpoch> for u64 {
    fn from(epoch: TurnEpoch) -> Self {
        epoch.0
    }
}

impl fmt::Display for TurnEpoch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnOrigin {
    User,
    Proactive,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnPhase {
    Working,
}

/// The device's hardware-confirmed lower bound on playout of a spoken segment.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct PlayoutCursor {
    pub segment: u64,
    /// Segment PCM samples, excluding underrun padding and audio still waiting to play.
    pub played_samples: u64,
}

/// Text control events sent by the device.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum DeviceEvent {
    AcquireFloor {
        epoch: TurnEpoch,
        interrupted: Option<PlayoutCursor>,
    },
    CommitFloor {
        epoch: TurnEpoch,
    },
    CancelFloor {
        epoch: TurnEpoch,
    },
    PlaybackAck {
        epoch: TurnEpoch,
        segment: u64,
    },
}

impl DeviceEvent {
    pub fn encode_text(&self) -> serde_json::Result<String> {
        serde_json::to_string(self)
    }

    pub fn decode_text(bytes: &[u8]) -> serde_json::Result<Self> {
        serde_json::from_slice(bytes)
    }
}

/// Text control events sent by the Voice Server.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
pub enum VoiceEvent {
    TurnStarted {
        epoch: TurnEpoch,
        origin: TurnOrigin,
    },
    TurnState {
        epoch: TurnEpoch,
        phase: TurnPhase,
    },
    SegmentEnd {
        epoch: TurnEpoch,
        segment: u64,
    },
    TurnEnded {
        epoch: TurnEpoch,
    },
    TurnFailed {
        epoch: TurnEpoch,
    },
}

impl VoiceEvent {
    pub fn encode_text(&self) -> serde_json::Result<String> {
        serde_json::to_string(self)
    }

    pub fn decode_text(bytes: &[u8]) -> serde_json::Result<Self> {
        serde_json::from_slice(bytes)
    }
}

/// One device recording block with its user epoch and raw PCM for ASR.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UplinkAudio<'a> {
    pub epoch: TurnEpoch,
    pub pcm: &'a [u8],
}

impl<'a> UplinkAudio<'a> {
    pub fn encode(self) -> Result<Vec<u8>, AudioFrameError> {
        validate_pcm(self.pcm, MAX_UPLINK_PCM_BYTES)?;
        let mut bytes = Vec::with_capacity(EPOCH_BYTES + self.pcm.len());
        bytes.extend_from_slice(&self.epoch.0.to_le_bytes());
        bytes.extend_from_slice(self.pcm);
        Ok(bytes)
    }

    /// Frames recorded samples without an intermediate raw PCM allocation.
    pub fn encode_samples(epoch: TurnEpoch, samples: &[i16]) -> Result<Vec<u8>, AudioFrameError> {
        encode_samples(&[epoch.0], samples, MAX_UPLINK_PCM_BYTES / size_of::<i16>())
    }

    /// Identifies the turn even if its PCM is malformed.
    pub fn epoch(bytes: &[u8]) -> Option<TurnEpoch> {
        TurnEpoch::decode(bytes).ok().map(|(epoch, _)| epoch)
    }

    pub fn decode(bytes: &'a [u8]) -> Result<Self, AudioFrameError> {
        let (epoch, pcm) = TurnEpoch::decode(bytes)?;
        validate_pcm(pcm, MAX_UPLINK_PCM_BYTES)?;
        Ok(Self { epoch, pcm })
    }
}

/// One server PCM block with its turn epoch and Spoken segment ID.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownlinkAudio {
    pub epoch: TurnEpoch,
    pub segment: u64,
    pub samples: Vec<i16>,
}

impl DownlinkAudio {
    pub fn encode(&self) -> Result<Vec<u8>, AudioFrameError> {
        encode_samples(
            &[self.epoch.0, self.segment],
            &self.samples,
            SAMPLES_PER_FRAME,
        )
    }

    /// Identifies the turn and, if present, the segment even for malformed PCM.
    pub fn identity(bytes: &[u8]) -> Option<(TurnEpoch, Option<u64>)> {
        let (epoch, rest) = TurnEpoch::decode(bytes).ok()?;
        Some((epoch, rest.first_chunk().copied().map(u64::from_le_bytes)))
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, AudioFrameError> {
        let (epoch, rest) = TurnEpoch::decode(bytes)?;
        let (segment, pcm) = rest
            .split_first_chunk()
            .ok_or(AudioFrameError::TruncatedHeader)?;
        validate_pcm(pcm, MAX_DOWNLINK_PCM_BYTES)?;
        Ok(Self {
            epoch,
            segment: u64::from_le_bytes(*segment),
            samples: decode_pcm(pcm).ok_or(AudioFrameError::OddPayloadLength)?,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AudioFrameError {
    TruncatedHeader,
    InvalidEpoch,
    EmptyPayload,
    OddPayloadLength,
    PayloadTooLong,
}

impl fmt::Display for AudioFrameError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::TruncatedHeader => "truncated voice frame header",
            Self::InvalidEpoch => "turn epoch outside the exact JSON integer range",
            Self::EmptyPayload => "empty PCM payload",
            Self::OddPayloadLength => "odd PCM payload length",
            Self::PayloadTooLong => "PCM payload exceeds the frame limit",
        })
    }
}

impl Error for AudioFrameError {}

fn encode_samples(
    header: &[u64],
    samples: &[i16],
    limit: usize,
) -> Result<Vec<u8>, AudioFrameError> {
    if samples.is_empty() {
        return Err(AudioFrameError::EmptyPayload);
    }
    if samples.len() > limit {
        return Err(AudioFrameError::PayloadTooLong);
    }
    let mut bytes = Vec::with_capacity(size_of_val(header) + size_of_val(samples));
    for value in header {
        bytes.extend_from_slice(&value.to_le_bytes());
    }
    for sample in samples {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    Ok(bytes)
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

    #[test]
    fn the_control_contract_has_epoch_fenced_json_in_both_directions() {
        let epoch = TurnEpoch::FIRST_USER;
        for (event, json) in [
            (
                DeviceEvent::AcquireFloor {
                    epoch,
                    interrupted: None,
                },
                r#"{"type":"acquire_floor","epoch":1,"interrupted":null}"#,
            ),
            (
                DeviceEvent::AcquireFloor {
                    epoch,
                    interrupted: Some(PlayoutCursor {
                        segment: 9,
                        played_samples: 123,
                    }),
                },
                r#"{"type":"acquire_floor","epoch":1,"interrupted":{"segment":9,"played_samples":123}}"#,
            ),
            (
                DeviceEvent::CommitFloor { epoch },
                r#"{"type":"commit_floor","epoch":1}"#,
            ),
            (
                DeviceEvent::CancelFloor { epoch },
                r#"{"type":"cancel_floor","epoch":1}"#,
            ),
            (
                DeviceEvent::PlaybackAck { epoch, segment: 9 },
                r#"{"type":"playback_ack","epoch":1,"segment":9}"#,
            ),
        ] {
            assert_eq!(event.encode_text().unwrap(), json);
            assert_eq!(DeviceEvent::decode_text(json.as_bytes()).unwrap(), event);
        }
        for (event, json) in [
            (
                VoiceEvent::TurnStarted {
                    epoch,
                    origin: TurnOrigin::User,
                },
                r#"{"type":"turn_started","epoch":1,"origin":"user"}"#,
            ),
            (
                VoiceEvent::TurnStarted {
                    epoch: TurnEpoch::FIRST_PROACTIVE,
                    origin: TurnOrigin::Proactive,
                },
                r#"{"type":"turn_started","epoch":2,"origin":"proactive"}"#,
            ),
            (
                VoiceEvent::TurnState {
                    epoch,
                    phase: TurnPhase::Working,
                },
                r#"{"type":"turn_state","epoch":1,"phase":"working"}"#,
            ),
            (
                VoiceEvent::SegmentEnd { epoch, segment: 9 },
                r#"{"type":"segment_end","epoch":1,"segment":9}"#,
            ),
            (
                VoiceEvent::TurnEnded { epoch },
                r#"{"type":"turn_ended","epoch":1}"#,
            ),
            (
                VoiceEvent::TurnFailed { epoch },
                r#"{"type":"turn_failed","epoch":1}"#,
            ),
        ] {
            assert_eq!(event.encode_text().unwrap(), json);
            assert_eq!(VoiceEvent::decode_text(json.as_bytes()).unwrap(), event);
        }
        assert!(DeviceEvent::decode_text(br#"{"type":"button_down"}"#).is_err());
        assert!(DeviceEvent::decode_text(br#"{"type":"playback_ack","segment":9}"#).is_err());
        assert!(
            VoiceEvent::decode_text(br#"{"type":"audio","segment":9,"samples":[1,2]}"#).is_err()
        );
    }

    #[test]
    fn epoch_preserves_the_exact_json_range() {
        let last = TurnEpoch::new(9_007_199_254_740_991).unwrap();
        assert_eq!(last.origin(), TurnOrigin::User);
        assert_eq!(last.next(), None);
        let event = VoiceEvent::TurnEnded { epoch: last };
        let json = event.encode_text().unwrap();
        assert_eq!(VoiceEvent::decode_text(json.as_bytes()).unwrap(), event);
        for invalid in [0_u64, 9_007_199_254_740_992] {
            let json = format!(r#"{{"type":"turn_ended","epoch":{invalid}}}"#);
            assert!(VoiceEvent::decode_text(json.as_bytes()).is_err());
            assert_eq!(
                UplinkAudio::decode(&invalid.to_le_bytes()),
                Err(AudioFrameError::InvalidEpoch)
            );
        }
    }

    #[test]
    fn pcm_headers_and_signed_samples_have_the_specified_byte_order() {
        let epoch = TurnEpoch::new(0x0102_0304_0507).unwrap();
        let uplink_wire = [7, 5, 4, 3, 2, 1, 0, 0, 0x85, 0xff, 0xc8, 0x01];
        let uplink = UplinkAudio {
            epoch,
            pcm: &[0x85, 0xff, 0xc8, 0x01],
        };
        assert_eq!(uplink.encode().unwrap(), uplink_wire);
        assert_eq!(
            UplinkAudio::encode_samples(epoch, &[-123, 456]).unwrap(),
            uplink_wire
        );
        assert_eq!(UplinkAudio::decode(&uplink_wire), Ok(uplink));

        let downlink_wire = [
            7, 5, 4, 3, 2, 1, 0, 0, 8, 7, 6, 5, 4, 3, 2, 1, 0x85, 0xff, 0xc8, 0x01,
        ];
        let downlink = DownlinkAudio {
            epoch,
            segment: 0x0102_0304_0506_0708,
            samples: vec![-123, 456],
        };
        assert_eq!(downlink.encode().unwrap(), downlink_wire);
        assert_eq!(DownlinkAudio::decode(&downlink_wire), Ok(downlink));
        assert_eq!(
            DownlinkAudio::identity(&downlink_wire[..15]),
            Some((epoch, None))
        );
        assert_eq!(
            DownlinkAudio::identity(&downlink_wire[..17]),
            Some((epoch, Some(0x0102_0304_0506_0708)))
        );
        assert_eq!(
            DownlinkAudio::decode(&downlink_wire[..15]),
            Err(AudioFrameError::TruncatedHeader)
        );
        assert_eq!(
            DownlinkAudio::decode(&downlink_wire[..16]),
            Err(AudioFrameError::EmptyPayload)
        );
        assert_eq!(
            DownlinkAudio::decode(&downlink_wire[..17]),
            Err(AudioFrameError::OddPayloadLength)
        );
    }

    #[test]
    fn pcm_frame_limits_include_each_header() {
        let epoch = TurnEpoch::FIRST_USER;
        let pcm = [0; MAX_UPLINK_PCM_BYTES + 2];
        let uplink = UplinkAudio {
            epoch,
            pcm: &pcm[..MAX_UPLINK_PCM_BYTES],
        };
        assert_eq!(uplink.encode().unwrap().len(), MAX_UPLINK_AUDIO_BYTES);
        assert_eq!(
            UplinkAudio { epoch, pcm: &pcm }.encode(),
            Err(AudioFrameError::PayloadTooLong)
        );
        let mut downlink = DownlinkAudio {
            epoch,
            segment: 1,
            samples: vec![0; SAMPLES_PER_FRAME],
        };
        let bytes = downlink.encode().unwrap();
        assert_eq!(bytes.len(), MAX_DOWNLINK_AUDIO_BYTES);
        assert_eq!(DownlinkAudio::decode(&bytes), Ok(downlink.clone()));
        downlink.samples.push(0);
        assert_eq!(downlink.encode(), Err(AudioFrameError::PayloadTooLong));
    }
}
