//! Shared PCM framing, push-to-talk messages and device presentation types.
//!
//! The Voice Server wire contract is defined in [`voice`].

/// Capture and playback rate on the socket.
pub const SAMPLE_RATE_HZ: u32 = 16_000;

/// Duration of a nominal PCM batch.
pub const FRAME_MS: u32 = 20;

/// Samples in a nominal batch at 16 kHz.
pub const SAMPLES_PER_FRAME: usize = (SAMPLE_RATE_HZ as usize) * (FRAME_MS as usize) / 1000;

/// Maximum uplink PCM payload, equal to one 100 ms ASR upload unit (ADR-0002).
pub const MAX_UPLINK_PCM_BYTES: usize = (SAMPLE_RATE_HZ as usize / 10) * size_of::<i16>();

/// Borrows an uplink PCM payload if it contains whole samples within the frame limit.
#[must_use]
pub fn validate_uplink_pcm(bytes: &[u8]) -> Option<&[u8]> {
    (!bytes.is_empty()
        && bytes.len().is_multiple_of(size_of::<i16>())
        && bytes.len() <= MAX_UPLINK_PCM_BYTES)
        .then_some(bytes)
}

/// Little-endian PCM bytes for one or more samples.
pub fn encode_pcm(samples: &[i16]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(samples.len() * 2);
    for sample in samples {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

/// Samples from little-endian PCM bytes. Odd lengths are invalid.
pub fn decode_pcm(bytes: &[u8]) -> Option<Vec<i16>> {
    let (chunks, rest) = bytes.as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    Some(
        chunks
            .iter()
            .map(|chunk| i16::from_le_bytes(*chunk))
            .collect(),
    )
}

pub mod debounce;
pub mod face;
pub mod voice;

/// The connection and dialogue facts presented by the device face.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BusinessState {
    #[default]
    Offline,
    Connecting,
    Listening,
    Thinking,
    Working,
    Speaking,
    Error,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nominal_batch_is_20ms_little_endian_pcm() {
        let mut samples = vec![0i16; SAMPLES_PER_FRAME];
        samples[0] = 0x1234;
        let bytes = encode_pcm(&samples);
        assert_eq!(bytes.len(), 640);
        assert_eq!(&bytes[..2], &0x1234i16.to_le_bytes());
        assert_eq!(decode_pcm(&bytes).as_deref(), Some(samples.as_slice()));
    }

    #[test]
    fn odd_pcm_length_is_invalid() {
        assert_eq!(decode_pcm(&[0x34]), None);
    }

    #[test]
    fn uplink_pcm_requires_nonempty_whole_samples_within_3200_bytes() {
        assert_eq!(validate_uplink_pcm(&[]), None);
        assert_eq!(validate_uplink_pcm(&[0x34]), None);
        let frame = [0x34; 3_200];
        assert_eq!(validate_uplink_pcm(&frame), Some(frame.as_slice()));
        assert_eq!(validate_uplink_pcm(&[0; 3_201]), None);
        assert_eq!(validate_uplink_pcm(&[0; 3_202]), None);
    }
}
