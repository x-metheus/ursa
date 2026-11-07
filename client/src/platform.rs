//! Capture, playback, and the socket behind the 会话 loop.

use std::future::Future;
use std::io;

/// One downlink message the 会话 loop can see.
#[derive(Debug, PartialEq, Eq)]
pub enum Inbound {
    Pcm(Vec<i16>),
    Clear,
    /// `segment_end` closes one independently acknowledged 应答片段.
    SegmentEnd(u64),
    /// `audio_end` is the final barrier for the entire 应答, including zero audio.
    AudioEnd(u64),
    Closed,
}

/// Microphone frames of [`protocol::SAMPLES_PER_FRAME`] samples.
pub trait Capture: Send {
    fn next_frame(&mut self) -> impl Future<Output = io::Result<Option<Vec<i16>>>> + Send;
}

/// Speaker queue. `clear` drops samples that have not been played.
pub trait Playback: Send {
    fn enqueue(&mut self, pcm: &[i16]);
    /// Drop everything not yet played, including any pending 播完 confirmation.
    fn clear(&mut self);
    /// Mark the cumulative received PCM endpoint for a segment or final barrier.
    /// Confirm once its last sample has actually left the device, even while
    /// subsequent audio remains queued. A zero-audio barrier covers earlier audio.
    fn mark_end(&mut self, id: u64);
    /// Next endpoint proven played by the output driver, at most once per marker.
    ///
    /// Non-blocking: the 会话 loop asks again on every capture frame, so an
    /// endpoint is confirmed within one frame without a timer.
    fn poll_played(&mut self) -> Option<u64>;
}

/// The kept WebSocket. Binary payloads are PCM; control frames include `clear`,
/// segment boundaries (`segment_end`), and the final response barrier (`audio_end`).
pub trait Socket: Send {
    fn send_pcm(&mut self, pcm: &[i16]) -> impl Future<Output = io::Result<()>> + Send;
    /// `{"type":"played","id":N}`.
    fn send_played(&mut self, id: u64) -> impl Future<Output = io::Result<()>> + Send;
    fn recv(&mut self) -> impl Future<Output = io::Result<Inbound>> + Send;
}

pub fn encode_pcm(samples: &[i16]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(samples.len() * 2);
    for sample in samples {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

pub fn decode_pcm(bytes: &[u8]) -> Option<Vec<i16>> {
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    Some(
        bytes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|chunk| i16::from_le_bytes([chunk[0], chunk[1]]))
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_is_20ms_little_endian_pcm() {
        let mut samples = vec![0i16; protocol::SAMPLES_PER_FRAME];
        samples[0] = 0x1234;
        let bytes = encode_pcm(&samples);
        assert_eq!(bytes.len(), protocol::FRAME_BYTES);
        assert_eq!(&bytes[..2], &0x1234i16.to_le_bytes());
        assert_eq!(decode_pcm(&bytes).as_deref(), Some(samples.as_slice()));
    }
}
