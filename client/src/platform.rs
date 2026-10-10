//! Capture, playback, and the socket behind the 会话 loop.

use std::io;

/// One downlink message the 会话 loop can see.
#[derive(Debug, PartialEq, Eq)]
pub enum Inbound {
    Pcm(Vec<i16>),
    Clear,
    Closed,
}

/// Microphone frames of [`protocol::SAMPLES_PER_FRAME`] samples.
pub trait Capture: Send {
    fn next_frame(
        &mut self,
    ) -> impl std::future::Future<Output = io::Result<Option<Vec<i16>>>> + Send;
}

/// Speaker queue. `clear` drops samples that have not been played.
pub trait Playback: Send {
    fn enqueue(&mut self, pcm: &[i16]);
    fn clear(&mut self);
}

/// The kept WebSocket. Binary payloads are PCM; `{"type":"clear"}` is [`Inbound::Clear`].
pub trait Socket: Send {
    fn send_pcm(&mut self, pcm: &[i16])
    -> impl std::future::Future<Output = io::Result<()>> + Send;
    fn recv(&mut self) -> impl std::future::Future<Output = io::Result<Inbound>> + Send;
}

pub fn encode_pcm(samples: &[i16]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(samples.len() * 2);
    for sample in samples {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

pub fn decode_pcm(bytes: &[u8]) -> Option<Vec<i16>> {
    if bytes.len() % 2 != 0 {
        return None;
    }
    Some(
        bytes
            .chunks_exact(2)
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
