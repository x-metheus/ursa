//! PCM playback buffering.

mod jitter;

#[cfg(test)]
pub use jitter::CAPACITY_SAMPLES;
pub use jitter::{EnqueueOutcome, JitterBuffer, PlaybackFrame};
