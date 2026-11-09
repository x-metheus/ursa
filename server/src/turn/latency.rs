//! Server-observed milestones. These never claim a physical speaker timestamp.
use std::time::Instant;

#[derive(Clone, Copy, Debug)]
pub(crate) enum Stage {
    Released,
    Transcript,
    Text,
    Sentence,
    Audio,
    /// The first playable chunk of the first sentence, before that sentence's
    /// synthesis finished. Separate from [`Stage::Audio`], which still records
    /// the whole sentence.
    AudioChunk,
    Sent,
    Played,
}

impl Stage {
    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Released => "input_released",
            Self::Transcript => "transcript_ready",
            Self::Text => "first_spoken_text",
            Self::Sentence => "first_synthesis_request",
            Self::Audio => "first_synthesis_complete",
            Self::AudioChunk => "first_audio_chunk",
            Self::Sent => "first_audio_sent",
            Self::Played => "playback_confirmed",
        }
    }
}

#[derive(Default)]
pub(super) struct Latency {
    generation: u64,
    released: Option<Instant>,
    transcript: Option<Instant>,
    seen: u8,
}

impl Latency {
    pub(super) fn reset(&mut self, generation: u64) {
        *self = Self {
            generation,
            ..Self::default()
        };
    }

    pub(super) fn mark(
        &mut self,
        generation: u64,
        stage: Stage,
        now: Instant,
    ) -> Option<(Option<u64>, Option<u64>)> {
        let flag = 1 << stage as u8;
        if generation != self.generation || self.seen & flag != 0 {
            return None;
        }
        self.seen |= flag;
        match stage {
            Stage::Released => self.released = Some(now),
            Stage::Transcript => self.transcript = Some(now),
            _ => {}
        }
        let elapsed = |at: Instant| {
            u64::try_from(now.saturating_duration_since(at).as_millis()).unwrap_or(u64::MAX)
        };
        Some((self.released.map(elapsed), self.transcript.map(elapsed)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn stale_and_repeated_milestones_cannot_move_the_latency_origin() {
        let mut latency = Latency::default();
        latency.reset(4);
        let start = Instant::now();
        assert_eq!(latency.mark(3, Stage::Released, start), None);
        assert_eq!(
            latency.mark(4, Stage::Released, start),
            Some((Some(0), None))
        );
        assert_eq!(
            latency.mark(4, Stage::Released, start + Duration::from_secs(2)),
            None
        );
        assert_eq!(
            latency.mark(4, Stage::Transcript, start + Duration::from_secs(1)),
            Some((Some(1000), Some(0)))
        );
        assert_eq!(
            latency.mark(4, Stage::Sent, start + Duration::from_secs(3)),
            Some((Some(3000), Some(2000)))
        );
        latency.reset(5);
        assert_eq!(latency.mark(4, Stage::Played, start), None);
        assert_eq!(latency.mark(5, Stage::Sent, start), Some((None, None)));
    }
}
