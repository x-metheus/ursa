//! Streaming linear resampler so device audio can meet the 16 kHz wire rate.

use std::collections::VecDeque;

pub struct LinearResampler {
    from_rate: u64,
    to_rate: u64,
    phase: u64,
    incoming: VecDeque<f32>,
    received: u64,
    emitted: u64,
    finalized: u64,
}

impl LinearResampler {
    pub fn new(from_rate: u32, to_rate: u32) -> Self {
        Self {
            from_rate: u64::from(from_rate.max(1)),
            to_rate: u64::from(to_rate.max(1)),
            phase: 0,
            incoming: VecDeque::new(),
            received: 0,
            emitted: 0,
            finalized: 0,
        }
    }

    pub fn push(&mut self, samples: impl IntoIterator<Item = f32>) {
        let before = self.incoming.len();
        self.incoming.extend(samples);
        self.received += (self.incoming.len() - before) as u64;
    }

    pub fn clear(&mut self) {
        self.incoming.clear();
        self.phase = 0;
        self.received = 0;
        self.emitted = 0;
        self.finalized = 0;
    }

    /// Close the received source interval and return its cumulative output endpoint.
    /// A closed tail holds its last sample for interpolation instead of waiting
    /// for the next segment or inserting silence between segments.
    pub fn mark_end(&mut self) -> u64 {
        self.finalized = u64::try_from(
            (u128::from(self.received) * u128::from(self.to_rate))
                .div_ceil(u128::from(self.from_rate)),
        )
        .expect("resampled sample count");
        self.finalized
    }

    pub fn emitted(&self) -> u64 {
        self.emitted
    }

    pub fn pop(&mut self) -> Option<f32> {
        if self.from_rate == self.to_rate {
            let sample = self.incoming.pop_front()?;
            self.emitted += 1;
            return Some(sample);
        }
        let index = usize::try_from(self.phase / self.to_rate).ok()?;
        let first = *self.incoming.get(index)?;
        let second = match self.incoming.get(index + 1) {
            Some(sample) => *sample,
            None if self.emitted < self.finalized => first,
            None => return None,
        };
        let frac = (self.phase % self.to_rate) as f32 / self.to_rate as f32;
        let sample = first * (1.0 - frac) + second * frac;
        self.phase += self.from_rate;
        let drop = (self.phase / self.to_rate).min(self.incoming.len() as u64);
        if drop > 0 {
            self.incoming.drain(..drop as usize);
        }
        self.phase -= drop * self.to_rate;
        self.emitted += 1;
        Some(sample)
    }

    pub fn drain(&mut self) -> Vec<f32> {
        let mut out = Vec::new();
        while let Some(sample) = self.pop() {
            out.push(sample);
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn equal_rates_pass_samples_through() {
        let mut resampler = LinearResampler::new(16_000, 16_000);
        resampler.push([0.25, -0.5]);
        assert_eq!(resampler.drain(), vec![0.25, -0.5]);
    }

    #[test]
    fn half_rate_keeps_samples_two_steps_apart() {
        let mut resampler = LinearResampler::new(32_000, 16_000);
        resampler.push([0.0, 1.0, 0.5, 1.0]);
        let out = resampler.drain();
        assert_eq!(out.len(), 2);
        assert!(out[0].abs() < 1e-5);
        assert!((out[1] - 0.5).abs() < 1e-5);
    }
}
