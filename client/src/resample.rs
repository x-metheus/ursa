//! Streaming linear resampler so device audio can meet the 16 kHz wire rate.

use std::collections::VecDeque;

pub struct LinearResampler {
    same_rate: bool,
    step: f64,
    pos: f64,
    incoming: VecDeque<f32>,
}

impl LinearResampler {
    pub fn new(from_rate: u32, to_rate: u32) -> Self {
        let step = if to_rate == 0 {
            1.0
        } else {
            f64::from(from_rate) / f64::from(to_rate)
        };
        Self {
            same_rate: from_rate == to_rate,
            step,
            pos: 0.0,
            incoming: VecDeque::new(),
        }
    }

    pub fn push(&mut self, samples: impl IntoIterator<Item = f32>) {
        self.incoming.extend(samples);
    }

    pub fn clear(&mut self) {
        self.incoming.clear();
        self.pos = 0.0;
    }

    pub fn pop(&mut self) -> Option<f32> {
        if self.same_rate {
            return self.incoming.pop_front();
        }
        if self.incoming.len() < 2 || self.pos + 1.0 >= self.incoming.len() as f64 {
            return None;
        }
        let index = self.pos.floor() as usize;
        let frac = (self.pos - index as f64) as f32;
        let sample = self.incoming[index] * (1.0 - frac) + self.incoming[index + 1] * frac;
        self.pos += self.step;
        let drop = self.pos.floor() as usize;
        if drop > 0 {
            let drop = drop.min(self.incoming.len());
            self.incoming.drain(..drop);
            self.pos -= drop as f64;
        }
        Some(sample)
    }

    pub fn drain(&mut self) -> Vec<f32> {
        let mut out = Vec::new();
        while let Some(sample) = self.pop() {
            out.push(sample);
        }
        out
    }

    /// No sample left that [`pop`](Self::pop) can still emit.
    pub fn is_drained(&self) -> bool {
        if self.same_rate {
            return self.incoming.is_empty();
        }
        self.incoming.len() < 2 || self.pos + 1.0 >= self.incoming.len() as f64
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

    #[test]
    fn is_drained_matches_what_pop_can_still_emit() {
        let mut same = LinearResampler::new(16_000, 16_000);
        same.push([0.5]);
        assert!(!same.is_drained());
        same.pop();
        assert!(same.is_drained());

        let mut upsampled = LinearResampler::new(48_000, 16_000);
        upsampled.push([0.1]);
        assert!(upsampled.is_drained(), "一个样本还不够插值, 不会再出声");
        upsampled.push([0.2, 0.3, 0.4]);
        assert!(!upsampled.is_drained());
        upsampled.drain();
        assert!(upsampled.is_drained());
    }
}
