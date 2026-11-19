//! Fixed-capacity frame timing shared by the firmware and its host tests.
//!
//! Both targets use the quality latch ([`Collector::sampled`],
//! [`Collector::set_visible`], [`Collector::reduced`]). The frame ring and its
//! reporting exist only where a continuous display loop runs, so they are
//! compiled for the board target and for host tests.

#[cfg(any(test, target_os = "espidf"))]
pub const CAPACITY: usize = 120;
#[cfg(any(test, target_os = "espidf"))]
const WINDOW_US: u64 = 2_000_000;

#[cfg(any(test, target_os = "espidf"))]
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
pub struct FrameSample {
    pub seq: u64,
    pub sample_us: u64,
    pub render_us: u64,
    pub flush_us: u64,
    pub gap_us: u64,
}

#[cfg(any(test, target_os = "espidf"))]
impl FrameSample {
    pub fn total_us(self) -> u64 {
        self.sample_us
            .saturating_add(self.render_us)
            .saturating_add(self.flush_us)
    }
}

/// One performance window. The fields are diagnostic output, read only when the
/// `face-debug` feature logs them.
#[derive(Clone, Copy, Debug)]
#[cfg(any(test, target_os = "espidf"))]
#[cfg_attr(
    not(feature = "face-debug"),
    allow(dead_code, reason = "read only under face-debug")
)]
pub struct Summary {
    pub fps: f64,
    pub frames: u64,
    pub overwritten: u64,
    pub p50_total_us: u64,
    pub p95_total_us: u64,
    pub max_total_us: u64,
    pub downgraded: bool,
}

pub struct Collector {
    /// Frame ring, filled only by the runtime's `drawn`.
    #[cfg(any(test, target_os = "espidf"))]
    samples: [FrameSample; CAPACITY],
    next: usize,
    len: usize,
    frames: u64,
    #[cfg(any(test, target_os = "espidf"))]
    seq: u64,
    pending_sample_us: u64,
    max_total_us: u64,
    window_started: Option<u64>,
    last_draw: Option<u64>,
    bad_windows: u8,
    visible: bool,
    reduced: bool,
}

impl Collector {
    pub const fn new(reduced: bool) -> Self {
        Self {
            #[cfg(any(test, target_os = "espidf"))]
            samples: [FrameSample {
                seq: 0,
                sample_us: 0,
                render_us: 0,
                flush_us: 0,
                gap_us: 0,
            }; CAPACITY],
            next: 0,
            len: 0,
            frames: 0,
            #[cfg(any(test, target_os = "espidf"))]
            seq: 0,
            pending_sample_us: 0,
            max_total_us: 0,
            window_started: None,
            last_draw: None,
            bad_windows: 0,
            visible: false,
            reduced,
        }
    }

    pub fn reduced(&self) -> bool {
        self.reduced
    }

    pub fn set_visible(&mut self, visible: bool, now_us: u64) {
        if self.visible == visible {
            return;
        }
        self.visible = visible;
        self.reset_window(now_us);
        self.last_draw = None;
        self.bad_windows = 0;
        if !visible {
            self.window_started = None;
        }
    }

    pub fn sampled(&mut self, sample_us: u64) {
        if self.visible {
            self.pending_sample_us = self.pending_sample_us.saturating_add(sample_us);
        }
    }

    #[cfg(any(test, target_os = "espidf"))]
    pub fn drawn(&mut self, started_us: u64, render_us: u64, flush_us: u64) {
        if !self.visible {
            return;
        }
        self.seq += 1;
        let sample = FrameSample {
            seq: self.seq,
            sample_us: core::mem::take(&mut self.pending_sample_us),
            render_us,
            flush_us,
            gap_us: self
                .last_draw
                .map_or(0, |last| started_us.saturating_sub(last)),
        };
        self.last_draw = Some(started_us);
        self.max_total_us = self.max_total_us.max(sample.total_us());
        self.samples[self.next] = sample;
        self.next = (self.next + 1) % CAPACITY;
        self.len = (self.len + 1).min(CAPACITY);
        self.frames += 1;
    }

    #[cfg(any(test, target_os = "espidf"))]
    pub fn report(&mut self, now_us: u64) -> Option<Summary> {
        let elapsed = now_us.saturating_sub(self.window_started?);
        if elapsed < WINDOW_US {
            return None;
        }
        let mut totals = [0; CAPACITY];
        for (total, sample) in totals.iter_mut().zip(&self.samples[..self.len]) {
            *total = sample.total_us();
        }
        totals[..self.len].sort_unstable();
        let percentile = |percent: usize| {
            if self.len == 0 {
                0
            } else {
                totals[(self.len * percent).div_ceil(100) - 1]
            }
        };
        let fps = self.frames as f64 * 1_000_000.0 / elapsed as f64;
        let p95_total_us = percentile(95);
        let bad = p95_total_us > 15_000 || fps < 55.0;
        self.bad_windows = if bad {
            self.bad_windows.saturating_add(1)
        } else {
            0
        };
        let downgraded = !self.reduced && self.bad_windows >= 3;
        self.reduced |= downgraded;
        Some(Summary {
            fps,
            frames: self.frames,
            overwritten: self.frames.saturating_sub(CAPACITY as u64),
            p50_total_us: percentile(50),
            p95_total_us,
            max_total_us: self.max_total_us,
            downgraded,
        })
    }

    /// Frame samples for the debug log; only the `face-debug` path reads them.
    #[cfg(any(test, all(target_os = "espidf", feature = "face-debug")))]
    pub fn samples(&self) -> impl Iterator<Item = &FrameSample> {
        let oldest = if self.len == CAPACITY { self.next } else { 0 };
        (0..self.len).map(move |offset| &self.samples[(oldest + offset) % CAPACITY])
    }

    pub fn reset_window(&mut self, now_us: u64) {
        self.next = 0;
        self.len = 0;
        self.frames = 0;
        self.max_total_us = 0;
        self.pending_sample_us = 0;
        self.window_started = Some(now_us);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn window(collector: &mut Collector, start: u64, frames: u64, total: u64) -> Summary {
        for frame in 0..frames {
            collector.sampled(1_000);
            collector.drawn(start + frame * 16_000, total - 2_000, 1_000);
        }
        let report = collector.report(start + WINDOW_US).unwrap();
        collector.reset_window(start + WINDOW_US);
        report
    }

    #[test]
    fn ring_keeps_120_rows_but_fps_and_max_count_every_completed_frame() {
        let mut collector = Collector::new(false);
        collector.set_visible(true, 0);
        for frame in 0..125 {
            collector.sampled(1_000);
            collector.drawn(
                frame * 16_000,
                if frame == 0 { 20_000 } else { 2_000 },
                3_000,
            );
        }
        let report = collector.report(2_000_000).unwrap();
        assert_eq!(report.frames, 125);
        assert_eq!(report.fps, 62.5);
        assert_eq!(report.overwritten, 5);
        assert_eq!(report.max_total_us, 24_000);
        assert_eq!((report.p50_total_us, report.p95_total_us), (6_000, 6_000));
        let rows: Vec<_> = collector.samples().collect();
        assert_eq!(rows.len(), 120);
        assert_eq!((rows[0].seq, rows[119].seq), (6, 125));
        assert_eq!(rows[0].gap_us, 16_000);
    }

    #[test]
    fn thresholds_are_strict_and_three_consecutive_bad_windows_latch_reduced() {
        let mut collector = Collector::new(false);
        collector.set_visible(true, 0);
        assert!(!window(&mut collector, 0, 110, 15_000).downgraded);
        assert!(!window(&mut collector, 2_000_000, 110, 15_001).downgraded);
        assert!(!window(&mut collector, 4_000_000, 110, 15_000).downgraded);
        assert!(!window(&mut collector, 6_000_000, 109, 2_000).downgraded);
        assert!(!window(&mut collector, 8_000_000, 110, 15_001).downgraded);
        assert!(window(&mut collector, 10_000_000, 109, 2_000).downgraded);
        assert!(collector.reduced());
        assert!(!window(&mut collector, 12_000_000, 125, 2_000).downgraded);
        assert!(collector.reduced());
    }

    #[test]
    fn hidden_time_and_partial_windows_do_not_trigger_reduction() {
        let mut collector = Collector::new(false);
        collector.set_visible(true, 0);
        window(&mut collector, 0, 1, 20_000);
        window(&mut collector, 2_000_000, 1, 20_000);
        collector.set_visible(false, 4_100_000);
        collector.sampled(999_999);
        collector.drawn(100_000_000, 999_999, 999_999);
        assert!(collector.report(100_000_000).is_none());
        collector.set_visible(true, 100_000_000);
        let report = window(&mut collector, 100_000_000, 1, 20_000);
        assert!(!report.downgraded);
        assert_eq!(collector.samples().count(), 0);
        assert!(!collector.reduced());
    }

    #[test]
    fn visible_windows_with_no_completed_draws_still_degrade() {
        let mut collector = Collector::new(false);
        collector.set_visible(true, 0);
        assert!(collector.report(1_999_999).is_none());
        for window in 1..=3 {
            let now = window * 2_000_000;
            let summary = collector.report(now).unwrap();
            assert_eq!(summary.fps, 0.0);
            assert_eq!(summary.p95_total_us, 0);
            assert_eq!(summary.downgraded, window == 3);
            collector.reset_window(now);
        }
        assert!(collector.reduced());
    }

    #[test]
    fn direct_reduced_mode_stays_reduced() {
        let mut collector = Collector::new(true);
        collector.set_visible(true, 0);
        assert!(!window(&mut collector, 0, 125, 2_000).downgraded);
        assert!(collector.reduced());
    }
}
