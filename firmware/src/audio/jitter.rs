//! 流式播放的抖动缓冲，负责开播门限、欠载补音、排空判定与淡入淡出。

use std::collections::VecDeque;

/// Default high watermark: 300 ms (15 frames = 4,800 samples at 16 kHz).
const HIGH_WATERMARK_SAMPLES: usize = 4_800;

/// Default drain timeout: 500 ms (25 frames of 20 ms).
const DRAIN_TIMEOUT_FRAMES: usize = 25;

/// 未达高水位时的开播超时: 300 ms (15 frames of 20 ms).
/// 有数据但迟迟攒不够 [`HIGH_WATERMARK_SAMPLES`] 时, 连续这么多帧没有新数据
/// 就先用已有音频开播, 免得短促的应答一直憋着。
const OPEN_TIMEOUT_FRAMES: usize = 15;

/// Default linear fade-in duration: 25 ms (400 samples at 16 kHz).
const FADE_IN_SAMPLES: usize = 400;

/// Default linear fade-out duration: 15 ms (240 samples at 16 kHz).
const FADE_OUT_SAMPLES: usize = 240;

/// 流式防抖音频队列 (JitterBuffer)
///
/// 具备高水位开播门限、欠载平滑（Packet Loss Concealment / Soft Zero）、
/// 连续排空判定 (Drain Timeout) 以及全程波形连续性平滑（Fade In / Fade Out 防爆破音）。
pub struct JitterBuffer {
    samples: VecDeque<i16>,
    primed: bool,
    empty_frames: usize,
    idle_unprimed_frames: usize,
    starved: bool,
    fade_in_remaining: usize,
    fade_in_total: usize,
    last_sample: i16,
    clear_fade_sample: i16,
    /// Marker endpoints in cumulative received PCM samples.
    pending_ends: VecDeque<(u64, u64)>,
    /// Endpoints in the output stream, including startup/underrun silence.
    output_ends: VecDeque<(u64, u64)>,
    received_samples: u64,
    consumed_samples: u64,
    output_samples: u64,
    /// Invalidates any frame pulled before a clear.
    clear_serial: u64,
}

impl JitterBuffer {
    pub const fn new() -> Self {
        Self {
            samples: VecDeque::new(),
            primed: false,
            empty_frames: 0,
            idle_unprimed_frames: 0,
            starved: false,
            fade_in_remaining: 0,
            fade_in_total: 0,
            last_sample: 0,
            clear_fade_sample: 0,
            pending_ends: VecDeque::new(),
            output_ends: VecDeque::new(),
            received_samples: 0,
            consumed_samples: 0,
            output_samples: 0,
            clear_serial: 0,
        }
    }

    pub fn enqueue(&mut self, pcm: &[i16]) {
        self.received_samples += pcm.len() as u64;
        self.samples.extend(pcm);
        self.idle_unprimed_frames = 0;
    }

    pub fn clear(&mut self) {
        self.samples.clear();
        self.primed = false;
        self.empty_frames = 0;
        self.idle_unprimed_frames = 0;
        self.starved = false;
        self.fade_in_remaining = 0;
        self.clear_fade_sample = self.last_sample;
        // 打断作废这条应答的播完确认：没播完的，和已放完但还没上行的，都不再送。
        self.pending_ends.clear();
        self.output_ends.clear();
        self.received_samples = 0;
        self.consumed_samples = 0;
        // 已经取走、还没写进喇叭的那一帧也作废（见 [`clear_serial`]）。
        self.clear_serial = self.clear_serial.wrapping_add(1);
    }

    /// 当前的打断代数。取帧时记下，写喇叭前再比一次：变了就说明这中间来了
    /// clear，手里那一帧不该再响。
    pub fn clear_serial(&self) -> u64 {
        self.clear_serial
    }

    pub fn is_playing(&self) -> bool {
        self.primed
    }

    /// Record the PCM endpoint. The output driver must still prove consumption.
    pub fn mark_end(&mut self, id: u64) {
        if self.consumed_samples >= self.received_samples {
            self.output_ends.push_back((id, self.output_samples));
        } else {
            self.pending_ends.push_back((id, self.received_samples));
        }
    }

    /// Marker and stream sample position to await in the real output driver.
    pub fn poll_output_end(&mut self) -> Option<(u64, u64)> {
        self.output_ends.pop_front()
    }

    pub fn output_samples(&self) -> u64 {
        self.output_samples
    }

    /// Pull one playback frame with jitter buffering and anti-pop smoothing.
    pub fn pull_frame(&mut self, frame_samples: usize) -> Vec<i16> {
        let output_start = self.output_samples;
        self.output_samples += frame_samples as u64;
        let mut out = vec![0i16; frame_samples];

        if !self.primed {
            let should_prime = if self.samples.len() >= HIGH_WATERMARK_SAMPLES {
                true
            } else if !self.samples.is_empty() {
                self.idle_unprimed_frames += 1;
                // 有数据但不到高水位: 连续 300ms 没有新数据就先用现有音频开播.
                self.idle_unprimed_frames >= OPEN_TIMEOUT_FRAMES
            } else {
                self.idle_unprimed_frames = 0;
                false
            };

            if should_prime {
                self.primed = true;
                self.empty_frames = 0;
                self.starved = false;
                self.idle_unprimed_frames = 0;
                self.fade_in_remaining = FADE_IN_SAMPLES;
                self.fade_in_total = FADE_IN_SAMPLES;
            } else {
                let fade_val = if self.clear_fade_sample != 0 {
                    let v = self.clear_fade_sample;
                    self.clear_fade_sample = 0;
                    v
                } else if self.last_sample != 0 {
                    let v = self.last_sample;
                    self.last_sample = 0;
                    v
                } else {
                    0
                };
                if fade_val != 0 {
                    let fade_len = FADE_OUT_SAMPLES.min(frame_samples);
                    let start = fade_val as f32;
                    for (i, item) in out.iter_mut().take(fade_len).enumerate() {
                        let factor = (fade_len - 1 - i) as f32 / fade_len as f32;
                        *item = (start * factor) as i16;
                    }
                    self.last_sample = 0;
                }
                return out;
            }
        }

        // We are primed (in active playback)
        if self.samples.is_empty() {
            self.empty_frames += 1;
            self.starved = true;
            if self.empty_frames >= DRAIN_TIMEOUT_FRAMES {
                // Utterance truly finished!
                self.primed = false;
                self.empty_frames = 0;
                self.starved = false;
                self.fade_in_remaining = 0;
                // This only changes playback activity; output markers follow samples.
            }
            // Soft Zero / PLC: fade down last_sample if it was non-zero
            let fade_val = if self.clear_fade_sample != 0 {
                let v = self.clear_fade_sample;
                self.clear_fade_sample = 0;
                v
            } else if self.last_sample != 0 {
                let v = self.last_sample;
                self.last_sample = 0;
                v
            } else {
                0
            };
            if fade_val != 0 {
                let fade_len = FADE_OUT_SAMPLES.min(frame_samples);
                let start = fade_val as f32;
                for (i, item) in out.iter_mut().take(fade_len).enumerate() {
                    let factor = (fade_len - 1 - i) as f32 / fade_len as f32;
                    *item = (start * factor) as i16;
                }
                self.last_sample = 0;
            }
            return out;
        }

        // Samples available!
        let was_starved = self.starved || self.empty_frames > 0;
        self.empty_frames = 0;
        self.starved = false;
        if was_starved && self.last_sample == 0 && self.clear_fade_sample == 0 {
            // Resuming from starvation: apply a smooth fade-in to avoid pop
            self.fade_in_remaining = FADE_OUT_SAMPLES;
            self.fade_in_total = FADE_OUT_SAMPLES;
        }

        let available = self.samples.len().min(frame_samples);
        for sample in out.iter_mut().take(available) {
            *sample = self.samples.pop_front().unwrap_or(0);
        }
        let consumed_before = self.consumed_samples;
        self.consumed_samples += available as u64;
        while let Some(&(id, end)) = self.pending_ends.front() {
            if end > self.consumed_samples {
                break;
            }
            self.pending_ends.pop_front();
            self.output_ends
                .push_back((id, output_start + end - consumed_before));
        }

        // If we ran out of samples mid-frame:
        if available < frame_samples {
            self.starved = true;
            if available > 0 {
                let tail_start = out[available - 1];
                let tail_len = FADE_OUT_SAMPLES.min(frame_samples - available);
                for step in 0..tail_len {
                    let factor = (tail_len - 1 - step) as f32 / tail_len as f32;
                    out[available + step] = (tail_start as f32 * factor) as i16;
                }
            }
        }

        // Apply Fade In if in fade-in window
        if self.fade_in_remaining > 0 {
            let ramp_samples = self.fade_in_remaining.min(frame_samples);
            let start_step = self.fade_in_total - self.fade_in_remaining;
            for (step, item) in out.iter_mut().take(ramp_samples).enumerate() {
                let current_step = start_step + step;
                let factor = current_step as f32 / self.fade_in_total as f32;
                *item = (*item as f32 * factor) as i16;
            }
            self.fade_in_remaining -= ramp_samples;
        }

        // Blend previous pending clear/interrupt fade-out if clear_fade_sample was non-zero
        if self.clear_fade_sample != 0 {
            let fade_len = FADE_OUT_SAMPLES.min(frame_samples);
            let start = self.clear_fade_sample as f32;
            for (i, item) in out.iter_mut().take(fade_len).enumerate() {
                let factor = (fade_len - 1 - i) as f32 / fade_len as f32;
                let decay = (start * factor) as i16;
                *item = item.saturating_add(decay);
            }
            self.clear_fade_sample = 0;
        }

        // Record the actual emitted endpoint AFTER all fades/blends
        self.last_sample = out[frame_samples - 1];

        out
    }
}
