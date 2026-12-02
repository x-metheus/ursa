//! 流式播放的抖动缓冲，负责开播门限、淡入淡出和 Spoken segment 段尾位置。

use std::collections::VecDeque;
use std::ops::Range;
use std::time::{Duration, Instant};

use protocol::SAMPLES_PER_FRAME;

/// 16 kHz 下 300 ms 的预缓冲。
const HIGH_WATERMARK_SAMPLES: usize = 4_800;
const OPEN_TIMEOUT: Duration = Duration::from_millis(300);
const DRAIN_TIMEOUT: Duration = Duration::from_millis(500);

const FADE_IN_SAMPLES: usize = 400;
const FADE_OUT_SAMPLES: usize = 240;

/// 一次待提交的 PCM。帧的末尾可包含同一个 Spoken segment 的欠载淡出。
#[derive(Debug)]
pub struct PlaybackFrame {
    generation: u64,
    samples: [i16; SAMPLES_PER_FRAME],
    len: usize,
    pcm_samples: usize,
}

impl PlaybackFrame {
    /// 交给硬件的样本，包含淡出尾部。
    pub fn samples(&self) -> &[i16] {
        &self.samples[..self.len]
    }
}

pub struct JitterBuffer {
    samples: VecDeque<i16>,
    primed: bool,
    open_deadline: Option<Instant>,
    starved_since: Option<Instant>,
    fade_in_remaining: usize,
    fade_in_total: usize,
    last_sample: i16,
    last_audio_output_end: u64,
    /// Spoken segment 结束标记对应的累计输入 PCM 样本数。
    pending_ends: VecDeque<(u64, u64)>,
    /// 等待硬件排空的绝对样本端点。
    endpoints: VecDeque<(u64, u64)>,
    received_samples: u64,
    consumed_samples: u64,
    clear_serial: u64,
}

impl JitterBuffer {
    pub const fn new() -> Self {
        Self {
            samples: VecDeque::new(),
            primed: false,
            open_deadline: None,
            starved_since: None,
            fade_in_remaining: 0,
            fade_in_total: 0,
            last_sample: 0,
            last_audio_output_end: 0,
            pending_ends: VecDeque::new(),
            endpoints: VecDeque::new(),
            received_samples: 0,
            consumed_samples: 0,
            clear_serial: 0,
        }
    }

    pub fn enqueue(&mut self, pcm: &[i16]) {
        self.received_samples += pcm.len() as u64;
        self.samples.extend(pcm);
        self.open_deadline = Some(Instant::now() + OPEN_TIMEOUT);
    }

    pub fn clear(&mut self) {
        self.samples.clear();
        self.primed = false;
        self.open_deadline = None;
        self.starved_since = None;
        self.fade_in_remaining = 0;
        self.last_sample = 0;
        self.last_audio_output_end = 0;
        self.pending_ends.clear();
        self.endpoints.clear();
        self.received_samples = 0;
        self.consumed_samples = 0;
        // 已经取走、还没写进喇叭的帧也作废。
        self.clear_serial = self.clear_serial.wrapping_add(1);
    }

    pub fn clear_serial(&self) -> u64 {
        self.clear_serial
    }

    pub fn frame_is_current(&self, frame: &PlaybackFrame) -> bool {
        self.clear_serial == frame.generation
    }

    pub fn mark_end(&mut self, id: u64) {
        self.pending_ends.push_back((id, self.received_samples));
    }

    /// 只有未达开播门限的待播 PCM 需要限时唤醒。
    pub fn playback_deadline(&self) -> Option<Instant> {
        self.open_deadline
    }

    /// 取下一帧实际要写的样本。空闲时由 DMA 自动清零。
    pub fn pull_frame(&mut self, now: Instant) -> Option<PlaybackFrame> {
        if self.samples.is_empty() {
            if self.primed {
                self.starved_since.get_or_insert(now);
            }
            let last_sample = std::mem::take(&mut self.last_sample);
            if last_sample == 0 {
                return None;
            }
            let mut samples = [0; SAMPLES_PER_FRAME];
            fade_out(&mut samples[..FADE_OUT_SAMPLES], last_sample);
            return Some(PlaybackFrame {
                generation: self.clear_serial,
                samples,
                len: FADE_OUT_SAMPLES,
                pcm_samples: 0,
            });
        }

        // 空闲期间无需唤醒。下一批 PCM 到来时再判断是否需要重新预缓冲。
        if self
            .starved_since
            .is_some_and(|since| now.saturating_duration_since(since) >= DRAIN_TIMEOUT)
        {
            self.primed = false;
        }
        let fade_in = if !self.primed {
            let deadline_reached = self.open_deadline.is_some_and(|deadline| now >= deadline);
            if self.pending_ends.is_empty()
                && self.samples.len() < HIGH_WATERMARK_SAMPLES
                && !deadline_reached
            {
                return None;
            }
            self.primed = true;
            FADE_IN_SAMPLES
        } else if self.starved_since.is_some() && self.last_sample == 0 {
            FADE_OUT_SAMPLES
        } else {
            0
        };
        self.open_deadline = None;
        self.starved_since = None;
        if fade_in != 0 {
            self.fade_in_remaining = fade_in;
            self.fade_in_total = fade_in;
        }

        let mut out = [0; SAMPLES_PER_FRAME];
        let available = self.samples.len().min(out.len());
        for (sample, pcm) in out.iter_mut().zip(self.samples.drain(..available)) {
            *sample = pcm;
        }
        let mut len = available;
        if available < out.len() {
            self.starved_since = Some(now);
            let tail_start = out[available - 1];
            if tail_start != 0 {
                len += FADE_OUT_SAMPLES.min(out.len() - available);
                fade_out(&mut out[available..len], tail_start);
            }
        }

        let ramp_samples = self.fade_in_remaining.min(len);
        let start_step = self.fade_in_total - self.fade_in_remaining;
        for (step, sample) in out.iter_mut().take(ramp_samples).enumerate() {
            let factor = (start_step + step) as f32 / self.fade_in_total as f32;
            *sample = (*sample as f32 * factor) as i16;
        }
        self.fade_in_remaining -= ramp_samples;
        self.last_sample = out[SAMPLES_PER_FRAME - 1];
        Some(PlaybackFrame {
            generation: self.clear_serial,
            samples: out,
            len,
            pcm_samples: available,
        })
    }

    /// 用完整接收的硬件写入区间登记段尾。短写的末尾无法确认，调用方会清空该代数。
    pub fn output_written(&mut self, frame: PlaybackFrame, accepted: Range<u64>) -> bool {
        if !self.frame_is_current(&frame)
            || accepted.end.checked_sub(accepted.start) != Some(frame.len as u64)
        {
            return false;
        }
        let consumed_before = self.consumed_samples;
        let previous_audio_end = self.last_audio_output_end;
        self.consumed_samples += frame.pcm_samples as u64;
        self.last_audio_output_end = accepted.end;
        while let Some(&(segment, end)) = self.pending_ends.front() {
            if end > self.consumed_samples {
                break;
            }
            let endpoint = if end == self.consumed_samples {
                // 最后一个段界之后可能有淡出，整段有效输出到硬件写入区间的末尾。
                self.last_sample = 0;
                accepted.end
            } else if end > consumed_before {
                accepted.start + (end - consumed_before)
            } else {
                previous_audio_end
            };
            self.pending_ends.pop_front();
            self.endpoints.push_back((segment, endpoint));
        }
        true
    }

    /// 写入之间调用，迟到的结束标记可复用最近一次有效输出（包括已经写入的淡出）。
    pub fn poll_drained_end(&mut self, completed: u64) -> Option<u64> {
        while let Some(&(segment, end)) = self.pending_ends.front() {
            if end > self.consumed_samples {
                break;
            }
            self.last_sample = 0;
            self.pending_ends.pop_front();
            self.endpoints
                .push_back((segment, self.last_audio_output_end));
        }
        if self
            .endpoints
            .front()
            .is_some_and(|&(_, end)| end <= completed)
        {
            return self.endpoints.pop_front().map(|(segment, _)| segment);
        }
        None
    }
}

fn fade_out(samples: &mut [i16], start: i16) {
    let len = samples.len();
    for (step, sample) in samples.iter_mut().enumerate() {
        let factor = (len - 1 - step) as f32 / len as f32;
        *sample = (start as f32 * factor) as i16;
    }
}
