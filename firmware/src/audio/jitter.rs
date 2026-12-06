//! 流式播放的抖动缓冲，负责开播门限、淡入淡出和 Spoken segment 段尾位置。

use std::collections::VecDeque;
use std::ops::Range;
use std::time::{Duration, Instant};

use protocol::SAMPLES_PER_FRAME;

/// 16 kHz 下预缓冲 80 ms（4 帧，每帧 20 ms），取 60–80 ms 验收窗口的上限。
pub const START_WATERMARK_SAMPLES: usize = 1_280;
/// 欠载后预缓冲 150 ms，高于首播门限，避免反复启停。
pub const RESUME_WATERMARK_SAMPLES: usize = 2_400;
/// 首包到达后最多等待 100 ms（验收窗口 80–120 ms），后续包不推迟此期限。
pub const OPEN_TIMEOUT: Duration = Duration::from_millis(100);
/// 固定容纳 16 kHz 下 500 ms（8000 个样本），PCM 队列无需扩容。
pub const CAPACITY_SAMPLES: usize = 8_000;
/// 欠载持续 500 ms 后退回预缓冲。
const DRAIN_TIMEOUT: Duration = Duration::from_millis(500);

/// 开播时用 400 个样本（25 ms）淡入。
const FADE_IN_SAMPLES: usize = 400;
/// 欠载时用 240 个样本（15 ms）淡出。
const FADE_OUT_SAMPLES: usize = 240;

/// 整块 PCM 的入队结果。溢出时调用方清空播放并使当前段失效。
#[derive(Debug, PartialEq, Eq)]
#[must_use]
pub enum EnqueueOutcome {
    Accepted,
    Overflow,
}

/// 一次待提交的 PCM，以固定的 `[i16; SAMPLES_PER_FRAME]` 和 `len` 保存样本。
/// 帧尾可包含同一 Spoken segment 的欠载淡出，`pull_frame` 的取帧热路径无需堆分配。
#[derive(Debug)]
pub struct PlaybackFrame {
    generation: u64,
    samples: [i16; SAMPLES_PER_FRAME],
    len: usize,
    pcm_samples: usize,
}

const _: () = assert!(
    size_of::<PlaybackFrame>()
        <= SAMPLES_PER_FRAME * size_of::<i16>() + 2 * size_of::<usize>() + size_of::<u64>()
);

impl PlaybackFrame {
    /// 交给硬件的样本，包含淡出尾部。
    pub fn samples(&self) -> &[i16] {
        &self.samples[..self.len]
    }

    /// Number of segment PCM samples at the start of this frame.
    #[cfg(target_os = "espidf")]
    pub fn pcm_samples(&self) -> usize {
        self.pcm_samples
    }
}

pub struct JitterBuffer {
    samples: VecDeque<i16>,
    primed: bool,
    opened: bool,
    /// 溢出后保持失败，直到 `clear()`。缺样的段绝不继续出样，也就绝不产生段尾。
    overflow: bool,
    open_deadline: Option<Instant>,
    starved_since: Option<Instant>,
    underruns: u64,
    fade_in_remaining: usize,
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
    pub fn new() -> Self {
        Self {
            samples: VecDeque::with_capacity(CAPACITY_SAMPLES),
            primed: false,
            opened: false,
            overflow: false,
            open_deadline: None,
            starved_since: None,
            underruns: 0,
            fade_in_remaining: 0,
            last_sample: 0,
            last_audio_output_end: 0,
            pending_ends: VecDeque::new(),
            endpoints: VecDeque::new(),
            received_samples: 0,
            consumed_samples: 0,
            clear_serial: 0,
        }
    }

    pub fn enqueue(&mut self, now: Instant, pcm: &[i16]) -> EnqueueOutcome {
        if pcm.len() > CAPACITY_SAMPLES - self.samples.len() {
            self.overflow = true;
            return EnqueueOutcome::Overflow;
        }
        self.received_samples += pcm.len() as u64;
        self.samples.extend(pcm);
        if !self.primed && self.open_deadline.is_none() {
            self.open_deadline = Some(now + OPEN_TIMEOUT);
        }
        EnqueueOutcome::Accepted
    }

    pub fn clear(&mut self) {
        self.samples.clear();
        self.primed = false;
        self.opened = false;
        self.overflow = false;
        self.open_deadline = None;
        self.starved_since = None;
        self.underruns = 0;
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

    pub fn underruns(&self) -> u64 {
        self.underruns
    }

    fn start_starvation(&mut self, now: Instant) {
        if self.starved_since.is_none() {
            self.starved_since = Some(now);
            self.underruns += 1;
        }
    }

    pub fn clear_serial(&self) -> u64 {
        self.clear_serial
    }

    pub fn frame_is_current(&self, frame: &PlaybackFrame) -> bool {
        self.clear_serial == frame.generation
    }

    /// Cumulative valid PCM received in the current clear generation.
    pub fn received_samples(&self) -> u64 {
        self.received_samples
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
        // 溢出是整段失败：即使调用方漏看 `EnqueueOutcome`，缓冲也不会继续出样。
        if self.overflow {
            return None;
        }
        // 短暂欠载仍保持开播。空闲时无需定时唤醒，下次检查时再按欠载时长退回预缓冲。
        if self
            .starved_since
            .is_some_and(|since| now.saturating_duration_since(since) >= DRAIN_TIMEOUT)
        {
            self.primed = false;
            self.starved_since = None;
            if !self.samples.is_empty() {
                self.open_deadline = Some(now + OPEN_TIMEOUT);
            }
        }

        if self.samples.is_empty() {
            if self.primed {
                self.start_starvation(now);
            }
            // 取走末样本，只在队列耗尽时写一次淡出。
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

        if !self.primed {
            let watermark = if self.opened {
                RESUME_WATERMARK_SAMPLES
            } else {
                START_WATERMARK_SAMPLES
            };
            let segment_ended = self
                .pending_ends
                .front()
                .is_some_and(|&(_, end)| end > self.consumed_samples);
            let deadline_reached = self.open_deadline.is_some_and(|deadline| now >= deadline);
            if self.samples.len() < watermark && !segment_ended && !deadline_reached {
                return None;
            }
            self.primed = true;
            self.opened = true;
            self.open_deadline = None;
            // V1 移除供应商侧淡入，设备是端到端唯一的防爆音淡入点。
            // 首播和欠载后重新开播各淡入一次，连续播放跨包延续同一条斜坡。
            self.fade_in_remaining = FADE_IN_SAMPLES;
        }
        self.starved_since = None;

        let mut out = [0; SAMPLES_PER_FRAME];
        let available = self.samples.len().min(out.len());
        for (sample, pcm) in out.iter_mut().zip(self.samples.drain(..available)) {
            *sample = pcm;
        }
        let mut len = available;
        if available < out.len() {
            self.start_starvation(now);
            let tail_start = out[available - 1];
            if tail_start != 0 {
                // 末帧有空位时在同一帧内淡出，长度受剩余空间限制。
                len += FADE_OUT_SAMPLES.min(out.len() - available);
                fade_out(&mut out[available..len], tail_start);
            }
        }

        let ramp_samples = self.fade_in_remaining.min(len);
        let start_step = FADE_IN_SAMPLES - self.fade_in_remaining;
        for (step, sample) in out.iter_mut().take(ramp_samples).enumerate() {
            let factor = (start_step + step) as f32 / FADE_IN_SAMPLES as f32;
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

#[cfg(test)]
mod tests {
    use super::*;

    const PCM: [i16; SAMPLES_PER_FRAME] = [4_000; SAMPLES_PER_FRAME];

    #[test]
    fn start_watermark_opens_between_60_and_80_ms() {
        let t0 = Instant::now();
        let mut jitter = JitterBuffer::new();
        assert!((960..=1_280).contains(&START_WATERMARK_SAMPLES));
        for ms in [0, 20, 40] {
            let now = t0 + Duration::from_millis(ms);
            assert_eq!(jitter.enqueue(now, &PCM), EnqueueOutcome::Accepted);
            assert!(jitter.pull_frame(now).is_none());
        }
        let fourth = t0 + Duration::from_millis(60);
        assert_eq!(jitter.enqueue(fourth, &PCM), EnqueueOutcome::Accepted);
        assert!(jitter.pull_frame(fourth).is_some());
        assert_eq!(jitter.playback_deadline(), None);
    }

    #[test]
    fn slow_continuation_does_not_reset_the_first_packet_deadline() {
        let t0 = Instant::now();
        let mut jitter = JitterBuffer::new();
        for ms in [0, 40, 90] {
            assert_eq!(
                jitter.enqueue(t0 + Duration::from_millis(ms), &PCM),
                EnqueueOutcome::Accepted
            );
        }
        assert!(jitter.pull_frame(t0 + Duration::from_millis(99)).is_none());
        let deadline = t0 + Duration::from_millis(100);
        assert_eq!(jitter.playback_deadline(), Some(deadline));
        assert!(jitter.pull_frame(deadline).is_some());
    }

    #[test]
    fn segment_end_before_watermark_opens_immediately() {
        let t0 = Instant::now();
        let mut jitter = JitterBuffer::new();
        assert_eq!(jitter.enqueue(t0, &PCM), EnqueueOutcome::Accepted);
        jitter.mark_end(7);
        let frame = jitter.pull_frame(t0).expect("short Spoken segment");
        assert_eq!(frame.samples().len(), SAMPLES_PER_FRAME);
        assert_eq!(jitter.playback_deadline(), None);
    }

    #[test]
    fn underrun_fades_out_once_then_resumes_at_the_higher_watermark() {
        let t0 = Instant::now();
        let mut jitter = JitterBuffer::new();
        for _ in 0..4 {
            assert_eq!(jitter.enqueue(t0, &PCM), EnqueueOutcome::Accepted);
        }
        for ms in [0, 20, 40, 60] {
            assert!(jitter.pull_frame(t0 + Duration::from_millis(ms)).is_some());
        }
        let starved_at = t0 + Duration::from_millis(80);
        let tail = jitter.pull_frame(starved_at).expect("one fade-out");
        assert_eq!(tail.samples().len(), FADE_OUT_SAMPLES);
        assert!(tail.samples()[0] > 0 && tail.samples()[0] < PCM[0]);
        assert_eq!(tail.samples().last(), Some(&0));
        assert!(tail.samples().windows(2).all(|pair| pair[0] >= pair[1]));
        assert!(jitter.pull_frame(t0 + Duration::from_millis(95)).is_none());
        assert!(jitter.pull_frame(t0 + Duration::from_millis(579)).is_none());
        assert!(jitter.primed);

        let resumed_at = t0 + Duration::from_millis(580);
        assert!(jitter.pull_frame(resumed_at).is_none());
        assert!(!jitter.primed);
        for _ in 0..4 {
            assert_eq!(jitter.enqueue(resumed_at, &PCM), EnqueueOutcome::Accepted);
        }
        assert!(jitter.pull_frame(resumed_at).is_none());
        for _ in 0..3 {
            assert_eq!(jitter.enqueue(resumed_at, &PCM), EnqueueOutcome::Accepted);
        }
        assert_eq!(
            jitter.enqueue(resumed_at, &PCM[..159]),
            EnqueueOutcome::Accepted
        );
        assert!(jitter.pull_frame(resumed_at).is_none());
        assert_eq!(
            jitter.enqueue(resumed_at, &PCM[..1]),
            EnqueueOutcome::Accepted
        );
        let first = jitter.pull_frame(resumed_at).expect("resume at 150 ms");
        let second = jitter
            .pull_frame(resumed_at + Duration::from_millis(20))
            .expect("complete the resume fade-in");
        assert_eq!(first.samples()[0], 0);
        assert!(first.samples().windows(2).all(|pair| pair[0] <= pair[1]));
        assert!(first.samples()[SAMPLES_PER_FRAME - 1] < second.samples()[0]);
        assert!(second.samples().windows(2).all(|pair| pair[0] <= pair[1]));
        assert_eq!(second.samples().last(), PCM.last());
        let third = jitter
            .pull_frame(resumed_at + Duration::from_millis(40))
            .expect("resume fade-in is already finished");
        assert_eq!(third.samples(), PCM);
    }

    #[test]
    fn underruns_count_each_starvation_episode_once_and_reset_on_clear() {
        let start = Instant::now();
        let mut jitter = JitterBuffer::new();
        assert_eq!(jitter.enqueue(start, &PCM), EnqueueOutcome::Accepted);
        let open = start + OPEN_TIMEOUT;
        assert!(jitter.pull_frame(open).is_some());
        assert_eq!(jitter.underruns(), 0);

        let empty = open + Duration::from_millis(20);
        assert!(jitter.pull_frame(empty).is_some());
        assert!(jitter.pull_frame(empty).is_none());
        assert_eq!(jitter.underruns(), 1);

        assert_eq!(jitter.enqueue(empty, &PCM[..10]), EnqueueOutcome::Accepted);
        assert!(jitter.pull_frame(empty).is_some());
        assert_eq!(jitter.underruns(), 2);
        assert!(jitter.pull_frame(empty).is_none());
        assert_eq!(jitter.underruns(), 2);

        jitter.clear();
        assert_eq!(jitter.underruns(), 0);
        assert!(jitter.pull_frame(empty).is_none());
        assert_eq!(jitter.underruns(), 0);
    }

    #[test]
    fn buffered_pcm_after_a_long_underrun_gets_a_new_open_deadline() {
        let t0 = Instant::now();
        let mut jitter = JitterBuffer::new();
        assert_eq!(jitter.enqueue(t0, &PCM), EnqueueOutcome::Accepted);
        assert!(jitter.pull_frame(t0 + Duration::from_millis(100)).is_some());
        assert!(jitter.pull_frame(t0 + Duration::from_millis(120)).is_some());
        let next_packet = t0 + Duration::from_millis(620);
        assert_eq!(jitter.enqueue(next_packet, &PCM), EnqueueOutcome::Accepted);
        assert_eq!(jitter.playback_deadline(), None);
        assert!(jitter.pull_frame(next_packet).is_none());

        let deadline = t0 + Duration::from_millis(720);
        assert_eq!(jitter.playback_deadline(), Some(deadline));
        assert!(jitter.pull_frame(t0 + Duration::from_millis(719)).is_none());
        assert!(jitter.pull_frame(deadline).is_some());
    }

    #[test]
    fn fade_in_is_applied_only_at_the_open_transition() {
        let t0 = Instant::now();
        let mut jitter = JitterBuffer::new();
        for _ in 0..4 {
            assert_eq!(jitter.enqueue(t0, &PCM), EnqueueOutcome::Accepted);
        }
        let first = jitter.pull_frame(t0).expect("first fade-in frame");
        assert_eq!(first.samples()[0], 0);
        let second = jitter
            .pull_frame(t0 + Duration::from_millis(20))
            .expect("fade-in continues across frames");
        assert!(second.samples()[0] > 0 && second.samples()[0] < PCM[0]);
        let end_of_ramp = FADE_IN_SAMPLES - SAMPLES_PER_FRAME;
        assert!(second.samples()[end_of_ramp - 1] < PCM[0]);
        assert_eq!(second.samples()[end_of_ramp..], PCM[end_of_ramp..]);
        for ms in [40, 60, 80, 100] {
            let now = t0 + Duration::from_millis(ms);
            assert_eq!(jitter.enqueue(now, &PCM), EnqueueOutcome::Accepted);
            assert_eq!(jitter.pull_frame(now).unwrap().samples(), PCM);
            assert_eq!(jitter.playback_deadline(), None);
        }
        for ms in [120, 140] {
            let now = t0 + Duration::from_millis(ms);
            assert_eq!(jitter.pull_frame(now).unwrap().samples(), PCM);
        }
        let tail = jitter
            .pull_frame(t0 + Duration::from_millis(160))
            .expect("fade-out during a brief underrun");
        assert_eq!(tail.samples().len(), FADE_OUT_SAMPLES);
        let next_packet = t0 + Duration::from_millis(200);
        assert_eq!(jitter.enqueue(next_packet, &PCM), EnqueueOutcome::Accepted);
        assert_eq!(jitter.pull_frame(next_packet).unwrap().samples(), PCM);
    }

    #[test]
    fn overflow_rejects_the_whole_chunk_and_keeps_fixed_capacity() {
        let t0 = Instant::now();
        let mut jitter = JitterBuffer::new();
        let capacity = jitter.samples.capacity();
        for _ in 0..(CAPACITY_SAMPLES / SAMPLES_PER_FRAME - 1) {
            assert_eq!(jitter.enqueue(t0, &PCM), EnqueueOutcome::Accepted);
        }
        assert_eq!(
            jitter.enqueue(t0, &PCM[..SAMPLES_PER_FRAME - 1]),
            EnqueueOutcome::Accepted
        );
        assert_eq!(jitter.samples.len(), CAPACITY_SAMPLES - 1);
        assert_eq!(
            jitter.enqueue(t0 + Duration::from_millis(20), &[1; SAMPLES_PER_FRAME]),
            EnqueueOutcome::Overflow
        );
        assert!(jitter.overflow);
        assert_eq!(jitter.samples.len(), CAPACITY_SAMPLES - 1);
        assert_eq!(jitter.received_samples, (CAPACITY_SAMPLES - 1) as u64);
        assert_eq!(jitter.samples.capacity(), capacity);
        // 溢出后缓冲保持失败，直到调用方清空播放。
        assert!(jitter.pull_frame(t0).is_none());

        jitter.clear();
        assert!(jitter.samples.is_empty());
        assert_eq!(jitter.samples.capacity(), capacity);
        assert!(!jitter.opened);
        assert!(!jitter.overflow);
        assert_eq!(jitter.playback_deadline(), None);

        for _ in 0..4 {
            assert_eq!(jitter.enqueue(t0, &PCM), EnqueueOutcome::Accepted);
        }
        assert_eq!(
            jitter
                .pull_frame(t0)
                .expect("clear restores playback")
                .samples()
                .len(),
            SAMPLES_PER_FRAME
        );
    }
}
