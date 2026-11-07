//! 环回测试里不碰板子的部分：录音按原样延迟交回，喇叭音量的档，麦克风电平。
//!
//! 「环回」是把录进来的样本原样放回去的那条测试路径，不是声学上的回声。
//! 声学回声由板级 AEC 消掉，见 `firmware/components/afe/`。

mod jitter;

pub use jitter::{
    DRAIN_TIMEOUT_FRAMES, FADE_IN_SAMPLES, FADE_OUT_SAMPLES, HIGH_WATERMARK_SAMPLES, JitterBuffer,
    OPEN_TIMEOUT_FRAMES, PlaybackQueue,
};

use std::collections::VecDeque;

/// 正式采集走板级 AEC，一次读四路（参考 / 麦克风 / 空 / 麦克风）。
pub const CAPTURE_CHANNELS: u16 = 4;

/// 对着板子说完，这么久之后喇叭原样播出来。
pub const LOOPBACK_DELAY_MS: u32 = 400;

/// 写进 ES8311 的音量。0 到 100，跟 `esp_codec_dev_set_out_vol` 一致。
pub const VOLUME_STEPS: [i32; 6] = [0, 20, 40, 60, 80, 100];

/// 开机时的音量档。满格档：验收要求在最大音量下也不自打断。
pub const DEFAULT_VOLUME: i32 = 100;

/// 延迟线里要留下的样本数：采样率 × 通道 × 毫秒。
pub fn delay_len(sample_rate_hz: u32, channels: u16, delay_ms: u32) -> usize {
    (u64::from(sample_rate_hz) * u64::from(channels) * u64::from(delay_ms) / 1_000) as usize
}

/// 录进来的样本先排队，满了延迟再按原样交出来。还没满的那一截是静音。
pub struct Loopback {
    delay: usize,
    recorded: VecDeque<i16>,
}

impl Loopback {
    pub fn new(delay: usize) -> Self {
        Self {
            delay,
            recorded: VecDeque::new(),
        }
    }

    pub fn push(&mut self, recorded: &[i16]) -> Vec<i16> {
        let mut out = vec![0; recorded.len()];
        self.push_into(recorded, &mut out);
        out
    }

    pub fn push_into(&mut self, recorded: &[i16], out: &mut [i16]) {
        assert_eq!(recorded.len(), out.len());
        self.recorded.extend(recorded.iter().copied());
        let take = self
            .recorded
            .len()
            .saturating_sub(self.delay)
            .min(recorded.len());
        let start = recorded.len() - take;
        out[..start].fill(0);
        for slot in &mut out[start..] {
            *slot = self.recorded.pop_front().unwrap_or(0);
        }
    }
}

pub fn pcm_from_bytes(bytes: &[u8]) -> Option<Vec<i16>> {
    let mut out = Vec::new();
    if pcm_from_bytes_into(bytes, &mut out) {
        Some(out)
    } else {
        None
    }
}

pub fn pcm_from_bytes_into(bytes: &[u8], out: &mut Vec<i16>) -> bool {
    if !bytes.len().is_multiple_of(2) {
        return false;
    }
    out.clear();
    out.extend(
        bytes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|chunk| i16::from_le_bytes(*chunk)),
    );
    true
}

pub fn pcm_to_bytes(samples: &[i16]) -> Vec<u8> {
    let mut out = Vec::new();
    pcm_to_bytes_into(samples, &mut out);
    out
}

pub fn pcm_to_bytes_into(samples: &[i16], out: &mut Vec<u8>) {
    out.clear();
    out.reserve(samples.len() * 2);
    for sample in samples {
        out.extend_from_slice(&sample.to_le_bytes());
    }
}

/// 四路交织里每一路的峰值（绝对值）：参考, 麦1, 空, 麦2。
pub fn channel_peaks(samples: &[i16]) -> [u16; 4] {
    let mut peaks = [0u16; 4];
    for (index, sample) in samples.iter().enumerate() {
        let channel = index % 4;
        peaks[channel] = peaks[channel].max(sample.unsigned_abs());
    }
    peaks
}

pub fn level_line(peaks: [u16; 4]) -> String {
    format!("麦克风电平 参考{} 左{} 右{}", peaks[0], peaks[1], peaks[3])
}

/// 从交织的多路采集里取出某一路，交给按单声道解释的喇叭写入。
/// 喇叭是单声道，不能把四路交织的样本个数直接当成单声道交过去。
pub fn mono_channel_into(interleaved: &[i16], channel: usize, out: &mut Vec<i16>) {
    out.clear();
    let channels = usize::from(CAPTURE_CHANNELS);
    if channel >= channels {
        return;
    }
    out.extend(interleaved.iter().skip(channel).step_by(channels).copied());
}

pub fn next_volume(current: i32) -> i32 {
    match VOLUME_STEPS.iter().position(|step| *step >= current) {
        Some(index) if VOLUME_STEPS[index] == current => {
            VOLUME_STEPS[(index + 1) % VOLUME_STEPS.len()]
        }
        Some(index) => VOLUME_STEPS[index],
        None => VOLUME_STEPS[0],
    }
}

/// 设置那一行要显示的数字。这就是写进喇叭的音量，不是「未接上」。
pub fn volume_detail(volume: i32) -> String {
    volume.to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback_delay_follows_the_protocol_rate() {
        assert_eq!(protocol::SAMPLE_RATE_HZ, 16_000);
        assert_eq!(
            delay_len(
                protocol::SAMPLE_RATE_HZ,
                CAPTURE_CHANNELS,
                LOOPBACK_DELAY_MS
            ),
            25_600
        );
    }

    #[test]
    fn recorded_samples_play_back_unchanged_after_the_delay() {
        let delay = 5;
        let mut loopback = Loopback::new(delay);
        let input: Vec<i16> = (0..20)
            .map(|sample| if sample % 2 == 0 { sample } else { -sample })
            .collect();
        let mut played = Vec::new();
        for frame in input.chunks(3) {
            played.extend(loopback.push(frame));
        }
        let mut expected = vec![0; delay];
        expected.extend_from_slice(&input[..input.len() - delay]);
        assert_eq!(played, expected);
    }

    #[test]
    fn extremes_round_trip_as_little_endian_pcm() {
        let samples = vec![0, 1, -1, i16::MAX, i16::MIN];
        assert_eq!(pcm_from_bytes(&pcm_to_bytes(&samples)), Some(samples));
        assert_eq!(pcm_from_bytes(&[0x00]), None);
    }

    #[test]
    fn channel_peaks_keep_the_reference_and_both_microphones_apart() {
        assert_eq!(
            channel_peaks(&[100, -200, -50, 40, -900, 30, 7, -60]),
            [900, 200, 50, 60]
        );
        assert_eq!(channel_peaks(&[i16::MIN, i16::MAX]), [32768, 32767, 0, 0]);
    }

    #[test]
    fn mono_channel_keeps_one_lane_of_the_interleaved_capture() {
        // 两帧四路：帧0 = 1,2,3,4；帧1 = 5,6,7,8。
        let interleaved = [1, 2, 3, 4, 5, 6, 7, 8];
        let mut out = Vec::new();
        mono_channel_into(&interleaved, 1, &mut out);
        assert_eq!(out, vec![2, 6]);
        mono_channel_into(&interleaved, 0, &mut out);
        assert_eq!(out, vec![1, 5]);
        mono_channel_into(&interleaved, 3, &mut out);
        assert_eq!(out, vec![4, 8]);
        mono_channel_into(&interleaved, 4, &mut out);
        assert!(out.is_empty());
    }

    #[test]
    fn level_line_names_the_reference_and_both_microphones() {
        assert_eq!(
            level_line([12, 32768, 0, 33]),
            "麦克风电平 参考12 左32768 右33"
        );
    }

    #[test]
    fn speaker_volume_steps_and_the_setting_shows_the_number() {
        assert!(VOLUME_STEPS.contains(&DEFAULT_VOLUME));
        let mut volume = DEFAULT_VOLUME;
        let mut seen = vec![volume];
        for _ in 0..VOLUME_STEPS.len() {
            volume = next_volume(volume);
            seen.push(volume);
        }
        assert_eq!(seen, vec![100, 0, 20, 40, 60, 80, 100]);
        assert_eq!(next_volume(70), 80);
        assert_eq!(next_volume(101), 0);
        assert_eq!(next_volume(-1), 0);
        for step in VOLUME_STEPS {
            assert_eq!(volume_detail(step), step.to_string());
            assert_ne!(volume_detail(step), "未接上");
        }
    }
}
