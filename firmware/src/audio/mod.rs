//! PCM 采集处理和应答播放缓冲。

mod jitter;

pub use jitter::JitterBuffer;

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

/// 四路交织采样的绝对峰值，依次是参考、麦克风 1、空槽、麦克风 2。
pub fn channel_peaks(samples: &[i16]) -> [u16; 4] {
    let mut peaks = [0u16; 4];
    for (index, sample) in samples.iter().enumerate() {
        let channel = index % 4;
        peaks[channel] = peaks[channel].max(sample.unsigned_abs());
    }
    peaks
}
