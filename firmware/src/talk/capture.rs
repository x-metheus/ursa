//! ES7210 的板级采集格式。

// 与 bsp/ursa_audio.h 的 URSA_AUDIO_DMA_FRAMES 一致，由主机测试校验。
// 16 kHz 下收发共用 4×10 ms 的 DMA 环（40 ms）。每批读一个 1,280 B 描述符。
pub(super) const CAPTURE_SAMPLES: usize = 160;
pub(super) const MIC_CHANNELS: usize = 4;
const MIC_SLOT: usize = 1;

pub(super) fn select_mic_slot(interleaved: &mut [i16]) -> &[i16] {
    let frames = interleaved.len() / MIC_CHANNELS;
    // 原地写回单声道前缀。每次读取的槽位都在写入位置之后。
    for frame in 0..frames {
        interleaved[frame] = interleaved[frame * MIC_CHANNELS + MIC_SLOT];
    }
    &interleaved[..frames]
}

#[cfg(test)]
mod tests {
    use super::{select_mic_slot, CAPTURE_SAMPLES, MIC_CHANNELS};

    fn dma_value(name: &str) -> usize {
        let board = include_str!("../../components/panel/include/bsp/ursa_audio.h");
        let prefix = format!("#define {name} ");
        board
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .expect(name)
            .parse()
            .expect(name)
    }

    #[test]
    fn capture_batch_matches_one_board_dma_descriptor() {
        let frames = dma_value("URSA_AUDIO_DMA_FRAMES");
        let descriptors = dma_value("URSA_AUDIO_DMA_DESCRIPTORS");
        let frame_bytes =
            dma_value("URSA_AUDIO_DMA_SLOTS") * dma_value("URSA_AUDIO_DMA_SLOT_BYTES");
        assert_eq!(CAPTURE_SAMPLES, frames);
        assert_eq!(CAPTURE_SAMPLES * MIC_CHANNELS * size_of::<i16>(), 1_280);
        assert_eq!(frames * frame_bytes, 1_280);
        assert_eq!(frames * 1000, protocol::SAMPLE_RATE_HZ as usize * 10);
        assert_eq!(descriptors * 10, 40);
    }

    #[test]
    fn capture_selects_only_the_physical_microphone_slot() {
        let mut interleaved = [900, 123, 800, 700, 900, -456, 800, 700, 900, 42, 800];
        assert_eq!(select_mic_slot(&mut interleaved), &[123, -456]);
        assert!(select_mic_slot(&mut [900, 42, 800]).is_empty());
    }
}
