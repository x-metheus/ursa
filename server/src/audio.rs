//! Audio encoding, decoding, and resampling helpers.

pub fn protocol_frame(samples: &[i16]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(samples.len() * 2);
    for sample in samples {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

pub fn decode_frame(bytes: &[u8]) -> Option<Vec<i16>> {
    if bytes.len() != protocol::FRAME_BYTES {
        return None;
    }
    Some(
        bytes
            .as_chunks::<2>()
            .0
            .iter()
            .map(|chunk| i16::from_le_bytes([chunk[0], chunk[1]]))
            .collect(),
    )
}

pub fn wav_bytes(pcm: &[i16], sample_rate: u32) -> Vec<u8> {
    let data_len = (pcm.len() * 2) as u32;
    let mut out = Vec::with_capacity(44 + pcm.len() * 2);
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&(36 + data_len).to_le_bytes());
    out.extend_from_slice(b"WAVE");
    out.extend_from_slice(b"fmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes());
    out.extend_from_slice(&sample_rate.to_le_bytes());
    out.extend_from_slice(&(sample_rate * 2).to_le_bytes());
    out.extend_from_slice(&2u16.to_le_bytes());
    out.extend_from_slice(&16u16.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&data_len.to_le_bytes());
    for sample in pcm {
        out.extend_from_slice(&sample.to_le_bytes());
    }
    out
}

pub fn decode_wav(bytes: &[u8]) -> Result<(u32, Vec<i16>), String> {
    if bytes.len() < 12 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WAVE" {
        return Err("WAV 格式错误".into());
    }
    let mut offset = 12usize;
    let mut audio_format = None;
    let mut channels = None;
    let mut rate = None;
    let mut bits = None;
    let mut data = None;
    while offset + 8 <= bytes.len() {
        let id = &bytes[offset..offset + 4];
        let size = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
        let start = offset + 8;
        if start + size > bytes.len() {
            return Err("WAV 被截断".into());
        }
        if id == b"fmt " && size >= 16 {
            audio_format = Some(u16::from_le_bytes([bytes[start], bytes[start + 1]]));
            channels = Some(u16::from_le_bytes([bytes[start + 2], bytes[start + 3]]));
            rate = Some(u32::from_le_bytes(
                bytes[start + 4..start + 8].try_into().unwrap(),
            ));
            bits = Some(u16::from_le_bytes([bytes[start + 14], bytes[start + 15]]));
        } else if id == b"data" {
            data = Some(&bytes[start..start + size]);
        }
        offset = start + size + (size % 2);
    }
    let (Some(1), Some(channels), Some(rate), Some(16), Some(data)) =
        (audio_format, channels, rate, bits, data)
    else {
        return Err(format!(
            "WAV 必须是 16-bit PCM (format {audio_format:?}, channels {channels:?}, bits {bits:?})"
        ));
    };
    if channels == 0 {
        return Err("WAV 没有声道".into());
    }
    let interleaved: Vec<i16> = data
        .as_chunks::<2>()
        .0
        .iter()
        .map(|chunk| i16::from_le_bytes([chunk[0], chunk[1]]))
        .collect();
    let width = channels as usize;
    let mono = if width == 1 {
        interleaved
    } else {
        interleaved
            .chunks(width)
            .filter(|frame| frame.len() == width)
            .map(|frame| {
                let sum: i32 = frame.iter().map(|sample| i32::from(*sample)).sum();
                (sum / channels as i32) as i16
            })
            .collect()
    };
    Ok((rate, mono))
}

pub fn resample(input: &[i16], from: u32, to: u32) -> Vec<i16> {
    if from == 0 || to == 0 || input.is_empty() || from == to {
        return input.to_vec();
    }
    let out_len = (input.len() as u64 * u64::from(to) / u64::from(from)) as usize;
    let mut out = Vec::with_capacity(out_len);
    for index in 0..out_len {
        let src = index as f64 * f64::from(from) / f64::from(to);
        let left = src.floor() as usize;
        let frac = (src - left as f64) as f32;
        let a = f32::from(input[left.min(input.len() - 1)]);
        let b = f32::from(input[(left + 1).min(input.len() - 1)]);
        let mixed = a + (b - a) * frac;
        out.push(
            mixed
                .round()
                .clamp(f32::from(i16::MIN), f32::from(i16::MAX)) as i16,
        );
    }
    out
}

pub fn decode_mp3(bytes: &[u8]) -> Result<(u32, Vec<i16>), String> {
    use minimp3::{Decoder, Error};
    use std::io::Cursor;

    let mut decoder = Decoder::new(Cursor::new(bytes));
    let mut pcm = Vec::new();
    let mut sample_rate = 0u32;
    let mut channels;

    loop {
        match decoder.next_frame() {
            Ok(frame) => {
                sample_rate = frame.sample_rate as u32;
                channels = frame.channels;
                if channels == 1 {
                    pcm.extend_from_slice(&frame.data);
                } else {
                    for chunk in frame.data.chunks_exact(channels) {
                        let sum: i32 = chunk.iter().map(|&s| i32::from(s)).sum();
                        pcm.push((sum / channels as i32) as i16);
                    }
                }
            }
            Err(Error::Eof) => break,
            Err(Error::SkippedData) => continue,
            Err(err) => return Err(format!("MP3 解码错误: {err:?}")),
        }
    }

    if pcm.is_empty() {
        return Err("MP3 没有解码出任何音频".into());
    }

    Ok((sample_rate, pcm))
}
