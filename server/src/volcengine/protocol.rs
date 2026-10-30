//! Volcengine OpenSpeech V3 binary WebSocket framing protocol.
//!
//! Header structure (fixed 4 bytes):
//! - byte 0: [protocol_version: 4 bits][header_size: 4 bits] (0x11 = v1, 1 4-byte word)
//! - byte 1: [message_type: 4 bits][message_flags: 4 bits]
//! - byte 2: [serialization_method: 4 bits][compression_type: 4 bits]
//! - byte 3: reserved (0x00)

pub const PROTOCOL_VERSION_1: u8 = 1;
pub const DEFAULT_HEADER_SIZE: u8 = 1; // 1 * 4 = 4 bytes

// Message types
pub const MSG_TYPE_FULL_CLIENT_REQUEST: u8 = 0b0001; // 0x1
pub const MSG_TYPE_AUDIO_CLIENT_REQUEST: u8 = 0b0010; // 0x2
pub const MSG_TYPE_FULL_SERVER_RESPONSE: u8 = 0b1001; // 0x9
pub const MSG_TYPE_AUDIO_SERVER_RESPONSE: u8 = 0b1011; // 0xb
pub const MSG_TYPE_SERVER_ERROR: u8 = 0b1111; // 0xf

// Serialization
pub const SERIALIZATION_NONE: u8 = 0b0000;
pub const SERIALIZATION_JSON: u8 = 0b0001;

// Compression
pub const COMPRESSION_NONE: u8 = 0b0000;
pub const COMPRESSION_GZIP: u8 = 0b0001;

// Flags
pub const FLAG_NONE: u8 = 0b0000;
pub const FLAG_LAST_AUDIO: u8 = 0b0010; // Is last audio chunk

/// Build client full JSON request frame:
/// [4-byte header][4-byte payload size big-endian][payload bytes]
pub fn build_client_full_request(json_payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(8 + json_payload.len());
    let byte0 = (PROTOCOL_VERSION_1 << 4) | (DEFAULT_HEADER_SIZE & 0x0f);
    let byte1 = (MSG_TYPE_FULL_CLIENT_REQUEST << 4) | (FLAG_NONE & 0x0f);
    let byte2 = (SERIALIZATION_JSON << 4) | (COMPRESSION_NONE & 0x0f);
    let byte3 = 0x00;
    frame.extend_from_slice(&[byte0, byte1, byte2, byte3]);
    frame.extend_from_slice(&(json_payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(json_payload);
    frame
}

/// Build client audio frame (PCM):
/// [4-byte header][4-byte payload size big-endian][pcm bytes]
pub fn build_client_audio_request(pcm: &[u8], is_last: bool) -> Vec<u8> {
    let mut frame = Vec::with_capacity(8 + pcm.len());
    let byte0 = (PROTOCOL_VERSION_1 << 4) | (DEFAULT_HEADER_SIZE & 0x0f);
    let flags = if is_last { FLAG_LAST_AUDIO } else { FLAG_NONE };
    let byte1 = (MSG_TYPE_AUDIO_CLIENT_REQUEST << 4) | (flags & 0x0f);
    let byte2 = (SERIALIZATION_NONE << 4) | (COMPRESSION_NONE & 0x0f);
    let byte3 = 0x00;
    frame.extend_from_slice(&[byte0, byte1, byte2, byte3]);
    frame.extend_from_slice(&(pcm.len() as u32).to_be_bytes());
    frame.extend_from_slice(pcm);
    frame
}

#[derive(Debug, PartialEq, Eq)]
pub enum VolcInboundFrame {
    /// Full server response containing JSON payload
    Json {
        seq: i32,
        flags: u8,
        payload: Vec<u8>,
    },
    /// Audio-only chunk returned from TTS
    Audio { seq: i32, pcm: Vec<u8> },
    /// Server error message
    Error { code: Option<i32>, message: String },
    /// Other / Ignored
    Other,
}

/// ASR responses have an optional sequence followed by the declared payload length.
pub fn parse_asr_server_frame(data: &[u8]) -> Result<VolcInboundFrame, String> {
    if data.len() < 4 || data[0] >> 4 != PROTOCOL_VERSION_1 {
        return Err("火山 ASR 协议头无效".into());
    }
    let header_size = usize::from(data[0] & 0x0f) * 4;
    if header_size < 4 || header_size > data.len() {
        return Err("火山 ASR 协议头长度无效".into());
    }
    let msg_type = data[1] >> 4;
    let flags = data[1] & 0x0f;
    let mut body = &data[header_size..];
    let mut take_i32 = || {
        let bytes: [u8; 4] = body
            .get(..4)
            .ok_or("火山 ASR 协议字段截断")?
            .try_into()
            .unwrap();
        body = &body[4..];
        Ok::<_, String>(i32::from_be_bytes(bytes))
    };
    let (seq, code) = match msg_type {
        MSG_TYPE_FULL_SERVER_RESPONSE => {
            if data[2] >> 4 != SERIALIZATION_JSON {
                return Err("火山 ASR 响应序列化方式不是 JSON".into());
            }
            (if flags & 1 != 0 { take_i32()? } else { 0 }, None)
        }
        MSG_TYPE_SERVER_ERROR => (0, Some(take_i32()?)),
        _ => return Ok(VolcInboundFrame::Other),
    };
    let payload_len = take_i32()? as u32 as usize;
    if body.len() != payload_len {
        return Err(format!(
            "火山 ASR 响应长度不符: declared={payload_len}, actual={}",
            body.len()
        ));
    }
    if data[2] & 0x0f != COMPRESSION_NONE {
        return Err("火山 ASR 响应压缩方式与未压缩请求不一致".into());
    }
    Ok(if let Some(code) = code {
        VolcInboundFrame::Error {
            code: Some(code),
            message: String::from_utf8_lossy(body).into_owned(),
        }
    } else {
        VolcInboundFrame::Json {
            seq,
            flags,
            payload: body.to_vec(),
        }
    })
}

/// Parse a server response binary packet according to Volcengine V3 protocol.
pub fn parse_volc_server_frame(data: &[u8]) -> Result<VolcInboundFrame, String> {
    if data.len() < 8 {
        return Err("火山协议帧长度不足 8 字节".into());
    }
    let msg_type = data[1] >> 4;
    let flags = data[1] & 0x0f;
    let _serialization = data[2] >> 4;

    match msg_type {
        MSG_TYPE_SERVER_ERROR => {
            let error_text = if data.len() > 12 {
                String::from_utf8_lossy(&data[12..]).to_string()
            } else if data.len() > 8 {
                String::from_utf8_lossy(&data[8..]).to_string()
            } else {
                "未知错误".to_string()
            };
            Ok(VolcInboundFrame::Error {
                code: None,
                message: error_text,
            })
        }
        MSG_TYPE_FULL_SERVER_RESPONSE => {
            let seq = if data.len() >= 8 {
                i32::from_be_bytes([data[4], data[5], data[6], data[7]])
            } else {
                0
            };
            // 1. Direct JSON starting at byte 8 (ASR response format)
            if data.len() >= 9 && data[8] == b'{' {
                return Ok(VolcInboundFrame::Json {
                    seq,
                    flags,
                    payload: data[8..].to_vec(),
                });
            }
            // 2. TTS format with 4-byte session_id length prefix at byte 8
            if data.len() >= 12 {
                let session_len =
                    u32::from_be_bytes([data[8], data[9], data[10], data[11]]) as usize;
                let payload_start = 12 + session_len;
                if data.len() > payload_start && data[payload_start] == b'{' {
                    return Ok(VolcInboundFrame::Json {
                        seq,
                        flags,
                        payload: data[payload_start..].to_vec(),
                    });
                }
            }
            // 3. Fallback: find first '{'
            if let Some(pos) = data.iter().position(|&b| b == b'{') {
                return Ok(VolcInboundFrame::Json {
                    seq,
                    flags,
                    payload: data[pos..].to_vec(),
                });
            }
            Ok(VolcInboundFrame::Json {
                seq,
                flags,
                payload: data[8..].to_vec(),
            })
        }
        MSG_TYPE_AUDIO_SERVER_RESPONSE => {
            let seq = i32::from_be_bytes([data[4], data[5], data[6], data[7]]);
            // Structure: [4-byte header][4-byte seq][4-byte session_id_len][session_id][4-byte audio_len][audio_data]
            if data.len() >= 12 {
                let session_id_len =
                    u32::from_be_bytes([data[8], data[9], data[10], data[11]]) as usize;
                let audio_len_start = 12 + session_id_len;
                if data.len() >= audio_len_start + 4 {
                    let audio_len = u32::from_be_bytes([
                        data[audio_len_start],
                        data[audio_len_start + 1],
                        data[audio_len_start + 2],
                        data[audio_len_start + 3],
                    ]) as usize;
                    let audio_data_start = audio_len_start + 4;
                    if data.len() >= audio_data_start + audio_len {
                        return Ok(VolcInboundFrame::Audio {
                            seq,
                            pcm: data[audio_data_start..audio_data_start + audio_len].to_vec(),
                        });
                    }
                }
            }
            // Fallback if no session_id wrapper
            Ok(VolcInboundFrame::Audio {
                seq,
                pcm: data[8..].to_vec(),
            })
        }
        _ => Ok(VolcInboundFrame::Other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_full_client_request() {
        let payload = b"{\"test\":true}";
        let frame = build_client_full_request(payload);
        assert_eq!(frame[0], 0x11);
        assert_eq!(frame[1], 0x10);
        assert_eq!(frame[2], 0x10);
        assert_eq!(frame[3], 0x00);
        let len = u32::from_be_bytes([frame[4], frame[5], frame[6], frame[7]]) as usize;
        assert_eq!(len, payload.len());
        assert_eq!(&frame[8..], payload);
    }

    #[test]
    fn test_build_audio_request() {
        let pcm = [1u8, 2, 3, 4];
        let frame = build_client_audio_request(&pcm, true);
        assert_eq!(frame[0], 0x11);
        assert_eq!(frame[1], 0x22); // type 2, flag 2 (is_last)
        assert_eq!(frame[2], 0x00); // none, none
        assert_eq!(frame[3], 0x00);
        let len = u32::from_be_bytes([frame[4], frame[5], frame[6], frame[7]]) as usize;
        assert_eq!(len, 4);
        assert_eq!(&frame[8..], &pcm);
    }
}
