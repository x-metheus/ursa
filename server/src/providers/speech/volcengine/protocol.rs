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

#[derive(Debug, PartialEq, Eq)]
pub(super) enum TtsFrame<'a> {
    Audio { payload: &'a [u8], last: bool },
    Control { payload: &'a [u8], last: bool },
    Error { code: u32, payload: &'a [u8] },
}

/// Decode the declared fields of the Agent Plan WebSocket response.
/// The provider documents the event and sequence envelope in its `protocols.py` sample.
pub(super) fn parse_tts_frame(data: &[u8]) -> Result<TtsFrame<'_>, String> {
    const WITH_SEQUENCE: u8 = 0b0001;
    const LAST_WITHOUT_SEQUENCE: u8 = 0b0010;
    const LAST_WITH_SEQUENCE: u8 = 0b0011;
    const WITH_EVENT: u8 = 0b0100;
    const CONNECTION_FAILED: u32 = 51;
    const SESSION_CANCELED: u32 = 151;
    const SESSION_FINISHED: u32 = 152;
    const SESSION_FAILED: u32 = 153;

    let (header, _) = data.split_first_chunk::<4>().ok_or("火山 TTS 协议头截断")?;
    if header[0] >> 4 != PROTOCOL_VERSION_1 || header[2] & 0x0f != COMPRESSION_NONE {
        return Err("火山 TTS 协议版本或压缩方式无效".into());
    }
    let header_size = usize::from(header[0] & 0x0f) * 4;
    let mut body = data
        .get(header_size..)
        .filter(|_| header_size >= 4)
        .ok_or("火山 TTS 协议头长度无效")?;
    let kind = header[1] >> 4;
    let flags = header[1] & 0x0f;
    let code = (kind == MSG_TYPE_SERVER_ERROR)
        .then(|| tts_number(&mut body))
        .transpose()?;
    let event = if flags == WITH_EVENT {
        let event = tts_number(&mut body)?;
        // Connection and session events both carry one length-prefixed identifier.
        tts_field(&mut body)?;
        Some(event)
    } else {
        match flags {
            FLAG_NONE | LAST_WITHOUT_SEQUENCE => (),
            WITH_SEQUENCE | LAST_WITH_SEQUENCE if code.is_none() => {
                tts_number(&mut body)?;
            }
            _ => return Err("火山 TTS 协议标志无效".into()),
        }
        None
    };
    let payload = tts_field(&mut body)?;
    if !body.is_empty() {
        return Err("火山 TTS 响应长度不符".into());
    }
    let last = matches!(flags, LAST_WITHOUT_SEQUENCE | LAST_WITH_SEQUENCE)
        || event == Some(SESSION_FINISHED);
    match (kind, code, event) {
        (_, Some(code), _) => Ok(TtsFrame::Error { code, payload }),
        (MSG_TYPE_AUDIO_SERVER_RESPONSE, _, _) => Ok(TtsFrame::Audio { payload, last }),
        (
            MSG_TYPE_FULL_SERVER_RESPONSE,
            _,
            Some(code @ (CONNECTION_FAILED | SESSION_CANCELED | SESSION_FAILED)),
        ) => Ok(TtsFrame::Error { code, payload }),
        (MSG_TYPE_FULL_SERVER_RESPONSE, _, _) => Ok(TtsFrame::Control { payload, last }),
        _ => Err("火山 TTS 响应消息类型无效".into()),
    }
}

fn tts_number(body: &mut &[u8]) -> Result<u32, String> {
    let (bytes, rest) = body.split_first_chunk().ok_or("火山 TTS 协议字段截断")?;
    *body = rest;
    Ok(u32::from_be_bytes(*bytes))
}

fn tts_field<'a>(body: &mut &'a [u8]) -> Result<&'a [u8], String> {
    let len = tts_number(body)? as usize;
    let (field, rest) = body.split_at_checked(len).ok_or("火山 TTS 响应长度不符")?;
    *body = rest;
    Ok(field)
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
