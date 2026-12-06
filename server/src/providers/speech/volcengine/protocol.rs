//! Volcengine OpenSpeech V3 binary WebSocket framing protocol.
//!
//! Header structure (fixed 4 bytes):
//! - byte 0: [protocol_version: 4 bits][header_size: 4 bits] (0x11 = v1, 1 4-byte word)
//! - byte 1: [message_type: 4 bits][message_flags: 4 bits]
//! - byte 2: [serialization_method: 4 bits][compression_type: 4 bits]
//! - byte 3: reserved (0x00)

use crate::voice_server::{SynthesisError, SynthesisErrorKind};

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

#[derive(Clone, Copy)]
pub(super) enum TtsClientEvent<'a> {
    StartConnection,
    StartSession(&'a str),
    TaskRequest(&'a str),
    FinishSession(&'a str),
}

impl TtsClientEvent<'_> {
    pub(super) fn number(self) -> u32 {
        match self {
            Self::StartConnection => 1,
            Self::StartSession(_) => 100,
            Self::TaskRequest(_) => 200,
            Self::FinishSession(_) => 102,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum TtsServerEvent {
    ConnectionStarted,
    ConnectionFinished,
    SessionStarted,
    SessionFinished,
    SentenceStarted,
    SentenceEnded(Option<serde_json::Value>),
    Audio(Vec<i16>),
    Unknown(u32),
}

pub(super) fn build_tts_request(
    event: TtsClientEvent<'_>,
    json: &[u8],
) -> Result<Vec<u8>, SynthesisError> {
    let mut frame = vec![0x11, 0x14, 0x10, 0];
    frame.extend(event.number().to_be_bytes());
    match event {
        TtsClientEvent::StartConnection => {}
        TtsClientEvent::StartSession(id)
        | TtsClientEvent::TaskRequest(id)
        | TtsClientEvent::FinishSession(id) => {
            append_tts_field(&mut frame, id.as_bytes())?;
        }
    }
    append_tts_field(&mut frame, json)?;
    Ok(frame)
}

pub(super) fn parse_tts_response(
    frame: &[u8],
    session_id: Option<&str>,
) -> Result<TtsServerEvent, SynthesisError> {
    let (&[header, type_flags, encoding, _], mut body) = frame
        .split_first_chunk::<4>()
        .ok_or_else(|| tts_protocol_error("truncated synthesis frame header"))?;
    if header != 0x11 || encoding & 0x0f != 0 {
        return Err(tts_protocol_error(
            "unsupported synthesis frame header or compression",
        ));
    }
    let message_type = type_flags >> 4;
    let flags = type_flags & 0x0f;
    // Error frames carry an error code here instead of an event number.
    if message_type == MSG_TYPE_SERVER_ERROR {
        if flags != 0 || !matches!(encoding >> 4, SERIALIZATION_NONE | SERIALIZATION_JSON) {
            return Err(tts_protocol_error("invalid synthesis error frame header"));
        }
        let code = take_tts_u32(&mut body)?;
        let payload = take_tts_payload(&mut body)?;
        let json: serde_json::Value = serde_json::from_slice(payload)
            .map_err(|_| tts_protocol_error("invalid synthesis error JSON"))?;
        let message = json["error"]
            .as_str()
            .ok_or_else(|| tts_protocol_error("missing synthesis error description"))?;
        return Err(SynthesisError::new(
            SynthesisErrorKind::Provider,
            format!("Volcengine error {code}: {message}"),
        ));
    }
    if flags != 0x4
        || !matches!(
            message_type,
            MSG_TYPE_FULL_SERVER_RESPONSE | MSG_TYPE_AUDIO_SERVER_RESPONSE
        )
    {
        return Err(tts_protocol_error("expected a synthesis event frame"));
    }
    let event = take_tts_u32(&mut body)?;
    let connection_event = match event {
        50..=52 => true,
        150..=153 | 350..=352 => false,
        // The body layout is specific to the event.
        _ => return Ok(TtsServerEvent::Unknown(event)),
    };
    let id = std::str::from_utf8(take_tts_field(&mut body)?)
        .map_err(|_| tts_protocol_error("invalid synthesis event ID"))?;
    if id.is_empty() || (!connection_event && session_id != Some(id)) {
        return Err(tts_protocol_error(format!(
            "unexpected ID for synthesis event {event}"
        )));
    }
    if event == 352 {
        let payload = take_tts_payload(&mut body)?;
        if message_type != MSG_TYPE_AUDIO_SERVER_RESPONSE || encoding != 0 {
            return Err(tts_protocol_error(
                "expected raw PCM in synthesis audio frame",
            ));
        }
        let (samples, leftover) = payload.as_chunks::<2>();
        if samples.is_empty() || !leftover.is_empty() {
            return Err(tts_protocol_error(
                "synthesis PCM payload must contain a nonempty whole number of samples",
            ));
        }
        return Ok(TtsServerEvent::Audio(
            samples.iter().copied().map(i16::from_le_bytes).collect(),
        ));
    }
    if message_type != MSG_TYPE_FULL_SERVER_RESPONSE || encoding != 0x10 {
        return Err(tts_protocol_error("expected a JSON synthesis event"));
    }
    if event == 350 {
        return Ok(TtsServerEvent::SentenceStarted);
    }
    if event == 351 {
        let metadata = take_tts_payload(&mut body)
            .ok()
            .and_then(|payload| serde_json::from_slice(payload).ok());
        return Ok(TtsServerEvent::SentenceEnded(metadata));
    }
    let payload = take_tts_payload(&mut body)?;
    match event {
        50 => Ok(TtsServerEvent::ConnectionStarted),
        52 => Ok(TtsServerEvent::ConnectionFinished),
        150 => Ok(TtsServerEvent::SessionStarted),
        152 => Ok(TtsServerEvent::SessionFinished),
        _ => Err(SynthesisError::new(
            SynthesisErrorKind::Provider,
            format!(
                "Volcengine failure event {event}: {}",
                String::from_utf8_lossy(payload)
            ),
        )),
    }
}

fn tts_protocol_error(message: impl Into<String>) -> SynthesisError {
    SynthesisError::new(SynthesisErrorKind::Protocol, message)
}

fn append_tts_field(frame: &mut Vec<u8>, bytes: &[u8]) -> Result<(), SynthesisError> {
    let length = u32::try_from(bytes.len())
        .map_err(|_| tts_protocol_error("synthesis request field too long"))?;
    frame.extend(length.to_be_bytes());
    frame.extend_from_slice(bytes);
    Ok(())
}

fn take_tts_u32(body: &mut &[u8]) -> Result<u32, SynthesisError> {
    let (bytes, rest) = body
        .split_first_chunk::<4>()
        .ok_or_else(|| tts_protocol_error("truncated synthesis frame field"))?;
    *body = rest;
    Ok(u32::from_be_bytes(*bytes))
}

fn take_tts_field<'a>(body: &mut &'a [u8]) -> Result<&'a [u8], SynthesisError> {
    let length = take_tts_u32(body)? as usize;
    let (value, rest) = body
        .split_at_checked(length)
        .ok_or_else(|| tts_protocol_error("truncated synthesis frame field"))?;
    *body = rest;
    Ok(value)
}

fn take_tts_payload<'a>(body: &mut &'a [u8]) -> Result<&'a [u8], SynthesisError> {
    let payload = take_tts_field(body)?;
    if !body.is_empty() {
        return Err(tts_protocol_error(
            "unexpected bytes after synthesis frame payload",
        ));
    }
    Ok(payload)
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
