use protocol::voice::MAX_DOWNLINK_AUDIO_BYTES;
use protocol::voice::{DownlinkAudio, TurnEpoch, VoiceEvent};

const MAX_TEXT_BYTES: usize = 64 * 1024;

#[derive(Debug, PartialEq, Eq)]
pub enum DownlinkMessage {
    Control(VoiceEvent),
    Audio(DownlinkAudio),
    MalformedAudio {
        identity: Option<(TurnEpoch, Option<u64>)>,
    },
}

#[derive(Clone, Copy)]
enum MessageKind {
    Text,
    Binary,
}

impl MessageKind {
    fn byte_limit(self) -> usize {
        match self {
            Self::Text => MAX_TEXT_BYTES,
            Self::Binary => MAX_DOWNLINK_AUDIO_BYTES,
        }
    }
}

struct FrameProgress {
    opcode: u8,
    fin: bool,
    len: usize,
    received: usize,
}

/// ESP-IDF may report parts of one WebSocket frame in separate callbacks.
/// Offsets are frame-relative. Opcodes 1 and 2 start text and binary messages,
/// and opcode 0 continues either kind. Control frames may arrive between fragments.
#[derive(Default)]
pub struct MessageReassembly {
    bytes: Vec<u8>,
    oversized_audio: bool,
    kind: Option<MessageKind>,
    frame: Option<FrameProgress>,
}

impl MessageReassembly {
    pub fn reset(&mut self) {
        self.bytes.clear();
        self.oversized_audio = false;
        self.kind = None;
        self.frame = None;
    }

    pub fn receive(
        &mut self,
        opcode: u8,
        fin: bool,
        offset: usize,
        frame_len: usize,
        bytes: &[u8],
    ) -> Option<DownlinkMessage> {
        if opcode >= 8 {
            return None;
        }
        if self.frame.is_none() {
            self.kind = match (self.kind, opcode) {
                (None, 1) => Some(MessageKind::Text),
                (None, 2) => Some(MessageKind::Binary),
                (Some(kind), 0) => Some(kind),
                _ => {
                    self.reset();
                    return None;
                }
            };
        }
        let kind = self.kind?;
        let frame = self.frame.get_or_insert(FrameProgress {
            opcode,
            fin,
            len: frame_len,
            received: 0,
        });
        if offset != frame.received
            || opcode != frame.opcode
            || fin != frame.fin
            || frame_len != frame.len
            || offset > frame_len
            || bytes.len() > frame_len - offset
            || (matches!(kind, MessageKind::Text)
                && frame_len - offset > kind.byte_limit() - self.bytes.len())
        {
            self.reset();
            return None;
        }

        // Count the entire frame while keeping the receive buffer bounded.
        let buffered = bytes.len().min(kind.byte_limit() - self.bytes.len());
        self.bytes.extend_from_slice(&bytes[..buffered]);
        self.oversized_audio |= buffered < bytes.len();
        frame.received += bytes.len();
        if frame.received != frame_len {
            return None;
        }
        self.frame = None;
        if !fin {
            return None;
        }

        let message = match kind {
            MessageKind::Text => VoiceEvent::decode_text(&self.bytes)
                .ok()
                .map(DownlinkMessage::Control),
            MessageKind::Binary => {
                let audio = if self.oversized_audio {
                    None
                } else {
                    DownlinkAudio::decode(&self.bytes).ok()
                };
                Some(audio.map_or_else(
                    || DownlinkMessage::MalformedAudio {
                        identity: DownlinkAudio::identity(&self.bytes),
                    },
                    DownlinkMessage::Audio,
                ))
            }
        };
        self.reset();
        message
    }
}
