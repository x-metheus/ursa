use protocol::voice::VoiceEvent;

const MAX_TEXT_BYTES: usize = 64 * 1024;

/// ESP-IDF may report parts of one WebSocket frame in separate callbacks.
/// Offsets are frame-relative, while opcodes 1 and 0 start and continue a
/// text message respectively. Control frames may arrive between fragments.
#[derive(Default)]
pub struct TextMessage {
    bytes: Vec<u8>,
    in_message: bool,
    frame_offset: usize,
}

impl TextMessage {
    pub fn receive(
        &mut self,
        opcode: u8,
        fin: bool,
        offset: usize,
        frame_len: usize,
        bytes: &[u8],
    ) -> Option<VoiceEvent> {
        if opcode >= 8 {
            return None;
        }
        if opcode == 1 && offset == 0 {
            self.bytes.clear();
            self.in_message = true;
            self.frame_offset = 0;
        }
        if !matches!(opcode, 0 | 1)
            || !self.in_message
            || offset != self.frame_offset
            || offset > frame_len
            || bytes.len() > frame_len - offset
            || frame_len - offset > MAX_TEXT_BYTES - self.bytes.len()
        {
            self.in_message = false;
            return None;
        }
        self.bytes.extend_from_slice(bytes);
        self.frame_offset += bytes.len();
        if self.frame_offset != frame_len {
            return None;
        }
        self.frame_offset = 0;
        if fin {
            self.in_message = false;
            return serde_json::from_slice(&self.bytes).ok();
        }
        None
    }
}
