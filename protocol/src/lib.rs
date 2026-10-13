//! Wire contract shared by the client and the server.
//!
//! A binary frame is one 20 ms block of 16 kHz, 16-bit, little-endian, mono PCM.
//! A text frame [`clear_text`] tells the client to drop audio not yet played.

use std::collections::VecDeque;

/// Capture and playback rate on the socket.
pub const SAMPLE_RATE_HZ: u32 = 16_000;

/// Duration of one binary frame.
pub const FRAME_MS: u32 = 20;

/// Samples in one frame: 16 kHz × 20 ms.
pub const SAMPLES_PER_FRAME: usize = (SAMPLE_RATE_HZ as usize) * (FRAME_MS as usize) / 1000;

/// Bytes in one frame: 320 samples × 2 bytes.
pub const FRAME_BYTES: usize = SAMPLES_PER_FRAME * 2;

/// Text frame that drops audio the client has not played yet.
pub const CLEAR_TEXT: &str = r#"{"type":"clear"}"#;

/// The clear-playback text frame.
pub fn clear_text() -> &'static str {
    CLEAR_TEXT
}

/// Little-endian PCM bytes for one or more samples.
pub fn encode_pcm(samples: &[i16]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(samples.len() * 2);
    for sample in samples {
        bytes.extend_from_slice(&sample.to_le_bytes());
    }
    bytes
}

/// Samples from little-endian PCM bytes. Odd lengths are not a frame.
pub fn decode_pcm(bytes: &[u8]) -> Option<Vec<i16>> {
    let (chunks, rest) = bytes.as_chunks::<2>();
    if !rest.is_empty() {
        return None;
    }
    Some(
        chunks
            .iter()
            .map(|chunk| i16::from_le_bytes(*chunk))
            .collect(),
    )
}

/// `ws://` URL for the 连接, from a settings address.
///
/// Accepts `host:port`, `ws://host:port`, and an optional path. Anything else,
/// including an empty value or the placeholder 未接上, is not an address.
pub fn session_url(address: &str) -> Option<String> {
    let address = address.trim();
    if address.is_empty() || address == "未接上" {
        return None;
    }
    let rest = if address.len() >= 5 && address[..5].eq_ignore_ascii_case("ws://") {
        &address[5..]
    } else if address.contains("://") {
        return None;
    } else {
        address
    };
    let (host, after_host) = if let Some(rest) = rest.strip_prefix('[') {
        let (inner, after) = rest.split_once(']')?;
        if inner.is_empty() {
            return None;
        }
        (format!("[{inner}]"), after.strip_prefix(':')?)
    } else {
        let (host, after) = rest.split_once(':')?;
        if host.is_empty() || host.contains('/') {
            return None;
        }
        (host.to_string(), after)
    };
    if host.contains(char::is_whitespace) {
        return None;
    }
    let port: String = after_host
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    if port.is_empty() || port.len() > 5 {
        return None;
    }
    let suffix = &after_host[port.len()..];
    if !(suffix.is_empty() || suffix.starts_with('/')) {
        return None;
    }
    Some(format!("ws://{host}:{port}{suffix}"))
}

/// Address shown in 设置, without the `ws://` scheme.
pub fn session_address_label(url: &str) -> &str {
    url.strip_prefix("ws://").unwrap_or(url)
}

/// Speaker queue. [`PlaybackQueue::clear`] drops samples that have not been played.
#[derive(Debug, Default)]
pub struct PlaybackQueue {
    samples: VecDeque<i16>,
}

impl PlaybackQueue {
    pub const fn new() -> Self {
        Self {
            samples: VecDeque::new(),
        }
    }

    pub fn enqueue(&mut self, pcm: &[i16]) {
        self.samples.extend(pcm);
    }

    pub fn clear(&mut self) {
        self.samples.clear();
    }

    pub fn len(&self) -> usize {
        self.samples.len()
    }

    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    /// Take the next `count` samples, or leave the queue untouched.
    pub fn pop_exact(&mut self, count: usize) -> Option<Vec<i16>> {
        if self.samples.len() < count {
            return None;
        }
        Some(self.samples.drain(..count).collect())
    }
}

/// Screen line for one 连接: 在听, 在想, 在说, or 未接上 when the link is down.
#[derive(Debug)]
pub struct TalkPhase {
    linked: bool,
    user_speaking: bool,
    playing: bool,
    spoke_during_playback: bool,
    label: &'static str,
}

impl TalkPhase {
    pub fn new() -> Self {
        Self {
            linked: false,
            user_speaking: false,
            playing: false,
            spoke_during_playback: false,
            label: "未接上",
        }
    }

    pub fn label(&self) -> &'static str {
        self.label
    }

    pub fn set_link(&mut self, linked: bool) {
        if linked == self.linked {
            return;
        }
        self.linked = linked;
        self.user_speaking = false;
        self.playing = false;
        self.spoke_during_playback = false;
        self.label = if linked { "在听" } else { "未接上" };
    }

    pub fn note_user_speaking(&mut self, speaking: bool) {
        if !self.linked || speaking == self.user_speaking {
            return;
        }
        self.user_speaking = speaking;
        if speaking {
            if self.playing {
                self.spoke_during_playback = true;
            } else {
                self.label = "在听";
            }
        } else if !self.playing {
            self.label = "在想";
        }
    }

    pub fn note_playing(&mut self, playing: bool) {
        if !self.linked || playing == self.playing {
            return;
        }
        self.playing = playing;
        if playing {
            self.spoke_during_playback = self.user_speaking;
            self.label = "在说";
        } else if self.user_speaking {
            self.label = "在听";
        } else if self.spoke_during_playback {
            self.spoke_during_playback = false;
            self.label = "在想";
        } else {
            self.label = "在听";
        }
    }
}

impl Default for TalkPhase {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frame_is_20ms_little_endian_pcm() {
        let mut samples = vec![0i16; SAMPLES_PER_FRAME];
        samples[0] = 0x1234;
        let bytes = encode_pcm(&samples);
        assert_eq!(bytes.len(), FRAME_BYTES);
        assert_eq!(&bytes[..2], &0x1234i16.to_le_bytes());
        assert_eq!(decode_pcm(&bytes).as_deref(), Some(samples.as_slice()));
    }

    #[test]
    fn odd_pcm_length_is_not_a_frame() {
        assert_eq!(decode_pcm(&[0x34]), None);
    }

    #[test]
    fn session_url_accepts_host_port_or_ws_url() {
        assert_eq!(
            session_url("192.168.10.25:8080").as_deref(),
            Some("ws://192.168.10.25:8080")
        );
        assert_eq!(
            session_url("  ws://192.168.10.25:8080/ ").as_deref(),
            Some("ws://192.168.10.25:8080/")
        );
        assert_eq!(
            session_url("WS://192.168.10.25:8080").as_deref(),
            Some("ws://192.168.10.25:8080")
        );
        assert_eq!(
            session_url("[::1]:8080").as_deref(),
            Some("ws://[::1]:8080")
        );
        assert_eq!(
            session_address_label("ws://192.168.10.25:8080"),
            "192.168.10.25:8080"
        );
    }

    #[test]
    fn session_url_rejects_a_missing_or_non_ws_address() {
        assert_eq!(session_url(""), None);
        assert_eq!(session_url("未接上"), None);
        assert_eq!(session_url("http://192.168.10.25:8080"), None);
        assert_eq!(session_url("192.168.10.25"), None);
        assert_eq!(session_url("ws://192.168.10.25"), None);
    }

    #[test]
    fn clear_drops_audio_not_yet_played() {
        let mut queue = PlaybackQueue::default();
        queue.enqueue(&[9, 8, 7]);
        queue.enqueue(&[1, 2]);
        assert_eq!(queue.pop_exact(2), Some(vec![9, 8]));
        queue.clear();
        assert!(queue.is_empty());
        assert_eq!(queue.pop_exact(1), None);
    }

    #[test]
    fn connected_idle_is_listening() {
        let mut talk = TalkPhase::new();
        talk.set_link(true);
        assert_eq!(talk.label(), "在听");
    }

    #[test]
    fn silence_after_speech_is_thinking_until_playback_ends() {
        let mut talk = TalkPhase::new();
        talk.set_link(true);
        talk.note_user_speaking(true);
        assert_eq!(talk.label(), "在听");
        talk.note_user_speaking(false);
        assert_eq!(talk.label(), "在想");
        talk.note_playing(true);
        assert_eq!(talk.label(), "在说");
        talk.note_playing(false);
        assert_eq!(talk.label(), "在听");
    }

    #[test]
    fn speech_during_playback_returns_to_listening_when_playback_drops() {
        let mut talk = TalkPhase::new();
        talk.set_link(true);
        talk.note_playing(true);
        talk.note_user_speaking(true);
        assert_eq!(talk.label(), "在说");
        talk.note_playing(false);
        assert_eq!(talk.label(), "在听");
        talk.note_user_speaking(false);
        assert_eq!(talk.label(), "在想");
    }

    #[test]
    fn clear_after_the_person_already_stopped_is_thinking() {
        let mut talk = TalkPhase::new();
        talk.set_link(true);
        talk.note_playing(true);
        talk.note_user_speaking(true);
        talk.note_user_speaking(false);
        assert_eq!(talk.label(), "在说");
        talk.note_playing(false);
        assert_eq!(talk.label(), "在想");
    }

    #[test]
    fn link_drop_is_offline() {
        let mut talk = TalkPhase::new();
        talk.set_link(true);
        talk.note_playing(true);
        talk.set_link(false);
        assert_eq!(talk.label(), "未接上");
        talk.note_user_speaking(true);
        assert_eq!(talk.label(), "未接上");
    }
}
