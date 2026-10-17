//! Wire contract shared by the client and the server.
//!
//! A binary frame is one 20 ms block of 16 kHz, 16-bit, little-endian, mono PCM.
//! A text frame [`clear_text`] tells the client to drop audio not yet played.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicU8, Ordering};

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

/// Uplink text frame: the client has finished sending this 对讲 utterance.
///
/// The 服务端 hands the collected PCM to 听写 without waiting for the 300 ms
/// 静音门限.
pub const FINISH_TEXT: &str = r#"{"type":"finish"}"#;

/// The finish text frame.
pub fn finish_text() -> &'static str {
    FINISH_TEXT
}

/// Uplink text frame: the client is dropping the current 应答.
pub const INTERRUPT_TEXT: &str = r#"{"type":"interrupt"}"#;

/// The interrupt text frame.
pub fn interrupt_text() -> &'static str {
    INTERRUPT_TEXT
}

/// 对讲模式: 按键 (按住 BOOT 键上行) or 实时 (continuous 上行).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum IntercomMode {
    /// 按键: 按住 BOOT 键时上行, 松手发送 finish.
    #[default]
    Button = 0,
    /// 实时: 持续上行, 靠 停说/打断 结束.
    Realtime = 1,
}

impl IntercomMode {
    /// 界面行上的 detail 文本.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Button => "按键",
            Self::Realtime => "实时",
        }
    }

    /// 点击设置行后在两种模式之间循环.
    pub fn toggle(self) -> Self {
        match self {
            Self::Button => Self::Realtime,
            Self::Realtime => Self::Button,
        }
    }

    /// 从界面 detail 文本解析, 未知值为 None.
    #[allow(clippy::should_implement_trait)]
    pub fn from_str(text: &str) -> Option<Self> {
        match text {
            "按键" => Some(Self::Button),
            "实时" => Some(Self::Realtime),
            _ => None,
        }
    }
}

/// 进程内的对讲模式. 界面线程写, 采集与连接线程读.
static INTERCOM_MODE: AtomicU8 = AtomicU8::new(IntercomMode::Button as u8);

/// 当前对讲模式, 默认 按键.
pub fn intercom_mode() -> IntercomMode {
    if INTERCOM_MODE.load(Ordering::Relaxed) == IntercomMode::Realtime as u8 {
        IntercomMode::Realtime
    } else {
        IntercomMode::Button
    }
}

/// 设置对讲模式. 供固件按键逻辑与外部平台使用.
pub fn set_intercom_mode(mode: IntercomMode) {
    INTERCOM_MODE.store(mode as u8, Ordering::Relaxed);
}

/// 设置里的「对讲模式」被点一下: 在 按键 与 实时 之间循环, 返回新模式.
pub fn toggle_intercom_mode() -> IntercomMode {
    let mode = intercom_mode().toggle();
    set_intercom_mode(mode);
    mode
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

    #[test]
    fn finish_text_is_the_uplink_utterance_end_marker() {
        assert_eq!(FINISH_TEXT, r#"{"type":"finish"}"#);
        assert_eq!(finish_text(), FINISH_TEXT);
    }

    #[test]
    fn interrupt_text_is_the_uplink_interrupt_marker() {
        assert_eq!(INTERRUPT_TEXT, r#"{"type":"interrupt"}"#);
        assert_eq!(interrupt_text(), INTERRUPT_TEXT);
    }

    #[test]
    fn intercom_mode_defaults_to_button() {
        assert_eq!(IntercomMode::default(), IntercomMode::Button);
        assert_eq!(IntercomMode::Button.as_str(), "按键");
        assert_eq!(IntercomMode::Realtime.as_str(), "实时");
    }

    #[test]
    fn intercom_mode_toggles_between_button_and_realtime() {
        assert_eq!(IntercomMode::Button.toggle(), IntercomMode::Realtime);
        assert_eq!(IntercomMode::Realtime.toggle(), IntercomMode::Button);
    }

    #[test]
    fn intercom_mode_round_trips_through_detail_text() {
        assert_eq!(IntercomMode::from_str("按键"), Some(IntercomMode::Button));
        assert_eq!(IntercomMode::from_str("实时"), Some(IntercomMode::Realtime));
        assert_eq!(IntercomMode::from_str("未接上"), None);
    }

    #[test]
    fn shared_intercom_mode_cycles_and_reads_back() {
        set_intercom_mode(IntercomMode::Button);
        assert_eq!(intercom_mode(), IntercomMode::Button);
        assert_eq!(toggle_intercom_mode(), IntercomMode::Realtime);
        assert_eq!(intercom_mode(), IntercomMode::Realtime);
        assert_eq!(toggle_intercom_mode(), IntercomMode::Button);
        assert_eq!(intercom_mode(), IntercomMode::Button);
    }
}
