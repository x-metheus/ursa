//! Wire contract shared by the client and the server.
//!
//! A binary frame is one 20 ms block of 16 kHz, 16-bit, little-endian, mono PCM.
//! A text frame [`clear_text`] tells the client to drop audio not yet played.
//! [`segment_end_text`] marks a complete spoken segment; [`audio_end_text`]
//! separately closes a successful 应答. [`played_text`] acknowledges each marker
//! only after all preceding samples have left the output. `clear` invalidates
//! pending markers. IDs increase within one connection and never cross it.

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

/// Downlink text frame after the last PCM of one completed 应答.
///
/// 服务端 sends it once every PCM of that 应答 has gone out; the id is positive
/// and strictly increasing per connection. A 应答 with zero PCM still carries
/// the marker, and the client acknowledges it right away.
pub fn audio_end_text(id: u64) -> String {
    format!(r#"{{"type":"audio_end","id":{id}}}"#)
}

/// Uplink text frame: the client played everything the marker `id` covers.
pub fn played_text(id: u64) -> String {
    format!(r#"{{"type":"played","id":{id}}}"#)
}

/// End of one speakable segment; `audio_end` separately closes the whole turn.
pub fn segment_end_text(id: u64) -> String {
    format!(r#"{{"type":"segment_end","id":{id}}}"#)
}

pub fn parse_segment_end(text: &str) -> Option<u64> {
    parse_end_marker("segment_end", text)
}

/// The `audio_end` marker in a downlink text frame, or None.
pub fn parse_audio_end(text: &str) -> Option<u64> {
    parse_end_marker("audio_end", text)
}

/// The `played` ack in an uplink text frame, or None.
pub fn parse_played(text: &str) -> Option<u64> {
    parse_end_marker("played", text)
}

/// `{"type":<kind>,"id":N}`; whitespace around the braces, keys, and values is
/// tolerated, anything else is not. The id must be plain ASCII digits and
/// positive. Shared by both end-marker parsers.
fn parse_end_marker(kind: &str, text: &str) -> Option<u64> {
    let body = text.trim().strip_prefix('{')?.strip_suffix('}')?.trim();

    let mut fields = body.split(',');
    let (type_key, type_value) = split_field(fields.next()?)?;
    let (id_key, id_value) = split_field(fields.next()?)?;
    if fields.next().is_some() || type_key != r#""type""# || id_key != r#""id""# {
        return None;
    }
    if type_value
        .strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        != Some(kind)
    {
        return None;
    }
    if id_value.is_empty() || !id_value.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    // 前导零不是合法 JSON 数字写法, 也不该出现在编号里.
    if id_value.len() > 1 && id_value.starts_with('0') {
        return None;
    }
    let id: u64 = id_value.parse().ok()?;
    (id > 0).then_some(id)
}

fn split_field(field: &str) -> Option<(&str, &str)> {
    let (key, value) = field.split_once(':')?;
    Some((key.trim(), value.trim()))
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
    // `get(..5)` 只在第 5 个字节是字符边界时返回值：多字节主机名（如 `你好:8080`）
    // 不能按字节切片，否则会 panic。
    let rest = match address.get(..5) {
        Some(prefix) if prefix.eq_ignore_ascii_case("ws://") => &address[5..],
        _ if address.contains("://") => return None,
        _ => address,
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

pub mod debounce;
pub mod face;

/// The seven connection and dialogue facts presented by the face.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum BusinessState {
    #[default]
    Offline,
    Connecting,
    Listening,
    Thinking,
    Working,
    Speaking,
    Error,
}

impl BusinessState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Offline => "Offline",
            Self::Connecting => "Connecting",
            Self::Listening => "Listening",
            Self::Thinking => "Thinking",
            Self::Working => "Working",
            Self::Speaking => "Speaking",
            Self::Error => "Error",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "Offline" => Self::Offline,
            "Connecting" => Self::Connecting,
            "Listening" => Self::Listening,
            "Thinking" => Self::Thinking,
            "Working" => Self::Working,
            "Speaking" => Self::Speaking,
            "Error" => Self::Error,
            _ => return None,
        })
    }
}

pub fn state_text(turn: u64, state: BusinessState, active: bool) -> String {
    format!(
        r#"{{"type":"state","turn":{turn},"state":"{}","active":{active}}}"#,
        state.as_str()
    )
}

/// The face a connection is showing, apart from local capture and playback.
///
/// An Error stays up for about three seconds. While it is up, an inactive
/// Working or Listening only updates the face it falls back to. It does not
/// replace the Error or start its timer again. A new foreground turn does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ErrorFace {
    pub turn: u64,
    pub state: BusinessState,
    pub baseline: BusinessState,
    pub active: bool,
    /// `Some` while Error is showing. The value is the timer the client already
    /// started; this logic only keeps or clears it, it does not read a clock.
    pub error_since: Option<u64>,
}

impl Default for ErrorFace {
    fn default() -> Self {
        Self {
            turn: 0,
            state: BusinessState::Listening,
            baseline: BusinessState::Listening,
            active: false,
            error_since: None,
        }
    }
}

impl ErrorFace {
    /// Apply one presentation frame.
    ///
    /// Returns whether the visible face changed. A baseline-only update returns
    /// false and leaves `error_since` untouched.
    pub fn receive(&mut self, turn: u64, remote: BusinessState, active: bool) -> bool {
        if turn < self.turn {
            return false;
        }
        if self.error_since.is_some() && !active && remote != BusinessState::Error {
            self.turn = turn;
            self.baseline = remote;
            return false;
        }
        self.turn = turn;
        self.state = remote;
        self.active = active;
        if remote == BusinessState::Error {
            if self.error_since.is_none() {
                self.error_since = Some(0);
            }
        } else {
            self.error_since = None;
            if !active {
                self.baseline = remote;
            }
        }
        true
    }
}

pub fn parse_state(text: &str) -> Option<(u64, BusinessState, bool)> {
    let body = text.trim().strip_prefix('{')?.strip_suffix('}')?.trim();
    let mut fields = body.split(',');
    let (kind, value) = split_field(fields.next()?)?;
    if kind != r#""type""# || value != r#""state""# {
        return None;
    }
    let (key, value) = split_field(fields.next()?)?;
    if key != r#""turn""#
        || value.is_empty()
        || !value.bytes().all(|b| b.is_ascii_digit())
        || (value.len() > 1 && value.starts_with('0'))
    {
        return None;
    }
    let turn = value.parse().ok()?;
    let (key, value) = split_field(fields.next()?)?;
    if key != r#""state""# {
        return None;
    }
    let state = BusinessState::parse(value.strip_prefix('"')?.strip_suffix('"')?)?;
    let (key, value) = split_field(fields.next()?)?;
    if key != r#""active""# || fields.next().is_some() {
        return None;
    }
    let active = match value {
        "true" => true,
        "false" => false,
        _ => return None,
    };
    Some((turn, state, active))
}

/// Local capture/playback facts for one connection.
#[derive(Debug)]
pub struct TalkPhase {
    linked: bool,
    user_speaking: bool,
    playing: bool,
    spoke_during_playback: bool,
    state: BusinessState,
}

impl TalkPhase {
    pub fn new() -> Self {
        Self {
            linked: false,
            user_speaking: false,
            playing: false,
            spoke_during_playback: false,
            state: BusinessState::Offline,
        }
    }

    pub fn state(&self) -> BusinessState {
        self.state
    }

    pub fn set_link(&mut self, linked: bool) {
        if linked == self.linked {
            return;
        }
        self.linked = linked;
        self.user_speaking = false;
        self.playing = false;
        self.spoke_during_playback = false;
        self.state = if linked {
            BusinessState::Listening
        } else {
            BusinessState::Offline
        };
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
                self.state = BusinessState::Listening;
            }
        } else if !self.playing {
            self.state = BusinessState::Thinking;
        }
    }

    pub fn note_playing(&mut self, playing: bool) {
        if !self.linked || playing == self.playing {
            return;
        }
        self.playing = playing;
        if playing {
            self.spoke_during_playback = self.user_speaking;
            self.state = BusinessState::Speaking;
        } else if self.user_speaking {
            self.state = BusinessState::Listening;
        } else if self.spoke_during_playback {
            self.spoke_during_playback = false;
            self.state = BusinessState::Thinking;
        } else {
            self.state = BusinessState::Listening;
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
    fn an_inactive_baseline_does_not_cover_error_or_restart_its_timer() {
        let mut face = ErrorFace::default();
        assert!(face.receive(4, BusinessState::Error, false));
        face.error_since = Some(1200);

        assert!(!face.receive(4, BusinessState::Working, false));
        assert_eq!(face.state, BusinessState::Error);
        assert_eq!(face.baseline, BusinessState::Working);
        assert_eq!(face.error_since, Some(1200));

        assert!(!face.receive(4, BusinessState::Listening, false));
        assert_eq!(face.state, BusinessState::Error);
        assert_eq!(face.baseline, BusinessState::Listening);
        assert_eq!(face.error_since, Some(1200));
    }

    #[test]
    fn a_foreground_turn_clears_error() {
        let mut face = ErrorFace::default();
        face.receive(4, BusinessState::Error, false);
        face.error_since = Some(1200);

        assert!(face.receive(5, BusinessState::Listening, true));
        assert_eq!(face.state, BusinessState::Listening);
        assert_eq!(face.error_since, None);
        assert!(face.active);
    }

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

    // 主机名不是 ASCII 时，`ws://` 前缀判断不能按字节切片。
    #[test]
    fn session_url_handles_a_multibyte_host_without_panicking() {
        assert_eq!(session_url("你好:8080").as_deref(), Some("ws://你好:8080"));
        assert_eq!(
            session_url("ws://你好:8080/session").as_deref(),
            Some("ws://你好:8080/session")
        );
        assert_eq!(session_url("你好"), None);
        assert_eq!(session_url("é"), None);
        assert_eq!(session_url("未接上"), None);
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
    fn connected_idle_is_listening() {
        let mut talk = TalkPhase::new();
        talk.set_link(true);
        assert_eq!(talk.state(), BusinessState::Listening);
    }

    #[test]
    fn silence_after_speech_is_thinking_until_playback_ends() {
        let mut talk = TalkPhase::new();
        talk.set_link(true);
        talk.note_user_speaking(true);
        assert_eq!(talk.state(), BusinessState::Listening);
        talk.note_user_speaking(false);
        assert_eq!(talk.state(), BusinessState::Thinking);
        talk.note_playing(true);
        assert_eq!(talk.state(), BusinessState::Speaking);
        talk.note_playing(false);
        assert_eq!(talk.state(), BusinessState::Listening);
    }

    #[test]
    fn speech_during_playback_returns_to_listening_when_playback_drops() {
        let mut talk = TalkPhase::new();
        talk.set_link(true);
        talk.note_playing(true);
        talk.note_user_speaking(true);
        assert_eq!(talk.state(), BusinessState::Speaking);
        talk.note_playing(false);
        assert_eq!(talk.state(), BusinessState::Listening);
        talk.note_user_speaking(false);
        assert_eq!(talk.state(), BusinessState::Thinking);
    }

    #[test]
    fn clear_after_the_person_already_stopped_is_thinking() {
        let mut talk = TalkPhase::new();
        talk.set_link(true);
        talk.note_playing(true);
        talk.note_user_speaking(true);
        talk.note_user_speaking(false);
        assert_eq!(talk.state(), BusinessState::Speaking);
        talk.note_playing(false);
        assert_eq!(talk.state(), BusinessState::Thinking);
    }

    #[test]
    fn link_drop_is_offline() {
        let mut talk = TalkPhase::new();
        talk.set_link(true);
        talk.note_playing(true);
        talk.set_link(false);
        assert_eq!(talk.state(), BusinessState::Offline);
        talk.note_user_speaking(true);
        assert_eq!(talk.state(), BusinessState::Offline);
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
    fn audio_end_and_played_round_trip_their_id() {
        assert_eq!(audio_end_text(7), r#"{"type":"audio_end","id":7}"#);
        assert_eq!(played_text(7), r#"{"type":"played","id":7}"#);
        assert_eq!(parse_audio_end(&audio_end_text(7)), Some(7));
        assert_eq!(parse_played(&played_text(7)), Some(7));
        assert_eq!(parse_audio_end(&audio_end_text(u64::MAX)), Some(u64::MAX));
    }

    #[test]
    fn end_markers_tolerate_whitespace_around_fields() {
        assert_eq!(parse_played(" {\"type\":\"played\",\"id\":3}\n"), Some(3));
        assert_eq!(
            parse_audio_end("{ \"type\" : \"audio_end\" , \"id\" : 3 }"),
            Some(3)
        );
    }

    #[test]
    fn end_markers_reject_anything_but_a_positive_strict_id() {
        // 0 不是合法编号, 服务端只接受正数.
        assert_eq!(parse_played(r#"{"type":"played","id":0}"#), None);
        assert_eq!(parse_played(r#"{"type":"played","id":-1}"#), None);
        assert_eq!(parse_played(r#"{"type":"played","id":1.5}"#), None);
        assert_eq!(parse_played(r#"{"type":"played","id":"1"}"#), None);
        assert_eq!(parse_played(r#"{"type":"played","id":}"#), None);
        assert_eq!(parse_played(r#"{"type":"played","id":01}"#), None);
        assert_eq!(parse_played(r#"{"type":"played","id":+1}"#), None);
        assert_eq!(
            parse_played(r#"{"type":"played","id":18446744073709551616}"#),
            None
        );
        // 缺字段、多字段、字段顺序不对、类型不对都不算.
        assert_eq!(parse_played(r#"{"type":"played"}"#), None);
        assert_eq!(parse_played(r#"{"id":1,"type":"played"}"#), None);
        assert_eq!(parse_played(r#"{"type":"played","id":1,"x":2}"#), None);
        assert_eq!(parse_played(r#"{"type":"audio_end","id":1}"#), None);
        assert_eq!(parse_audio_end(r#"{"type":"played","id":1}"#), None);
        assert_eq!(parse_audio_end(CLEAR_TEXT), None);
        assert_eq!(parse_played(""), None);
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
