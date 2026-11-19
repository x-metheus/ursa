//! Wire contracts shared by the device and the server.
//!
//! The push-to-talk contract is defined in [`voice`]. Current firmware still
//! uses the legacy frame and playback exports below until issue #38.
//!
//! In the legacy contract, a binary frame is one 20 ms block of 16 kHz, 16-bit, little-endian, mono PCM.
//! A text frame [`clear_text`] tells the client to drop audio not yet played.
//! [`segment_end_text`] marks a complete spoken segment; [`audio_end_text`]
//! separately closes a successful 应答. [`played_text`] acknowledges each marker
//! only after all preceding samples have left the output. `clear` invalidates
//! pending markers. IDs increase within one connection and never cross it.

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

pub mod debounce;
pub mod face;
pub mod voice;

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
}
