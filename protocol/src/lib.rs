//! Wire contract shared by the client and the server.
//!
//! A binary frame is one 20 ms block of 16 kHz, 16-bit, little-endian, mono PCM.
//! A text frame [`clear_text`] tells the client to drop audio not yet played.
//! [`segment_end_text`] marks a complete spoken segment; [`audio_end_text`]
//! separately closes a successful 应答. [`played_text`] acknowledges each marker
//! only after all preceding samples have left the output. `clear` invalidates
//! pending markers. IDs increase within one connection and never cross it.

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

/// Default high watermark: 300 ms (15 frames = 4,800 samples at 16 kHz).
pub const HIGH_WATERMARK_SAMPLES: usize = 4_800;

/// Default drain timeout: 500 ms (25 frames of 20 ms).
pub const DRAIN_TIMEOUT_FRAMES: usize = 25;

/// 未达高水位时的开播超时: 300 ms (15 frames of 20 ms).
/// 有数据但迟迟攒不够 [`HIGH_WATERMARK_SAMPLES`] 时, 连续这么多帧没有新数据
/// 就先用已有音频开播, 免得短促的应答一直憋着。
pub const OPEN_TIMEOUT_FRAMES: usize = 15;

/// Default linear fade-in duration: 25 ms (400 samples at 16 kHz).
pub const FADE_IN_SAMPLES: usize = 400;

/// Default linear fade-out duration: 15 ms (240 samples at 16 kHz).
pub const FADE_OUT_SAMPLES: usize = 240;

/// 流式防抖音频队列 (JitterBuffer)
///
/// 具备高水位开播门限、欠载平滑（Packet Loss Concealment / Soft Zero）、
/// 连续排空判定 (Drain Timeout) 以及全程波形连续性平滑（Fade In / Fade Out 防爆破音）。
#[derive(Debug, Clone)]
pub struct JitterBuffer {
    samples: VecDeque<i16>,
    primed: bool,
    empty_frames: usize,
    idle_unprimed_frames: usize,
    starved: bool,
    fade_in_remaining: usize,
    fade_in_total: usize,
    last_sample: i16,
    clear_fade_sample: i16,
    high_watermark: usize,
    drain_timeout_frames: usize,
    fade_in_samples: usize,
    fade_out_samples: usize,
    /// Marker endpoints in cumulative received PCM samples.
    pending_ends: VecDeque<(u64, u64)>,
    /// Endpoints in the output stream, including startup/underrun silence.
    output_ends: VecDeque<(u64, u64)>,
    received_samples: u64,
    consumed_samples: u64,
    output_samples: u64,
    /// Invalidates any frame pulled before a clear.
    clear_serial: u64,
}

/// Backward-compatible alias for [`JitterBuffer`].
pub type PlaybackQueue = JitterBuffer;

impl JitterBuffer {
    pub const fn new() -> Self {
        Self::with_config(
            HIGH_WATERMARK_SAMPLES,
            DRAIN_TIMEOUT_FRAMES,
            FADE_IN_SAMPLES,
            FADE_OUT_SAMPLES,
        )
    }

    pub const fn with_config(
        high_watermark: usize,
        drain_timeout_frames: usize,
        fade_in_samples: usize,
        fade_out_samples: usize,
    ) -> Self {
        Self {
            samples: VecDeque::new(),
            primed: false,
            empty_frames: 0,
            idle_unprimed_frames: 0,
            starved: false,
            fade_in_remaining: 0,
            fade_in_total: 0,
            last_sample: 0,
            clear_fade_sample: 0,
            high_watermark,
            drain_timeout_frames,
            fade_in_samples,
            fade_out_samples,
            pending_ends: VecDeque::new(),
            output_ends: VecDeque::new(),
            received_samples: 0,
            consumed_samples: 0,
            output_samples: 0,
            clear_serial: 0,
        }
    }

    pub fn enqueue(&mut self, pcm: &[i16]) {
        self.received_samples += pcm.len() as u64;
        self.samples.extend(pcm);
        self.idle_unprimed_frames = 0;
    }

    pub fn clear(&mut self) {
        self.samples.clear();
        self.primed = false;
        self.empty_frames = 0;
        self.idle_unprimed_frames = 0;
        self.starved = false;
        self.fade_in_remaining = 0;
        self.clear_fade_sample = self.last_sample;
        // 打断作废这条应答的播完确认：没播完的，和已放完但还没上行的，都不再送。
        self.pending_ends.clear();
        self.output_ends.clear();
        self.received_samples = 0;
        self.consumed_samples = 0;
        // 已经取走、还没写进喇叭的那一帧也作废（见 [`clear_serial`]）。
        self.clear_serial = self.clear_serial.wrapping_add(1);
    }

    /// 当前的打断代数。取帧时记下，写喇叭前再比一次：变了就说明这中间来了
    /// clear，手里那一帧不该再响。
    pub fn clear_serial(&self) -> u64 {
        self.clear_serial
    }

    pub fn len(&self) -> usize {
        self.samples.len()
    }

    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    pub fn is_playing(&self) -> bool {
        self.primed
    }

    /// Take the next `count` samples, or leave the queue untouched.
    pub fn pop_exact(&mut self, count: usize) -> Option<Vec<i16>> {
        if self.samples.len() < count {
            return None;
        }
        Some(self.samples.drain(..count).collect())
    }

    /// Take up to `count` samples, or return None if empty.
    pub fn pop_up_to(&mut self, count: usize) -> Option<Vec<i16>> {
        if self.samples.is_empty() {
            return None;
        }
        let take = count.min(self.samples.len());
        Some(self.samples.drain(..take).collect())
    }

    /// Record the PCM endpoint. The output driver must still prove consumption.
    pub fn mark_end(&mut self, id: u64) {
        if self.consumed_samples >= self.received_samples {
            self.output_ends.push_back((id, self.output_samples));
        } else {
            self.pending_ends.push_back((id, self.received_samples));
        }
    }

    /// Marker and stream sample position to await in the real output driver.
    pub fn poll_output_end(&mut self) -> Option<(u64, u64)> {
        self.output_ends.pop_front()
    }

    pub fn output_samples(&self) -> u64 {
        self.output_samples
    }

    /// Pull one playback frame with jitter buffering and anti-pop smoothing.
    pub fn pull_frame(&mut self, frame_samples: usize) -> Vec<i16> {
        let output_start = self.output_samples;
        self.output_samples += frame_samples as u64;
        let mut out = vec![0i16; frame_samples];

        if !self.primed {
            let should_prime = if self.samples.len() >= self.high_watermark {
                true
            } else if !self.samples.is_empty() {
                self.idle_unprimed_frames += 1;
                // 有数据但不到高水位: 连续 300ms 没有新数据就先用现有音频开播.
                self.idle_unprimed_frames >= OPEN_TIMEOUT_FRAMES
            } else {
                self.idle_unprimed_frames = 0;
                false
            };

            if should_prime {
                self.primed = true;
                self.empty_frames = 0;
                self.starved = false;
                self.idle_unprimed_frames = 0;
                self.fade_in_remaining = self.fade_in_samples;
                self.fade_in_total = self.fade_in_samples;
            } else {
                let fade_val = if self.clear_fade_sample != 0 {
                    let v = self.clear_fade_sample;
                    self.clear_fade_sample = 0;
                    v
                } else if self.last_sample != 0 {
                    let v = self.last_sample;
                    self.last_sample = 0;
                    v
                } else {
                    0
                };
                if fade_val != 0 {
                    let fade_len = self.fade_out_samples.min(frame_samples);
                    let start = fade_val as f32;
                    for (i, item) in out.iter_mut().take(fade_len).enumerate() {
                        let factor = (fade_len - 1 - i) as f32 / fade_len as f32;
                        *item = (start * factor) as i16;
                    }
                    self.last_sample = 0;
                }
                return out;
            }
        }

        // We are primed (in active playback)
        if self.samples.is_empty() {
            self.empty_frames += 1;
            self.starved = true;
            if self.empty_frames >= self.drain_timeout_frames {
                // Utterance truly finished!
                self.primed = false;
                self.empty_frames = 0;
                self.starved = false;
                self.fade_in_remaining = 0;
                // This only changes playback activity; output markers follow samples.
            }
            // Soft Zero / PLC: fade down last_sample if it was non-zero
            let fade_val = if self.clear_fade_sample != 0 {
                let v = self.clear_fade_sample;
                self.clear_fade_sample = 0;
                v
            } else if self.last_sample != 0 {
                let v = self.last_sample;
                self.last_sample = 0;
                v
            } else {
                0
            };
            if fade_val != 0 {
                let fade_len = self.fade_out_samples.min(frame_samples);
                let start = fade_val as f32;
                for (i, item) in out.iter_mut().take(fade_len).enumerate() {
                    let factor = (fade_len - 1 - i) as f32 / fade_len as f32;
                    *item = (start * factor) as i16;
                }
                self.last_sample = 0;
            }
            return out;
        }

        // Samples available!
        let was_starved = self.starved || self.empty_frames > 0;
        self.empty_frames = 0;
        self.starved = false;
        if was_starved && self.last_sample == 0 && self.clear_fade_sample == 0 {
            // Resuming from starvation: apply a smooth fade-in to avoid pop
            self.fade_in_remaining = self.fade_out_samples;
            self.fade_in_total = self.fade_out_samples;
        }

        let available = self.samples.len().min(frame_samples);
        for sample in out.iter_mut().take(available) {
            *sample = self.samples.pop_front().unwrap_or(0);
        }
        let consumed_before = self.consumed_samples;
        self.consumed_samples += available as u64;
        while let Some(&(id, end)) = self.pending_ends.front() {
            if end > self.consumed_samples {
                break;
            }
            self.pending_ends.pop_front();
            self.output_ends
                .push_back((id, output_start + end - consumed_before));
        }

        // If we ran out of samples mid-frame:
        if available < frame_samples {
            self.starved = true;
            if available > 0 {
                let tail_start = out[available - 1];
                let tail_len = self.fade_out_samples.min(frame_samples - available);
                for step in 0..tail_len {
                    let factor = (tail_len - 1 - step) as f32 / tail_len as f32;
                    out[available + step] = (tail_start as f32 * factor) as i16;
                }
            }
        }

        // Apply Fade In if in fade-in window
        if self.fade_in_remaining > 0 {
            let ramp_samples = self.fade_in_remaining.min(frame_samples);
            let start_step = self.fade_in_total - self.fade_in_remaining;
            for (step, item) in out.iter_mut().take(ramp_samples).enumerate() {
                let current_step = start_step + step;
                let factor = current_step as f32 / self.fade_in_total as f32;
                *item = (*item as f32 * factor) as i16;
            }
            self.fade_in_remaining -= ramp_samples;
        }

        // Blend previous pending clear/interrupt fade-out if clear_fade_sample was non-zero
        if self.clear_fade_sample != 0 {
            let fade_len = self.fade_out_samples.min(frame_samples);
            let start = self.clear_fade_sample as f32;
            for (i, item) in out.iter_mut().take(fade_len).enumerate() {
                let factor = (fade_len - 1 - i) as f32 / fade_len as f32;
                let decay = (start * factor) as i16;
                *item = item.saturating_add(decay);
            }
            self.clear_fade_sample = 0;
        }

        // Record the actual emitted endpoint AFTER all fades/blends
        self.last_sample = out[frame_samples - 1];

        out
    }
}

impl Default for JitterBuffer {
    fn default() -> Self {
        Self::new()
    }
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
    fn clear_drops_audio_not_yet_played() {
        let mut queue = PlaybackQueue::default();
        queue.enqueue(&[9, 8, 7]);
        queue.enqueue(&[1, 2]);
        assert_eq!(queue.pop_exact(2), Some(vec![9, 8]));
        queue.clear();
        assert!(queue.is_empty());
        assert_eq!(queue.pop_exact(1), None);
    }

    // ---- JitterBuffer: 开播门限 / 欠载平滑 / 排空判定 / 淡入淡出 ----

    /// 测试用固定幅度. 10,000 除以 400 和 240 都是整数, 斜坡期望值好算.
    const AMP: i16 = 10_000;

    fn frames(value: i16, count: usize) -> Vec<i16> {
        vec![value; SAMPLES_PER_FRAME * count]
    }

    fn assert_frame_len(frame: &[i16]) {
        assert_eq!(frame.len(), SAMPLES_PER_FRAME, "pull_frame 必须给满一帧");
    }

    /// 线性斜坡第 `step` 步的期望幅度.
    fn ramp(amplitude: i16, step: usize, total: usize) -> i32 {
        (amplitude as f32 * step as f32 / total as f32) as i32
    }

    /// f32 乘加后按 `as i16` 截断, 末位允许 ±1.
    fn assert_near(actual: i16, expected: i32, what: &str) {
        assert!(
            (actual as i32 - expected).abs() <= 1,
            "{what}: 实际 {actual}, 期望约 {expected}"
        );
    }

    fn max_step(samples: &[i16]) -> i32 {
        samples
            .windows(2)
            .map(|pair| (pair[1] as i32 - pair[0] as i32).abs())
            .max()
            .unwrap_or(0)
    }

    #[test]
    fn cold_start_below_high_watermark_stays_silent() {
        let mut queue = JitterBuffer::new();
        queue.enqueue(&frames(AMP, 14)); // 4,480 采样 < 4,800 高水位
        assert_eq!(queue.len(), 14 * SAMPLES_PER_FRAME);
        assert!(!queue.is_playing());

        let frame = queue.pull_frame(SAMPLES_PER_FRAME);
        assert_frame_len(&frame);
        assert!(frame.iter().all(|&s| s == 0), "蓄水不足时只补静音");
        assert!(!queue.is_playing());
        // 未开播时样本留在队列里, 不会被悄悄丢掉.
        assert_eq!(queue.len(), 14 * SAMPLES_PER_FRAME);
    }

    #[test]
    fn high_watermark_4800_samples_primes_playback() {
        let mut queue = JitterBuffer::new();
        let almost = vec![AMP; HIGH_WATERMARK_SAMPLES - 1];
        queue.enqueue(&almost);
        queue.pull_frame(SAMPLES_PER_FRAME);
        assert!(!queue.is_playing(), "差一个采样也不得开播");

        queue.enqueue(&[AMP]); // 累计 4,800 = HIGH_WATERMARK_SAMPLES
        assert_eq!(queue.len(), HIGH_WATERMARK_SAMPLES);
        let frame = queue.pull_frame(SAMPLES_PER_FRAME);
        assert!(queue.is_playing(), "高水位到齐立即开播");
        assert_eq!(queue.len(), HIGH_WATERMARK_SAMPLES - SAMPLES_PER_FRAME);
        assert!(frame[1..].iter().any(|&s| s != 0), "开播第一帧应带真实音频");
    }

    #[test]
    fn underrun_soft_zero_keeps_playing_and_always_returns_a_full_frame() {
        let mut queue = JitterBuffer::new();
        queue.enqueue(&frames(AMP, 15));
        for _ in 0..15 {
            assert_frame_len(&queue.pull_frame(SAMPLES_PER_FRAME));
        }
        assert!(queue.is_empty());
        assert!(queue.is_playing());

        // 第一个空帧把 last_sample 用 15ms 软淡出收掉, 不是垂直切零.
        let fade = queue.pull_frame(SAMPLES_PER_FRAME);
        assert_frame_len(&fade);
        assert!(fade[0] > 0, "欠载首帧从 last_sample 平滑收尾");
        assert_eq!(fade[FADE_OUT_SAMPLES - 1], 0);

        // 之后补静音, 开播状态保持到排空判定为止.
        for _ in 0..(DRAIN_TIMEOUT_FRAMES - 2) {
            let silent = queue.pull_frame(SAMPLES_PER_FRAME);
            assert_frame_len(&silent);
            assert!(silent.iter().all(|&s| s == 0), "缺包补软静音");
            assert!(queue.is_playing(), "未到 500ms 不得退播");
        }
    }

    #[test]
    fn drain_timeout_exits_after_25_empty_frames() {
        let mut queue = JitterBuffer::new();
        queue.enqueue(&frames(AMP, 15));
        for _ in 0..15 {
            queue.pull_frame(SAMPLES_PER_FRAME);
        }
        for _ in 0..(DRAIN_TIMEOUT_FRAMES - 1) {
            queue.pull_frame(SAMPLES_PER_FRAME);
            assert!(queue.is_playing(), "第 24 个空帧仍算在播");
        }
        queue.pull_frame(SAMPLES_PER_FRAME);
        assert!(!queue.is_playing(), "连续 25 帧 (500ms) 无数据必须退播");

        let after = queue.pull_frame(SAMPLES_PER_FRAME);
        assert_frame_len(&after);
        assert!(after.iter().all(|&s| s == 0));
        assert!(!queue.is_playing(), "退播后不得自己再开播");
    }

    #[test]
    fn data_before_the_drain_timeout_resets_the_empty_counter() {
        let mut queue = JitterBuffer::new();
        queue.enqueue(&frames(AMP, 15));
        for _ in 0..15 {
            queue.pull_frame(SAMPLES_PER_FRAME);
        }
        for _ in 0..10 {
            queue.pull_frame(SAMPLES_PER_FRAME);
        }
        assert!(queue.is_playing(), "才 10 帧空数据, 仍在播");

        queue.enqueue(&frames(AMP, 1));
        let resumed = queue.pull_frame(SAMPLES_PER_FRAME);
        assert_eq!(resumed[0], 0, "欠载恢复用 15ms 淡入衔接");
        assert_eq!(resumed[FADE_OUT_SAMPLES], AMP, "淡入结束后回到满幅");
        assert!(queue.is_playing());

        for _ in 0..(DRAIN_TIMEOUT_FRAMES - 1) {
            queue.pull_frame(SAMPLES_PER_FRAME);
            assert!(queue.is_playing(), "空计数已清零, 不得提前退播");
        }
        queue.pull_frame(SAMPLES_PER_FRAME);
        assert!(!queue.is_playing());
    }

    #[test]
    fn segment_endpoint_is_available_while_later_audio_remains_queued() {
        let mut queue = JitterBuffer::with_config(1, DRAIN_TIMEOUT_FRAMES, 0, 0);
        queue.enqueue(&[1000; SAMPLES_PER_FRAME]);
        queue.mark_end(1);
        queue.enqueue(&[2000; SAMPLES_PER_FRAME]);
        assert_eq!(queue.poll_output_end(), None);
        queue.pull_frame(SAMPLES_PER_FRAME);
        assert_eq!(queue.poll_output_end(), Some((1, SAMPLES_PER_FRAME as u64)));
        assert_eq!(queue.len(), SAMPLES_PER_FRAME);
        assert_eq!(queue.poll_output_end(), None);
    }

    #[test]
    fn zero_audio_endpoint_does_not_require_a_playback_frame() {
        let mut queue = JitterBuffer::new();
        queue.mark_end(4);
        assert_eq!(queue.poll_output_end(), Some((4, 0)));
    }

    #[test]
    fn clear_bumps_the_serial_so_a_pulled_frame_is_dropped() {
        let mut queue = JitterBuffer::new();
        queue.enqueue(&frames(AMP, 15));
        let pulled = queue.clear_serial();
        queue.pull_frame(SAMPLES_PER_FRAME);
        assert_eq!(queue.clear_serial(), pulled, "没打断时取帧前后代数不变");
        queue.clear();
        assert_ne!(
            queue.clear_serial(),
            pulled,
            "打断后代数必须变, 播放线程据此丢掉手里那一帧"
        );
    }

    #[test]
    fn clear_discards_the_pending_end_marker() {
        let mut queue = JitterBuffer::new();
        queue.enqueue(&frames(AMP, 15));
        for _ in 0..15 {
            queue.pull_frame(SAMPLES_PER_FRAME);
        }
        queue.mark_end(2);
        queue.clear();
        for _ in 0..DRAIN_TIMEOUT_FRAMES {
            queue.pull_frame(SAMPLES_PER_FRAME);
        }
        assert_eq!(
            queue.poll_output_end(),
            None,
            "被打断的片段不得交给输出确认"
        );
    }

    #[test]
    fn fade_in_is_a_linear_400_sample_ramp_from_silence() {
        let mut queue = JitterBuffer::new();
        let silence = queue.pull_frame(SAMPLES_PER_FRAME);
        assert!(silence.iter().all(|&s| s == 0), "开播前是纯静音");

        queue.enqueue(&frames(AMP, 15));
        let first = queue.pull_frame(SAMPLES_PER_FRAME);
        assert!(queue.is_playing());
        // 25ms = 400 采样线性淡入: 第一个样本正好是 0, 没有垂直阶跃.
        assert_eq!(first[0], 0);
        for (i, &sample) in first.iter().enumerate() {
            assert_near(sample, ramp(AMP, i, FADE_IN_SAMPLES), "淡入第一帧");
        }

        // 斜坡跨帧: 第二帧补完剩余 80 个采样后回到满幅.
        let second = queue.pull_frame(SAMPLES_PER_FRAME);
        let carried = FADE_IN_SAMPLES - SAMPLES_PER_FRAME;
        for (step, &sample) in second[..carried].iter().enumerate() {
            assert_near(
                sample,
                ramp(AMP, SAMPLES_PER_FRAME + step, FADE_IN_SAMPLES),
                "淡入第二帧",
            );
        }
        assert!(second[carried..].iter().all(|&s| s == AMP));

        let mut joined = first;
        joined.extend_from_slice(&second);
        let slope = AMP as i32 / FADE_IN_SAMPLES as i32;
        assert!(
            max_step(&joined) <= slope + 1,
            "淡入的最大相邻步进应只有一个斜坡步长"
        );
    }

    #[test]
    fn underrun_fade_out_is_a_240_sample_ramp_not_a_cliff() {
        let mut queue = JitterBuffer::new();
        queue.enqueue(&frames(AMP, 15));
        for _ in 0..15 {
            queue.pull_frame(SAMPLES_PER_FRAME);
        }
        assert!(queue.is_empty() && queue.is_playing());

        let fade = queue.pull_frame(SAMPLES_PER_FRAME);
        // 15ms = 240 采样软淡出: 从 last_sample 一路收到 0.
        assert!(
            fade[0] >= AMP - AMP / FADE_OUT_SAMPLES as i16 - 1,
            "淡出起点必须紧接上一帧的 last_sample"
        );
        for (i, &sample) in fade[..FADE_OUT_SAMPLES].iter().enumerate() {
            assert_near(
                sample,
                ramp(AMP, FADE_OUT_SAMPLES - 1 - i, FADE_OUT_SAMPLES),
                "欠载淡出",
            );
        }
        assert_eq!(fade[FADE_OUT_SAMPLES - 1], 0);
        assert!(fade[FADE_OUT_SAMPLES..].iter().all(|&s| s == 0));
        let slope = AMP as i32 / FADE_OUT_SAMPLES as i32;
        assert!(
            max_step(&fade[..FADE_OUT_SAMPLES]) <= slope + 2,
            "淡出是斜坡, 不是断崖"
        );
        assert!(queue.is_playing(), "软淡出期间仍算在播");
    }

    #[test]
    fn clear_fades_out_instead_of_cutting_to_zero() {
        let mut queue = JitterBuffer::new();
        queue.enqueue(&frames(AMP, 15));
        let mut last = 0;
        for _ in 0..15 {
            let frame = queue.pull_frame(SAMPLES_PER_FRAME);
            last = frame[SAMPLES_PER_FRAME - 1];
        }
        assert_eq!(last, AMP);
        assert!(queue.is_playing());

        queue.clear();
        assert!(queue.is_empty());
        assert!(!queue.is_playing());

        let fade = queue.pull_frame(SAMPLES_PER_FRAME);
        assert!(fade[0] > 0, "clear 后第一帧要软淡出, 不能直接切零");
        assert!(
            (fade[0] as i32 - last as i32).abs() <= AMP as i32 / FADE_OUT_SAMPLES as i32 + 1,
            "淡出起点紧接 last_sample"
        );
        assert_eq!(fade[FADE_OUT_SAMPLES - 1], 0);
        assert!(fade[FADE_OUT_SAMPLES..].iter().all(|&s| s == 0));

        // last_sample 已经归零, 不会重复淡出.
        let after = queue.pull_frame(SAMPLES_PER_FRAME);
        assert!(after.iter().all(|&s| s == 0));
    }

    #[test]
    fn short_audio_opens_after_the_no_new_data_timeout() {
        let mut queue = JitterBuffer::new();
        queue.enqueue(&frames(AMP, 5)); // 1,600 采样, 够不着 4,800 高水位
        assert!(!queue.is_playing());

        for _ in 0..(OPEN_TIMEOUT_FRAMES - 1) {
            queue.pull_frame(SAMPLES_PER_FRAME);
            assert!(!queue.is_playing(), "不到 300ms 不得提前开播");
        }
        queue.pull_frame(SAMPLES_PER_FRAME);
        assert!(queue.is_playing(), "短音频在 15 帧无新数据后开播");
        assert_eq!(queue.len(), 4 * SAMPLES_PER_FRAME);

        // 短音频也要能正常播完, 再由排空判定退播.
        for _ in 0..4 {
            queue.pull_frame(SAMPLES_PER_FRAME);
        }
        assert!(queue.is_empty());
        for _ in 0..DRAIN_TIMEOUT_FRAMES {
            queue.pull_frame(SAMPLES_PER_FRAME);
        }
        assert!(!queue.is_playing());
    }

    #[test]
    fn new_data_resets_the_unprimed_open_timeout() {
        let mut queue = JitterBuffer::new();
        queue.enqueue(&frames(AMP, 5));
        for _ in 0..(OPEN_TIMEOUT_FRAMES - 1) {
            queue.pull_frame(SAMPLES_PER_FRAME);
        }
        assert!(!queue.is_playing());

        // 第 15 帧之前又来了一帧: 300ms 计时重来, 不能靠老数据开播.
        queue.enqueue(&frames(AMP, 1));
        queue.pull_frame(SAMPLES_PER_FRAME);
        assert!(!queue.is_playing(), "enqueue 应清零无新数据计数");

        for _ in 0..(OPEN_TIMEOUT_FRAMES - 2) {
            queue.pull_frame(SAMPLES_PER_FRAME);
            assert!(!queue.is_playing());
        }
        queue.pull_frame(SAMPLES_PER_FRAME);
        assert!(queue.is_playing());
    }

    #[test]
    fn last_sample_is_attenuated_by_fade_in() {
        let mut queue = JitterBuffer::new();
        queue.enqueue(&frames(AMP, 15));
        let frame = queue.pull_frame(SAMPLES_PER_FRAME);
        // 第一帧末尾处于淡入区间内 (319/400)，last_sample 应与实际输出帧的最后一个采样一致
        assert_eq!(queue.last_sample, frame[SAMPLES_PER_FRAME - 1]);
        assert!(
            queue.last_sample < AMP,
            "淡入区间末尾采样应被衰减，不可为原始满幅"
        );
    }

    #[test]
    fn partial_frame_fades_out_and_resumes_with_fade_in() {
        let mut queue = JitterBuffer::new();
        // 15 帧开播 + 100 采样零头
        queue.enqueue(&frames(AMP, 15));
        queue.enqueue(&vec![AMP; 100]);
        for _ in 0..15 {
            queue.pull_frame(SAMPLES_PER_FRAME);
        }
        // 接下来这一帧只有 100 采样可用，剩余 220 采样应平滑淡出到 0
        let partial = queue.pull_frame(SAMPLES_PER_FRAME);
        assert_eq!(partial[99], AMP);
        assert_eq!(partial[SAMPLES_PER_FRAME - 1], 0);
        assert!(queue.starved, "残帧应记录欠载状态");

        // 下一帧新数据到达时，必须重新走平滑淡入，不得以满幅起跳
        queue.enqueue(&frames(AMP, 1));
        let resumed = queue.pull_frame(SAMPLES_PER_FRAME);
        assert_eq!(resumed[0], 0, "欠载恢复首个采样必须平滑为零起音");
        assert!(resumed[SAMPLES_PER_FRAME - 1] > 0);
    }

    #[test]
    fn clear_followed_immediately_by_replacement_stream_blends_smoothly() {
        let mut queue = JitterBuffer::new();
        queue.enqueue(&frames(AMP, 15));
        for _ in 0..15 {
            queue.pull_frame(SAMPLES_PER_FRAME);
        }
        // 当前处于稳态满幅播放
        assert_eq!(queue.last_sample, AMP);

        // 收到 clear，且在下一次 pull_frame 之前新音频立刻送达并达到高水位开播
        queue.clear();
        queue.enqueue(&frames(AMP, 15));

        let blended = queue.pull_frame(SAMPLES_PER_FRAME);
        // 混合了上一轮残留的 last_sample 衰减与新一轮从零淡入，起点必须接住上一轮终点，不得跳崖
        assert!(
            (blended[0] as i32 - AMP as i32).abs() <= AMP as i32 / FADE_OUT_SAMPLES as i32 + 2,
            "新流开播时必须平滑承接 clear 遗留的 last_sample: 实际 {}",
            blended[0]
        );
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
