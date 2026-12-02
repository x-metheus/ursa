//! 设备端语音会话。按键事件、单声道采集、播放进度和 WebSocket 回调通过同一把锁排序。

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use protocol::voice::{DeviceEvent, DownlinkAudio, VoiceEvent};
use protocol::{BusinessState, SAMPLES_PER_FRAME};

use crate::audio::JitterBuffer;

mod device;
mod text;
pub(crate) use device::Device;
pub use text::{DownlinkMessage, MessageReassembly};

#[cfg(test)]
mod tests;

const MAX_QUEUED_AUDIO: usize = 25;
const THINKING_TIMEOUT: Duration = Duration::from_secs(15);
const ERROR_DURATION: Duration = Duration::from_millis(2960);

enum Outgoing {
    Button(DeviceEvent),
    Audio { turn: u64, bytes: Vec<u8> },
    PlaybackAck { playback: u64, segment: u64 },
}

impl Outgoing {
    fn is_current(&self, turn_generation: u64, playback_generation: u64) -> bool {
        match self {
            Self::Button(_) => true,
            Self::Audio { turn, .. } => *turn == turn_generation,
            Self::PlaybackAck { playback, .. } => *playback == playback_generation,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Uplink {
    Text(String),
    Binary(Vec<u8>),
}

pub struct PlaybackFrame {
    generation: u64,
    stream_start: u64,
    pub samples: Vec<i16>,
}

/// 连接身份（connection identity）隔离 WebSocket 的回调、发送队列和 `Recording` 配对。
/// 轮次代数（turn generation）在重按或连接失效时递增，作废旧采集令牌和积压 PCM。
/// 播放随轮次清空，也可单独因下行错误清空。未发送的 ACK 随对应播放一起作废。
/// 重按保留当前连接的按键线序和 `Recording` 配对。
pub struct Session {
    connection: u64,
    connecting: bool,
    linked: bool,
    button_held: bool,
    input_serial: u64,
    capturing: bool,
    turn_generation: u64,
    captured_audio: bool,
    awaiting_recording: usize,
    queue: VecDeque<Outgoing>,
    playback: JitterBuffer,
    endpoints: VecDeque<(u64, u64)>,
    latest_segment: Option<u64>,
    receiving_segment: Option<u64>,
    audible: bool,
    waiting_since: Option<Instant>,
    error_since: Option<Instant>,
}

impl Session {
    pub const fn new() -> Self {
        Self {
            connection: 0,
            connecting: false,
            linked: false,
            button_held: false,
            input_serial: 0,
            capturing: false,
            turn_generation: 0,
            captured_audio: false,
            awaiting_recording: 0,
            queue: VecDeque::new(),
            playback: JitterBuffer::new(),
            endpoints: VecDeque::new(),
            latest_segment: None,
            receiving_segment: None,
            audible: false,
            waiting_since: None,
            error_since: None,
        }
    }

    pub fn begin_connection(&mut self, mute: impl FnOnce()) -> u64 {
        self.reset_link(mute);
        self.connecting = true;
        self.connection
    }

    pub fn connected(&mut self, connection: u64) -> bool {
        if connection != self.connection || !self.connecting {
            return false;
        }
        self.connecting = false;
        self.linked = true;
        true
    }

    pub fn is_current(&self, connection: u64) -> bool {
        self.connection == connection
    }

    pub fn disconnect(&mut self, connection: u64, mute: impl FnOnce()) -> bool {
        if !self.is_current(connection) {
            return false;
        }
        self.reset_link(mute);
        true
    }

    #[cfg(target_os = "espidf")]
    pub fn output_failed(&mut self, mute: impl FnOnce()) {
        self.reset_link(mute);
    }

    fn reset_link(&mut self, mute: impl FnOnce()) {
        self.connection = self.connection.wrapping_add(1);
        self.linked = false;
        self.connecting = false;
        self.advance_turn();
        self.awaiting_recording = 0;
        self.queue.clear();
        self.latest_segment = None;
        self.waiting_since = None;
        self.error_since = None;
        self.clear_playback(mute);
    }

    pub fn button(&mut self, held: bool, mute: impl FnOnce()) -> bool {
        if self.button_held == held {
            return false;
        }
        self.button_held = held;
        self.input_serial = self.input_serial.wrapping_add(1);
        if held {
            self.advance_turn();
            self.clear_playback(mute);
            self.waiting_since = None;
            self.error_since = None;
            if self.linked {
                self.capturing = true;
                self.awaiting_recording += 1;
                self.queue
                    .push_back(Outgoing::Button(DeviceEvent::ButtonDown));
            }
        } else if self.capturing {
            self.capturing = false;
            self.queue
                .push_back(Outgoing::Button(DeviceEvent::ButtonUp));
            if self.captured_audio && self.error_since.is_none() {
                self.waiting_since = Some(Instant::now());
            }
        }
        true
    }

    fn advance_turn(&mut self) {
        self.turn_generation = self.turn_generation.wrapping_add(1);
        self.capturing = false;
        self.captured_audio = false;
    }

    /// 屏幕用稳定后的按键边沿序号立即应用新状态。
    pub fn input_serial(&self) -> u64 {
        self.input_serial
    }

    pub fn capture_token(&self) -> Option<u64> {
        self.capturing.then_some(self.turn_generation)
    }

    /// 读取单声道 PCM 前获取令牌，跨越按键或连接变更的采集批次不能进入另一段录音。
    /// 返回是否有新帧入队。
    pub fn push_capture(&mut self, token: u64, mono: &[i16]) -> bool {
        if self.capture_token() != Some(token) || mono.is_empty() {
            return false;
        }
        for samples in mono.chunks(SAMPLES_PER_FRAME) {
            let mut bytes = Vec::with_capacity(size_of_val(samples));
            for sample in samples {
                bytes.extend_from_slice(&sample.to_le_bytes());
            }
            if self.queue.len() >= MAX_QUEUED_AUDIO {
                if let Some(oldest) = self
                    .queue
                    .iter()
                    .position(|item| matches!(item, Outgoing::Audio { .. }))
                {
                    self.queue.remove(oldest);
                }
            }
            self.queue.push_back(Outgoing::Audio { turn: token, bytes });
        }
        self.captured_audio = true;
        true
    }

    /// 唯一写者在开始物理发送时持锁取出下一条仍有效的帧，跳过已作废的 PCM 和 ACK。
    /// 返回的帧已在途，后续事件在线上排在它之后。调用方须先释放锁再写入传输层。
    pub fn begin_send(&mut self, connection: u64) -> Option<Uplink> {
        if !self.linked || !self.is_current(connection) {
            return None;
        }
        while let Some(item) = self.queue.pop_front() {
            if !item.is_current(self.turn_generation, self.playback.clear_serial()) {
                continue;
            }
            return Some(match item {
                Outgoing::Button(event) => Uplink::Text(event.encode_text().expect("device event")),
                Outgoing::Audio { bytes, .. } => Uplink::Binary(bytes),
                Outgoing::PlaybackAck { segment, .. } => Uplink::Text(
                    DeviceEvent::PlaybackAck { segment }
                        .encode_text()
                        .expect("playback acknowledgment"),
                ),
            });
        }
        None
    }

    fn clear_playback(&mut self, mute: impl FnOnce()) {
        mute();
        self.audible = false;
        self.playback.clear();
        self.receiving_segment = None;
        self.endpoints.clear();
        self.queue
            .retain(|item| item.is_current(self.turn_generation, self.playback.clear_serial()));
    }

    /// 应用当前连接的有效下行消息，返回是否改变了会话状态。
    pub fn receive(
        &mut self,
        connection: u64,
        message: DownlinkMessage,
        mute: impl FnOnce(),
    ) -> bool {
        if !self.linked || !self.is_current(connection) {
            return false;
        }
        if matches!(message, DownlinkMessage::Control(VoiceEvent::Recording)) {
            if self.awaiting_recording == 0 {
                return false;
            }
            self.awaiting_recording -= 1;
            return true;
        }
        // 重按时旧轮的下行可能已在途。每个 ButtonDown 的 Recording 回声仍按线序到达。
        if self.awaiting_recording != 0 {
            return false;
        }
        match message {
            DownlinkMessage::Audio(DownlinkAudio { segment, samples }) if !self.button_held => {
                if self.latest_segment.is_none_or(|latest| segment > latest) {
                    if self.receiving_segment.is_some() {
                        return false;
                    }
                    self.latest_segment = Some(segment);
                    self.receiving_segment = Some(segment);
                }
                if self.receiving_segment != Some(segment) {
                    return false;
                }
                self.playback.enqueue(&samples);
            }
            DownlinkMessage::Control(VoiceEvent::SegmentEnd { segment })
                if self.receiving_segment == Some(segment) =>
            {
                self.playback.mark_end(segment);
                self.receiving_segment = None;
            }
            DownlinkMessage::Control(VoiceEvent::TurnFailed) => {
                self.clear_playback(mute);
                self.waiting_since = None;
                self.error_since = Some(Instant::now());
            }
            _ => return false,
        }
        true
    }

    pub fn playback_frame(&mut self) -> PlaybackFrame {
        PlaybackFrame {
            generation: self.playback.clear_serial(),
            stream_start: self.playback.output_samples(),
            samples: self.playback.pull_frame(SAMPLES_PER_FRAME),
        }
    }

    /// 判断写出的帧是否仍属于当前播放。当前帧写入失败时关闭连接，因为 PCM 已无法确认。
    pub fn frame_is_current(&self, frame: &PlaybackFrame) -> bool {
        self.playback.clear_serial() == frame.generation
    }

    /// 更新播放进度，返回是否有新 ACK 入队。
    pub fn output_progress(
        &mut self,
        frame: &PlaybackFrame,
        start: u64,
        drained: u64,
        audible: bool,
    ) -> bool {
        if !self.frame_is_current(frame) {
            return false;
        }
        self.audible = audible;
        if audible {
            self.waiting_since = None;
        }
        let hardware_base = start - frame.stream_start;
        while let Some((segment, stream_end)) = self.playback.poll_output_end() {
            self.endpoints
                .push_back((segment, hardware_base + stream_end));
        }
        let before = self.queue.len();
        while self
            .endpoints
            .front()
            .is_some_and(|&(_, end)| end <= drained)
        {
            let (segment, _) = self.endpoints.pop_front().expect("drained segment");
            self.waiting_since = None;
            self.queue.push_back(Outgoing::PlaybackAck {
                playback: frame.generation,
                segment,
            });
        }
        self.queue.len() != before
    }

    pub fn status(&self) -> BusinessState {
        if !self.linked {
            if self.connecting {
                BusinessState::Connecting
            } else {
                BusinessState::Offline
            }
        } else if self.audible {
            BusinessState::Speaking
        } else if self
            .error_since
            .is_some_and(|at| at.elapsed() < ERROR_DURATION)
        {
            BusinessState::Error
        } else if self.waiting() {
            BusinessState::Thinking
        } else {
            BusinessState::Listening
        }
    }

    fn waiting(&self) -> bool {
        self.waiting_since
            .is_some_and(|at| at.elapsed() < THINKING_TIMEOUT)
    }

    pub fn is_active(&self) -> bool {
        self.button_held || self.waiting() || self.audible
    }

    #[cfg(all(target_os = "espidf", feature = "face-debug"))]
    pub fn debug_facts(&self) -> (BusinessState, bool, bool, bool) {
        (
            self.status(),
            self.audible,
            self.capturing,
            self.is_active(),
        )
    }
}
