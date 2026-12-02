//! 设备端语音会话。按键事件、单声道采集、播放进度和 WebSocket 回调通过同一把锁排序。

use std::collections::VecDeque;
use std::ops::Range;
use std::time::{Duration, Instant};

use protocol::voice::{DeviceEvent, DownlinkAudio, VoiceEvent};
use protocol::{BusinessState, SAMPLES_PER_FRAME};

use crate::audio::{JitterBuffer, PlaybackFrame};

mod text;
pub use text::{DownlinkMessage, MessageReassembly};

#[cfg(test)]
mod tests;

const MAX_QUEUED_AUDIO: usize = 25;
const THINKING_TIMEOUT: Duration = Duration::from_secs(15);
const ERROR_DURATION: Duration = Duration::from_millis(2960);

enum Outgoing {
    Event(DeviceEvent),
    Audio(Vec<u8>),
}

#[derive(Debug, PartialEq, Eq)]
pub enum Uplink {
    Text(String),
    Binary(Vec<u8>),
}

pub struct SendTicket {
    connection: u64,
    playback_generation: Option<u64>,
    wire: Uplink,
}

impl SendTicket {
    pub fn wire(self) -> Uplink {
        self.wire
    }
}

pub struct Session {
    connection: u64,
    connecting: bool,
    linked: bool,
    button_held: bool,
    capture: Option<u64>,
    capture_generation: u64,
    captured_audio: bool,
    awaiting_recording: usize,
    queue: VecDeque<Outgoing>,
    playback: JitterBuffer,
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
            capture: None,
            capture_generation: 0,
            captured_audio: false,
            awaiting_recording: 0,
            queue: VecDeque::new(),
            playback: JitterBuffer::new(),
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
        self.capture = None;
        self.captured_audio = false;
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
        if held {
            self.clear_playback(mute);
            self.waiting_since = None;
            self.error_since = None;
            if self.linked {
                self.capture_generation = self.capture_generation.wrapping_add(1);
                self.capture = Some(self.capture_generation);
                self.captured_audio = false;
                self.awaiting_recording += 1;
                self.queue
                    .push_back(Outgoing::Event(DeviceEvent::ButtonDown));
            }
        } else if self.capture.take().is_some() {
            self.queue.push_back(Outgoing::Event(DeviceEvent::ButtonUp));
            if self.captured_audio && self.error_since.is_none() {
                self.waiting_since = Some(Instant::now());
            }
        }
        true
    }

    pub fn capture_token(&self) -> Option<u64> {
        self.capture
    }

    /// 读取单声道 PCM 前获取令牌，跨越按键或连接变更的采集批次不能进入另一段录音。
    pub fn push_capture(&mut self, token: u64, mono: &[i16]) {
        if self.capture != Some(token) {
            return;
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
                    .position(|item| matches!(item, Outgoing::Audio(_)))
                {
                    self.queue.remove(oldest);
                }
            }
            self.queue.push_back(Outgoing::Audio(bytes));
            self.captured_audio = true;
        }
    }

    pub fn next_uplink(&mut self, connection: u64) -> Option<SendTicket> {
        if !self.linked || !self.is_current(connection) {
            return None;
        }
        let item = self.queue.pop_front()?;
        let playback_generation = matches!(item, Outgoing::Event(DeviceEvent::PlaybackAck { .. }))
            .then(|| self.playback.clear_serial());
        let wire = match item {
            Outgoing::Event(event) => Uplink::Text(event.encode_text().expect("device event")),
            Outgoing::Audio(bytes) => Uplink::Binary(bytes),
        };
        Some(SendTicket {
            connection,
            playback_generation,
            wire,
        })
    }

    /// Called at the send boundary by the sole socket writer. After this point
    /// an in-flight frame is ordered on that socket before a later button event.
    pub fn can_send(&self, ticket: &SendTicket) -> bool {
        self.linked
            && self.is_current(ticket.connection)
            && ticket
                .playback_generation
                .is_none_or(|generation| generation == self.playback.clear_serial())
    }

    fn clear_playback(&mut self, mute: impl FnOnce()) {
        mute();
        self.audible = false;
        self.playback.clear();
        self.receiving_segment = None;
        self.queue
            .retain(|item| !matches!(item, Outgoing::Event(DeviceEvent::PlaybackAck { .. })));
    }

    /// 返回是否有新 PCM 或 Spoken segment 的结束标记需要唤醒播放任务。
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
            self.awaiting_recording = self.awaiting_recording.saturating_sub(1);
            return false;
        }
        // An earlier turn's frames may already be in the socket when we press.
        // Recording echoes each ButtonDown in wire order, even for rapid taps.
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
                if self.receiving_segment == Some(segment) {
                    self.playback.enqueue(&samples);
                    return true;
                }
            }
            DownlinkMessage::Control(VoiceEvent::SegmentEnd { segment })
                if self.receiving_segment == Some(segment) =>
            {
                self.playback.mark_end(segment);
                self.receiving_segment = None;
                return true;
            }
            DownlinkMessage::Control(VoiceEvent::TurnFailed) => {
                self.clear_playback(mute);
                self.waiting_since = None;
                self.error_since = Some(Instant::now());
            }
            _ => {}
        }
        false
    }

    /// 检查硬件排空，即使没有下一帧也要发送到期的 Playback acknowledgment。
    pub fn playback_frame(
        &mut self,
        now: Instant,
        completed: u64,
        audible: bool,
    ) -> Option<PlaybackFrame> {
        self.audible = audible;
        if audible {
            self.waiting_since = None;
        }
        while let Some(segment) = self.playback.poll_drained_end(completed) {
            self.waiting_since = None;
            self.queue
                .push_back(Outgoing::Event(DeviceEvent::PlaybackAck { segment }));
        }
        self.playback.pull_frame(now)
    }

    /// 只有预缓冲中的 PCM 需要限时唤醒。
    pub fn playback_deadline(&self) -> Option<Instant> {
        self.playback.playback_deadline()
    }

    /// 清空后，交给板级的旧帧和返回的硬件写入区间都作废。
    pub fn frame_is_current(&self, frame: &PlaybackFrame) -> bool {
        self.playback.frame_is_current(frame)
    }

    /// 记录已完整接收的硬件写入区间。返回 false 时不登记新的段尾。
    pub fn output_written(&mut self, frame: PlaybackFrame, accepted: Range<u64>) -> bool {
        self.playback.output_written(frame, accepted)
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
            self.capture.is_some(),
            self.is_active(),
        )
    }
}
