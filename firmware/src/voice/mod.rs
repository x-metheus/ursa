//! 设备端语音会话。按键事件、单声道采集、播放进度和 WebSocket 回调通过同一把锁排序。

use std::collections::VecDeque;
use std::ops::Range;
use std::time::{Duration, Instant};

use protocol::voice::{DeviceEvent, DownlinkAudio, VoiceEvent, IDLE_TURN_BIT};
use protocol::{BusinessState, SAMPLES_PER_FRAME};
use uuid::Uuid;

use crate::audio::{EnqueueOutcome, JitterBuffer, PlaybackFrame};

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
    Button {
        held: bool,
        turn: u64,
    },
    Audio {
        generation: u64,
        bytes: Vec<u8>,
    },
    PlaybackAck {
        playback: u64,
        turn: u64,
        segment: u64,
    },
}

impl Outgoing {
    fn is_current(&self, turn_generation: u64, playback_generation: u64) -> bool {
        match self {
            Self::Button { .. } => true,
            Self::Audio { generation, .. } => *generation == turn_generation,
            Self::PlaybackAck { playback, .. } => *playback == playback_generation,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum Uplink {
    Text(String),
    Binary(Vec<u8>),
}

pub(crate) struct Milestone {
    pub connection: Uuid,
    pub turn: u64,
    pub segment: Option<u64>,
    pub rx_dropped: u64,
    pub tx_underruns: u64,
}

pub(crate) enum UplinkKind {
    ButtonDown,
    ButtonUp,
    Audio,
    PlaybackAck,
}

pub(crate) struct SendMilestone {
    pub kind: UplinkKind,
    pub connection: Uuid,
    pub turn: u64,
    pub segment: Option<u64>,
    pub rx_dropped: u64,
    pub tx_underruns: u64,
}

/// 连接身份（connection identity）隔离 WebSocket 的回调、发送队列和 `Recording` 配对。
/// 轮次代数（turn generation）在重按或连接失效时递增，作废旧采集令牌和积压 PCM。
/// 播放随轮次清空，也可单独因下行错误清空。未发送的 ACK 随对应播放一起作废。
/// 重按保留当前连接的按键线序和 `Recording` 配对。
pub struct Session {
    connection: u64,
    correlation_id: Uuid,
    connecting: bool,
    linked: bool,
    press_ordinal: u64,
    turn: u64,
    button_held: bool,
    input_serial: u64,
    capturing: bool,
    turn_generation: u64,
    captured_audio: bool,
    awaiting_recording: usize,
    queue: VecDeque<Outgoing>,
    rx_dropped: u64,
    playback: JitterBuffer,
    latest_segment: Option<u64>,
    receiving_segment: Option<u64>,
    playback_segment: Option<u64>,
    first_pcm_reported: bool,
    #[cfg(target_os = "espidf")]
    dma_written: bool,
    #[cfg(target_os = "espidf")]
    first_dma_pending: bool,
    audible: bool,
    waiting_since: Option<Instant>,
    error_since: Option<Instant>,
}

impl Session {
    pub fn new() -> Self {
        Self {
            connection: 0,
            correlation_id: Uuid::nil(),
            connecting: false,
            linked: false,
            press_ordinal: 0,
            turn: 0,
            button_held: false,
            input_serial: 0,
            capturing: false,
            turn_generation: 0,
            captured_audio: false,
            awaiting_recording: 0,
            queue: VecDeque::new(),
            rx_dropped: 0,
            playback: JitterBuffer::new(),
            latest_segment: None,
            receiving_segment: None,
            playback_segment: None,
            first_pcm_reported: false,
            #[cfg(target_os = "espidf")]
            dma_written: false,
            #[cfg(target_os = "espidf")]
            first_dma_pending: false,
            audible: false,
            waiting_since: None,
            error_since: None,
        }
    }

    pub fn begin_connection(&mut self, correlation_id: Uuid, mute: impl FnOnce()) -> u64 {
        self.reset_link(mute);
        self.correlation_id = correlation_id;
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
        self.correlation_id = Uuid::nil();
        self.linked = false;
        self.connecting = false;
        self.press_ordinal = 0;
        self.turn = 0;
        self.advance_turn();
        self.awaiting_recording = 0;
        self.queue.clear();
        self.latest_segment = None;
        self.waiting_since = None;
        self.error_since = None;
        self.clear_playback(mute);
    }

    pub fn button(&mut self, held: bool, mute: impl FnOnce()) -> bool {
        let pressed_at = Instant::now();
        if self.button_held == held {
            return false;
        }
        self.button_held = held;
        self.input_serial = self.input_serial.wrapping_add(1);
        if held {
            let previous_turn = self.turn;
            let interrupted_segment = self.playback_segment.unwrap_or(0);
            let was_playing = self.audible || self.playback_segment.is_some();
            self.advance_turn();
            self.clear_playback(mute);
            let muted_after = pressed_at.elapsed();
            self.waiting_since = None;
            self.error_since = None;
            if self.linked {
                // 每条已排队的 ButtonDown 按线序发送，旧的按键事件也不会被重按丢弃。
                self.press_ordinal += 1;
                self.turn = self.press_ordinal;
                self.capturing = true;
                self.awaiting_recording += 1;
                self.queue.push_back(Outgoing::Button {
                    held,
                    turn: self.turn,
                });
            }
            log::info!("BOOT 按键稳定沿按下 connection={} turn={} previous_turn={} interrupted_segment={} input_serial={} replay={} mute_us={} mute_ms={}",
                self.correlation_id, self.turn, previous_turn, interrupted_segment, self.input_serial,
                was_playing, muted_after.as_micros(), muted_after.as_millis());
        } else {
            if self.capturing {
                self.capturing = false;
                self.queue.push_back(Outgoing::Button {
                    held,
                    turn: self.turn,
                });
                if self.captured_audio && self.error_since.is_none() {
                    self.waiting_since = Some(Instant::now());
                }
            }
            log::info!(
                "BOOT 按键稳定沿松开 connection={} turn={} input_serial={} captured_audio={}",
                self.correlation_id,
                if self.linked { self.turn } else { 0 },
                self.input_serial,
                self.captured_audio
            );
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
                    self.rx_dropped += 1;
                }
            }
            self.queue.push_back(Outgoing::Audio {
                generation: token,
                bytes,
            });
        }
        self.captured_audio = true;
        true
    }

    pub(crate) fn milestone(&self) -> Milestone {
        Milestone {
            connection: self.correlation_id,
            turn: self.turn,
            segment: self.playback_segment,
            rx_dropped: self.rx_dropped,
            tx_underruns: self.playback.underruns(),
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub fn begin_send(&mut self, connection: u64) -> Option<Uplink> {
        self.begin_send_milestone(connection)
            .map(|(uplink, _)| uplink)
    }

    /// 唯一写者在开始物理发送时持锁取出下一条仍有效的帧，跳过已作废的 PCM 和 ACK。
    /// 返回的帧已在途，后续事件在线上排在它之后。调用方须先释放锁再写入传输层。
    pub(crate) fn begin_send_milestone(
        &mut self,
        connection: u64,
    ) -> Option<(Uplink, SendMilestone)> {
        if !self.linked || !self.is_current(connection) {
            return None;
        }
        while let Some(item) = self.queue.pop_front() {
            if !item.is_current(self.turn_generation, self.playback.clear_serial()) {
                continue;
            }
            let current = self.milestone();
            let (frame, kind, turn, segment) = match item {
                Outgoing::Button { held, turn } => {
                    let (event, kind) = if held {
                        (DeviceEvent::ButtonDown, UplinkKind::ButtonDown)
                    } else {
                        (DeviceEvent::ButtonUp, UplinkKind::ButtonUp)
                    };
                    (
                        Uplink::Text(event.encode_text().expect("device event")),
                        kind,
                        turn,
                        None,
                    )
                }
                Outgoing::Audio { bytes, .. } => {
                    (Uplink::Binary(bytes), UplinkKind::Audio, current.turn, None)
                }
                Outgoing::PlaybackAck { turn, segment, .. } => (
                    Uplink::Text(
                        DeviceEvent::PlaybackAck { segment }
                            .encode_text()
                            .expect("playback acknowledgment"),
                    ),
                    UplinkKind::PlaybackAck,
                    turn,
                    Some(segment),
                ),
            };
            return Some((
                frame,
                SendMilestone {
                    kind,
                    connection: current.connection,
                    turn,
                    segment,
                    rx_dropped: current.rx_dropped,
                    tx_underruns: current.tx_underruns,
                },
            ));
        }
        None
    }

    /// 静音并作废缓冲、在途的播放帧和待发送的 Playback acknowledgment。
    /// 保留最近的段号，使被清空的段不能继续接收音频或匹配段尾。
    fn clear_playback(&mut self, mute: impl FnOnce()) {
        mute();
        self.audible = false;
        self.playback.clear();
        self.receiving_segment = None;
        self.playback_segment = None;
        self.reset_playback_milestones();
        self.queue
            .retain(|item| item.is_current(self.turn_generation, self.playback.clear_serial()));
    }

    /// 当前段失败时静音并清空缓冲，但保留此前已从硬件排空、
    /// 尚在发送队列中的更早段 Playback acknowledgment。
    fn fail_segment(&mut self, failed_segment: u64, mute: impl FnOnce()) {
        mute();
        self.audible = false;
        self.playback.clear();
        self.receiving_segment = None;
        self.playback_segment = None;
        self.waiting_since = None;
        self.reset_playback_milestones();
        let next_playback = self.playback.clear_serial();
        for item in &mut self.queue {
            if let Outgoing::PlaybackAck {
                playback, segment, ..
            } = item
            {
                if *segment < failed_segment {
                    *playback = next_playback;
                }
            }
        }
        self.queue
            .retain(|item| item.is_current(self.turn_generation, next_playback));
    }

    fn reset_playback_milestones(&mut self) {
        self.first_pcm_reported = false;
        #[cfg(target_os = "espidf")]
        {
            self.dma_written = false;
            self.first_dma_pending = false;
        }
    }

    fn accept_segment_audio(&mut self, segment: u64) -> bool {
        if self.button_held {
            return false;
        }
        if let Some(receiving) = self.receiving_segment {
            return receiving == segment;
        }
        if self.latest_segment.is_some_and(|latest| segment <= latest) {
            return false;
        }
        self.latest_segment = Some(segment);
        self.receiving_segment = Some(segment);
        self.playback_segment = Some(segment);
        self.reset_playback_milestones();
        true
    }

    /// 应用当前连接的下行消息，返回是否改变了会话状态。
    /// PCM 格式错误或溢出使整段失败，不发送播放确认。
    pub fn receive(
        &mut self,
        connection: u64,
        message: DownlinkMessage,
        now: Instant,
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
            DownlinkMessage::Control(VoiceEvent::TurnStarted { turn })
                if turn & IDLE_TURN_BIT != 0 && !self.button_held =>
            {
                self.turn = turn;
                log::info!(
                    "空闲播报开始 connection={} turn={turn}",
                    self.correlation_id
                );
            }
            DownlinkMessage::Audio(DownlinkAudio { segment, samples })
                if self.accept_segment_audio(segment) =>
            {
                if self.playback.enqueue(now, &samples) == EnqueueOutcome::Overflow {
                    log::warn!(
                        "播放音频超出抖动缓冲容量，整段失败 connection={} turn={} segment={segment}",
                        self.correlation_id, self.turn
                    );
                    self.fail_segment(segment, mute);
                    return true;
                }
                if !std::mem::replace(&mut self.first_pcm_reported, true) {
                    log::info!(
                        "首个二进制 PCM 收到 connection={} turn={} segment={} samples={}",
                        self.correlation_id,
                        self.turn,
                        segment,
                        samples.len()
                    );
                }
            }
            DownlinkMessage::MalformedAudio {
                segment: Some(segment),
            } if self.accept_segment_audio(segment) => {
                log::warn!(
                    "PCM 格式错误，整段失败 connection={} turn={} segment={segment}",
                    self.correlation_id,
                    self.turn
                );
                self.fail_segment(segment, mute);
            }
            DownlinkMessage::MalformedAudio { segment: None } if !self.button_held => {
                // 无段号时无法判断哪个播放确认受影响，断开当前连接以作废未确认的播放。
                log::warn!(
                    "PCM 缺少段号，语音会话断开 connection={} turn={}",
                    self.correlation_id,
                    self.turn
                );
                self.reset_link(mute);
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
                self.error_since = Some(now);
            }
            _ => return false,
        }
        true
    }

    /// 检查硬件排空，即使没有下一帧也要发送到期的 Playback acknowledgment。
    pub fn playback_frame(
        &mut self,
        now: Instant,
        completed: u64,
        audible: bool,
    ) -> Option<PlaybackFrame> {
        if !self.audible && audible {
            let milestone = self.milestone();
            log::info!(
                "功放已出声 connection={} turn={} segment={}",
                milestone.connection,
                milestone.turn,
                milestone.segment.unwrap_or(0)
            );
        }
        self.audible = audible;
        if audible {
            self.waiting_since = None;
        }
        let playback = self.playback.clear_serial();
        while let Some(segment) = self.playback.poll_drained_end(completed) {
            self.waiting_since = None;
            if self.playback_segment == Some(segment) {
                self.playback_segment = None;
            }
            self.queue.push_back(Outgoing::PlaybackAck {
                playback,
                turn: self.turn,
                segment,
            });
        }
        self.playback.pull_frame(now)
    }

    #[cfg(target_os = "espidf")]
    pub(crate) fn queued_uplink_len(&self) -> usize {
        self.queue.len()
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
        let written = self.playback.output_written(frame, accepted);
        #[cfg(target_os = "espidf")]
        if written && !std::mem::replace(&mut self.dma_written, true) {
            self.first_dma_pending = true;
        }
        written
    }

    #[cfg(target_os = "espidf")]
    pub(crate) fn first_dma_write(&mut self) -> bool {
        std::mem::take(&mut self.first_dma_pending)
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
