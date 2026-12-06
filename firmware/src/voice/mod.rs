//! 设备端语音会话。按键事件、单声道采集、播放进度和 WebSocket 回调通过同一把锁排序。

use std::collections::VecDeque;
use std::ops::Range;
use std::time::{Duration, Instant};

use protocol::voice::{
    DeviceEvent, DownlinkAudio, PlayoutCursor, TurnEpoch, TurnOrigin, TurnPhase, UplinkAudio,
    VoiceEvent,
};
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
const ERROR_DURATION: Duration = Duration::from_millis(2960);

enum Outgoing {
    Control(DeviceEvent),
    Audio {
        generation: u64,
        bytes: Vec<u8>,
    },
    PlaybackAck {
        playback: u64,
        epoch: TurnEpoch,
        segment: u64,
        played_samples: u64,
    },
}

impl Outgoing {
    fn is_current(&self, turn_generation: u64, playback_generation: u64) -> bool {
        match self {
            Self::Control(_) => true,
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
    pub epoch: u64,
    pub segment: Option<u64>,
    pub rx_dropped: u64,
    pub tx_underruns: u64,
}

pub(crate) enum UplinkKind {
    AcquireFloor,
    CommitFloor,
    CancelFloor,
    Audio,
    PlaybackAck,
}

pub(crate) struct SendMilestone {
    pub kind: UplinkKind,
    pub connection: Uuid,
    pub epoch: u64,
    pub segment: Option<u64>,
    pub rx_dropped: u64,
    pub tx_underruns: u64,
}

/// 连接身份隔离 WebSocket 回调。按键取得的纪元在对应终态前一直阻止主动播报。
/// 本地采集令牌独立递增，作废跨越按键、终态或重连的采集批次。
pub struct Session {
    connection: u64,
    correlation_id: Uuid,
    connecting: bool,
    linked: bool,
    last_user: Option<TurnEpoch>,
    last_proactive: Option<TurnEpoch>,
    turn: Option<TurnEpoch>,
    user_fence: Option<TurnEpoch>,
    button_held: bool,
    input_serial: u64,
    capturing: bool,
    turn_generation: u64,
    captured_audio: bool,
    queue: VecDeque<Outgoing>,
    rx_dropped: u64,
    playback: JitterBuffer,
    latest_segment: Option<u64>,
    receiving_segment: Option<u64>,
    playback_segment: Option<u64>,
    failed_playout: Option<PlayoutCursor>,
    segment_pcm_start: u64,
    first_pcm_reported: bool,
    #[cfg(target_os = "espidf")]
    dma_written: bool,
    #[cfg(target_os = "espidf")]
    first_dma_pending: bool,
    audible: bool,
    committed: bool,
    working: bool,
    error_since: Option<Instant>,
}

impl Session {
    pub fn new() -> Self {
        Self {
            connection: 0,
            correlation_id: Uuid::nil(),
            connecting: false,
            linked: false,
            last_user: None,
            last_proactive: None,
            turn: None,
            user_fence: None,
            button_held: false,
            input_serial: 0,
            capturing: false,
            turn_generation: 0,
            captured_audio: false,
            queue: VecDeque::new(),
            rx_dropped: 0,
            playback: JitterBuffer::new(),
            latest_segment: None,
            receiving_segment: None,
            playback_segment: None,
            failed_playout: None,
            segment_pcm_start: 0,
            first_pcm_reported: false,
            #[cfg(target_os = "espidf")]
            dma_written: false,
            #[cfg(target_os = "espidf")]
            first_dma_pending: false,
            audible: false,
            committed: false,
            working: false,
            error_since: None,
        }
    }

    pub fn begin_connection(&mut self, correlation_id: Uuid, mute: impl FnOnce() -> u64) -> u64 {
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

    pub fn disconnect(&mut self, connection: u64, mute: impl FnOnce() -> u64) -> bool {
        if !self.is_current(connection) {
            return false;
        }
        self.reset_link(mute);
        true
    }

    #[cfg(any(target_os = "espidf", test))]
    pub fn output_failed(&mut self, mute: impl FnOnce() -> u64) {
        if let Some(segment) = self.playback_segment {
            // Invalidate the incomplete segment. Keep the link so the server can
            // finish the turn with TurnFailed when the acknowledgment expires.
            self.fail_segment(segment, mute);
            self.error_since = Some(Instant::now());
            self.input_serial = self.input_serial.wrapping_add(1);
        } else {
            mute();
            self.clear_playback();
        }
    }

    fn reset_link(&mut self, mute: impl FnOnce() -> u64) {
        self.connection = self.connection.wrapping_add(1);
        self.correlation_id = Uuid::nil();
        self.linked = false;
        self.connecting = false;
        self.last_user = None;
        self.last_proactive = None;
        self.turn = None;
        self.user_fence = None;
        self.advance_turn();
        self.queue.clear();
        self.latest_segment = None;
        self.committed = false;
        self.working = false;
        self.error_since = None;
        mute();
        self.clear_playback();
    }

    /// On press, mute and snapshot the board's confirmed PCM before invalidating the old turn.
    pub fn button(&mut self, held: bool, mute: impl FnOnce() -> u64) -> bool {
        let pressed_at = Instant::now();
        if self.button_held == held {
            return false;
        }
        self.button_held = held;
        self.input_serial = self.input_serial.wrapping_add(1);
        if held {
            let previous_epoch = self.epoch_number();
            let completed_pcm = mute();
            let muted_after = pressed_at.elapsed();
            let interrupted = self.interrupted_playout(completed_pcm);
            let interrupted_segment = interrupted.map_or(0, |cursor| cursor.segment);
            let was_playing = self.audible || interrupted.is_some();
            self.advance_turn();
            self.clear_playback();
            self.committed = false;
            self.working = false;
            self.error_since = None;
            if self.linked {
                let next = match self.last_user {
                    Some(last) => last.next(),
                    None => Some(TurnEpoch::FIRST_USER),
                };
                if let Some(epoch) = next {
                    self.last_user = Some(epoch);
                    self.turn = Some(epoch);
                    self.user_fence = Some(epoch);
                    self.capturing = true;
                    self.queue
                        .push_back(Outgoing::Control(DeviceEvent::AcquireFloor {
                            epoch,
                            interrupted,
                        }));
                } else {
                    // A new connection starts a fresh epoch range. Playback is already muted.
                    self.reset_link(|| 0);
                }
            }
            let played_samples = interrupted.map(|cursor| cursor.played_samples);
            log::info!(
                "BOOT 按键稳定沿按下 connection={} epoch={} previous_epoch={} interrupted_segment={} played_samples={played_samples:?} input_serial={} replay={} mute_us={} mute_ms={}",
                self.correlation_id,
                self.epoch_number(),
                previous_epoch,
                interrupted_segment,
                self.input_serial,
                was_playing,
                muted_after.as_micros(),
                muted_after.as_millis()
            );
        } else {
            if self.capturing {
                let epoch = self.user_fence.expect("capture holds the user floor");
                self.capturing = false;
                self.committed = self.captured_audio;
                let event = if self.committed {
                    DeviceEvent::CommitFloor { epoch }
                } else {
                    DeviceEvent::CancelFloor { epoch }
                };
                self.queue.push_back(Outgoing::Control(event));
            }
            log::info!(
                "BOOT 按键稳定沿松开 connection={} epoch={} input_serial={} captured_audio={}",
                self.correlation_id,
                self.epoch_number(),
                self.input_serial,
                self.captured_audio
            );
        }
        true
    }

    fn advance_turn(&mut self) {
        self.failed_playout = None;
        self.turn_generation = self.turn_generation.wrapping_add(1);
        self.capturing = false;
        self.captured_audio = false;
    }

    /// 屏幕用状态序号立即应用按键边沿和话轮终态。
    pub fn presentation_serial(&self) -> u64 {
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
        let epoch = self.user_fence.expect("capture holds the user floor");
        for samples in mono.chunks(SAMPLES_PER_FRAME) {
            let bytes =
                UplinkAudio::encode_samples(epoch, samples).expect("captured PCM fits one batch");
            if self.queue.len() >= MAX_QUEUED_AUDIO {
                let oldest_audio = self
                    .queue
                    .iter()
                    .position(|item| matches!(item, Outgoing::Audio { .. }));
                if let Some(oldest) = oldest_audio {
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

    fn epoch_number(&self) -> u64 {
        self.turn.map_or(0, u64::from)
    }

    pub(crate) fn milestone(&self) -> Milestone {
        Milestone {
            connection: self.correlation_id,
            epoch: self.epoch_number(),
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
            let (frame, kind, epoch, segment) = match item {
                Outgoing::Control(event) => {
                    let (kind, epoch) = match event {
                        DeviceEvent::AcquireFloor { epoch, .. } => {
                            (UplinkKind::AcquireFloor, epoch)
                        }
                        DeviceEvent::CommitFloor { epoch } => (UplinkKind::CommitFloor, epoch),
                        DeviceEvent::CancelFloor { epoch } => (UplinkKind::CancelFloor, epoch),
                        DeviceEvent::PlaybackAck { .. } => {
                            unreachable!("ACK uses its own queue entry")
                        }
                    };
                    (
                        Uplink::Text(event.encode_text().expect("device event")),
                        kind,
                        u64::from(epoch),
                        None,
                    )
                }
                Outgoing::Audio { bytes, .. } => (
                    Uplink::Binary(bytes),
                    UplinkKind::Audio,
                    current.epoch,
                    None,
                ),
                Outgoing::PlaybackAck { epoch, segment, .. } => (
                    Uplink::Text(
                        DeviceEvent::PlaybackAck { epoch, segment }
                            .encode_text()
                            .expect("playback acknowledgment"),
                    ),
                    UplinkKind::PlaybackAck,
                    u64::from(epoch),
                    Some(segment),
                ),
            };
            return Some((
                frame,
                SendMilestone {
                    kind,
                    connection: current.connection,
                    epoch,
                    segment,
                    rx_dropped: current.rx_dropped,
                    tx_underruns: current.tx_underruns,
                },
            ));
        }
        None
    }

    fn interrupted_playout(&self, completed_pcm: u64) -> Option<PlayoutCursor> {
        if let Some(cursor) = self.failed_playout {
            return Some(cursor);
        }
        if let Some(segment) = self.playback_segment {
            return Some(self.playout_cursor(segment, completed_pcm));
        }
        // A drained segment can have a queued ACK that the press will invalidate.
        // An ACK already taken by the sole socket writer precedes AcquireFloor on the wire.
        self.queue.iter().rev().find_map(|item| match item {
            Outgoing::PlaybackAck {
                segment,
                played_samples,
                ..
            } => Some(PlayoutCursor {
                segment: *segment,
                played_samples: *played_samples,
            }),
            _ => None,
        })
    }

    fn playout_cursor(&self, segment: u64, completed_pcm: u64) -> PlayoutCursor {
        let played_samples = completed_pcm
            .saturating_sub(self.segment_pcm_start)
            .min(self.playback.received_samples() - self.segment_pcm_start);
        PlayoutCursor {
            segment,
            played_samples,
        }
    }

    /// 作废已静音的缓冲、在途的播放帧和待发送的 Playback acknowledgment。
    /// 保留最近的段号，使被清空的段不能继续接收音频或匹配段尾。
    fn clear_playback(&mut self) {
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
    fn fail_segment(&mut self, failed_segment: u64, mute: impl FnOnce() -> u64) {
        let completed_pcm = mute();
        // The server may still be waiting for this segment. Keep its evidence for barge-in.
        if self.failed_playout.is_none() {
            self.failed_playout = Some(self.playout_cursor(failed_segment, completed_pcm));
        }
        self.audible = false;
        self.playback.clear();
        self.receiving_segment = None;
        self.playback_segment = None;
        self.reset_playback_milestones();
        let next_playback = self.playback.clear_serial();
        for item in &mut self.queue {
            match item {
                Outgoing::PlaybackAck {
                    playback, segment, ..
                } if *segment < failed_segment => *playback = next_playback,
                _ => {}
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

    fn accepts_audio(&mut self, epoch: TurnEpoch) -> bool {
        match epoch.origin() {
            TurnOrigin::User => self.turn == Some(epoch) && self.committed,
            TurnOrigin::Proactive if self.user_fence.is_some() => {
                if self.last_proactive.is_none_or(|last| epoch > last) {
                    self.last_proactive = Some(epoch);
                }
                false
            }
            TurnOrigin::Proactive => self.turn == Some(epoch),
        }
    }

    fn accept_segment_audio(&mut self, epoch: TurnEpoch, segment: u64) -> bool {
        if !self.accepts_audio(epoch) {
            return false;
        }
        if let Some(receiving) = self.receiving_segment {
            return receiving == segment;
        }
        if self.playback_segment.is_some()
            || self.latest_segment.is_some_and(|latest| segment <= latest)
        {
            return false;
        }
        self.latest_segment = Some(segment);
        self.receiving_segment = Some(segment);
        self.playback_segment = Some(segment);
        self.segment_pcm_start = self.playback.received_samples();
        self.working = false;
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
        mute: impl FnOnce() -> u64,
    ) -> bool {
        if !self.linked || !self.is_current(connection) {
            return false;
        }
        match message {
            DownlinkMessage::Control(VoiceEvent::TurnStarted { epoch, origin })
                if epoch.origin() == origin =>
            {
                match origin {
                    TurnOrigin::User => return self.user_fence == Some(epoch),
                    TurnOrigin::Proactive => {
                        if self.last_proactive.is_some_and(|last| epoch <= last) {
                            return false;
                        }
                        // Remember a discarded proactive epoch even when the local press is
                        // still queued or a short press has already returned the face to Idle.
                        self.last_proactive = Some(epoch);
                        if self.user_fence.is_some() || self.turn.is_some() {
                            return false;
                        }
                        self.turn = Some(epoch);
                        log::info!(
                            "空闲播报开始 connection={} epoch={epoch}",
                            self.correlation_id
                        );
                    }
                }
            }
            DownlinkMessage::Control(VoiceEvent::TurnState {
                epoch,
                phase: TurnPhase::Working,
            }) if self.turn == Some(epoch)
                && (self.committed || epoch.origin() == TurnOrigin::Proactive) =>
            {
                self.working = true;
            }
            DownlinkMessage::Audio(DownlinkAudio {
                epoch,
                segment,
                samples,
            }) if self.accept_segment_audio(epoch, segment) => {
                if self.playback.enqueue(now, &samples) == EnqueueOutcome::Overflow {
                    log::warn!(
                        "播放音频超出抖动缓冲容量，整段失败 connection={} epoch={epoch} segment={segment}",
                        self.correlation_id
                    );
                    self.fail_segment(segment, mute);
                    return true;
                }
                if !std::mem::replace(&mut self.first_pcm_reported, true) {
                    log::info!(
                        "首个二进制 PCM 收到 connection={} epoch={epoch} segment={segment} samples={}",
                        self.correlation_id,
                        samples.len()
                    );
                }
            }
            DownlinkMessage::MalformedAudio {
                identity: Some((epoch, Some(segment))),
            } if self.accept_segment_audio(epoch, segment) => {
                log::warn!(
                    "PCM 格式错误，整段失败 connection={} epoch={epoch} segment={segment}",
                    self.correlation_id
                );
                self.fail_segment(segment, mute);
            }
            DownlinkMessage::MalformedAudio {
                identity: Some((epoch, None)),
            } if self.accepts_audio(epoch) => {
                // The current turn cannot safely acknowledge audio without a segment ID.
                self.reset_link(mute);
            }
            DownlinkMessage::Control(VoiceEvent::SegmentEnd { epoch, segment })
                if self.turn == Some(epoch) && self.receiving_segment == Some(segment) =>
            {
                self.playback.mark_end(segment);
                self.receiving_segment = None;
            }
            DownlinkMessage::Control(
                event @ (VoiceEvent::TurnEnded { epoch } | VoiceEvent::TurnFailed { epoch }),
            ) if self.turn == Some(epoch) => {
                self.turn = None;
                self.user_fence = None;
                self.advance_turn();
                mute();
                self.clear_playback();
                self.committed = false;
                self.working = false;
                self.error_since = matches!(event, VoiceEvent::TurnFailed { .. }).then_some(now);
                self.input_serial = self.input_serial.wrapping_add(1);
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
        let audible = audible && self.playback_segment.is_some();
        if !self.audible && audible {
            let milestone = self.milestone();
            log::info!(
                "功放已出声 connection={} epoch={} segment={}",
                milestone.connection,
                milestone.epoch,
                milestone.segment.unwrap_or(0)
            );
        }
        self.audible = audible;
        let playback = self.playback.clear_serial();
        while let Some(segment) = self.playback.poll_drained_end(completed) {
            if self.playback_segment == Some(segment) {
                self.playback_segment = None;
                self.audible = false;
                // A confirmed drain is a presentation transition, separate from underrun.
                self.input_serial = self.input_serial.wrapping_add(1);
            }
            self.queue.push_back(Outgoing::PlaybackAck {
                playback,
                epoch: self
                    .turn
                    .expect("drained segment belongs to an active turn"),
                segment,
                played_samples: self.playback.received_samples() - self.segment_pcm_start,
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
        } else if self.capturing {
            BusinessState::Listening
        } else if self.working {
            BusinessState::Working
        } else if self.committed {
            BusinessState::Thinking
        } else {
            BusinessState::Idle
        }
    }

    pub fn is_active(&self) -> bool {
        self.button_held || self.committed || self.working || self.audible
    }

    #[cfg(target_os = "espidf")]
    #[cfg(feature = "face-debug")]
    pub fn debug_facts(&self) -> (BusinessState, bool, bool, bool) {
        (
            self.status(),
            self.audible,
            self.capturing,
            self.is_active(),
        )
    }
}
