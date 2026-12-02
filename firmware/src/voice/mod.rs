//! Device side of the Voice Server connection. GPIO, microphone, DMA and
//! WebSocket callbacks use the same session lock to order local events.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

use protocol::voice::{DeviceEvent, DownlinkAudio, VoiceEvent};
use protocol::{BusinessState, SAMPLES_PER_FRAME};

use crate::audio::JitterBuffer;

mod text;
pub use text::{DownlinkMessage, MessageReassembly};

#[cfg(test)]
mod tests;

const MAX_QUEUED_AUDIO: usize = 25;
const THINKING_TIMEOUT: Duration = Duration::from_secs(15);
const ERROR_DURATION: Duration = Duration::from_millis(2960);

pub const MIC_CHANNELS: usize = 4;
const MIC_SLOT: usize = 1;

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

pub struct PlaybackFrame {
    generation: u64,
    stream_start: u64,
    pub samples: Vec<i16>,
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
            capture: None,
            capture_generation: 0,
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

    /// The reader takes the token before entering the driver. A block crossing
    /// a release, press or connection change cannot join a different recording.
    pub fn microphone_read(&mut self, token: u64, interleaved: &[i16]) {
        if self.capture != Some(token) || interleaved.len() < MIC_CHANNELS {
            return;
        }
        for batch in interleaved.chunks(SAMPLES_PER_FRAME * MIC_CHANNELS) {
            let (samples, _) = batch.as_chunks::<MIC_CHANNELS>();
            if samples.is_empty() {
                break;
            }
            let mut bytes = Vec::with_capacity(samples.len() * 2);
            for slots in samples {
                bytes.extend_from_slice(&slots[MIC_SLOT].to_le_bytes());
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
        self.endpoints.clear();
        self.queue
            .retain(|item| !matches!(item, Outgoing::Event(DeviceEvent::PlaybackAck { .. })));
    }

    pub fn receive(&mut self, connection: u64, message: DownlinkMessage, mute: impl FnOnce()) {
        if !self.linked || !self.is_current(connection) {
            return;
        }
        if matches!(message, DownlinkMessage::Control(VoiceEvent::Recording)) {
            self.awaiting_recording = self.awaiting_recording.saturating_sub(1);
            return;
        }
        // An earlier turn's frames may already be in the socket when we press.
        // Recording echoes each ButtonDown in wire order, even for rapid taps.
        if self.awaiting_recording != 0 {
            return;
        }
        match message {
            DownlinkMessage::Audio(DownlinkAudio { segment, samples }) if !self.button_held => {
                if self.latest_segment.is_none_or(|latest| segment > latest) {
                    if self.receiving_segment.is_some() {
                        return;
                    }
                    self.latest_segment = Some(segment);
                    self.receiving_segment = Some(segment);
                }
                if self.receiving_segment == Some(segment) {
                    self.playback.enqueue(&samples);
                }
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
            _ => {}
        }
    }

    pub fn playback_frame(&mut self) -> PlaybackFrame {
        PlaybackFrame {
            generation: self.playback.clear_serial(),
            stream_start: self.playback.output_samples(),
            samples: self.playback.pull_frame(SAMPLES_PER_FRAME),
        }
    }

    /// Returns false for a frame taken before a clear. An unsuccessful current
    /// write is handled by closing the connection, since its PCM cannot be ACKed.
    pub fn frame_is_current(&self, frame: &PlaybackFrame) -> bool {
        self.playback.clear_serial() == frame.generation
    }

    pub fn output_progress(
        &mut self,
        frame: &PlaybackFrame,
        start: u64,
        drained: u64,
        audible: bool,
    ) {
        if !self.frame_is_current(frame) {
            return;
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
        while self
            .endpoints
            .front()
            .is_some_and(|&(_, end)| end <= drained)
        {
            let (segment, _) = self.endpoints.pop_front().expect("drained segment");
            self.waiting_since = None;
            self.queue
                .push_back(Outgoing::Event(DeviceEvent::PlaybackAck { segment }));
        }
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
