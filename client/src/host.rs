//! This computer's microphone, speakers, and session socket.
//!
//! Device open failures stay here and surface when the process starts. Nothing
//! in this module cancels acoustic echo; wear headphones for the demo.

use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use cpal::traits::{DeviceTrait, HostTrait, StreamTrait};
use cpal::{FromSample, Sample, SampleFormat, StreamConfig};
use futures::{SinkExt, StreamExt};
use tokio::sync::{Notify, mpsc};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use crate::platform::{self, Inbound};
use crate::resample::LinearResampler;

pub struct HostCapture {
    samples: Arc<Mutex<VecDeque<i16>>>,
    notify: Arc<Notify>,
    failed: Arc<Mutex<Option<String>>>,
    announced: bool,
}

pub struct HostPlayback {
    state: Arc<Mutex<PlaybackState>>,
    announced: bool,
}

struct PlaybackState {
    resampler: LinearResampler,
    pending: VecDeque<PlaybackEnd>,
    /// Deadline of the most recently submitted sample, in the driver's clock.
    last_sample_until: Option<(Duration, u64)>,
    last_callback_at: Option<Duration>,
    callbacks: u64,
    faulted: bool,
}

struct PlaybackEnd {
    id: u64,
    sample: u64,
    deadline: Option<(Duration, u64)>,
}

/// The output-driver boundary shared by CPAL and deterministic playback tests.
pub struct HostOutput {
    state: Arc<Mutex<PlaybackState>>,
    rate: u32,
}

enum Outbound {
    Pcm(Vec<u8>),
    Text(String),
}

pub struct HostSocket {
    outbound: mpsc::Sender<Outbound>,
    inbound: mpsc::UnboundedReceiver<Inbound>,
}

impl HostCapture {
    pub fn open() -> io::Result<Self> {
        let host = cpal::default_host();
        let device = host
            .default_input_device()
            .ok_or_else(|| io::Error::other("no microphone on this computer"))?;
        let supported = device
            .default_input_config()
            .map_err(|err| io::Error::other(format!("microphone: {err}")))?;
        let channels = supported.channels() as usize;
        let device_rate = supported.sample_rate().0;
        let format = supported.sample_format();
        let config: StreamConfig = supported.into();
        tracing::info!(device = %device_name(&device), rate = device_rate, "麦克风");
        let samples = Arc::new(Mutex::new(VecDeque::new()));
        let notify = Arc::new(Notify::new());
        let failed = Arc::new(Mutex::new(None));
        let stream = match format {
            SampleFormat::F32 => build_input::<f32>(
                &device,
                &config,
                channels,
                device_rate,
                Arc::clone(&samples),
                Arc::clone(&notify),
                Arc::clone(&failed),
            )?,
            SampleFormat::I16 => build_input::<i16>(
                &device,
                &config,
                channels,
                device_rate,
                Arc::clone(&samples),
                Arc::clone(&notify),
                Arc::clone(&failed),
            )?,
            SampleFormat::U16 => build_input::<u16>(
                &device,
                &config,
                channels,
                device_rate,
                Arc::clone(&samples),
                Arc::clone(&notify),
                Arc::clone(&failed),
            )?,
            other => {
                return Err(io::Error::other(format!(
                    "unsupported microphone sample format {other}"
                )));
            }
        };
        stream
            .play()
            .map_err(|err| io::Error::other(format!("microphone: {err}")))?;
        // The stream has to outlive this function. It is not moved across await points.
        std::mem::forget(stream);
        Ok(Self {
            samples,
            notify,
            failed,
            announced: false,
        })
    }
}

impl crate::platform::Capture for HostCapture {
    async fn next_frame(&mut self) -> io::Result<Option<Vec<i16>>> {
        loop {
            let notified = self.notify.notified();
            tokio::pin!(notified);
            if let Some(err) = self.failed.lock().expect("capture").clone() {
                return Err(io::Error::other(err));
            }
            if let Some(frame) = take_frame(&self.samples) {
                if !self.announced {
                    self.announced = true;
                    tracing::info!("正在采集");
                }
                return Ok(Some(frame));
            }
            notified.await;
        }
    }
}

impl HostPlayback {
    pub fn open() -> io::Result<Self> {
        let host = cpal::default_host();
        let device = host
            .default_output_device()
            .ok_or_else(|| io::Error::other("no speaker on this computer"))?;
        let supported = device
            .default_output_config()
            .map_err(|err| io::Error::other(format!("speaker: {err}")))?;
        let channels = supported.channels() as usize;
        let device_rate = supported.sample_rate().0;
        let format = supported.sample_format();
        let config: StreamConfig = supported.into();
        tracing::info!(
            device = %device_name(&device),
            rate = device_rate,
            "扬声器"
        );
        let (playback, output) = Self::with_output(device_rate);
        let stream = match format {
            SampleFormat::F32 => build_output::<f32>(&device, &config, channels, output)?,
            SampleFormat::I16 => build_output::<i16>(&device, &config, channels, output)?,
            SampleFormat::U16 => build_output::<u16>(&device, &config, channels, output)?,
            other => {
                return Err(io::Error::other(format!(
                    "unsupported speaker sample format {other}"
                )));
            }
        };
        stream
            .play()
            .map_err(|err| io::Error::other(format!("speaker: {err}")))?;
        std::mem::forget(stream);
        Ok(playback)
    }

    /// Construct playback with an explicit device-output boundary.
    pub fn with_output(device_rate: u32) -> (Self, HostOutput) {
        let state = Arc::new(Mutex::new(PlaybackState {
            resampler: LinearResampler::new(protocol::SAMPLE_RATE_HZ, device_rate),
            pending: VecDeque::new(),
            last_sample_until: None,
            last_callback_at: None,
            callbacks: 0,
            faulted: false,
        }));
        (
            Self {
                state: Arc::clone(&state),
                announced: false,
            },
            HostOutput {
                state,
                rate: device_rate.max(1),
            },
        )
    }
}

impl crate::platform::Playback for HostPlayback {
    fn enqueue(&mut self, pcm: &[i16]) {
        if !self.announced {
            self.announced = true;
            tracing::info!("正在播放");
        }
        let mut state = self.state.lock().expect("playback");
        if state.faulted {
            return;
        }
        state.resampler.push(pcm.iter().copied().map(i16_to_unit));
    }

    fn clear(&mut self) {
        tracing::info!("清空播放");
        let mut state = self.state.lock().expect("playback");
        state.resampler.clear();
        // Clear also revokes confirmations not yet handed to the socket.
        // Keep the hardware deadline: samples already submitted cannot be recalled.
        state.pending.clear();
    }

    fn mark_end(&mut self, id: u64) {
        let mut state = self.state.lock().expect("playback");
        if state.faulted {
            return;
        }
        let sample = state.resampler.mark_end();
        let deadline = if sample == state.resampler.emitted() {
            state.last_sample_until
        } else {
            None
        };
        state.pending.push_back(PlaybackEnd {
            id,
            sample,
            deadline,
        });
    }

    fn poll_played(&mut self) -> Option<u64> {
        let mut state = self.state.lock().expect("playback");
        if state.faulted {
            return None;
        }
        let end = state.pending.front()?;
        if end.sample > state.resampler.emitted()
            || end.deadline.is_some_and(|(deadline, submitted)| {
                state.callbacks <= submitted
                    || state.last_callback_at.is_none_or(|at| at < deadline)
            })
        {
            return None;
        }
        state.pending.pop_front().map(|end| end.id)
    }
}

impl HostOutput {
    /// Submit one device buffer using CPAL's callback and playback timestamps.
    /// A later callback must cross each sample endpoint before it can be acknowledged.
    /// shortcut: buffering beyond the driver's playback timestamp is not observable.
    pub fn render<T>(
        &mut self,
        data: &mut [T],
        channels: usize,
        callback: Duration,
        playback: Duration,
    ) where
        T: cpal::SizedSample + FromSample<f32>,
    {
        let mut state = self.state.lock().expect("playback");
        state.callbacks += 1;
        state.last_callback_at = Some(callback);
        if channels == 0 || state.faulted {
            data.fill(T::from_sample(0.0));
            return;
        }
        let before = state.resampler.emitted();
        for frame in data.chunks_mut(channels) {
            let sample = T::from_sample(state.resampler.pop().unwrap_or(0.0));
            frame.fill(sample);
        }
        let after = state.resampler.emitted();
        if after == before {
            return;
        }
        let rate = self.rate;
        let submitted = state.callbacks;
        let deadline = |samples: u64| {
            (
                playback
                    + Duration::from_nanos(
                        u64::try_from(
                            (u128::from(samples) * 1_000_000_000).div_ceil(u128::from(rate)),
                        )
                        .expect("device buffer duration"),
                    ),
                submitted,
            )
        };
        state.last_sample_until = Some(deadline(after - before));
        for end in &mut state.pending {
            if end.sample > before && end.sample <= after {
                end.deadline = Some(deadline(end.sample - before));
            }
        }
    }

    /// A driver failure invalidates every unreported endpoint for this stream.
    pub fn fault(&mut self) {
        let mut state = self.state.lock().expect("playback");
        state.faulted = true;
        state.pending.clear();
        state.resampler.clear();
    }
}

impl HostSocket {
    pub async fn connect(url: &str) -> io::Result<Self> {
        let (socket, _) = connect_async(url)
            .await
            .map_err(|err| io::Error::other(format!("session socket: {err}")))?;
        let (mut write, mut read) = socket.split();
        let (out_tx, mut out_rx) = mpsc::channel::<Outbound>(32);
        let (in_tx, in_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(item) = out_rx.recv().await {
                let message = match item {
                    Outbound::Pcm(frame) => Message::Binary(frame.into()),
                    Outbound::Text(text) => Message::Text(text.into()),
                };
                if write.send(message).await.is_err() {
                    break;
                }
            }
        });
        tokio::spawn(async move {
            while let Some(message) = read.next().await {
                let inbound = match message {
                    Ok(Message::Binary(payload)) => {
                        platform::decode_pcm(&payload).map(Inbound::Pcm)
                    }
                    Ok(Message::Text(text)) if text.trim() == protocol::clear_text() => {
                        Some(Inbound::Clear)
                    }
                    Ok(Message::Text(text)) => protocol::parse_segment_end(&text)
                        .map(Inbound::SegmentEnd)
                        .or_else(|| protocol::parse_audio_end(&text).map(Inbound::AudioEnd)),
                    Ok(Message::Close(_)) | Err(_) => break,
                    Ok(_) => None,
                };
                if let Some(inbound) = inbound
                    && in_tx.send(inbound).is_err()
                {
                    break;
                }
            }
        });
        Ok(Self {
            outbound: out_tx,
            inbound: in_rx,
        })
    }
}

impl crate::platform::Socket for HostSocket {
    async fn send_pcm(&mut self, pcm: &[i16]) -> io::Result<()> {
        self.outbound
            .send(Outbound::Pcm(platform::encode_pcm(pcm)))
            .await
            .map_err(|_| io::Error::other("session socket closed"))
    }

    async fn send_played(&mut self, id: u64) -> io::Result<()> {
        self.outbound
            .send(Outbound::Text(protocol::played_text(id)))
            .await
            .map_err(|_| io::Error::other("session socket closed"))
    }

    async fn recv(&mut self) -> io::Result<Inbound> {
        Ok(self.inbound.recv().await.unwrap_or(Inbound::Closed))
    }
}

fn device_name(device: &cpal::Device) -> String {
    device.name().unwrap_or_else(|_| "default".to_string())
}

fn take_frame(samples: &Mutex<VecDeque<i16>>) -> Option<Vec<i16>> {
    let mut queue = samples.lock().expect("capture");
    if queue.len() < protocol::SAMPLES_PER_FRAME {
        return None;
    }
    Some(queue.drain(..protocol::SAMPLES_PER_FRAME).collect())
}

fn build_input<T>(
    device: &cpal::Device,
    config: &StreamConfig,
    channels: usize,
    device_rate: u32,
    samples: Arc<Mutex<VecDeque<i16>>>,
    notify: Arc<Notify>,
    failed: Arc<Mutex<Option<String>>>,
) -> io::Result<cpal::Stream>
where
    T: cpal::SizedSample,
    f32: FromSample<T>,
{
    let mut resampler = LinearResampler::new(device_rate, protocol::SAMPLE_RATE_HZ);
    let error = {
        let failed = Arc::clone(&failed);
        let notify = Arc::clone(&notify);
        move |err: cpal::StreamError| {
            *failed.lock().expect("capture") = Some(err.to_string());
            notify.notify_waiters();
        }
    };
    device
        .build_input_stream(
            config,
            move |data: &[T], _| {
                let mono = downmix(data, channels);
                resampler.push(mono);
                let pcm: Vec<i16> = resampler.drain().into_iter().map(unit_to_i16).collect();
                if pcm.is_empty() {
                    return;
                }
                samples.lock().expect("capture").extend(pcm);
                notify.notify_one();
            },
            error,
            None,
        )
        .map_err(|err| io::Error::other(format!("microphone: {err}")))
}

#[derive(Default)]
struct OutputClock {
    callbacks: u64,
    elapsed: Duration,
}

impl OutputClock {
    fn advance(&mut self, step: Option<Duration>, delay: Duration) -> Option<(Duration, Duration)> {
        self.callbacks += 1;
        match step {
            Some(step) => self.elapsed = self.elapsed.checked_add(step)?,
            // ALSA changes from a pre-start absolute clock to its running clock on callback two.
            // Pause elapsed time across that reset so submitted samples keep their deadlines.
            None if self.callbacks <= 2 => {}
            None => return None,
        }
        Some((self.elapsed, self.elapsed.checked_add(delay)?))
    }
}

fn build_output<T>(
    device: &cpal::Device,
    config: &StreamConfig,
    channels: usize,
    mut output: HostOutput,
) -> io::Result<cpal::Stream>
where
    T: cpal::SizedSample + FromSample<f32>,
{
    let mut errors = HostOutput {
        state: Arc::clone(&output.state),
        rate: output.rate,
    };
    let mut previous = None;
    let mut clock = OutputClock::default();
    device
        .build_output_stream(
            config,
            move |data: &mut [T], info: &cpal::OutputCallbackInfo| {
                let stamp = info.timestamp();
                let step = previous.and_then(|previous| stamp.callback.duration_since(&previous));
                previous = Some(stamp.callback);
                let normalized = stamp
                    .playback
                    .duration_since(&stamp.callback)
                    .and_then(|delay| clock.advance(step, delay));
                match normalized {
                    Some((callback, playback)) => {
                        output.render(data, channels, callback, playback);
                    }
                    _ => {
                        output.fault();
                        data.fill(T::from_sample(0.0));
                    }
                }
            },
            move |err| {
                tracing::error!(%err, "扬声器");
                errors.fault();
            },
            None,
        )
        .map_err(|err| io::Error::other(format!("speaker: {err}")))
}

fn downmix<T>(data: &[T], channels: usize) -> Vec<f32>
where
    T: Sample + Copy,
    f32: FromSample<T>,
{
    if channels <= 1 {
        return data.iter().copied().map(f32::from_sample).collect();
    }
    data.chunks(channels)
        .map(|frame| {
            let sum: f32 = frame.iter().copied().map(f32::from_sample).sum();
            sum / channels as f32
        })
        .collect()
}

fn unit_to_i16(sample: f32) -> i16 {
    (sample * f32::from(i16::MAX))
        .round()
        .clamp(f32::from(i16::MIN), f32::from(i16::MAX)) as i16
}

fn i16_to_unit(sample: i16) -> f32 {
    f32::from(sample) / f32::from(i16::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::platform::Playback;

    #[test]
    fn first_segment_plays_while_later_audio_is_still_queued() {
        let (mut playback, mut output) = HostPlayback::with_output(16_000);
        playback.enqueue(&[100; 160]);
        playback.mark_end(1);
        playback.enqueue(&[200; 640]);
        playback.mark_end(2);
        let mut samples = [0.0f32; 160];
        output.render(&mut samples, 1, Duration::ZERO, Duration::from_millis(20));
        assert_eq!(playback.poll_played(), None);
        output.render(
            &mut samples,
            1,
            Duration::from_millis(29),
            Duration::from_millis(49),
        );
        assert_eq!(
            playback.poll_played(),
            None,
            "driver deadline has not passed"
        );
        output.render(
            &mut samples,
            1,
            Duration::from_millis(30),
            Duration::from_millis(50),
        );
        assert_eq!(playback.poll_played(), Some(1));
        assert_eq!(
            playback.poll_played(),
            None,
            "later segment is still queued"
        );
    }

    #[test]
    fn resampling_preserves_segment_endpoints_with_later_audio_queued() {
        for rate in [8_000, 44_100, 48_000] {
            let (mut playback, mut output) = HostPlayback::with_output(rate);
            playback.enqueue(&[100; 160]);
            playback.mark_end(1);
            playback.enqueue(&[200; 800]);
            playback.mark_end(2);
            let mut samples = vec![0.0f32; (rate / 100) as usize];
            output.render(&mut samples, 1, Duration::ZERO, Duration::from_millis(20));
            assert!(samples.iter().all(|sample| *sample > 0.0));
            assert_eq!(playback.poll_played(), None);
            output.render(
                &mut samples,
                1,
                Duration::from_millis(29),
                Duration::from_millis(49),
            );
            assert_eq!(playback.poll_played(), None);
            output.render(
                &mut samples,
                1,
                Duration::from_millis(30),
                Duration::from_millis(50),
            );
            assert_eq!(playback.poll_played(), Some(1), "output rate {rate}");
            assert_eq!(playback.poll_played(), None);
        }
    }

    #[test]
    fn late_end_marker_flushes_a_resampled_tail_after_underrun() {
        let (mut playback, mut output) = HostPlayback::with_output(48_000);
        playback.enqueue(&[100]);
        let mut samples = [1.0f32; 48];
        output.render(&mut samples, 1, Duration::ZERO, Duration::from_millis(10));
        assert!(samples.iter().all(|sample| *sample == 0.0));
        playback.mark_end(7);
        assert_eq!(playback.poll_played(), None);
        output.render(
            &mut samples,
            1,
            Duration::from_millis(1),
            Duration::from_millis(11),
        );
        assert!(samples[..3].iter().all(|sample| *sample > 0.0));
        assert!(samples[3..].iter().all(|sample| *sample == 0.0));
        assert_eq!(playback.poll_played(), None);
        output.render(
            &mut samples,
            1,
            Duration::from_millis(12),
            Duration::from_millis(22),
        );
        assert_eq!(playback.poll_played(), Some(7));
    }

    #[test]
    fn end_after_audio_submission_still_waits_for_the_device() {
        let (mut playback, mut output) = HostPlayback::with_output(16_000);
        playback.enqueue(&[100; 160]);
        let mut samples = [0.0f32; 160];
        output.render(&mut samples, 1, Duration::ZERO, Duration::from_millis(20));
        playback.mark_end(3);
        playback.mark_end(4);
        assert_eq!(playback.poll_played(), None);
        output.render(
            &mut samples,
            1,
            Duration::from_millis(29),
            Duration::from_millis(49),
        );
        assert_eq!(playback.poll_played(), None);
        output.render(
            &mut samples,
            1,
            Duration::from_millis(30),
            Duration::from_millis(50),
        );
        assert_eq!(playback.poll_played(), Some(3));
        assert_eq!(playback.poll_played(), Some(4));
        assert_eq!(playback.poll_played(), None);
    }

    #[test]
    fn clear_and_fault_revoke_unreported_endpoints() {
        for fault in [false, true] {
            let (mut playback, mut output) = HostPlayback::with_output(16_000);
            playback.enqueue(&[100; 160]);
            playback.mark_end(1);
            playback.enqueue(&[200; 160]);
            playback.mark_end(2);
            let mut samples = [0.0f32; 160];
            output.render(&mut samples, 1, Duration::ZERO, Duration::from_millis(20));
            output.render(
                &mut samples,
                1,
                Duration::from_millis(30),
                Duration::from_millis(50),
            );
            if fault {
                output.fault();
            } else {
                playback.clear();
            }
            output.render(
                &mut samples,
                1,
                Duration::from_millis(100),
                Duration::from_millis(120),
            );
            assert_eq!(playback.poll_played(), None);
            playback.mark_end(3);
            assert_eq!(playback.poll_played(), if fault { None } else { Some(3) });
        }
    }

    #[test]
    fn zero_audio_needs_no_callback_but_clear_keeps_submitted_audio_barrier() {
        let (mut playback, mut output) = HostPlayback::with_output(16_000);
        playback.mark_end(1);
        assert_eq!(playback.poll_played(), Some(1));
        playback.enqueue(&[100; 160]);
        let mut samples = [0.0f32; 160];
        output.render(&mut samples, 1, Duration::ZERO, Duration::from_millis(20));
        playback.clear();
        playback.mark_end(2);
        assert_eq!(playback.poll_played(), None);
        output.render(
            &mut samples,
            1,
            Duration::from_millis(30),
            Duration::from_millis(50),
        );
        assert_eq!(playback.poll_played(), Some(2));
    }

    #[test]
    fn an_endpoint_marked_after_the_device_passed_it_is_ready_immediately() {
        let (mut playback, mut output) = HostPlayback::with_output(16_000);
        playback.enqueue(&[100; 160]);
        let mut samples = [0.0f32; 160];
        output.render(&mut samples, 1, Duration::ZERO, Duration::from_millis(20));
        output.render(
            &mut samples,
            1,
            Duration::from_millis(30),
            Duration::from_millis(50),
        );
        playback.mark_end(8);
        assert_eq!(playback.poll_played(), Some(8));
    }
    #[test]
    fn alsa_startup_clock_reset_preserves_playback_deadlines() {
        let (mut playback, mut output) = HostPlayback::with_output(16_000);
        let mut clock = OutputClock::default();
        playback.enqueue(&[100; 160]);
        playback.mark_end(1);
        playback.enqueue(&[200; 640]);
        playback.mark_end(2);
        let mut samples = [0.0f32; 160];
        // ALSA reports an absolute pre-start timestamp, then resets to stream-relative time.
        for (step, expected) in [
            (None, None),
            (None, None),
            (Some(Duration::from_millis(29)), None),
            (Some(Duration::from_millis(1)), Some(1)),
        ] {
            let (callback, deadline) = clock.advance(step, Duration::from_millis(20)).unwrap();
            output.render(&mut samples, 1, callback, deadline);
            assert_eq!(playback.poll_played(), expected);
        }
        assert_eq!(playback.poll_played(), None, "later audio remains queued");
        assert!(
            clock.advance(None, Duration::ZERO).is_none(),
            "later clock resets cannot prove output"
        );
        output.fault();
        assert_eq!(playback.poll_played(), None);
    }
}
