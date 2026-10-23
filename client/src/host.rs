//! This computer's microphone, speakers, and session socket.
//!
//! Device open failures stay here and surface when the process starts. Nothing
//! in this module cancels acoustic echo; wear headphones for the demo.

use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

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
    /// `audio_end` 已到、音频还没从设备里放完的应答编号。
    pending: VecDeque<u64>,
    /// 已放完、等上行确认的应答编号。
    ready: VecDeque<u64>,
    /// 最后一个样本预计放完的时刻；没有音频写过就是 None。
    audio_until: Option<Instant>,
    /// 最近一次输出回调发生的本地时刻。回调只在驱动要数据时发生，所以它晚于
    /// `audio_until` 才说明设备确实又走了一轮。
    last_callback_at: Option<Instant>,
    /// 最后一个样本之后已经用回调实测的积压重算过一次放完时刻。
    reanchored: bool,
    /// 扬声器流报过错：之后的播完确认都不可信，不再送。
    faulted: bool,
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
        let state = Arc::new(Mutex::new(PlaybackState {
            resampler: LinearResampler::new(protocol::SAMPLE_RATE_HZ, device_rate),
            pending: VecDeque::new(),
            ready: VecDeque::new(),
            audio_until: None,
            last_callback_at: None,
            reanchored: false,
            faulted: false,
        }));
        let stream = match format {
            SampleFormat::F32 => {
                build_output::<f32>(&device, &config, channels, device_rate, Arc::clone(&state))?
            }
            SampleFormat::I16 => {
                build_output::<i16>(&device, &config, channels, device_rate, Arc::clone(&state))?
            }
            SampleFormat::U16 => {
                build_output::<u16>(&device, &config, channels, device_rate, Arc::clone(&state))?
            }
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
        Ok(Self {
            state,
            announced: false,
        })
    }
}

impl crate::platform::Playback for HostPlayback {
    fn enqueue(&mut self, pcm: &[i16]) {
        if !self.announced {
            self.announced = true;
            tracing::info!("正在播放");
        }
        let mut state = self.state.lock().expect("playback");
        state.resampler.push(pcm.iter().copied().map(i16_to_unit));
    }

    fn clear(&mut self) {
        tracing::info!("清空播放");
        let mut state = self.state.lock().expect("playback");
        state.resampler.clear();
        // 打断作废这条应答的播完确认：没播完的，和已放完但还没上行的，都不再送。
        state.pending.clear();
        state.ready.clear();
        // 被取消的那次应答不再等设备放完, 免得它的时刻拖住下一条。
        state.audio_until = None;
        state.reanchored = false;
    }

    fn mark_end(&mut self, id: u64) {
        self.state.lock().expect("playback").pending.push_back(id);
    }

    fn poll_played(&mut self) -> Option<u64> {
        take_played(&mut self.state.lock().expect("playback"))
    }
}

/// 已经交给设备的音频放完、重采样队列也空了, 才轮到播完确认。
///
/// 放完的证据是时间加回调：最后一个样本之后的第一次回调会用驱动实测的积压重算
/// 放完时刻，之后再有回调越过它才算播完。回调只在驱动消费缓冲时发生，所以它证明
/// 设备确实又往前走了一轮；连续喂静音时队列不会归零，不能等它空。
/// shortcut: 只算到驱动/DMA 队列; 蓝牙或声卡后的额外缓冲看不到。
/// shortcut: 按整个重采样队列为空判定; 服务端在收到确认前不会送下一条应答的
/// PCM（新回合只能从停说开始，而停说在未确认时就是打断 + clear），所以队列
/// 排空等同于这条应答播完。若将来允许提前推送下一条应答，改成按应答计数。
fn take_played(state: &mut PlaybackState) -> Option<u64> {
    if state.faulted {
        // 扬声器流过错: 音频不一定真的放出来了, 宁可让服务端不提交这次应答。
        state.pending.clear();
        state.ready.clear();
        return None;
    }
    if !state.resampler.is_drained() {
        return None;
    }
    if let Some(until) = state.audio_until {
        // 还没用实测积压重算过, 或重算之后没有回调越过它: 都还不算播完。
        if !state.reanchored || state.last_callback_at.is_none_or(|at| at < until) {
            return None;
        }
    }
    state.ready.append(&mut state.pending);
    state.ready.pop_front()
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
                    Ok(Message::Text(text)) => {
                        protocol::parse_audio_end(&text).map(Inbound::AudioEnd)
                    }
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

fn build_output<T>(
    device: &cpal::Device,
    config: &StreamConfig,
    channels: usize,
    device_rate: u32,
    state: Arc<Mutex<PlaybackState>>,
) -> io::Result<cpal::Stream>
where
    T: cpal::SizedSample + FromSample<f32>,
{
    let state_for_errors = Arc::clone(&state);
    device
        .build_output_stream(
            config,
            move |data: &mut [T], info: &cpal::OutputCallbackInfo| {
                let mut state = state.lock().expect("playback");
                let now = Instant::now();
                // 每次回调都记下本地时刻, 包括纯静音的回调: 最后一个样本之后正是
                // 靠后续回调越过放完时刻来证明设备真的走到了那里。
                state.last_callback_at = Some(now);
                let frames = if channels == 0 {
                    0
                } else {
                    data.len() / channels
                };
                let mut emitted = 0usize;
                for frame in 0..frames {
                    let sample = match state.resampler.pop() {
                        Some(sample) => {
                            emitted += 1;
                            T::from_sample(sample)
                        }
                        None => T::from_sample(0.0),
                    };
                    for channel in 0..channels {
                        data[frame * channels + channel] = sample;
                    }
                }
                // playback − callback 是驱动队列里还有多少音频没放出去。它是当下
                // 的相对量, 不受触发时刻或欠载恢复影响。
                let stamp = info.timestamp();
                let queued = stamp
                    .playback
                    .duration_since(&stamp.callback)
                    .unwrap_or_default();
                if emitted > 0 {
                    // 刚写进音频: 最后一个样本的放完时刻 = 排队时长 + 本批时长。
                    let audible =
                        Duration::from_secs_f64(emitted as f64 / f64::from(device_rate.max(1)));
                    state.audio_until = Some(now + queued + audible);
                    state.reanchored = false;
                    return;
                }
                // 最后一个样本之后的第一次回调: 提交可能延迟过, 之前的推算作废,
                // 改用此刻驱动实测的积压重算一次, 之后要等回调越过它。
                if state.audio_until.is_some() && !state.reanchored {
                    state.audio_until = Some(now + queued);
                    state.reanchored = true;
                }
            },
            move |err| {
                tracing::error!(%err, "扬声器");
                // 流出错后已写入的音频不保证放出来, 之后的播完确认一律不发。
                state_for_errors.lock().expect("playback").faulted = true;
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

    fn state() -> PlaybackState {
        PlaybackState {
            resampler: LinearResampler::new(16_000, 16_000),
            pending: VecDeque::new(),
            ready: VecDeque::new(),
            audio_until: None,
            last_callback_at: None,
            reanchored: false,
            faulted: false,
        }
    }

    #[test]
    fn pending_end_waits_for_the_resampler_queue_to_empty() {
        let mut state = state();
        state.pending.push_back(3);
        state.resampler.push([0.5, 0.5]);
        assert_eq!(take_played(&mut state), None);
        state.resampler.clear();
        assert_eq!(take_played(&mut state), Some(3));
    }

    #[test]
    fn ack_waits_for_a_callback_after_the_reanchored_deadline() {
        let mut state = state();
        state.pending.push_back(5);
        let deadline = Instant::now() + Duration::from_millis(30);
        state.audio_until = Some(deadline);
        // 只有初算的截止时刻, 还没有静音回调按实测积压重算过: 不算播完.
        state.last_callback_at = Some(deadline + Duration::from_millis(5));
        assert_eq!(take_played(&mut state), None);
        // 重算之后仍没有回调越过新的截止时刻.
        state.reanchored = true;
        state.last_callback_at = Some(deadline - Duration::from_millis(1));
        assert_eq!(take_played(&mut state), None);
        state.last_callback_at = Some(deadline);
        assert_eq!(take_played(&mut state), Some(5));
    }

    #[test]
    fn zero_audio_end_needs_no_callback() {
        let mut state = state();
        // 一次回调都没发生过, 也没有任何音频: 零音频应答必须立刻确认.
        state.pending.push_back(2);
        assert_eq!(take_played(&mut state), Some(2));
    }

    #[test]
    fn output_fault_stops_playback_confirmation() {
        let mut state = state();
        state.pending.push_back(6);
        state.faulted = true;
        assert_eq!(take_played(&mut state), None, "扬声器出错后不得确认播完");
        assert_eq!(take_played(&mut state), None);
    }

    #[test]
    fn clear_drops_the_pending_end() {
        let mut playback = HostPlayback {
            state: Arc::new(Mutex::new(state())),
            announced: true,
        };
        let mut state = playback.state.lock().expect("playback");
        state.pending.push_back(4);
        state.ready.push_back(2);
        state.resampler.push([0.5]);
        drop(state);
        crate::platform::Playback::clear(&mut playback);
        assert_eq!(
            crate::platform::Playback::poll_played(&mut playback),
            None,
            "打断之后不得再确认播完"
        );
    }
}
