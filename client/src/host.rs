//! This computer's microphone, speakers, and session socket.
//!
//! Device open failures stay here and surface when the process starts. Nothing
//! in this module cancels acoustic echo; wear headphones for the demo.

use std::collections::VecDeque;
use std::io;
use std::sync::{Arc, Mutex};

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
}

pub struct HostSocket {
    outbound: mpsc::Sender<Vec<u8>>,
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
        }));
        let stream = match format {
            SampleFormat::F32 => {
                build_output::<f32>(&device, &config, channels, Arc::clone(&state))?
            }
            SampleFormat::I16 => {
                build_output::<i16>(&device, &config, channels, Arc::clone(&state))?
            }
            SampleFormat::U16 => {
                build_output::<u16>(&device, &config, channels, Arc::clone(&state))?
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
        self.state.lock().expect("playback").resampler.clear();
    }
}

impl HostSocket {
    pub async fn connect(url: &str) -> io::Result<Self> {
        let (socket, _) = connect_async(url)
            .await
            .map_err(|err| io::Error::other(format!("session socket: {err}")))?;
        let (mut write, mut read) = socket.split();
        let (out_tx, mut out_rx) = mpsc::channel::<Vec<u8>>(32);
        let (in_tx, in_rx) = mpsc::unbounded_channel();
        tokio::spawn(async move {
            while let Some(frame) = out_rx.recv().await {
                if write.send(Message::Binary(frame.into())).await.is_err() {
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
            .send(platform::encode_pcm(pcm))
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
    state: Arc<Mutex<PlaybackState>>,
) -> io::Result<cpal::Stream>
where
    T: cpal::SizedSample + FromSample<f32>,
{
    device
        .build_output_stream(
            config,
            move |data: &mut [T], _| {
                let mut state = state.lock().expect("playback");
                let frames = if channels == 0 {
                    0
                } else {
                    data.len() / channels
                };
                for frame in 0..frames {
                    let sample = state
                        .resampler
                        .pop()
                        .map(T::from_sample)
                        .unwrap_or_else(|| T::from_sample(0.0));
                    for channel in 0..channels {
                        data[frame * channels + channel] = sample;
                    }
                }
            },
            |err| tracing::error!(%err, "扬声器"),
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
