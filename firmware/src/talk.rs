//! ESP32-S3 adapters for the push-to-talk session.

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::voice::Device;
use crate::wake::NOTIFY;
use crate::{screen, settings, wifi};

mod capture;
mod socket;
use capture::{select_mic_slot, CAPTURE_SAMPLES, MIC_CHANNELS};
use socket::{new_connection_id, Socket};

const BUTTON_POLL: Duration = Duration::from_millis(5);
const BUTTON_DEBOUNCE: Duration = Duration::from_millis(10);
const RECONNECT_DELAY: Duration = Duration::from_secs(1);

#[repr(C)]
#[derive(Default)]
struct AcceptedAudioRange {
    start: u64,
    end: u64,
}

unsafe extern "C" {
    fn ursa_audio_start(rate: i32, volume: i32) -> i32;
    fn ursa_audio_read(data: *mut u8, len: i32) -> i32;
    fn ursa_audio_write_generation(
        samples: *const i16,
        count: i32,
        valid_pcm: i32,
        generation: u64,
        accepted: *mut AcceptedAudioRange,
    ) -> i32;
    fn ursa_audio_generation() -> u64;
    fn ursa_audio_output_position() -> u64;
    fn ursa_audio_output_active() -> bool;
    fn ursa_audio_wait_event(timeout_ms: u32) -> i32;
    fn ursa_audio_notify_playback();
    fn ursa_audio_clear() -> u64;
    fn ursa_button_init() -> i32;
    fn ursa_button_pressed() -> i32;
}

pub fn start(device: &Arc<Device>) {
    let button_ready = unsafe { ursa_button_init() } == 0;
    if !button_ready {
        log::error!("BOOT 按键初始化失败");
    }
    let volume = settings::volume();
    let started = unsafe { ursa_audio_start(protocol::SAMPLE_RATE_HZ as i32, volume) };
    if started != 0 {
        log::error!("音频没有打开 {started}");
    } else {
        settings::note_audio_ready();
        log::info!("麦克风和喇叭已打开，音量 {volume}");
    }

    // Keep the application threads' stacks out of internal DMA-capable RAM.
    unsafe {
        let mut cfg = esp_idf_svc::sys::esp_pthread_get_default_config();
        cfg.stack_alloc_caps =
            esp_idf_svc::sys::MALLOC_CAP_SPIRAM | esp_idf_svc::sys::MALLOC_CAP_8BIT;
        if esp_idf_svc::sys::esp_pthread_set_cfg(&cfg) != esp_idf_svc::sys::ESP_OK {
            log::warn!("线程栈没有改到 PSRAM");
        }
    }
    if started == 0 {
        spawn("talk-playback", 16_384, device, playback);
        if button_ready {
            spawn("talk-capture", 12_288, device, capture);
            spawn("talk-button", 8_192, device, button);
        }
    }
    spawn("talk-link", 12_288, device, link);
}

fn spawn(name: &str, stack: usize, device: &Arc<Device>, run: fn(Arc<Device>)) {
    let device = Arc::clone(device);
    if let Err(error) = std::thread::Builder::new()
        .name(name.into())
        .stack_size(stack)
        .spawn(move || run(device))
    {
        log::error!("{name} 线程没有起来 {error}");
    }
}

pub(crate) fn mute() {
    let _ = mute_and_latch_pcm();
}

fn mute_and_latch_pcm() -> u64 {
    // SAFETY: The board owns output state and serializes this snapshot with DMA callbacks.
    unsafe { ursa_audio_clear() }
}

fn notify_playback() {
    // SAFETY: WebSocket 回调运行在任务上下文。板级在通知设施未初始化时忽略唤醒。
    unsafe { ursa_audio_notify_playback() };
}

fn button(device: Arc<Device>) {
    let mut raw_held = false;
    let mut held = false;
    let mut changed_at = Instant::now();
    loop {
        let raw = unsafe { ursa_button_pressed() } != 0;
        if raw != raw_held {
            raw_held = raw;
            changed_at = Instant::now();
        } else if raw != held && changed_at.elapsed() >= BUTTON_DEBOUNCE {
            held = raw;
            device.update(|session, _| session.button(held, mute_and_latch_pcm));
            screen::note_activity();
        }
        std::thread::sleep(BUTTON_POLL);
    }
}

fn capture(device: Arc<Device>) {
    let mut pcm = [0i16; CAPTURE_SAMPLES * MIC_CHANNELS];
    loop {
        let token = device.with_session(|session| session.capture_token());
        // 持续排空 RX。按键按下时功放已静音，只需提取物理麦克风的槽位。
        let read =
            unsafe { ursa_audio_read(pcm.as_mut_ptr().cast(), std::mem::size_of_val(&pcm) as i32) };
        if read != 0 {
            log::error!("麦克风读取失败 {read}");
            std::thread::sleep(Duration::from_millis(20));
        } else if let Some(token) = token {
            let mono = select_mic_slot(&mut pcm);
            device.update(|session, _| session.push_capture(token, mono));
        }
    }
}

fn playback(device: Arc<Device>) {
    loop {
        let step = device.with_session(|session| {
            // SAFETY: 音频已初始化。会话锁保证复查硬件进度期间不会清空播放代数。
            let (completed, audible) =
                unsafe { (ursa_audio_output_position(), ursa_audio_output_active()) };
            let queued_before = session.queued_uplink_len();
            let frame = session.playback_frame(Instant::now(), completed, audible);
            if session.queued_uplink_len() > queued_before {
                NOTIFY.notify();
            }
            match frame {
                Some(frame) => {
                    // SAFETY: 音频已初始化，取帧与读取板级代数由会话锁一起保护。
                    let generation = unsafe { ursa_audio_generation() };
                    Ok((frame, generation))
                }
                None => Err(session.playback_deadline()),
            }
        });
        let (frame, generation) = match step {
            Ok(ready) => ready,
            Err(deadline) => {
                wait_for_playback(deadline);
                continue;
            }
        };

        let samples = frame.samples();
        let sample_count = samples.len();
        let mut accepted = AcceptedAudioRange::default();
        // SAFETY: PCM 和区间结构在同步调用期间有效。板级在代数变化时取消等待。
        let written = unsafe {
            ursa_audio_write_generation(
                samples.as_ptr(),
                sample_count as i32,
                frame.pcm_samples() as i32,
                generation,
                &mut accepted,
            )
        };
        let failed = device.update(|session, mute| {
            if !session.frame_is_current(&frame) {
                return false;
            }
            if written != 0 || !session.output_written(frame, accepted.start..accepted.end) {
                session.output_failed(mute);
                return true;
            }
            if session.first_dma_write() {
                let milestone = session.milestone();
                log::info!(
                    "首个有效 DMA 写入 connection={} epoch={} segment={} samples={} output_end={}",
                    milestone.connection,
                    milestone.epoch,
                    milestone.segment.unwrap_or(0),
                    sample_count,
                    accepted.end
                );
            }
            false
        });
        if failed {
            log::error!(
                "喇叭写入失败 {written}，硬件写入区间 [{}, {})",
                accepted.start,
                accepted.end
            );
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}

fn wait_for_playback(deadline: Option<Instant>) {
    let timeout_ms = deadline.map_or(u32::MAX, |deadline| {
        let remaining = deadline.saturating_duration_since(Instant::now());
        u32::try_from(remaining.as_nanos().div_ceil(1_000_000)).unwrap_or(u32::MAX - 1)
    });
    // SAFETY: 只有音频初始化成功后启动的播放任务会等待。信号量保留休眠前到达的通知。
    unsafe { ursa_audio_wait_event(timeout_ms) };
}

fn link(device: Arc<Device>) {
    let mut retry_at = Instant::now();
    loop {
        // 先读版本再检查 Wi-Fi 和地址。发布者在同一把会话锁下更新快照并通知。
        let (seen, url) = device.with_session(|_| {
            let seen = NOTIFY.version();
            let url = wifi::station_ready()
                .then(settings::server_url_snapshot)
                .flatten();
            (seen, url)
        });
        let delay = retry_at.saturating_duration_since(Instant::now());
        let Some(url) = url.filter(|_| delay.is_zero()) else {
            let timeout = if delay.is_zero() {
                Device::IDLE_WAIT
            } else {
                delay
            };
            NOTIFY.wait(seen, timeout);
            continue;
        };

        let correlation_id = new_connection_id();
        let connection = device.begin_connection(correlation_id);
        let started = Instant::now();
        log::info!("连接 {url} connection={correlation_id}");
        match Socket::connect(&url, Arc::clone(&device), connection, correlation_id) {
            Ok(mut socket) => {
                device.run_link(
                    connection,
                    started,
                    || {
                        wifi::station_ready()
                            && settings::server_url_snapshot().as_deref() == Some(url.as_ref())
                    },
                    |frame| socket.send(frame),
                );
                device.update(|session, mute| session.disconnect(connection, mute));
            }
            Err(error) => {
                device.update(|session, mute| session.disconnect(connection, mute));
                log::error!("连接失败 connection={correlation_id} {error}");
            }
        }
        retry_at = Instant::now() + RECONNECT_DELAY;
    }
}
