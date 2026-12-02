//! ESP32-S3 adapters for the push-to-talk session.

use std::sync::Mutex;
use std::time::{Duration, Instant};

use protocol::BusinessState;

use crate::voice::Session;
use crate::{screen, settings, wifi};

mod capture;
mod socket;
use capture::{select_mic_slot, CAPTURE_SAMPLES, MIC_CHANNELS};
use socket::Socket;

static SESSION: Mutex<Session> = Mutex::new(Session::new());
const BUTTON_POLL: Duration = Duration::from_millis(5);
const BUTTON_DEBOUNCE: Duration = Duration::from_millis(10);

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
        generation: u64,
        accepted: *mut AcceptedAudioRange,
    ) -> i32;
    fn ursa_audio_generation() -> u64;
    fn ursa_audio_output_position() -> u64;
    fn ursa_audio_output_active() -> bool;
    fn ursa_audio_clear();
    fn ursa_button_init() -> i32;
    fn ursa_button_pressed() -> i32;
}

pub fn start() {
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
        spawn("talk-playback", 16_384, playback);
        if button_ready {
            spawn("talk-capture", 12_288, capture);
            spawn("talk-button", 8_192, button);
        }
    }
    spawn("talk-link", 12_288, link);
}

fn spawn(name: &str, stack: usize, run: fn()) {
    if let Err(error) = std::thread::Builder::new()
        .name(name.into())
        .stack_size(stack)
        .spawn(run)
    {
        log::error!("{name} 线程没有起来 {error}");
    }
}

pub fn status() -> BusinessState {
    SESSION.lock().expect("voice session").status()
}

pub fn is_active() -> bool {
    SESSION.lock().expect("voice session").is_active()
}

#[cfg(feature = "face-debug")]
pub fn debug_facts() -> (BusinessState, bool, bool, bool) {
    SESSION.lock().expect("voice session").debug_facts()
}

fn mute() {
    unsafe { ursa_audio_clear() };
}

fn button() {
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
            SESSION.lock().expect("voice session").button(held, mute);
            screen::note_activity();
            log::info!("BOOT 按键{}", if raw { "按下" } else { "松开" });
        }
        std::thread::sleep(BUTTON_POLL);
    }
}

fn capture() {
    let mut pcm = [0i16; CAPTURE_SAMPLES * MIC_CHANNELS];
    loop {
        let token = SESSION.lock().expect("voice session").capture_token();
        // 持续排空 RX。按键按下时功放已静音，只需提取物理麦克风的槽位。
        let read =
            unsafe { ursa_audio_read(pcm.as_mut_ptr().cast(), std::mem::size_of_val(&pcm) as i32) };
        if read != 0 {
            log::error!("麦克风读取失败 {read}");
            std::thread::sleep(Duration::from_millis(20));
        } else if let Some(token) = token {
            let mono = select_mic_slot(&mut pcm);
            SESSION
                .lock()
                .expect("voice session")
                .push_capture(token, mono);
        }
    }
}

fn playback() {
    loop {
        let (frame, generation) = {
            let mut session = SESSION.lock().expect("voice session");
            (session.playback_frame(), unsafe { ursa_audio_generation() })
        };
        let mut accepted = AcceptedAudioRange::default();
        // 板级写入在代数变化时取消等待，并返回该调用在原代数下已接受的区间。
        // PCM 和区间结构在整个同步调用期间有效，板级只写入区间结构。
        let written = unsafe {
            ursa_audio_write_generation(
                frame.samples.as_ptr(),
                frame.samples.len() as i32,
                generation,
                &mut accepted,
            )
        };
        let mut session = SESSION.lock().expect("voice session");
        if !session.frame_is_current(&frame) {
            continue;
        }
        if written != 0 {
            log::error!("喇叭写入失败 {written}");
            session.output_failed(mute);
            drop(session);
            std::thread::sleep(Duration::from_millis(200));
            continue;
        }
        debug_assert_eq!(accepted.end - accepted.start, frame.samples.len() as u64);
        let drained = unsafe { ursa_audio_output_position() };
        let audible = unsafe { ursa_audio_output_active() };
        session.output_progress(&frame, accepted.start, drained, audible);
    }
}

fn link() {
    loop {
        let url = wifi::station_ready().then(settings::server_url).flatten();
        if let Some(url) = url {
            let connection = SESSION
                .lock()
                .expect("voice session")
                .begin_connection(mute);
            log::info!("连接 {url}");
            match Socket::connect(&url, connection) {
                Ok(mut socket) => {
                    let started = Instant::now();
                    while SESSION
                        .lock()
                        .expect("voice session")
                        .is_current(connection)
                        && wifi::station_ready()
                        && settings::server_url().as_deref() == Some(url.as_str())
                    {
                        if socket.is_connected() {
                            let ticket = SESSION
                                .lock()
                                .expect("voice session")
                                .next_uplink(connection);
                            if let Some(ticket) = ticket {
                                let can_send =
                                    SESSION.lock().expect("voice session").can_send(&ticket);
                                if can_send && !socket.send(ticket.wire()) {
                                    log::error!("语音上行发送失败");
                                    break;
                                }
                                continue;
                            }
                        } else if started.elapsed() >= Duration::from_secs(8) {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    SESSION
                        .lock()
                        .expect("voice session")
                        .disconnect(connection, mute);
                    drop(socket);
                }
                Err(error) => {
                    SESSION
                        .lock()
                        .expect("voice session")
                        .disconnect(connection, mute);
                    log::error!("连接失败 {error}");
                }
            }
            std::thread::sleep(Duration::from_secs(1));
        } else {
            std::thread::sleep(Duration::from_millis(200));
        }
    }
}
