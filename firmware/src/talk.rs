//! 连接设置里的服务端地址，把麦克风帧送上去，把应答播出来。
//!
//! 打断时服务端发 [`protocol::clear_text`]，还没播的样本丢掉。
//! 屏幕上的一行字是 [`protocol::TalkPhase`]：在听、在想、在说。

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use esp_idf_svc::ws::client::{
    EspWebSocketClient, EspWebSocketClientConfig, EspWebSocketTransport,
};
use esp_idf_svc::ws::FrameType;

const SPEECH_PEAK: u16 = 800;
const SILENCE_FRAMES: u32 = 15;
const PREROLL_FRAMES: usize = 3;
const UPLINK_CAP: usize = 25;

static LINK: AtomicBool = AtomicBool::new(false);
static CLEAR_EPOCH: AtomicU32 = AtomicU32::new(0);
static PLAYBACK: Mutex<protocol::PlaybackQueue> = Mutex::new(protocol::PlaybackQueue::new());
static UPLINK: Mutex<VecDeque<Vec<u8>>> = Mutex::new(VecDeque::new());
static STATUS: Mutex<String> = Mutex::new(String::new());
static WAITING: OnceLock<Mutex<String>> = OnceLock::new();

unsafe extern "C" {
    fn ursa_audio_start(rate: i32, channels: i32, volume: i32) -> i32;
    fn ursa_audio_read(data: *mut u8, len: i32) -> i32;
    fn ursa_audio_write(data: *mut u8, len: i32) -> i32;
}

pub fn start() {
    *STATUS.lock().expect("status") = "未接上".to_string();
    // 编解码器走 I2C。先在界面循环之前打开，避免和触摸抢总线。
    // 声道和音量档跟回声那一侧一致，回声循环本身不跑，免得抢麦克风和喇叭。
    let volume = ursa_echo::DEFAULT_VOLUME;
    let started = unsafe {
        ursa_audio_start(
            protocol::SAMPLE_RATE_HZ as i32,
            i32::from(ursa_echo::CAPTURE_CHANNELS),
            volume,
        )
    };
    if started != 0 {
        log::error!("麦克风或喇叭没有打开 {started}");
    } else {
        crate::echo::note_ready(volume);
        log::info!("麦克风已打开");
        log::info!("喇叭已打开 音量{volume}");
    }
    // 编解码器、Wi-Fi、配网和显示 DMA 把片内内存吃得差不多了，
    // 20 KB + 12 KB 两个线程栈在片内已经分不出来（pthread: Failed to create task!）。
    // sdkconfig 已允许任务栈放 PSRAM，这里让后续 pthread 栈走外部内存。
    unsafe {
        let mut cfg = esp_idf_svc::sys::esp_pthread_get_default_config();
        cfg.stack_alloc_caps =
            esp_idf_svc::sys::MALLOC_CAP_SPIRAM | esp_idf_svc::sys::MALLOC_CAP_8BIT;
        if esp_idf_svc::sys::esp_pthread_set_cfg(&cfg) != esp_idf_svc::sys::ESP_OK {
            log::warn!("线程栈没有改到 PSRAM");
        }
    }
    if started == 0 {
        if let Err(err) = std::thread::Builder::new()
            .name("talk-audio".into())
            .stack_size(20_480)
            .spawn(audio)
        {
            log::error!("音频线程没有起来 {err}");
        }
    }
    if let Err(err) = std::thread::Builder::new()
        .name("talk-link".into())
        .stack_size(12_288)
        .spawn(link)
    {
        log::error!("连接线程没有起来 {err}");
    }
}

pub fn status() -> String {
    STATUS.lock().expect("status").clone()
}

fn audio() {
    let mut stereo = vec![0u8; protocol::FRAME_BYTES * 2];
    let mut speaker = vec![0u8; protocol::FRAME_BYTES * 2];
    let mut silent_run = 0u32;
    let mut speaking = false;
    let mut primed = false;
    let mut phase = protocol::TalkPhase::new();
    let mut shown = "未接上";
    let mut level_at = Instant::now();

    loop {
        let read = unsafe { ursa_audio_read(stereo.as_mut_ptr(), stereo.len() as i32) };
        if read != 0 {
            log::error!("麦克风读取失败 {read}");
            std::thread::sleep(Duration::from_millis(20));
            continue;
        }
        let Some(interleaved) = protocol::decode_pcm(&stereo) else {
            continue;
        };
        let (mono, left_peak, right_peak) = downmix(&interleaved);
        if level_at.elapsed() >= Duration::from_secs(2) {
            log::info!("麦克风电平 左{left_peak} 右{right_peak}");
            level_at = Instant::now();
        }

        let frame_speech = mono
            .iter()
            .any(|sample| sample.unsigned_abs() > SPEECH_PEAK);
        if frame_speech {
            silent_run = 0;
            speaking = true;
        } else if speaking {
            silent_run += 1;
            if silent_run >= SILENCE_FRAMES {
                speaking = false;
            }
        }

        if LINK.load(Ordering::SeqCst) {
            push_uplink(protocol::encode_pcm(&mono));
        }

        let epoch = CLEAR_EPOCH.load(Ordering::SeqCst);
        let playing = take_playback(&mut primed, epoch);
        if CLEAR_EPOCH.load(Ordering::SeqCst) != epoch {
            primed = false;
            write_silence(&mut speaker);
        } else {
            match playing {
                Some(pcm) => write_mono(&mut speaker, &pcm),
                None => write_silence(&mut speaker),
            }
        }

        let linked = LINK.load(Ordering::SeqCst);
        phase.set_link(linked);
        if linked {
            phase.note_user_speaking(speaking);
            phase.note_playing(primed);
        }
        let label = phase.label();
        if label != shown {
            log::info!("{label}");
            shown = label;
            *STATUS.lock().expect("status") = label.to_string();
        }
    }
}

fn take_playback(primed: &mut bool, epoch: u32) -> Option<Vec<i16>> {
    let mut queue = PLAYBACK.lock().expect("playback");
    if CLEAR_EPOCH.load(Ordering::SeqCst) != epoch || queue.is_empty() {
        *primed = false;
        return None;
    }
    if !*primed && queue.len() < protocol::SAMPLES_PER_FRAME * PREROLL_FRAMES {
        return None;
    }
    let Some(frame) = queue.pop_exact(protocol::SAMPLES_PER_FRAME) else {
        *primed = false;
        return None;
    };
    *primed = true;
    Some(frame)
}

fn write_mono(speaker: &mut [u8], mono: &[i16]) {
    for (index, sample) in mono.iter().take(protocol::SAMPLES_PER_FRAME).enumerate() {
        let bytes = sample.to_le_bytes();
        let at = index * 4;
        speaker[at] = bytes[0];
        speaker[at + 1] = bytes[1];
        speaker[at + 2] = bytes[0];
        speaker[at + 3] = bytes[1];
    }
    let wrote = unsafe { ursa_audio_write(speaker.as_mut_ptr(), speaker.len() as i32) };
    if wrote != 0 {
        log::error!("喇叭写入失败 {wrote}");
    }
}

fn write_silence(speaker: &mut [u8]) {
    speaker.fill(0);
    let wrote = unsafe { ursa_audio_write(speaker.as_mut_ptr(), speaker.len() as i32) };
    if wrote != 0 {
        log::error!("喇叭写入失败 {wrote}");
    }
}

fn downmix(stereo: &[i16]) -> (Vec<i16>, u16, u16) {
    let mut mono = Vec::with_capacity(stereo.len() / 2);
    let mut left_peak = 0u16;
    let mut right_peak = 0u16;
    for chunk in stereo.chunks(2) {
        let left = chunk[0];
        let right = chunk.get(1).copied().unwrap_or(0);
        left_peak = left_peak.max(left.unsigned_abs());
        right_peak = right_peak.max(right.unsigned_abs());
        let mixed = (i32::from(left) + i32::from(right)) / 2;
        mono.push(mixed as i16);
    }
    (mono, left_peak, right_peak)
}

fn push_uplink(frame: Vec<u8>) {
    let mut queue = UPLINK.lock().expect("uplink");
    if queue.len() >= UPLINK_CAP {
        queue.pop_front();
    }
    queue.push_back(frame);
}

fn link() {
    let mut live: Option<Live> = None;
    loop {
        let ready = crate::provision::station_ready();
        let url = if ready {
            crate::provision::saved_server()
        } else {
            None
        };
        if url.is_none() {
            if ready {
                note_wait("服务端地址未设置");
            } else {
                note_wait("等无线网络");
            }
        } else {
            clear_wait();
        }

        let mut drop_live = false;
        let mut was_up = false;
        if let Some(current) = live.as_mut() {
            if url.as_deref() != Some(current.url.as_str()) {
                drop_live = true;
                was_up = current.up;
            } else if current.client.is_connected() {
                current.up = true;
                LINK.store(true, Ordering::SeqCst);
                drain_uplink(&mut current.client);
            } else if current.up || current.since.elapsed() > Duration::from_secs(8) {
                drop_live = true;
                was_up = current.up;
            }
        }
        if drop_live {
            live = None;
            forget_link();
            if was_up {
                log::info!("连接断开");
            } else {
                log::error!("连接失败");
            }
            std::thread::sleep(Duration::from_secs(1));
            continue;
        }

        if live.is_none() {
            if let Some(url) = url {
                log::info!("连接 {url}");
                match connect(&url) {
                    Ok(client) => {
                        live = Some(Live {
                            client,
                            url,
                            since: Instant::now(),
                            up: false,
                        });
                    }
                    Err(err) => {
                        log::error!("连接失败 {err}");
                        std::thread::sleep(Duration::from_secs(2));
                        continue;
                    }
                }
            }
        }

        let pause = if live.as_ref().is_some_and(|current| current.up) {
            Duration::from_millis(5)
        } else {
            Duration::from_millis(200)
        };
        std::thread::sleep(pause);
    }
}

struct Live {
    client: EspWebSocketClient<'static>,
    url: String,
    since: Instant,
    up: bool,
}

fn connect(url: &str) -> Result<EspWebSocketClient<'static>, esp_idf_svc::io::EspIOError> {
    let config = EspWebSocketClientConfig {
        disable_auto_reconnect: true,
        task_prio: 5,
        task_stack: 10_240,
        buffer_size: 4096,
        transport: EspWebSocketTransport::TransportOverTCP,
        pingpong_timeout_sec: Duration::from_secs(30),
        reconnect_timeout_ms: Duration::from_secs(2),
        network_timeout_ms: Duration::from_secs(10),
        ping_interval_sec: Duration::from_secs(10),
        ..Default::default()
    };
    EspWebSocketClient::new(url, &config, Duration::from_secs(5), handle_event)
}

fn handle_event(
    event: &Result<esp_idf_svc::ws::client::WebSocketEvent<'_>, esp_idf_svc::io::EspIOError>,
) {
    use esp_idf_svc::ws::client::WebSocketEventType;
    match event {
        Ok(event) => match &event.event_type {
            WebSocketEventType::Connected => {
                LINK.store(true, Ordering::SeqCst);
                log::info!("会话已连接");
            }
            WebSocketEventType::Binary(data) => match protocol::decode_pcm(data) {
                Some(pcm) => PLAYBACK.lock().expect("playback").enqueue(&pcm),
                None => log::warn!("下行帧长度不对 {}", data.len()),
            },
            WebSocketEventType::Text(text) if text.trim() == protocol::clear_text() => {
                log::info!("清空播放");
                PLAYBACK.lock().expect("playback").clear();
                CLEAR_EPOCH.fetch_add(1, Ordering::SeqCst);
            }
            WebSocketEventType::Disconnected
            | WebSocketEventType::Closed
            | WebSocketEventType::Close(_) => {
                LINK.store(false, Ordering::SeqCst);
            }
            _ => {}
        },
        Err(_) => LINK.store(false, Ordering::SeqCst),
    }
}

fn drain_uplink(client: &mut EspWebSocketClient<'static>) {
    let frames: Vec<Vec<u8>> = {
        let mut queue = UPLINK.lock().expect("uplink");
        queue.drain(..).collect()
    };
    for frame in frames {
        if client.send(FrameType::Binary(false), &frame).is_err() {
            log::error!("上行发送失败");
            LINK.store(false, Ordering::SeqCst);
            break;
        }
    }
}

fn forget_link() {
    LINK.store(false, Ordering::SeqCst);
    UPLINK.lock().expect("uplink").clear();
    PLAYBACK.lock().expect("playback").clear();
    CLEAR_EPOCH.fetch_add(1, Ordering::SeqCst);
}

fn note_wait(message: &str) {
    let slot = WAITING.get_or_init(|| Mutex::new(String::new()));
    let mut current = slot.lock().expect("wait");
    if *current == message {
        return;
    }
    *current = message.to_string();
    log::info!("{message}");
}

fn clear_wait() {
    let Some(slot) = WAITING.get() else {
        return;
    };
    slot.lock().expect("wait").clear();
}
