//! 连接设置里的服务端地址，把麦克风帧送上去，把应答播出来。
//!
//! 采集回四路，第 0 路是喇叭回采的参考信号，交给板级 AEC（见 `ursa_afe`）。
//! 上行送的是消掉回声之后的单路，所以播放期间自己不会再触发打断。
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

const PREROLL_FRAMES: usize = 3;
const UPLINK_CAP: usize = 25;

static LINK: AtomicBool = AtomicBool::new(false);
static CLEAR_EPOCH: AtomicU32 = AtomicU32::new(0);
static PLAYBACK: Mutex<protocol::PlaybackQueue> = Mutex::new(protocol::PlaybackQueue::new());

enum UplinkItem {
    Binary(Vec<u8>),
    Text(String),
}

static UPLINK: Mutex<VecDeque<UplinkItem>> = Mutex::new(VecDeque::new());
static STATUS: Mutex<String> = Mutex::new(String::new());
static WAITING: OnceLock<Mutex<String>> = OnceLock::new();

unsafe extern "C" {
    fn ursa_audio_start(rate: i32, volume: i32) -> i32;
    fn ursa_audio_read(data: *mut u8, len: i32) -> i32;
    fn ursa_audio_write(samples: *const i16, count: i32) -> i32;
    fn ursa_afe_start(sample_rate: i32) -> i32;
    fn ursa_afe_feed_samples() -> i32;
    fn ursa_afe_channels() -> i32;
    fn ursa_afe_fetch_samples() -> i32;
    fn ursa_afe_feed(samples: *const i16) -> i32;
    fn ursa_afe_fetch(out: *mut i16, out_samples: i32) -> i32;
    fn ursa_afe_speaking() -> i32;
    fn ursa_button_init() -> i32;
    fn ursa_button_pressed() -> i32;
}

pub fn start() {
    *STATUS.lock().expect("status") = "未接上".to_string();
    // 编解码器走 I2C。先在界面循环之前打开，避免和触摸抢总线。
    let volume = ursa_loopback::DEFAULT_VOLUME;
    let btn_inited = unsafe { ursa_button_init() };
    if btn_inited != 0 {
        log::error!("BOOT 按键初始化失败 {btn_inited}");
    } else {
        log::info!("BOOT 按键已就绪");
    }
    let started = unsafe { ursa_audio_start(protocol::SAMPLE_RATE_HZ as i32, volume) };
    if started != 0 {
    } else {
        crate::volume::note_ready(volume);
        log::info!("麦克风已打开");
        log::info!("喇叭已打开 音量{volume}");
    }
    // 没有 AEC 时喇叭的回声会落进播放窗口，自己把自己打断（见 ADR 0013）。
    let afe = unsafe { ursa_afe_start(protocol::SAMPLE_RATE_HZ as i32) };
    if afe != 0 {
        log::error!("板级 AEC 没有打开 {afe}");
    } else if started == 0 {
        log::info!("板级 AEC 已打开 路由{}", unsafe {
            ursa_afe_channels()
        });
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
    let channels = unsafe { ursa_afe_channels() }.max(1) as usize;
    let feed_samples = unsafe { ursa_afe_feed_samples() }.max(1) as usize;
    let fetch_samples = unsafe { ursa_afe_fetch_samples() }.max(1) as usize;
    let frame_samples = protocol::SAMPLES_PER_FRAME;
    log::info!("采集 {channels} 路，一次喂 {feed_samples}，一次取 {fetch_samples}");

    let mut captured_bytes = vec![0u8; feed_samples * channels * 2];
    let mut captured = vec![0i16; feed_samples * channels];
    let mut cleaned = vec![0i16; feed_samples.max(fetch_samples)];
    // AFE 一次交出来的样本数跟 20 ms 的协议帧对不上，攒够了再上行。
    let mut uplink = VecDeque::with_capacity(frame_samples * 2);
    let mut speaker = vec![0i16; feed_samples];
    let mut primed = false;
    let mut phase = protocol::TalkPhase::new();
    let mut shown = "未接上";
    let mut level_at = Instant::now();
    let mut button_pressed = false;
    let mut button_hold_frames = 0usize;
    let mut button_debounce = 0u8;
    let mut last_raw_pressed = false;

    loop {
        let raw_pressed = unsafe { ursa_button_pressed() } != 0;
        if raw_pressed == last_raw_pressed {
            if button_debounce < 2 {
                button_debounce += 1;
            }
        } else {
            button_debounce = 0;
            last_raw_pressed = raw_pressed;
        }

        let is_button_mode = protocol::intercom_mode() == protocol::IntercomMode::Button;

        if button_debounce >= 2 {
            if raw_pressed && !button_pressed {
                button_pressed = true;
                button_hold_frames = 0;
                crate::screen::note_activity();
                if is_button_mode && LINK.load(Ordering::SeqCst) {
                    PLAYBACK.lock().expect("playback").clear();
                    CLEAR_EPOCH.fetch_add(1, Ordering::SeqCst);
                    push_uplink_text(protocol::interrupt_text().to_string());
                    log::info!("BOOT 按键按下：即时打断");
                }
            } else if !raw_pressed && button_pressed {
                button_pressed = false;
                if is_button_mode && LINK.load(Ordering::SeqCst) {
                    if button_hold_frames >= 10 {
                        push_uplink_text(protocol::finish_text().to_string());
                        log::info!("BOOT 按键松开：发送完成信令 ({} 帧)", button_hold_frames);
                    } else {
                        log::info!("BOOT 按键短按：{} 帧（<200ms），丢弃", button_hold_frames);
                    }
                }
            }
        }

        let read =
            unsafe { ursa_audio_read(captured_bytes.as_mut_ptr(), captured_bytes.len() as i32) };
        if read != 0 {
            log::error!("麦克风读取失败 {read}");
            std::thread::sleep(Duration::from_millis(20));
            continue;
        }
        let Some(interleaved) = protocol::decode_pcm(&captured_bytes) else {
            continue;
        };
        captured.copy_from_slice(&interleaved);

        // 先把这一帧交进 AFE：参考信号跟麦克风在同一帧里，AEC 才对得齐。
        let fed = unsafe { ursa_afe_feed(captured.as_ptr()) };
        if fed != 0 {
            log::error!("AFE 喂帧失败 {fed}");
        }

        // 喇叭这一轮放的是没被清掉的那一截；播放的时长跟采集的一轮对齐。
        let epoch = CLEAR_EPOCH.load(Ordering::SeqCst);
        let playing = take_playback(&mut primed, epoch, feed_samples);
        match playing {
            Some(pcm) => speaker.copy_from_slice(&pcm),
            None => speaker.fill(0),
        }
        let wrote = unsafe { ursa_audio_write(speaker.as_ptr(), speaker.len() as i32) };
        if wrote != 0 {
            log::error!("喇叭写入失败 {wrote}");
        }

        // 消掉回声之后的那一路才上行。一次会取出这一轮喂进去的量。
        let taken =
            unsafe { ursa_afe_fetch(cleaned.as_mut_ptr(), cleaned.len() as i32) }.max(0) as usize;
        uplink.extend(cleaned[..taken].iter().copied());
        while uplink.len() >= frame_samples {
            let frame: Vec<i16> = uplink.drain(..frame_samples).collect();
            if LINK.load(Ordering::SeqCst) {
                if is_button_mode {
                    if button_pressed {
                        button_hold_frames += 1;
                        push_uplink_binary(protocol::encode_pcm(&frame));
                    }
                } else {
                    push_uplink_binary(protocol::encode_pcm(&frame));
                }
            }
        }
        if uplink.len() > frame_samples * 4 {
            uplink.clear();
        }

        if level_at.elapsed() >= Duration::from_secs(2) {
            let peaks = ursa_loopback::channel_peaks(&captured);
            log::info!(
                "麦克风电平 参考{} 左{} 右{} 消回声后{}",
                peaks[0],
                peaks[1],
                peaks[3],
                peak(&cleaned[..taken])
            );
            level_at = Instant::now();
        }

        if primed {
            button_hold_frames = 0;
        }

        let linked = LINK.load(Ordering::SeqCst);
        let label = if is_button_mode {
            if !linked {
                "未接上"
            } else if button_pressed {
                "在听"
            } else if primed {
                "在说"
            } else if button_hold_frames >= 10 {
                "在想"
            } else {
                "就绪"
            }
        } else {
            phase.set_link(linked);
            if linked {
                let speaking = unsafe { ursa_afe_speaking() } != 0;
                phase.note_user_speaking(speaking);
                phase.note_playing(primed);
            }
            phase.label()
        };
        if label != shown {
            log::info!("{label}");
            shown = label;
            *STATUS.lock().expect("status") = label.to_string();
        }
    }
}

fn take_playback(primed: &mut bool, epoch: u32, samples: usize) -> Option<Vec<i16>> {
    let mut queue = PLAYBACK.lock().expect("playback");
    if CLEAR_EPOCH.load(Ordering::SeqCst) != epoch || queue.is_empty() {
        *primed = false;
        return None;
    }
    if !*primed && queue.len() < protocol::SAMPLES_PER_FRAME * PREROLL_FRAMES {
        return None;
    }
    let Some(frame) = queue.pop_exact(samples) else {
        *primed = false;
        return None;
    };
    *primed = true;
    Some(frame)
}

fn peak(samples: &[i16]) -> u16 {
    samples
        .iter()
        .map(|sample| sample.unsigned_abs())
        .max()
        .unwrap_or(0)
}

fn push_uplink_binary(frame: Vec<u8>) {
    let mut queue = UPLINK.lock().expect("uplink");
    if queue.len() >= UPLINK_CAP {
        queue.pop_front();
    }
    queue.push_back(UplinkItem::Binary(frame));
}

fn push_uplink_text(text: String) {
    let mut queue = UPLINK.lock().expect("uplink");
    if queue.len() >= UPLINK_CAP {
        queue.pop_front();
    }
    queue.push_back(UplinkItem::Text(text));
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
    let items: Vec<UplinkItem> = {
        let mut queue = UPLINK.lock().expect("uplink");
        queue.drain(..).collect()
    };
    for item in items {
        let res = match item {
            UplinkItem::Binary(frame) => client.send(FrameType::Binary(false), &frame),
            UplinkItem::Text(text) => client.send(FrameType::Text(false), text.as_bytes()),
        };
        if res.is_err() {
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
