//! 连接设置里的服务端地址，把麦克风帧送上去，把应答播出来。
//!
//! 播放和采集是两条独立线程，互不阻塞：
//!
//! - `talk-playback` 每 20 ms 从 `OUTPUT` 取一帧 320 采样写进喇叭 I2S。
//!   写满一整帧是必须的：I2S 驱动在 DMA 满时阻塞，循环因此按硬件时间推进。
//!   [`ursa_loopback::JitterBuffer`] 在缺包时补软静音，底层 FIFO 永不断水。
//!   开播与断流的淡入淡出也全部由它完成，这里不再自己削波形。
//! - `talk-capture` 读麦克风、喂板级 AEC、取消掉回声的单路上行。
//!   它读 `PLAYING` 做声学保护门禁，不会被喇叭写入拖住。
//!
//! 采集回四路，第 0 路是喇叭回采的参考信号，交给板级 AEC（见 `ursa_afe`）。
//! 打断时服务端发 [`protocol::clear_text`]，还没播的样本丢掉，待确认的播完标记一并作废。
//! 应答的最后一段 PCM 之后服务端发 `audio_end`；播放线程等本地放完再回 `played`。
//! 屏幕通过 [`protocol::BusinessState`] 接收本地连接、收音和实际播放事实。

use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

use esp_idf_svc::ws::client::{
    EspWebSocketClient, EspWebSocketClientConfig, EspWebSocketTransport,
};
use esp_idf_svc::ws::FrameType;
use protocol::BusinessState;

/// 上行队列上限（帧数）。积压时丢最旧的。
const UPLINK_CAP: usize = 25;

/// 开播后 AEC 的适应收敛窗口：这段时间内一律屏蔽上行。
const AEC_SETTLE_MS: u64 = 400;

/// 消回声后单路峰值低于此值判为残余回声，不上行。
const SPEECH_PEAK_THRESHOLD: u16 = 1500;

static LINK: AtomicBool = AtomicBool::new(false);
static CONNECTING: AtomicBool = AtomicBool::new(false);
static AUDIBLE: AtomicBool = AtomicBool::new(false);
/// 下行播放是否活跃：播放线程写，采集线程与界面读。
static PLAYING: AtomicBool = AtomicBool::new(false);

enum UplinkItem {
    Binary(Vec<u8>),
    Text(String),
    /// 播完确认。打断时要能把它从队列里挑出来作废，所以单独一种；
    /// `serial` 是入队时的打断代数，发送前再比一次。
    Played {
        id: u64,
        serial: u64,
    },
}

/// 下行播放队列与上行队列共用一把锁。
///
/// 打断要一次做完三件事：丢掉没播的音频、作废还没上行的播完确认、把 interrupt
/// 排进上行。放在同一把锁里，播完确认就不可能排在打断之前，也就不会把被取消的
/// 应答当成播完。
///
/// 上行还带连接代数：服务端每个连接从 1 重新编号，旧连接留下的确认不能落到新
/// 连接上（那个编号可能正好是新连接正在等的应答）。代数只由连接线程改。
struct Output {
    playback: ursa_loopback::JitterBuffer,
    epoch: u64,
    items: VecDeque<(u64, UplinkItem)>,
    /// 喇叭写失败过：这条连接不再回播完确认，因为音频没有真正放出来。
    faulted: bool,
    ends: VecDeque<(u64, u64)>,
}

static OUTPUT: Mutex<Output> = Mutex::new(Output {
    playback: ursa_loopback::JitterBuffer::new(),
    epoch: 0,
    items: VecDeque::new(),
    faulted: false,
    ends: VecDeque::new(),
});
struct Presentation {
    turn: u64,
    minimum_turn: u64,
    state: BusinessState,
    /// The accepted idle state an Error falls back to. Only non-Error, inactive
    /// presentations establish it; a background Working is such a baseline and
    /// never keeps the screen awake.
    baseline: BusinessState,
    active: bool,
    capturing: bool,
    pending_input: bool,
    suppress: bool,
    error_since: Option<Instant>,
}

static PRESENTATION: Mutex<Presentation> = Mutex::new(Presentation {
    turn: 0,
    minimum_turn: 0,
    state: BusinessState::Listening,
    baseline: BusinessState::Listening,
    active: false,
    capturing: false,
    pending_input: false,
    suppress: false,
    error_since: None,
});
static WAITING: LazyLock<Mutex<String>> = LazyLock::new(|| Mutex::new(String::new()));

unsafe extern "C" {
    fn ursa_audio_start(rate: i32, volume: i32) -> i32;
    fn ursa_audio_read(data: *mut u8, len: i32) -> i32;
    fn ursa_audio_write_generation(samples: *const i16, count: i32, generation: u64) -> i32;
    fn ursa_audio_generation() -> u64;
    fn ursa_audio_write_position() -> u64;
    fn ursa_audio_output_position() -> u64;
    fn ursa_audio_output_active() -> bool;
    fn ursa_audio_clear();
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
    reset_presentation();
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
        log::error!("音频没有打开 {started}");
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
    // 20 KB + 16 KB 两个线程栈在片内已经分不出来（pthread: Failed to create task!）。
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
            .name("talk-playback".into())
            .stack_size(16_384)
            .spawn(playback)
        {
            log::error!("播放线程没有起来 {err}");
        }
        if let Err(err) = std::thread::Builder::new()
            .name("talk-capture".into())
            .stack_size(20_480)
            .spawn(capture)
        {
            log::error!("采集线程没有起来 {err}");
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

#[cfg(feature = "face-debug")]
pub fn debug_facts() -> (BusinessState, bool, bool, bool) {
    let state = PRESENTATION.lock().expect("presentation");
    (
        state.state,
        AUDIBLE.load(Ordering::SeqCst),
        state.capturing,
        state.active,
    )
}

pub fn status() -> BusinessState {
    if !LINK.load(Ordering::SeqCst) {
        return if CONNECTING.load(Ordering::SeqCst) {
            BusinessState::Connecting
        } else {
            BusinessState::Offline
        };
    }
    let mut state = PRESENTATION.lock().expect("presentation");
    if AUDIBLE.load(Ordering::SeqCst) {
        return BusinessState::Speaking;
    }
    if state.capturing {
        return BusinessState::Listening;
    }
    // The presentation timer polls every 33 ms, so expire before the three-second bound.
    if state
        .error_since
        .is_some_and(|at| at.elapsed() >= Duration::from_millis(2960))
    {
        state.error_since = None;
        // Restore the idle state that was true when the Error arrived. The failed
        // turn's Thinking is not a baseline, so it cannot come back here.
        state.state = state.baseline;
    }
    if state.pending_input && !state.active {
        BusinessState::Thinking
    } else {
        state.state
    }
}

pub fn is_active() -> bool {
    let state = PRESENTATION.lock().expect("presentation");
    state.capturing || state.pending_input || state.active || AUDIBLE.load(Ordering::Relaxed)
}

fn reset_presentation() {
    let mut state = PRESENTATION.lock().expect("presentation");
    *state = Presentation {
        turn: 0,
        minimum_turn: 0,
        state: BusinessState::Listening,
        baseline: BusinessState::Listening,
        active: false,
        capturing: false,
        pending_input: false,
        suppress: false,
        error_since: None,
    };
}

fn receive_state(turn: u64, remote: BusinessState, active: bool) {
    let mut state = PRESENTATION.lock().expect("presentation");
    if turn < state.minimum_turn || turn < state.turn {
        return;
    }
    let mut face = protocol::ErrorFace {
        turn: state.turn,
        state: state.state,
        baseline: state.baseline,
        active: state.active,
        error_since: state.error_since.map(|_| 1),
    };
    let visible = face.receive(turn, remote, active);
    state.turn = face.turn;
    state.baseline = face.baseline;
    state.active = face.active;
    if !visible {
        return;
    }
    state.state = face.state;
    state.suppress = false;
    state.pending_input = false;
    if face.state == BusinessState::Error {
        if state.error_since.is_none() {
            state.error_since = Some(Instant::now());
        }
    } else {
        state.error_since = None;
    }
}

/// Submit PCM without holding the capture/network lock; only DMA completion proves playback.
fn playback() {
    let frame_samples = protocol::SAMPLES_PER_FRAME;
    loop {
        let (frame, playing, serial, generation, stream_start) = {
            let mut out = OUTPUT.lock().expect("output");
            let stream_start = out.playback.output_samples();
            let frame = out.playback.pull_frame(frame_samples);
            let playing = out.playback.is_playing();
            let serial = out.playback.clear_serial();
            let generation = unsafe { ursa_audio_generation() };
            (frame, playing, serial, generation, stream_start)
        };
        PLAYING.store(playing, Ordering::SeqCst);
        if OUTPUT.lock().expect("output").playback.clear_serial() != serial {
            continue;
        }
        let start = unsafe { ursa_audio_write_position() };
        let wrote =
            unsafe { ursa_audio_write_generation(frame.as_ptr(), frame.len() as i32, generation) };
        let mut out = OUTPUT.lock().expect("output");
        if out.playback.clear_serial() != serial {
            continue;
        }
        if wrote != 0 {
            log::error!("喇叭写入失败 {wrote}");
            out.faulted = true;
            clear_output(&mut out);
            drop(out);
            std::thread::sleep(Duration::from_millis(protocol::FRAME_MS as u64));
            continue;
        }
        while let Some((id, stream_end)) = out.playback.poll_output_end() {
            // A late/zero-audio marker waits behind all previously accepted hardware PCM.
            let endpoint = start
                + stream_end
                    .saturating_sub(stream_start)
                    .min(frame.len() as u64);
            out.ends.push_back((id, endpoint));
        }
        let completed = unsafe { ursa_audio_output_position() };
        AUDIBLE.store(unsafe { ursa_audio_output_active() }, Ordering::SeqCst);
        while out
            .ends
            .front()
            .is_some_and(|(_, endpoint)| *endpoint <= completed)
        {
            let (id, _) = out.ends.pop_front().expect("output endpoint");
            if !out.faulted && LINK.load(Ordering::SeqCst) {
                enqueue_uplink(&mut out, UplinkItem::Played { id, serial });
                log::info!("播完确认 {id}");
            }
        }
    }
}

/// 采集、消回声、过门禁，再攒成 20 ms 的帧上行。
fn capture() {
    let channels = unsafe { ursa_afe_channels() }.max(1) as usize;
    let feed_samples = unsafe { ursa_afe_feed_samples() }.max(1) as usize;
    let fetch_samples = unsafe { ursa_afe_fetch_samples() }.max(1) as usize;
    let frame_samples = protocol::SAMPLES_PER_FRAME;
    log::info!("采集 {channels} 路，一次喂 {feed_samples}，一次取 {fetch_samples}");

    let mut captured_bytes = vec![0u8; feed_samples * channels * 2];
    let mut captured = vec![0i16; feed_samples * channels];
    let mut cleaned = vec![0i16; feed_samples.max(fetch_samples)];
    // AFE 一次交出来的样本数跟 20 ms 的协议帧对不上，攒够了再上行。
    let mut uplink: Vec<i16> = Vec::with_capacity(frame_samples * 4);
    let mut user_speaking = false;
    let mut level_at = Instant::now();

    let mut button_pressed = false;
    let mut button_hold_frames = 0usize;
    let mut button_debounce = 0u8;
    let mut last_raw_pressed = false;

    // 开播时刻取 PLAYING 的上升沿，AEC 收敛窗口从这里起算。
    let mut playing_since: Option<Instant> = None;

    loop {
        let mode = protocol::intercom_mode();
        let linked = LINK.load(Ordering::SeqCst);

        // 按键去抖：连续两次采样一致才认。
        let raw_pressed = unsafe { ursa_button_pressed() } != 0;
        if raw_pressed == last_raw_pressed {
            button_debounce = button_debounce.saturating_add(1);
        } else {
            button_debounce = 0;
            last_raw_pressed = raw_pressed;
        }

        if button_debounce >= 2 {
            if raw_pressed && !button_pressed {
                button_pressed = true;
                button_hold_frames = 0;
                crate::screen::note_activity();
                PRESENTATION.lock().expect("presentation").capturing = true;
                if mode == protocol::IntercomMode::Button && linked {
                    // 按键就是打断：丢音频、作废待确认的播完、排 interrupt，一次做完。
                    interrupt_playback();
                    log::info!("BOOT 按键按下：即时打断");
                }
            } else if !raw_pressed && button_pressed {
                button_pressed = false;
                {
                    let mut state = PRESENTATION.lock().expect("presentation");
                    state.capturing = false;
                    state.pending_input = linked && button_hold_frames >= 10;
                }
                if mode == protocol::IntercomMode::Button && linked {
                    if button_hold_frames >= 10 {
                        push_uplink_text(protocol::finish_text().to_string());
                        log::info!("BOOT 按键松开：发送完成信令 ({} 帧)", button_hold_frames);
                    } else {
                        interrupt_playback();
                        push_uplink_text(protocol::finish_text().to_string());
                        log::info!("BOOT 按键短按：{} 帧（<200ms），丢弃", button_hold_frames);
                    }
                }
            }
        }

        let read =
            unsafe { ursa_audio_read(captured_bytes.as_mut_ptr(), captured_bytes.len() as i32) };
        if read != 0 {
            log::error!("麦克风读取失败 {read}");
            std::thread::sleep(Duration::from_millis(protocol::FRAME_MS as u64));
            continue;
        }
        // 读回来的就是小端交织 PCM，就地展开，不再每帧分配一个 Vec。
        if !ursa_loopback::pcm_from_bytes_into(&captured_bytes, &mut captured) {
            continue;
        }

        // 先把这一帧交进 AFE：参考信号跟麦克风在同一帧里，AEC 才对得齐。
        let fed = unsafe { ursa_afe_feed(captured.as_ptr()) };
        if fed != 0 {
            log::error!("AFE 喂帧失败 {fed}");
        }
        let taken =
            unsafe { ursa_afe_fetch(cleaned.as_mut_ptr(), cleaned.len() as i32) }.max(0) as usize;

        let playing = PLAYING.load(Ordering::SeqCst);
        // 开播时刻取 PLAYING 的上升沿，AEC 收敛窗口从这里起算。
        if playing {
            playing_since.get_or_insert_with(Instant::now);
        } else {
            playing_since = None;
        }

        let allowed = uplink_allowed(
            mode,
            playing,
            playing_since,
            button_pressed,
            &cleaned[..taken],
        );

        if mode == protocol::IntercomMode::Button {
            if allowed {
                uplink.extend_from_slice(&cleaned[..taken]);
                while uplink.len() >= frame_samples {
                    if LINK.load(Ordering::SeqCst) {
                        button_hold_frames += 1;
                        push_uplink_binary(protocol::encode_pcm(&uplink[..frame_samples]));
                    }
                    uplink.drain(..frame_samples);
                }
                if uplink.len() > frame_samples * 4 {
                    uplink.clear();
                }
            } else {
                uplink.clear();
            }
        } else {
            // 实时模式：门禁放行时送真音频；门禁阻断残余回声时补等长静音。
            // 必须推进服务端 VAD 的时间线并重置开口计数，避免断续的残余回声碎片
            // 在服务端拼成「连续语音」引发误打断（见 ADR-0015 / ADR-0018）。
            if allowed {
                uplink.extend_from_slice(&cleaned[..taken]);
            } else {
                uplink.extend(std::iter::repeat(0i16).take(taken));
            }
            while uplink.len() >= frame_samples {
                if LINK.load(Ordering::SeqCst) {
                    push_uplink_binary(protocol::encode_pcm(&uplink[..frame_samples]));
                }
                uplink.drain(..frame_samples);
            }
            if uplink.len() > frame_samples * 4 {
                uplink.clear();
            }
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
        // 播放开始时清掉按键发声帧计数；松开后保持计数，直到应答播放或下一次按键。
        if playing {
            button_hold_frames = 0;
        }

        if mode == protocol::IntercomMode::Realtime {
            let speaking = linked && allowed && unsafe { ursa_afe_speaking() } != 0;
            let mut state = PRESENTATION.lock().expect("presentation");
            state.capturing = speaking;
            if speaking {
                state.pending_input = true;
            }
            if !speaking && user_speaking {
                crate::screen::note_activity();
            }
            user_speaking = speaking;
        }
    }
}

/// 声学保护门禁：这一轮 AFE 输出能不能上行。
fn uplink_allowed(
    mode: protocol::IntercomMode,
    playing: bool,
    playing_since: Option<Instant>,
    button_pressed: bool,
    cleaned: &[i16],
) -> bool {
    match mode {
        // 按键未按下时严格屏蔽上行。
        protocol::IntercomMode::Button => button_pressed,
        protocol::IntercomMode::Realtime => {
            if !playing {
                return true;
            }
            // 开播前 400 ms 是 AEC 的适应收敛窗口，一律屏蔽。
            if playing_since.is_some_and(|at| at.elapsed() < Duration::from_millis(AEC_SETTLE_MS)) {
                return false;
            }
            // 收敛之后只看能量：低于门限的是残余回声，高于门限才算人真开口。
            peak(cleaned) >= SPEECH_PEAK_THRESHOLD
        }
    }
}

fn peak(samples: &[i16]) -> u16 {
    samples
        .iter()
        .map(|sample| sample.unsigned_abs())
        .max()
        .unwrap_or(0)
}

fn push_uplink_binary(frame: Vec<u8>) {
    push_uplink(UplinkItem::Binary(frame));
}

fn push_uplink_text(text: String) {
    push_uplink(UplinkItem::Text(text));
}

fn push_uplink(item: UplinkItem) {
    let mut out = OUTPUT.lock().expect("output");
    enqueue_uplink(&mut out, item);
}

/// 打断：丢掉没播的音频与还没上行的播完确认，再把 interrupt 排进上行。
///
/// 只拿 `OUTPUT`，不碰网络，所以按键与采集不会被发送拖住。上行只有连接线程在发，
/// 而播完确认在发送前一刻会在同一把锁下重核打断代数：打断先到，确认就作废；
/// 确认先过核，说明音频确实已放完，服务端提交它是对的。
fn interrupt_playback() {
    let mut out = OUTPUT.lock().expect("output");
    clear_output(&mut out);
    {
        let mut state = PRESENTATION.lock().expect("presentation");
        state.minimum_turn = state.turn.saturating_add(1);
        state.active = false;
        state.pending_input = false;
        state.suppress = true;
        state.state = BusinessState::Listening;
        state.error_since = None;
    }
    enqueue_uplink(
        &mut out,
        UplinkItem::Text(protocol::interrupt_text().to_string()),
    );
}

fn clear_output(out: &mut Output) {
    out.playback.clear();
    out.ends.clear();
    out.items
        .retain(|(_, item)| !matches!(item, UplinkItem::Played { .. }));
    AUDIBLE.store(false, Ordering::SeqCst);
    unsafe { ursa_audio_clear() };
}

/// 队列满时先丢最旧的一帧音频，控制信令（打断、播完确认）不能被音频挤掉；
/// 全是控制信令时，新来的音频这一帧直接丢。
fn enqueue_uplink(out: &mut Output, item: UplinkItem) {
    let epoch = out.epoch;
    let queue = &mut out.items;
    if queue.len() >= UPLINK_CAP {
        match queue
            .iter()
            .position(|(_, queued)| matches!(queued, UplinkItem::Binary(_)))
        {
            Some(index) => {
                let _ = queue.remove(index);
            }
            // 全是控制信令：新的音频这一帧直接丢，不再挤占；控制信令本身才走最旧的。
            None if matches!(&item, UplinkItem::Binary(_)) => return,
            None => {
                let _ = queue.pop_front();
            }
        }
    }
    queue.push_back((epoch, item));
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
            if OUTPUT.lock().expect("output").faulted
                || (current.up && !LINK.load(Ordering::SeqCst))
                || url.as_deref() != Some(current.url.as_str())
            {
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
            CONNECTING.store(false, Ordering::SeqCst);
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
                CONNECTING.store(true, Ordering::SeqCst);
                log::info!("连接 {url}");
                // 先换代数再建连接：连接回调可能在 `connect` 返回前就送来下行音频，
                // 那批音频的播完确认必须已经带上新代数。
                begin_link_epoch();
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
                        CONNECTING.store(false, Ordering::SeqCst);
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
        buffer_size: 16384,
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
                CONNECTING.store(false, Ordering::SeqCst);
                LINK.store(true, Ordering::SeqCst);
                log::info!("会话已连接");
            }
            WebSocketEventType::Binary(data) => match protocol::decode_pcm(data) {
                Some(pcm) => {
                    let mut out = OUTPUT.lock().expect("output");
                    if !PRESENTATION.lock().expect("presentation").suppress {
                        out.playback.enqueue(&pcm);
                    }
                }
                None => log::warn!("下行帧长度不对 {}", data.len()),
            },
            WebSocketEventType::Text(text) => {
                let text = text.trim();
                if text == protocol::clear_text() {
                    log::info!("清空播放");
                    let mut out = OUTPUT.lock().expect("output");
                    clear_output(&mut out);
                    let mut state = PRESENTATION.lock().expect("presentation");
                    state.suppress = true;
                } else if let Some((turn, state, active)) = protocol::parse_state(text) {
                    receive_state(turn, state, active);
                } else if let Some(id) =
                    protocol::parse_segment_end(text).or_else(|| protocol::parse_audio_end(text))
                {
                    let mut out = OUTPUT.lock().expect("output");
                    if !PRESENTATION.lock().expect("presentation").suppress {
                        out.playback.mark_end(id);
                    }
                }
            }
            WebSocketEventType::Disconnected
            | WebSocketEventType::Closed
            | WebSocketEventType::Close(_) => {
                CONNECTING.store(false, Ordering::SeqCst);
                forget_link();
            }
            _ => {}
        },
        Err(_) => {
            CONNECTING.store(false, Ordering::SeqCst);
            forget_link();
        }
    }
}

/// 一次取一条上行发出去。
///
/// 确认来自实际 DMA 完成位置；本地打断作废尚未开始发送的确认。
/// 发送前一刻再核一次打断代数（见 `confirm_played`）：入队后来了 clear 或按键
/// 打断，这条确认就丢掉。网络发送期间不持任何播放锁，按键与采集不受影响。
fn drain_uplink(client: &mut EspWebSocketClient<'static>) {
    loop {
        let Some(item) = next_uplink() else {
            return;
        };
        let res = match item {
            UplinkItem::Played { id, serial } => {
                if !confirm_played(serial) {
                    continue;
                }
                client.send(FrameType::Text(false), protocol::played_text(id).as_bytes())
            }
            UplinkItem::Binary(frame) => client.send(FrameType::Binary(false), &frame),
            UplinkItem::Text(text) => client.send(FrameType::Text(false), text.as_bytes()),
        };
        if res.is_err() {
            log::error!("上行发送失败");
            forget_link();
            return;
        }
    }
}

/// 发送前的最后核对：入队之后没有来过 clear 或本地打断，喇叭也没有出过错。
fn confirm_played(serial: u64) -> bool {
    let out = OUTPUT.lock().expect("output");
    out.playback.clear_serial() == serial && !out.faulted
}

/// 取下一条可发的上行：丢掉旧连接的、以及已被打断作废的播完确认。
fn next_uplink() -> Option<UplinkItem> {
    let mut out = OUTPUT.lock().expect("output");
    let epoch = out.epoch;
    loop {
        let (item_epoch, item) = out.items.pop_front()?;
        if item_epoch != epoch {
            // 旧连接留下的上行：丢掉。
            continue;
        }
        if let UplinkItem::Played { serial, .. } = item {
            // 入队之后来了 clear 或本地打断，这条确认作废。
            if serial != out.playback.clear_serial() || out.faulted {
                continue;
            }
        }
        return Some(item);
    }
}

/// 新连接建立：代数加一，旧连接的上行与播完确认全部作废。
///
/// 服务端每个连接从 1 重新编号，旧连接的 `played` 若落到新连接上，可能正好
/// 命中新连接正在等的应答，把没播完的应答当成播完提交。断线期间攒下的音频也
/// 一并丢掉：它属于已经结束的那个会话。
fn begin_link_epoch() {
    let mut out = OUTPUT.lock().expect("output");
    out.epoch = out.epoch.wrapping_add(1);
    out.items.clear();
    out.faulted = false;
    clear_output(&mut out);
    reset_presentation();
}

fn forget_link() {
    LINK.store(false, Ordering::SeqCst);
    let mut out = OUTPUT.lock().expect("output");
    out.items.clear();
    clear_output(&mut out);
    reset_presentation();
}

fn note_wait(message: &str) {
    let mut current = WAITING.lock().expect("wait");
    if *current == message {
        return;
    }
    *current = message.to_string();
    log::info!("{message}");
}

fn clear_wait() {
    WAITING.lock().expect("wait").clear();
}
