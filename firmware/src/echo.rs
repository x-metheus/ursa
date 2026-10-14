//! 录音原样回放，并把设置里的喇叭音量写进 ES8311。

use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::time::{Duration, Instant};

use ursa_echo::{self, level_line, pcm_from_bytes_into, pcm_to_bytes_into, stereo_peaks, Echo};

static READY: AtomicBool = AtomicBool::new(false);
static VOLUME: AtomicI32 = AtomicI32::new(ursa_echo::DEFAULT_VOLUME);
static SHOWN: AtomicI32 = AtomicI32::new(i32::MIN);

unsafe extern "C" {
    // 对话已经打开麦克风和喇叭，这条回声循环先不启动。
    #[allow(dead_code)]
    fn ursa_audio_start(rate: i32, channels: i32, volume: i32) -> i32;
    #[allow(dead_code)]
    fn ursa_audio_read(data: *mut u8, len: i32) -> i32;
    #[allow(dead_code)]
    fn ursa_audio_write(data: *mut u8, len: i32) -> i32;
    fn ursa_audio_set_volume(volume: i32) -> i32;
}

/// 对话已经占用采集和播放。音量档仍然用，回声本身不跑。
#[allow(dead_code)]
pub fn start() {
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
        return;
    }
    VOLUME.store(volume, Ordering::Relaxed);
    READY.store(true, Ordering::Relaxed);
    log::info!("回声测试 {}ms", ursa_echo::ECHO_DELAY_MS);
    log::info!("麦克风已打开");
    log::info!("喇叭已打开 音量{volume}");
    if let Err(err) = std::thread::Builder::new()
        .name("echo".into())
        .stack_size(20_480)
        .spawn(audio)
    {
        log::error!("回声线程没有起来 {err}");
    }
}

/// 对话已经打开麦克风和喇叭。音量档接着用，不再另起回声。
pub fn note_ready(volume: i32) {
    VOLUME.store(volume, Ordering::Relaxed);
    READY.store(true, Ordering::Relaxed);
}

/// 设置那一行被点一下：音量走一档，并写进喇叭。
pub fn step_volume() -> Option<String> {
    if !READY.load(Ordering::Relaxed) {
        return None;
    }
    let next = ursa_echo::next_volume(VOLUME.load(Ordering::Relaxed));
    let wrote = unsafe { ursa_audio_set_volume(next) };
    if wrote != 0 {
        log::error!("喇叭音量没有写上 {wrote}");
        return None;
    }
    VOLUME.store(next, Ordering::Relaxed);
    SHOWN.store(next, Ordering::Relaxed);
    log::info!("喇叭音量 {next}");
    Some(ursa_echo::volume_detail(next))
}

/// 音量变了，或者还没显示过，就把设置那一行要写的文字交出来。
pub fn take_volume_detail() -> Option<String> {
    if !READY.load(Ordering::Relaxed) {
        return None;
    }
    let volume = VOLUME.load(Ordering::Relaxed);
    if SHOWN.swap(volume, Ordering::Relaxed) == volume {
        return None;
    }
    Some(ursa_echo::volume_detail(volume))
}

#[allow(dead_code)]
fn audio() {
    let channels = usize::from(ursa_echo::CAPTURE_CHANNELS);
    let frame_samples = protocol::SAMPLES_PER_FRAME * channels;
    let mut captured = vec![0u8; frame_samples * 2];
    let mut recorded = Vec::with_capacity(frame_samples);
    let mut played = vec![0i16; frame_samples];
    let mut playback = Vec::with_capacity(frame_samples * 2);
    let mut echo = Echo::new(ursa_echo::delay_len(
        protocol::SAMPLE_RATE_HZ,
        ursa_echo::CAPTURE_CHANNELS,
        ursa_echo::ECHO_DELAY_MS,
    ));
    let mut level_at = Instant::now();

    loop {
        let read = unsafe { ursa_audio_read(captured.as_mut_ptr(), captured.len() as i32) };
        if read != 0 {
            log::error!("麦克风读取失败 {read}");
            std::thread::sleep(Duration::from_millis(20));
            continue;
        }
        if !pcm_from_bytes_into(&captured, &mut recorded) {
            continue;
        }
        if level_at.elapsed() >= Duration::from_secs(1) {
            let (left, right) = stereo_peaks(&recorded);
            log::info!("{}", level_line(left, right));
            level_at = Instant::now();
        }
        echo.push_into(&recorded, &mut played);
        pcm_to_bytes_into(&played, &mut playback);
        let wrote = unsafe { ursa_audio_write(playback.as_mut_ptr(), playback.len() as i32) };
        if wrote != 0 {
            log::error!("喇叭写入失败 {wrote}");
        }
    }
}
