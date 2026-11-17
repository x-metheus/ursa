//! 环回测试：录进来的样本延迟之后原样放回去，用来量麦克风和喇叭本身。
//!
//! 对话已经占了采集和播放，这条循环默认不跑。声学回声由板级 AEC 处理，
//! 见 `firmware/components/afe/`。

use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use ursa_loopback::{self, channel_peaks, level_line, Loopback};

static RUNNING: AtomicBool = AtomicBool::new(false);

unsafe extern "C" {
    fn ursa_audio_read(data: *mut u8, len: i32) -> i32;
    fn ursa_audio_write(samples: *const i16, count: i32) -> i32;
}

/// 对话已经占用采集和播放。这条环回循环不跟着起，免得抢麦克风和喇叭。
/// 需要量麦克风和喇叭时手动接上，所以默认没有调用者。
#[allow(dead_code, reason = "opt-in diagnostic loop, not started by default")]
pub fn start() {
    if RUNNING.swap(true, Ordering::SeqCst) {
        return;
    }
    log::info!("环回测试 {}ms", ursa_loopback::LOOPBACK_DELAY_MS);
    if let Err(err) = std::thread::Builder::new()
        .name("loopback".into())
        .stack_size(20_480)
        .spawn(audio)
    {
        log::error!("环回线程没有起来 {err}");
        RUNNING.store(false, Ordering::SeqCst);
    }
}

#[allow(dead_code, reason = "only started by the opt-in loopback diagnostic")]
fn audio() {
    let channels = usize::from(ursa_loopback::CAPTURE_CHANNELS);
    let frame_samples = protocol::SAMPLES_PER_FRAME * channels;
    let mut captured = vec![0u8; frame_samples * 2];
    let mut recorded = Vec::with_capacity(frame_samples);
    // 喇叭是单声道，回放的是左麦那一路；延迟线也就按单声道算长度。
    let mut mono = Vec::with_capacity(protocol::SAMPLES_PER_FRAME);
    let mut played = vec![0i16; protocol::SAMPLES_PER_FRAME];
    let mut loopback = Loopback::new(ursa_loopback::delay_len(
        protocol::SAMPLE_RATE_HZ,
        1,
        ursa_loopback::LOOPBACK_DELAY_MS,
    ));
    let mut level_at = Instant::now();

    while RUNNING.load(Ordering::SeqCst) {
        let read = unsafe { ursa_audio_read(captured.as_mut_ptr(), captured.len() as i32) };
        if read != 0 {
            log::error!("麦克风读取失败 {read}");
            std::thread::sleep(Duration::from_millis(20));
            continue;
        }
        if !ursa_loopback::pcm_from_bytes_into(&captured, &mut recorded) {
            continue;
        }
        if level_at.elapsed() >= Duration::from_secs(1) {
            log::info!("{}", level_line(channel_peaks(&recorded)));
            level_at = Instant::now();
        }
        ursa_loopback::mono_channel_into(&recorded, 1, &mut mono);
        loopback.push_into(&mono, &mut played);
        let wrote = unsafe { ursa_audio_write(played.as_ptr(), played.len() as i32) };
        if wrote != 0 {
            log::error!("喇叭写入失败 {wrote}");
        }
    }
    RUNNING.store(false, Ordering::SeqCst);
}
