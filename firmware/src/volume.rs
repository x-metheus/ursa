//! 设置里的喇叭音量，写进 ES8311。

use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

unsafe extern "C" {
    fn ursa_audio_set_volume(volume: i32) -> i32;
}

static READY: AtomicBool = AtomicBool::new(false);
static VOLUME: AtomicI32 = AtomicI32::new(ursa_loopback::DEFAULT_VOLUME);
static SHOWN: AtomicI32 = AtomicI32::new(i32::MIN);

/// 对话已经打开麦克风和喇叭。音量档接着用，采集和播放都在对话那一侧。
pub fn note_ready(volume: i32) {
    VOLUME.store(volume, Ordering::Relaxed);
    READY.store(true, Ordering::Relaxed);
}

/// 设置那一行被点一下：音量走一档，并写进喇叭。
pub fn step_volume() -> Option<String> {
    if !READY.load(Ordering::Relaxed) {
        return None;
    }
    let next = ursa_loopback::next_volume(VOLUME.load(Ordering::Relaxed));
    let wrote = unsafe { ursa_audio_set_volume(next) };
    if wrote != 0 {
        log::error!("喇叭音量没有写上 {wrote}");
        return None;
    }
    VOLUME.store(next, Ordering::Relaxed);
    SHOWN.store(next, Ordering::Relaxed);
    log::info!("喇叭音量 {next}");
    Some(ursa_loopback::volume_detail(next))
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
    Some(ursa_loopback::volume_detail(volume))
}
