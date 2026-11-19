//! 音量和亮度设置及其板级应用。

use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};

use super::preferences::{self, DEFAULT_BRIGHTNESS, MAX_VOLUME};
use crate::screen;

static AUDIO_READY: AtomicBool = AtomicBool::new(false);
static VOLUME: AtomicI32 = AtomicI32::new(MAX_VOLUME);
static BRIGHTNESS: AtomicI32 = AtomicI32::new(DEFAULT_BRIGHTNESS);

unsafe extern "C" {
    fn ursa_audio_set_volume(volume: i32) -> i32;
}

/// 音频驱动打开后，音量设置可以提交到喇叭。
pub fn note_audio_ready() {
    AUDIO_READY.store(true, Ordering::Relaxed);
}

pub fn volume() -> i32 {
    VOLUME.load(Ordering::Relaxed)
}

pub fn step_volume(up: bool) -> Option<i32> {
    if !AUDIO_READY.load(Ordering::Relaxed) {
        return None;
    }
    screen::note_activity();
    let current = volume();
    let next = preferences::step_volume(current, up);
    if next != current {
        let result = unsafe { ursa_audio_set_volume(next) };
        if result != 0 {
            log::error!("喇叭音量没有写上 {result}");
            return None;
        }
        VOLUME.store(next, Ordering::Relaxed);
        log::info!("喇叭音量 {next}");
    }
    Some(next)
}

pub fn brightness() -> i32 {
    BRIGHTNESS.load(Ordering::Relaxed)
}

pub fn step_brightness(up: bool) -> i32 {
    let next = preferences::step_brightness(brightness(), up);
    BRIGHTNESS.store(next, Ordering::Relaxed);
    screen::write_backlight(next);
    screen::note_activity();
    log::info!("屏幕亮度 {next}%");
    next
}
