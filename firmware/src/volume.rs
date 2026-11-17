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

/// 当前的音量档。
pub fn volume() -> i32 {
    VOLUME.load(Ordering::Relaxed)
}

/// 设置里的音量按钮被按一下：在档位里走一档，到端点就停住，并写进喇叭。
///
/// 按一下也算一次活动（和亮度一致），否则刚调完音量屏幕还会按原来的闲置时间熄掉。
pub fn step(up: bool) -> Option<i32> {
    if !READY.load(Ordering::Relaxed) {
        return None;
    }
    crate::screen::note_activity();
    let current = VOLUME.load(Ordering::Relaxed);
    let next = ursa_ui::ui_settings::step_volume(current, up);
    if next != current {
        let wrote = unsafe { ursa_audio_set_volume(next) };
        if wrote != 0 {
            log::error!("喇叭音量没有写上 {wrote}");
            return None;
        }
        VOLUME.store(next, Ordering::Relaxed);
        SHOWN.store(next, Ordering::Relaxed);
        log::info!("喇叭音量 {next}");
    }
    Some(next)
}

/// 音量变了，或者还没显示过，就把界面要显示的档位交出来。
pub fn take_volume() -> Option<i32> {
    if !READY.load(Ordering::Relaxed) {
        return None;
    }
    let volume = VOLUME.load(Ordering::Relaxed);
    if SHOWN.swap(volume, Ordering::Relaxed) == volume {
        return None;
    }
    Some(volume)
}
