//! 闲置熄屏与背光控制。
//!
//! 计时以固件主循环的节拍为准（每 [`TICK_MS`] 毫秒一跳）：`note_activity` 清零，
//! `tick` 累计到 [`IDLE_SLEEP_TICKS`] 就把背光调到 0；下一次活动恢复当前亮度档。

use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};

/// 主循环的节拍，与 `main.rs` 里那条 Timer 的周期一致。
pub const TICK_MS: u64 = 400;
/// 闲置多久熄屏：1 分钟。
pub const IDLE_SLEEP_MS: u64 = 60_000;
/// 60 秒换算成节拍。
pub const IDLE_SLEEP_TICKS: u32 = (IDLE_SLEEP_MS / TICK_MS) as u32;
static AWAKE: AtomicBool = AtomicBool::new(true);
static IDLE_TICKS: AtomicU32 = AtomicU32::new(0);

unsafe extern "C" {
    fn bsp_display_brightness_set(brightness_percent: i32) -> i32;
}

/// 背光现在是熄的。
pub fn is_asleep() -> bool {
    !AWAKE.load(Ordering::Relaxed)
}

/// 触控或按键：清零闲置计时；熄着屏就把背光恢复。
pub fn note_activity() {
    IDLE_TICKS.store(0, Ordering::Relaxed);
    if !AWAKE.swap(true, Ordering::Relaxed) {
        let brightness = crate::settings::brightness();
        write_backlight(brightness);
        log::info!("屏幕唤醒 亮度{brightness}");
    }
}

/// 主循环每一拍调一次。`streaming` 为真表示音频还在流动，也算活动。
pub fn tick(streaming: bool) {
    if streaming {
        note_activity();
        return;
    }
    let idle = IDLE_TICKS.fetch_add(1, Ordering::Relaxed) + 1;
    if idle >= IDLE_SLEEP_TICKS && AWAKE.swap(false, Ordering::Relaxed) {
        write_backlight(0);
        log::info!("闲置熄屏");
    }
}

pub fn write_backlight(percent: i32) {
    let wrote = unsafe { bsp_display_brightness_set(percent) };
    if wrote != 0 {
        log::error!("背光没有写上 {wrote}");
    }
}
