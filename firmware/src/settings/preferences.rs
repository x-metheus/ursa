//! 对讲、时钟和设备控制的档位规则。

use std::sync::atomic::{AtomicBool, Ordering};

static REALTIME_INTERCOM: AtomicBool = AtomicBool::new(false);
static CLOCK_12_HOUR: AtomicBool = AtomicBool::new(false);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum IntercomMode {
    /// 按住 BOOT 键时上行，松手发送 finish。
    Button,
    /// 持续上行，由停说或打断结束。
    Realtime,
}

impl IntercomMode {
    fn from_realtime(realtime: bool) -> Self {
        if realtime {
            Self::Realtime
        } else {
            Self::Button
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Button => "按键",
            Self::Realtime => "实时",
        }
    }
}

pub fn intercom_mode() -> IntercomMode {
    IntercomMode::from_realtime(REALTIME_INTERCOM.load(Ordering::Relaxed))
}

pub fn toggle_intercom_mode() -> IntercomMode {
    IntercomMode::from_realtime(!REALTIME_INTERCOM.fetch_xor(true, Ordering::Relaxed))
}

fn clock_label(twelve_hour: bool) -> &'static str {
    if twelve_hour {
        "12小时制"
    } else {
        "24小时制"
    }
}

pub fn clock_format() -> &'static str {
    clock_label(CLOCK_12_HOUR.load(Ordering::Relaxed))
}

pub fn toggle_clock_format() -> &'static str {
    clock_label(!CLOCK_12_HOUR.fetch_xor(true, Ordering::Relaxed))
}

/// 设置里的音量档，从静音到满格。
const VOLUME_STEPS: [i32; 6] = [0, 20, 40, 60, 80, 100];
/// 设置里的亮度档：屏幕至少要能看清，最低一档是 20。
const BRIGHTNESS_STEPS: [i32; 5] = [20, 40, 60, 80, 100];
/// 开机时使用的亮度档。
pub const DEFAULT_BRIGHTNESS: i32 = 80;
pub const MIN_VOLUME: i32 = VOLUME_STEPS[0];
pub const MAX_VOLUME: i32 = VOLUME_STEPS[VOLUME_STEPS.len() - 1];
pub const MIN_BRIGHTNESS: i32 = BRIGHTNESS_STEPS[0];
pub const MAX_BRIGHTNESS: i32 = BRIGHTNESS_STEPS[BRIGHTNESS_STEPS.len() - 1];

/// 在档位里走一档。到端点就停在端点上，不回到另一端。
///
/// 落到档位之间的值时向行走的方向取下一档，读不到的值也不会让档位表以外的数写出去。
fn step_in(steps: &[i32], current: i32, up: bool) -> i32 {
    let (first, last) = (steps[0], steps[steps.len() - 1]);
    if up {
        steps
            .iter()
            .copied()
            .find(|step| *step > current)
            .unwrap_or(last)
            .max(first)
    } else {
        steps
            .iter()
            .rev()
            .copied()
            .find(|step| *step < current)
            .unwrap_or(first)
            .min(last)
    }
}

pub fn step_volume(current: i32, up: bool) -> i32 {
    step_in(&VOLUME_STEPS, current, up)
}

pub fn step_brightness(current: i32, up: bool) -> i32 {
    step_in(&BRIGHTNESS_STEPS, current, up)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn volume_steps_cover_the_supported_levels_and_stop_at_the_ends() {
        assert_eq!(VOLUME_STEPS, [0, 20, 40, 60, 80, 100]);

        let mut volume = VOLUME_STEPS[VOLUME_STEPS.len() - 1];
        let mut walked = vec![volume];
        for _ in 0..VOLUME_STEPS.len() + 3 {
            volume = step_volume(volume, false);
            walked.push(volume);
        }
        assert_eq!(
            &walked[..VOLUME_STEPS.len()],
            &[100, 80, 60, 40, 20, 0],
            "向下逐档经过每一档"
        );
        assert_eq!(
            &walked[VOLUME_STEPS.len()..],
            &[0, 0, 0, 0],
            "最低档不再跳回最大"
        );
        assert_eq!(step_volume(0, false), 0);
        assert_eq!(step_volume(100, true), 100, "最高档不再跳回最小");
        assert_eq!(step_volume(150, true), 100, "超出的值夹在最高档");
        assert_eq!(step_volume(-20, false), 0, "低于最低的值夹在最低档");
        assert_eq!(step_volume(70, true), 80);
        assert_eq!(step_volume(70, false), 60);
        assert_eq!(step_volume(0, true), 20);
    }

    #[test]
    fn brightness_steps_start_at_twenty_and_stop_at_the_ends() {
        assert_eq!(BRIGHTNESS_STEPS, [20, 40, 60, 80, 100]);
        assert!(BRIGHTNESS_STEPS.contains(&DEFAULT_BRIGHTNESS));

        let mut brightness = DEFAULT_BRIGHTNESS;
        let mut walked = vec![brightness];
        for _ in 0..BRIGHTNESS_STEPS.len() + 1 {
            brightness = step_brightness(brightness, true);
            walked.push(brightness);
        }
        assert_eq!(&walked[..2], &[80, 100], "向上逐档到最亮");
        assert!(
            walked[2..].iter().all(|level| *level == 100),
            "最亮不再循环"
        );
        assert_eq!(step_brightness(20, false), 20, "最暗一档不再跳回最亮");
        assert_eq!(step_brightness(100, true), 100);
        assert_eq!(step_brightness(0, true), 20, "熄屏亮度不会被写进设置");
        assert_eq!(step_brightness(60, false), 40);
    }

    #[test]
    fn clock_format_toggles_between_two_values() {
        assert_eq!(clock_format(), "24小时制");
        assert_eq!(toggle_clock_format(), "12小时制");
        assert_eq!(clock_format(), "12小时制");
        assert_eq!(toggle_clock_format(), "24小时制");
    }

    #[test]
    fn intercom_mode_defaults_to_button_and_toggles() {
        assert_eq!(intercom_mode(), IntercomMode::Button);
        assert_eq!(intercom_mode().as_str(), "按键");
        assert_eq!(toggle_intercom_mode(), IntercomMode::Realtime);
        assert_eq!(intercom_mode().as_str(), "实时");
        assert_eq!(toggle_intercom_mode(), IntercomMode::Button);
    }
}
