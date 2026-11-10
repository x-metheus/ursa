//! 设置里的档位与显示值：电脑客户端和固件共用同一份规则。
//!
//! 两个二进制各自编译同一份 `client/ui/app.slint`，所以各自有一份生成的界面类型；
//! 这个文件用 `#[path]` 被两个 crate 分别包含，规则只有一份——与 `face_ui.rs` 同一套做法。
//! 界面只按当前值决定按钮可用状态，实际档位由这里决定，两边不会各存一套档位表。

/// 设置里的音量档，从静音到满格。
pub const VOLUME_STEPS: [i32; 6] = [0, 20, 40, 60, 80, 100];
/// 设置里的亮度档：屏幕至少要能看清，最低一档是 20。
pub const BRIGHTNESS_STEPS: [i32; 5] = [20, 40, 60, 80, 100];
/// 开机那一档音量。
pub const DEFAULT_VOLUME: i32 = 100;
/// 开机那一档亮度，跟 `bsp_display_brightness_set(80)` 对齐。
pub const DEFAULT_BRIGHTNESS: i32 = 80;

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

/// 24 小时制与 12 小时制之间来回；其他值先归到 12 小时制再切回去。
pub fn next_clock_format(current: &str) -> &'static str {
    if current == "12小时制" {
        "24小时制"
    } else {
        "12小时制"
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn volume_steps_cover_the_supported_levels_and_stop_at_the_ends() {
        assert_eq!(VOLUME_STEPS, [0, 20, 40, 60, 80, 100]);
        assert!(VOLUME_STEPS.contains(&DEFAULT_VOLUME));

        let mut volume = DEFAULT_VOLUME;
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
        assert_eq!(next_clock_format("24小时制"), "12小时制");
        assert_eq!(next_clock_format("12小时制"), "24小时制");
        assert_eq!(next_clock_format(""), "12小时制");
    }
}
