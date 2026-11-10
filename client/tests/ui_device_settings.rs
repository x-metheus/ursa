//! 设置页与水平导航的契约：层级、调节控件、手势、圆屏安全区与二维码。
//!
//! 测试只走 `AppWindow` 的公开属性、回调与渲染结果，控件位置读界面导出的命中几何，
//! 不复制一份布局常量。
#![cfg(feature = "ui")]

slint::include_modules!();

#[path = "../src/face_ui.rs"]
mod face_ui;

#[path = "../src/ui_settings.rs"]
mod ui_settings;

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use slint::platform::{PointerEventButton, WindowEvent};

fn app() -> AppWindow {
    let options = i_slint_backend_testing::TestingBackendOptions {
        mock_time: true,
        threading: false,
        renderer_name: Some("software".into()),
    };
    slint::platform::set_platform(Box::new(i_slint_backend_testing::TestingBackend::new(
        options,
    )))
    .expect("测试后端");
    let ui = AppWindow::new().expect("界面");
    ui.window().set_size(slint::LogicalSize::new(360.0, 360.0));
    settle();
    ui
}

/// 松手后的下一拍：收尾动画从这里开始。
fn begin_settle() {
    elapsed(4);
}

/// 让 220ms 的收尾动画走完。
fn settle() {
    begin_settle();
    elapsed(400);
}

fn elapsed(ms: u64) {
    i_slint_backend_testing::mock_elapsed_time(Duration::from_millis(ms));
}

fn at((x, y): (f32, f32)) -> slint::LogicalPosition {
    slint::LogicalPosition::new(x, y)
}

fn press(ui: &AppWindow, position: (f32, f32)) {
    let window = ui.window();
    window.dispatch_event(WindowEvent::PointerMoved {
        position: at(position),
    });
    window.dispatch_event(WindowEvent::PointerPressed {
        position: at(position),
        button: PointerEventButton::Left,
    });
}

fn drag_to(ui: &AppWindow, position: (f32, f32)) {
    ui.window().dispatch_event(WindowEvent::PointerMoved {
        position: at(position),
    });
}

fn release(ui: &AppWindow, position: (f32, f32)) {
    ui.window().dispatch_event(WindowEvent::PointerReleased {
        position: at(position),
        button: PointerEventButton::Left,
    });
}

fn tap(ui: &AppWindow, position: (f32, f32)) {
    press(ui, position);
    release(ui, position);
    settle();
}

/// 按给定的中间点走一次拖动，每个采样点之间推进 16ms（与手势采样同频）。
fn drag(ui: &AppWindow, from: (f32, f32), steps: &[(f32, f32)]) {
    press(ui, from);
    for position in steps {
        drag_to(ui, *position);
        elapsed(16);
    }
    if let Some(last) = steps.last() {
        release(ui, *last);
    }
    settle();
}

fn center(rect: &HitRect) -> (f32, f32) {
    (rect.x + rect.width / 2.0, rect.y + rect.height / 2.0)
}

fn counter(cell: &Rc<Cell<u32>>) -> impl Fn() + 'static {
    let cell = cell.clone();
    move || cell.set(cell.get() + 1)
}

struct Counters {
    volume_down: Rc<Cell<u32>>,
    volume_up: Rc<Cell<u32>>,
    brightness_down: Rc<Cell<u32>>,
    brightness_up: Rc<Cell<u32>>,
    intercom: Rc<Cell<u32>>,
    clock: Rc<Cell<u32>>,
    wifi_opened: Rc<Cell<u32>>,
    wifi_closed: Rc<Cell<u32>>,
}

impl Counters {
    fn register(ui: &AppWindow) -> Self {
        let counters = Counters {
            volume_down: Rc::new(Cell::new(0)),
            volume_up: Rc::new(Cell::new(0)),
            brightness_down: Rc::new(Cell::new(0)),
            brightness_up: Rc::new(Cell::new(0)),
            intercom: Rc::new(Cell::new(0)),
            clock: Rc::new(Cell::new(0)),
            wifi_opened: Rc::new(Cell::new(0)),
            wifi_closed: Rc::new(Cell::new(0)),
        };
        ui.on_volume_down(counter(&counters.volume_down));
        ui.on_volume_up(counter(&counters.volume_up));
        ui.on_brightness_down(counter(&counters.brightness_down));
        ui.on_brightness_up(counter(&counters.brightness_up));
        ui.on_intercom_mode_tapped(counter(&counters.intercom));
        ui.on_clock_format_tapped(counter(&counters.clock));
        ui.on_wifi_opened(counter(&counters.wifi_opened));
        ui.on_wifi_closed(counter(&counters.wifi_closed));
        counters
    }

    fn total(&self) -> u32 {
        self.volume_down.get()
            + self.volume_up.get()
            + self.brightness_down.get()
            + self.brightness_up.get()
            + self.intercom.get()
            + self.clock.get()
    }
}

struct Frame {
    width: u32,
    pixels: slint::SharedPixelBuffer<slint::Rgba8Pixel>,
}

impl Frame {
    fn pixel(&self, x: u32, y: u32) -> [u8; 4] {
        let offset = ((y * self.width + x) * 4) as usize;
        let bytes = self.pixels.as_bytes();
        [
            bytes[offset],
            bytes[offset + 1],
            bytes[offset + 2],
            bytes[offset + 3],
        ]
    }

    fn differs(&self, x: u32, y: u32, reference: [u8; 4], threshold: i32) -> bool {
        let pixel = self.pixel(x, y);
        (0..3).any(|channel| (pixel[channel] as i32 - reference[channel] as i32).abs() > threshold)
    }

    fn light(&self, x: u32, y: u32) -> bool {
        self.pixel(x, y)[..3].iter().all(|channel| *channel > 200)
    }

    fn dark(&self, x: u32, y: u32) -> bool {
        self.pixel(x, y)[..3].iter().all(|channel| *channel < 60)
    }
}

fn snapshot(ui: &AppWindow) -> Frame {
    let pixels = ui.window().take_snapshot().expect("快照");
    Frame {
        width: pixels.width(),
        pixels,
    }
}

fn differences(before: &Frame, after: &Frame, rect: &HitRect) -> usize {
    let x_range = rect.x as u32..(rect.x + rect.width) as u32;
    let y_range = rect.y as u32..(rect.y + rect.height) as u32;
    y_range
        .flat_map(|y| x_range.clone().map(move |x| (x, y)))
        .filter(|&(x, y)| before.pixel(x, y) != after.pixel(x, y))
        .count()
}

/// 设置页顶层与小熊页之间没有控件：这些点只属于空白。
const BEAR_BLANK: (f32, f32) = (280.0, 180.0);
const SETTINGS_BLANK: (f32, f32) = (330.0, 180.0);
const MORE_BLANK: (f32, f32) = (180.0, 80.0);
const WIFI_BLANK: (f32, f32) = (40.0, 180.0);

#[test]
fn main_page_taps_stay_free_for_the_bear() {
    let ui = app();
    let counters = Counters::register(&ui);
    let wakes = Rc::new(Cell::new(0));
    ui.on_screen_wake(counter(&wakes));

    for position in [(180.0, 180.0), (60.0, 180.0), (180.0, 60.0), (300.0, 300.0)] {
        tap(&ui, position);
    }

    assert_eq!(counters.total(), 0, "主屏点击不应派发任何设置回调");
    assert_eq!(ui.get_page(), 0, "主屏点击不翻页");
    assert_eq!(ui.get_settings_level(), SettingsLevel::Controls);
    assert_eq!(ui.get_pager_x(), 0.0, "主屏保持原位");
    assert_eq!(wakes.get(), 4, "主屏点击仍然唤醒屏幕");
}

#[test]
fn settings_nest_into_the_secondary_page_and_return_to_the_right_level() {
    let ui = app();
    let counters = Counters::register(&ui);
    let areas = ui.get_hit_areas();
    ui.set_page(1);
    settle();

    tap(&ui, center(&areas.more_entry));
    assert_eq!(ui.get_settings_level(), SettingsLevel::More, "入口进次级页");
    assert_eq!(ui.get_page(), 1, "页面索引仍是 1");

    tap(&ui, center(&areas.wifi_entry));
    assert_eq!(
        ui.get_settings_level(),
        SettingsLevel::Wifi,
        "Wi-Fi 行进配网页"
    );
    assert!(ui.get_wifi_open(), "配网页打开");
    assert_eq!(counters.wifi_opened.get(), 1);

    tap(&ui, center(&areas.wifi_back));
    assert_eq!(
        ui.get_settings_level(),
        SettingsLevel::More,
        "配网页退回次级页"
    );
    assert!(!ui.get_wifi_open());
    assert_eq!(counters.wifi_closed.get(), 1);

    tap(&ui, center(&areas.intercom_entry));
    tap(&ui, center(&areas.clock_entry));
    assert_eq!(counters.intercom.get(), 1, "对讲模式行可点");
    assert_eq!(counters.clock.get(), 1, "时钟行可点");
    assert_eq!(ui.get_settings_level(), SettingsLevel::More, "行点击不换层");

    tap(&ui, center(&areas.more_back));
    assert_eq!(
        ui.get_settings_level(),
        SettingsLevel::Controls,
        "次级页退回控件层"
    );
    assert_eq!(ui.get_page(), 1);
    assert!((ui.get_pager_x() + 360.0).abs() < 0.5);

    // 从配网页往右划只退一层，不会直接跳回控件层。
    tap(&ui, center(&areas.more_entry));
    tap(&ui, center(&areas.wifi_entry));
    assert_eq!(counters.wifi_opened.get(), 2, "第二次进配网页");
    drag(
        &ui,
        WIFI_BLANK,
        &[(60.0, 180.0), (140.0, 180.0), (220.0, 180.0)],
    );
    assert_eq!(
        ui.get_settings_level(),
        SettingsLevel::More,
        "配网页往右划退到次级页"
    );
    assert_eq!(ui.get_page(), 1);
    assert!((ui.get_pager_x() + 720.0).abs() < 0.5, "次级页停在 -720");
    assert_eq!(counters.wifi_closed.get(), 2);

    // 次级页往右划回控件层。
    drag(
        &ui,
        MORE_BLANK,
        &[(220.0, 80.0), (260.0, 80.0), (300.0, 80.0)],
    );
    assert_eq!(
        ui.get_settings_level(),
        SettingsLevel::Controls,
        "次级页往右划回控件层"
    );
    assert!((ui.get_pager_x() + 360.0).abs() < 0.5);
}

#[test]
fn volume_and_brightness_buttons_change_the_value_without_navigating() {
    let ui = app();
    // 宿主：改硬件后回填界面属性；界面不自己改值。
    {
        let weak = ui.as_weak();
        ui.on_volume_up(move || {
            if let Some(ui) = weak.upgrade() {
                ui.set_volume(ui_settings::step_volume(ui.get_volume(), true));
            }
        });
    }
    {
        let weak = ui.as_weak();
        ui.on_volume_down(move || {
            if let Some(ui) = weak.upgrade() {
                ui.set_volume(ui_settings::step_volume(ui.get_volume(), false));
            }
        });
    }
    {
        let weak = ui.as_weak();
        ui.on_brightness_up(move || {
            if let Some(ui) = weak.upgrade() {
                let brightness = ui_settings::step_brightness(ui.get_screen_brightness(), true);
                ui.set_screen_brightness(brightness);
            }
        });
    }
    {
        let weak = ui.as_weak();
        ui.on_brightness_down(move || {
            if let Some(ui) = weak.upgrade() {
                let brightness = ui_settings::step_brightness(ui.get_screen_brightness(), false);
                ui.set_screen_brightness(brightness);
            }
        });
    }

    ui.set_page(1);
    ui.set_volume(80);
    ui.set_screen_brightness(60);
    settle();
    let areas = ui.get_hit_areas();

    tap(&ui, center(&areas.volume_down));
    assert_eq!(ui.get_volume(), 60, "音量减一档");
    tap(&ui, center(&areas.volume_up));
    assert_eq!(ui.get_volume(), 80, "音量加一档");

    tap(&ui, center(&areas.brightness_down));
    assert_eq!(ui.get_screen_brightness(), 40, "亮度减一档");
    tap(&ui, center(&areas.brightness_up));
    assert_eq!(ui.get_screen_brightness(), 60, "亮度加一档");

    assert_eq!(ui.get_page(), 1, "调节控件不翻页");
    assert_eq!(ui.get_settings_level(), SettingsLevel::Controls);
    assert!((ui.get_pager_x() + 360.0).abs() < 0.5, "设置页保持原位");
}

#[test]
fn more_entry_is_44px_high_and_excludes_its_bottom_boundary() {
    let ui = app();
    let counters = Counters::register(&ui);
    ui.set_page(1);
    settle();
    let area = ui.get_hit_areas().more_entry;
    assert_eq!(area.y, 254.0);
    assert_eq!(area.height, 44.0, "次级入口必须止于 y298");
    assert_eq!(area.y + area.height, 298.0);

    // 命中区是半开区间：底边内侧仍可点，y298 本身和其后的空白不认领按下。
    tap(&ui, (180.0, 297.5));
    assert_eq!(ui.get_settings_level(), SettingsLevel::More);
    ui.set_settings_level(SettingsLevel::Controls);
    settle();
    for y in [298.0, 299.0, 305.0, 307.0] {
        tap(&ui, (180.0, y));
        assert_eq!(ui.get_page(), 1);
        assert_eq!(ui.get_settings_level(), SettingsLevel::Controls);
        assert!((ui.get_pager_x() + 360.0).abs() < 0.5);
    }
    assert_eq!(counters.total(), 0, "入口与空白不派发调节或 Wi-Fi 回调");
}

#[test]
fn endpoint_controls_clamp_and_look_disabled() {
    let ui = app();
    let counters = Counters::register(&ui);
    ui.set_page(1);
    ui.set_volume(80);
    ui.set_screen_brightness(60);
    settle();
    let areas = ui.get_hit_areas();
    let enabled = snapshot(&ui);

    ui.set_volume(100);
    ui.set_screen_brightness(100);
    settle();
    let disabled = snapshot(&ui);
    let button_background = |frame: &Frame, rect: &HitRect| -> u32 {
        frame.pixel((rect.x + 10.0) as u32, (rect.y + rect.height / 2.0) as u32)[..3]
            .iter()
            .map(|channel| u32::from(*channel))
            .sum()
    };
    for rect in [&areas.volume_up, &areas.brightness_up] {
        assert!(
            button_background(&disabled, rect) < button_background(&enabled, rect),
            "端点按钮背景也要变暗，不能只改符号"
        );
    }
    assert!(
        differences(&enabled, &disabled, &areas.volume_up) > 50,
        "音量到顶时增大按钮应显示为不可用"
    );

    tap(&ui, center(&areas.volume_up));
    assert_eq!(counters.volume_up.get(), 0, "到顶不再派发增大");
    assert_eq!(ui.get_volume(), 100, "音量停在 100，不跳回 0");
    tap(&ui, center(&areas.brightness_up));
    assert_eq!(counters.brightness_up.get(), 0);
    assert_eq!(ui.get_screen_brightness(), 100, "亮度停在 100");

    ui.set_volume(0);
    ui.set_screen_brightness(20);
    settle();
    let bottom = snapshot(&ui);
    for rect in [&areas.volume_down, &areas.brightness_down] {
        assert!(
            button_background(&bottom, rect) < button_background(&enabled, rect),
            "最低档按钮背景也要变暗"
        );
    }
    assert!(
        differences(&enabled, &bottom, &areas.volume_down) > 50,
        "音量到底时减小按钮应显示为不可用"
    );
    tap(&ui, center(&areas.volume_down));
    assert_eq!(counters.volume_down.get(), 0);
    assert_eq!(ui.get_volume(), 0, "音量停在 0，不跳回 100");
    tap(&ui, center(&areas.brightness_down));
    assert_eq!(counters.brightness_down.get(), 0);
    assert_eq!(ui.get_screen_brightness(), 20, "亮度停在 20");
}

#[test]
fn page_follows_the_finger_and_settles_onto_the_next_page() {
    let ui = app();

    press(&ui, BEAR_BLANK);
    drag_to(&ui, (230.0, 180.0));
    assert!(
        (ui.get_pager_x() + 50.0).abs() < 0.5,
        "拖动过程中页面跟着手指走，实际 {}",
        ui.get_pager_x()
    );
    drag_to(&ui, (200.0, 180.0));
    assert!((ui.get_pager_x() + 80.0).abs() < 0.5, "继续跟手");
    assert_eq!(ui.get_page(), 0, "松手之前不翻页");

    release(&ui, (200.0, 180.0));
    assert_eq!(ui.get_page(), 1, "松手后完成翻页");
    let released = ui.get_pager_x();
    assert!(
        (released + 80.0).abs() < 0.5,
        "松手位置接着手指，不跳变，实际 {released}"
    );

    begin_settle();
    elapsed(100);
    let midway = ui.get_pager_x();
    assert!(
        midway < -80.0 && midway > -360.0,
        "收尾动画仍在滑动，实际 {midway}"
    );

    elapsed(400);
    assert!((ui.get_pager_x() + 360.0).abs() < 0.5, "停在设置页");

    press(&ui, SETTINGS_BLANK);
    drag_to(&ui, (210.0, 180.0));
    assert!(
        (ui.get_pager_x() + 480.0).abs() < 0.5,
        "设置页也能跟手翻到次级页"
    );
    release(&ui, (210.0, 180.0));
    settle();
    assert_eq!(ui.get_settings_level(), SettingsLevel::More);
    assert!((ui.get_pager_x() + 720.0).abs() < 0.5);
}

#[test]
fn dragging_past_the_first_page_resists_and_returns() {
    let ui = app();

    press(&ui, (100.0, 180.0));
    drag_to(&ui, (200.0, 180.0));
    let resisted = ui.get_pager_x();
    assert!(
        (resisted - 100.0 / 3.0).abs() < 0.5,
        "首屏再往右只跟三分之一，实际 {resisted}"
    );
    release(&ui, (200.0, 180.0));
    settle();
    assert_eq!(ui.get_page(), 0, "没有上一页，不翻页");
    assert_eq!(ui.get_pager_x(), 0.0, "回到原位");
}

#[test]
fn short_fast_swipe_needs_a_recent_sample_in_the_swipe_direction() {
    let ui = app();

    // 短而快：松手位移只有 40px，但最近一个 16ms 采样沿翻页方向走了 40px。
    press(&ui, BEAR_BLANK);
    drag_to(&ui, (240.0, 180.0));
    elapsed(16);
    release(&ui, (240.0, 180.0));
    settle();
    assert_eq!(ui.get_page(), 1, "短而快、方向一致的轻扫应完成翻页");

    // 同样的 40px 松手位移，但最后一个采样是往回走了 30px：不算完成。
    ui.set_page(0);
    settle();
    press(&ui, BEAR_BLANK);
    drag_to(&ui, (210.0, 180.0));
    elapsed(16);
    drag_to(&ui, (240.0, 180.0));
    elapsed(16);
    release(&ui, (240.0, 180.0));
    settle();
    assert_eq!(ui.get_page(), 0, "反向采样不能当成翻页速度");
    assert_eq!(ui.get_pager_x(), 0.0, "滑回原位");

    // 同样的 40px，中间没有采样（速度未知）：距离不够就不翻页。
    press(&ui, BEAR_BLANK);
    drag_to(&ui, (240.0, 180.0));
    release(&ui, (240.0, 180.0));
    settle();
    assert_eq!(ui.get_page(), 0, "没有采样时只剩距离判定");
    assert_eq!(ui.get_pager_x(), 0.0);

    // 慢而不足：26px，分 3 次走完，每 16ms 只走 8-10px。
    press(&ui, BEAR_BLANK);
    drag_to(&ui, (270.0, 180.0));
    elapsed(16);
    drag_to(&ui, (262.0, 180.0));
    elapsed(16);
    drag_to(&ui, (254.0, 180.0));
    elapsed(16);
    release(&ui, (254.0, 180.0));
    settle();
    assert_eq!(ui.get_page(), 0, "慢慢移动 26px 不足以翻页");
    assert_eq!(ui.get_pager_x(), 0.0, "滑回原位");

    // 反方向（设置页往右回主屏）同样要方向一致的速度才算完成。
    ui.set_page(1);
    settle();
    press(&ui, (30.0, 180.0));
    drag_to(&ui, (70.0, 180.0));
    elapsed(16);
    release(&ui, (70.0, 180.0));
    settle();
    assert_eq!(ui.get_page(), 0, "往右的短而快轻扫回到主屏");
}

#[test]
fn vertical_drag_and_pointer_cancel_leave_the_page_alone() {
    let ui = app();
    let counters = Counters::register(&ui);

    press(&ui, BEAR_BLANK);
    drag_to(&ui, (280.0, 220.0));
    elapsed(16);
    release(&ui, (280.0, 220.0));
    settle();
    assert_eq!(ui.get_page(), 0, "竖直拖动不翻页");
    assert_eq!(ui.get_pager_x(), 0.0);

    ui.set_page(1);
    settle();
    press(&ui, SETTINGS_BLANK);
    drag_to(&ui, (250.0, 180.0));
    assert!((ui.get_pager_x() + 440.0).abs() < 0.5, "取消前已经跟手");
    ui.window().dispatch_event(WindowEvent::PointerExited);
    assert_eq!(ui.get_page(), 1, "指针取消不翻页");
    assert_eq!(ui.get_settings_level(), SettingsLevel::Controls);
    settle();
    assert!((ui.get_pager_x() + 360.0).abs() < 0.5, "取消后滑回静止位置");
    assert_eq!(counters.total(), 0, "取消不派发点击");
}

#[test]
fn firmware_release_then_exit_preserves_a_committed_swipe() {
    let ui = app();
    let counters = Counters::register(&ui);
    press(&ui, BEAR_BLANK);
    drag_to(&ui, (180.0, 180.0));
    assert!((ui.get_pager_x() + 100.0).abs() < 0.5, "松手前已经跟手");

    // 板端先松手再报告离开：完成翻页后，离开不能变成取消或派发点击。
    release(&ui, (180.0, 180.0));
    assert_eq!(ui.get_page(), 1, "100px 拖动在松手时完成翻页");
    ui.window().dispatch_event(WindowEvent::PointerExited);
    settle();
    assert_eq!(ui.get_page(), 1, "松手后的退出不能取消已完成翻页");
    assert_eq!(ui.get_settings_level(), SettingsLevel::Controls);
    assert!((ui.get_pager_x() + 360.0).abs() < 0.5, "最终停在设置页");
    assert_eq!(counters.total(), 0, "固件事件顺序不派发任何控件回调");
}

#[test]
fn a_drag_that_starts_on_a_control_neither_pages_nor_presses_it() {
    let ui = app();
    let counters = Counters::register(&ui);
    ui.set_page(1);
    settle();
    let areas = ui.get_hit_areas();
    // 音量先放在中间一档，增大按钮才是可用控件。
    ui.set_volume(80);
    settle();

    let button = center(&areas.volume_up);
    press(&ui, button);
    drag_to(&ui, (button.0 - 60.0, button.1));
    drag_to(&ui, (button.0 - 120.0, button.1));
    elapsed(16);
    release(&ui, (button.0 - 120.0, button.1));
    settle();
    assert_eq!(counters.volume_up.get(), 0, "拖动不触发控件");
    assert_eq!(
        ui.get_settings_level(),
        SettingsLevel::Controls,
        "控件上的拖动不翻页"
    );
    assert_eq!(ui.get_page(), 1);
    assert!((ui.get_pager_x() + 360.0).abs() < 0.5);

    // 从空白处开始的同一段拖动才是导航，而且不派发点击。
    drag(
        &ui,
        SETTINGS_BLANK,
        &[(290.0, 180.0), (250.0, 180.0), (210.0, 180.0)],
    );
    assert_eq!(
        ui.get_settings_level(),
        SettingsLevel::More,
        "空白处拖动翻页"
    );
    assert_eq!(counters.total(), 0, "导航拖动不派发点击");
}

#[test]
fn disabled_controls_still_own_the_press_during_a_drag() {
    let ui = app();
    let counters = Counters::register(&ui);
    let areas = ui.get_hit_areas();
    for (volume, brightness, rect, distance) in [
        (100, 80, &areas.volume_up, -120.0),
        (0, 80, &areas.volume_down, 120.0),
        (80, 100, &areas.brightness_up, -120.0),
        (80, 20, &areas.brightness_down, 120.0),
    ] {
        ui.set_page(1);
        ui.set_settings_level(SettingsLevel::Controls);
        ui.set_volume(volume);
        ui.set_screen_brightness(brightness);
        settle();
        let (x, y) = center(rect);
        drag(&ui, (x, y), &[(x + distance / 2.0, y), (x + distance, y)]);
        assert_eq!(ui.get_page(), 1, "不可用按钮上的拖动不能退回主屏");
        assert_eq!(
            ui.get_settings_level(),
            SettingsLevel::Controls,
            "不可用按钮上的拖动不能进入次级页"
        );
        assert!((ui.get_pager_x() + 360.0).abs() < 0.5);
        assert_eq!(ui.get_volume(), volume);
        assert_eq!(ui.get_screen_brightness(), brightness);
        assert_eq!(counters.total(), 0, "不可用按钮不派发任何回调");
    }
}

#[test]
fn settings_content_and_controls_stay_inside_the_round_screen() {
    let ui = app();
    let areas = ui.get_hit_areas();

    // 所有控件在两个设置层级上都要能按、且落在圆屏安全区内。
    let controls = [
        ("volume-down", &areas.volume_down),
        ("volume-up", &areas.volume_up),
        ("brightness-down", &areas.brightness_down),
        ("brightness-up", &areas.brightness_up),
        ("more-entry", &areas.more_entry),
        ("more-back", &areas.more_back),
        ("wifi-entry", &areas.wifi_entry),
        ("intercom-entry", &areas.intercom_entry),
        ("clock-entry", &areas.clock_entry),
        ("wifi-back", &areas.wifi_back),
    ];
    for (name, rect) in controls {
        assert!(rect.width >= 44.0, "{name} 命中区宽度应至少 44px");
        assert!(rect.height >= 44.0, "{name} 命中区高度应至少 44px");
        for (x, y) in [
            (rect.x, rect.y),
            (rect.x + rect.width, rect.y),
            (rect.x, rect.y + rect.height),
            (rect.x + rect.width, rect.y + rect.height),
        ] {
            let distance = ((x - 180.0).powi(2) + (y - 180.0).powi(2)).sqrt();
            assert!(distance <= 178.0, "{name} 的角 ({x}, {y}) 越出圆屏安全区");
        }
    }

    // 每一层画出来的内容都留在半径 178 的圆内。页面底色取该层的一块空白：
    // 控件层取分页点下方，次级页取返回胶囊与行之间。
    for (level, blank) in [
        (SettingsLevel::Controls, (180u32, 330u32)),
        (SettingsLevel::More, (180, 80)),
        (SettingsLevel::Wifi, (40, 180)),
    ] {
        ui.set_page(1);
        ui.set_settings_level(level);
        settle();
        let frame = snapshot(&ui);
        let background = frame.pixel(blank.0, blank.1);
        for y in 0..360u32 {
            for x in 0..360u32 {
                if !frame.differs(x, y, background, 2) {
                    continue;
                }
                let distance = ((x as f32 - 180.0).powi(2) + (y as f32 - 180.0).powi(2)).sqrt();
                assert!(
                    distance <= 178.0,
                    "{level:?} 层内容越出圆屏安全区：({x}, {y})"
                );
            }
        }
        if level == SettingsLevel::Controls {
            // 两张卡片和四个按钮真的画出来了：按钮中心与卡片标题行都不是底色。
            for rect in [
                &areas.volume_down,
                &areas.volume_up,
                &areas.brightness_down,
                &areas.brightness_up,
            ] {
                let (x, y) = center(rect);
                assert!(
                    frame.differs(x as u32, y as u32, background, 2),
                    "调节按钮应画出内容"
                );
            }
            assert!(
                frame.differs(180, 66 + 20, background, 2),
                "音量卡应画出标题行"
            );
            assert!(
                frame.differs(180, 160 + 20, background, 2),
                "亮度卡应画出标题行"
            );
        }
    }
}

#[test]
fn battery_unknown_is_not_shown_as_zero_percent() {
    let ui = app();
    ui.set_page(1);
    ui.set_battery_status("57%".into());
    settle();
    let known = snapshot(&ui);

    ui.set_battery_status("0%".into());
    settle();
    let zero = snapshot(&ui);

    ui.set_battery_status("".into());
    settle();
    let unknown = snapshot(&ui);

    let battery = |before: &Frame, after: &Frame| {
        differences(
            before,
            after,
            &HitRect {
                x: 206.0,
                y: 36.0,
                width: 74.0,
                height: 24.0,
            },
        )
    };
    assert!(battery(&known, &zero) > 0, "读数应改变顶部电池显示");
    assert!(
        battery(&zero, &unknown) > 0,
        "没有读数不能画成 0%：两者应显示不同"
    );

    ui.set_battery_status("57%".into());
    ui.set_battery_charging(true);
    settle();
    let charging = snapshot(&ui);
    let green = (206..280)
        .flat_map(|x| (36..60).map(move |y| (x, y)))
        .filter(|&(x, y)| {
            let [r, g, b, _] = charging.pixel(x, y);
            g > r.saturating_add(40) && g > b.saturating_add(40)
        })
        .count();
    assert!(green > 0, "充电中应显示绿色电量填充");
}

#[test]
fn wifi_qr_stays_dark_on_light_with_a_quiet_zone() {
    let ui = app();
    ui.set_page(1);
    ui.set_settings_level(SettingsLevel::Wifi);
    ui.set_wifi_qr(module_image(21, 4, 2));
    ui.set_qr_ready(true);
    settle();

    let frame = snapshot(&ui);
    // 卡片四角是浅色：二维码底色不随深色主题反色。
    for (x, y) in [(110u32, 116u32), (246, 116), (110, 252), (246, 252)] {
        assert!(frame.light(x, y), "二维码卡片应为浅色：({x}, {y})");
    }

    let mut bounds: Option<(u32, u32, u32, u32)> = None;
    // 只扫描码图区域；深色主题下卡片圆角之外也是深色，不能当作码点。
    for y in 124..248u32 {
        for x in 118..242u32 {
            if !frame.dark(x, y) {
                continue;
            }
            bounds = Some(match bounds {
                None => (x, y, x, y),
                Some((min_x, min_y, max_x, max_y)) => {
                    (min_x.min(x), min_y.min(y), max_x.max(x), max_y.max(y))
                }
            });
        }
    }
    let (min_x, min_y, max_x, max_y) = bounds.expect("二维码应有深色码点");
    // 留白必须真的浅色；避开卡片圆角，逐像素检查码点四周的四条边。
    for y in min_y..=max_y {
        for x in (106..min_x).chain(max_x + 1..254) {
            assert!(frame.light(x, y), "二维码左右留白应为浅色：({x}, {y})");
        }
    }
    for x in min_x..=max_x {
        for y in (112..min_y).chain(max_y + 1..260) {
            assert!(frame.light(x, y), "二维码上下留白应为浅色：({x}, {y})");
        }
    }
    assert!(
        min_x > 106 && min_y > 112 && max_x < 253 && max_y < 259,
        "码点画在卡片里"
    );

    // 安静区：码点到卡片边缘的浅色留白不少于 4 个模块。
    let module = (max_x - min_x + 1) as f32 / 21.0;
    let margin = (min_x - 106) as f32;
    assert!(
        margin >= 4.0 * module,
        "码点左侧留白 {margin}px 不足 4 个模块（{module}px）"
    );
    let margin = (253 - max_x) as f32;
    assert!(
        margin >= 4.0 * module,
        "码点右侧留白 {margin}px 不足 4 个模块（{module}px）"
    );
    let margin = (min_y - 112) as f32;
    assert!(
        margin >= 4.0 * module,
        "码点上侧留白 {margin}px 不足 4 个模块（{module}px）"
    );
    let margin = (259 - max_y) as f32;
    assert!(
        margin >= 4.0 * module,
        "码点下侧留白 {margin}px 不足 4 个模块（{module}px）"
    );
}

/// 造一张和固件同形的二维码图：深色码点、浅色底、四周留白。
fn module_image(modules: u32, scale: u32, quiet: u32) -> slint::Image {
    let side = (modules + quiet * 2) * scale;
    let mut buffer = slint::SharedPixelBuffer::<slint::Rgb8Pixel>::new(side, side);
    for (index, pixel) in buffer.make_mut_slice().iter_mut().enumerate() {
        let x = index as u32 % side / scale;
        let y = index as u32 / side / scale;
        let inside = x >= quiet && y >= quiet && x < quiet + modules && y < quiet + modules;
        let dark = inside && (x + y).is_multiple_of(2);
        *pixel = if dark {
            slint::Rgb8Pixel::new(0, 0, 0)
        } else {
            slint::Rgb8Pixel::new(255, 255, 255)
        };
    }
    slint::Image::from_rgb8(buffer)
}
