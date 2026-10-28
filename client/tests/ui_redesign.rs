//! 客户端界面契约：翻页、回调、七态熊脸、设置几何与电池状态。
//!
//! 测试只走 `AppWindow` 的公开属性、回调与渲染结果，不碰组件内部变量。
#![cfg(feature = "ui")]

slint::include_modules!();

#[path = "../src/face_ui.rs"]
mod face_ui;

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

/// 推进 400ms 模拟时间，让 220ms 翻页动画走完。
fn settle() {
    i_slint_backend_testing::mock_elapsed_time(Duration::from_millis(400));
}

fn swipe(ui: &AppWindow, from: (f32, f32), to: (f32, f32)) {
    let window = ui.window();
    let at = |(x, y)| slint::LogicalPosition::new(x, y);
    window.dispatch_event(WindowEvent::PointerMoved { position: at(from) });
    window.dispatch_event(WindowEvent::PointerPressed {
        position: at(from),
        button: PointerEventButton::Left,
    });
    window.dispatch_event(WindowEvent::PointerMoved {
        position: at(((from.0 + to.0) / 2.0, (from.1 + to.1) / 2.0)),
    });
    window.dispatch_event(WindowEvent::PointerMoved { position: at(to) });
    window.dispatch_event(WindowEvent::PointerReleased {
        position: at(to),
        button: PointerEventButton::Left,
    });
    settle();
}

fn tap(ui: &AppWindow, at: (f32, f32)) {
    swipe(ui, at, at);
}

struct Frame {
    width: u32,
    height: u32,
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
}

fn snapshot(ui: &AppWindow) -> Frame {
    let pixels = ui.window().take_snapshot().expect("快照");
    Frame {
        width: pixels.width(),
        height: pixels.height(),
        pixels,
    }
}

/// 找到一块区域里与背景不同的像素包围盒：(min-x, min-y, max-x, max-y)。
fn bounds(
    frame: &Frame,
    x_range: (u32, u32),
    y_range: (u32, u32),
    reference: [u8; 4],
    threshold: i32,
) -> Option<(u32, u32, u32, u32)> {
    let mut found: Option<(u32, u32, u32, u32)> = None;
    for y in y_range.0..y_range.1 {
        for x in x_range.0..x_range.1 {
            if frame.differs(x, y, reference, threshold) {
                found = Some(match found {
                    None => (x, y, x, y),
                    Some((min_x, min_y, max_x, max_y)) => {
                        (min_x.min(x), min_y.min(y), max_x.max(x), max_y.max(y))
                    }
                });
            }
        }
    }
    found
}

#[test]
fn swipe_navigates_between_pages() {
    let ui = app();

    // 向左轻扫：主界面 → 设置页。
    swipe(&ui, (280.0, 180.0), (180.0, 180.0));
    assert_eq!(ui.get_page(), 1, "向左轻扫应进入设置页");

    // 向右轻扫：设置页 → 主界面。
    swipe(&ui, (80.0, 180.0), (200.0, 180.0));
    assert_eq!(ui.get_page(), 0, "向右轻扫应回到主界面");

    // 位移不够：不翻页。
    swipe(&ui, (200.0, 180.0), (170.0, 180.0));
    assert_eq!(ui.get_page(), 0, "20px 的位移不算轻扫");

    // 竖直位移更大：不翻页。
    swipe(&ui, (280.0, 120.0), (220.0, 260.0));
    assert_eq!(ui.get_page(), 0, "竖直滑动不翻页");

    // 键盘方向键与轻扫等价。
    ui.window().dispatch_event(WindowEvent::KeyPressed {
        text: '\u{F703}'.into(),
    });
    settle();
    assert_eq!(ui.get_page(), 1, "右方向键进入设置页");
    ui.window().dispatch_event(WindowEvent::KeyPressed {
        text: '\u{F702}'.into(),
    });
    settle();
    assert_eq!(ui.get_page(), 0, "左方向键回到主界面");
}

#[test]
fn taps_dispatch_the_settings_callbacks() {
    let ui = app();
    let wifi = Rc::new(Cell::new(0));
    let volume = Rc::new(Cell::new(0));
    let intercom = Rc::new(Cell::new(0));
    let clock = Rc::new(Cell::new(0));
    let brightness = Rc::new(Cell::new(0));

    let counter = |cell: &Rc<Cell<u32>>| {
        let cell = cell.clone();
        move || cell.set(cell.get() + 1)
    };
    ui.on_wifi_opened(counter(&wifi));
    ui.on_volume_tapped(counter(&volume));
    ui.on_intercom_mode_tapped(counter(&intercom));
    ui.on_clock_format_tapped(counter(&clock));
    ui.on_brightness_tapped(counter(&brightness));

    ui.set_page(1);
    settle();

    // 5 张卡片：y = 62 + index * 48，高 42；点在卡片中线。
    for (index, cell) in [&volume, &intercom, &clock, &brightness]
        .into_iter()
        .enumerate()
    {
        let y = 62.0 + (index as f32 + 1.0) * 48.0 + 21.0;
        tap(&ui, (180.0, y));
        assert_eq!(cell.get(), 1, "第 {} 行应触发对应回调", index + 1);
    }

    tap(&ui, (180.0, 83.0));
    assert_eq!(wifi.get(), 1, "Wi-Fi 卡片应触发 wifi-opened");
    assert!(ui.get_wifi_open(), "Wi-Fi 卡片应滑入配网页");

    // 返回胶囊把配网页收起来。
    tap(&ui, (180.0, 41.0));
    assert!(!ui.get_wifi_open(), "点返回应退出配网页");
}

#[test]
fn home_renders_a_bear_with_integrated_ears_and_no_status_badge() {
    let ui = app();
    let frame = snapshot(&ui);
    let black = |x, y| {
        let [r, g, b, _] = frame.pixel(x, y);
        r < 25 && g < 25 && b < 25
    };
    assert!(black(180, 215), "熊脸应有黑色身体");
    for x in [105, 255] {
        assert!(black(x, 105), "耳朵应伸出头顶");
        assert!((105..175).all(|y| black(x, y)), "耳朵应融入身体轮廓");
    }
    let background = frame.pixel(180, 50);
    assert!(
        (270..300).all(|y| (120..240).all(|x| !frame.differs(x, y, background, 2))),
        "脸下方不应再显示状态徽标"
    );
    for y in 0..360u32 {
        for x in 0..360u32 {
            let dx = x as f32 - 180.0;
            let dy = y as f32 - 180.0;
            if dx * dx + dy * dy > 181.0 * 181.0 {
                assert!(
                    !frame.differs(x, y, frame.pixel(2, 2), 2),
                    "圆屏外不应出现内容"
                );
            }
        }
    }
}

#[test]
fn face_states_and_decorative_motion_render_deterministically() {
    use protocol::BusinessState;
    let ui = app();
    let mut frames = Vec::new();
    for state in [
        BusinessState::Offline,
        BusinessState::Connecting,
        BusinessState::Listening,
        BusinessState::Thinking,
        BusinessState::Working,
        BusinessState::Speaking,
        BusinessState::Error,
    ] {
        ui.set_talk_state(state.into());
        let mut driver = face_ui::FaceDriver::new(state);
        driver.render(&ui, 0.25);
        let first = snapshot(&ui);
        driver.render(&ui, 0.25);
        assert_eq!(
            first.pixels.as_bytes(),
            snapshot(&ui).pixels.as_bytes(),
            "固定场景和时间应可重复"
        );
        assert_eq!(ui.get_talk_state(), UiBusinessState::from(state));
        frames.push(first);
    }
    for (index, frame) in frames.iter().enumerate() {
        for other in &frames[..index] {
            assert_ne!(
                frame.pixels.as_bytes(),
                other.pixels.as_bytes(),
                "七态应可辨认"
            );
        }
    }

    for state in [
        BusinessState::Listening,
        BusinessState::Thinking,
        BusinessState::Working,
    ] {
        ui.set_talk_state(state.into());
        let mut driver = face_ui::FaceDriver::new(state);
        driver.render(&ui, 3.3);
        let open = snapshot(&ui);
        driver.render(&ui, 3.6);
        let blink = snapshot(&ui);
        let white_pixels = |frame: &Frame| {
            (130..225)
                .flat_map(|y| (100..260).map(move |x| (x, y)))
                .filter(|&(x, y)| {
                    let [r, g, b, _] = frame.pixel(x, y);
                    r > 240 && g > 240 && b > 240
                })
                .count()
        };
        assert!(
            white_pixels(&blink) < white_pixels(&open) / 2,
            "等待期间应眨眼"
        );
        assert_eq!(
            ui.get_talk_state(),
            UiBusinessState::from(state),
            "眨眼不改变业务态"
        );
    }
    ui.set_talk_state(UiBusinessState::Listening);
    let mut driver = face_ui::FaceDriver::new(BusinessState::Listening);
    driver.render(&ui, 6.0);
    let looking = snapshot(&ui);
    driver.render(&ui, 6.5);
    assert_ne!(
        looking.pixels.as_bytes(),
        snapshot(&ui).pixels.as_bytes(),
        "聆听时偶尔移开视线"
    );
    assert_eq!(ui.get_talk_state(), UiBusinessState::Listening);
}

#[test]
fn error_eyes_slant_in_opposite_directions() {
    let ui = app();
    ui.set_talk_state(UiBusinessState::Error);
    let mut driver = face_ui::FaceDriver::new(protocol::BusinessState::Error);
    driver.render(&ui, 0.25);
    let frame = snapshot(&ui);
    let white_center_y = |from, to| {
        let mut count = 0;
        let mut total = 0;
        for x in from..to {
            for y in 150..205 {
                let [r, g, b, _] = frame.pixel(x, y);
                if r > 240 && g > 240 && b > 240 {
                    total += y;
                    count += 1;
                }
            }
        }
        assert!(count > 0, "异常表情应画出白眼");
        total as f32 / count as f32
    };
    assert!(
        (white_center_y(143, 152) - white_center_y(128, 137)).abs() > 3.0,
        "异常左眼应明显倾斜，而非睡着的水平眯眼"
    );
    assert!(
        (white_center_y(223, 232) - white_center_y(208, 217)).abs() > 3.0,
        "异常右眼应明显倾斜"
    );
    let left_slope = white_center_y(143, 152) - white_center_y(128, 137);
    let right_slope = white_center_y(223, 232) - white_center_y(208, 217);
    assert!(left_slope * right_slope < 0.0, "异常双眼应朝相反方向倾斜");
}

#[test]
fn interrupted_face_transition_starts_at_the_displayed_pose() {
    let ui = app();
    let mut driver = face_ui::FaceDriver::new(protocol::BusinessState::Offline);
    driver.render(&ui, 0.0);
    ui.set_talk_state(UiBusinessState::Listening);
    driver.render(&ui, 1.0);
    driver.render(&ui, 1.09);
    let midway = snapshot(&ui);
    ui.set_talk_state(UiBusinessState::Working);
    driver.render(&ui, 1.09);
    assert_eq!(
        midway.pixels.as_bytes(),
        snapshot(&ui).pixels.as_bytes(),
        "连续切态应承接当前画面"
    );
    driver.render(&ui, 1.5);
    assert_ne!(
        midway.pixels.as_bytes(),
        snapshot(&ui).pixels.as_bytes(),
        "转场应继续走向新表情"
    );
}

#[test]
fn settings_cards_sit_inside_the_safe_circle() {
    let ui = app();
    ui.set_page(1);
    settle();
    let frame = snapshot(&ui);
    let background = frame.pixel(180, 55);

    // 每张卡片中线一行都要画出卡片，行间空隙是底色。
    for index in 0..5u32 {
        let y = 62 + index * 48 + 21;
        let (min_x, _, max_x, _) = bounds(&frame, (40, 320), (y, y + 1), background, 2)
            .unwrap_or_else(|| panic!("第 {index} 张卡片没有画出来"));
        assert!(
            (58..=64).contains(&min_x) && (296..=302).contains(&max_x),
            "第 {index} 张卡片应占 x 60..300，实际 {min_x}..{max_x}"
        );
        assert!(
            frame.differs(180, y, background, 2),
            "第 {index} 张卡片中心应有内容"
        );
    }
    for gap in [104u32, 152, 200, 248] {
        assert!(
            !frame.differs(70, gap, background, 1),
            "y={gap} 是行间空隙，不应有卡片"
        );
    }

    // 最后一张卡片收在 y = 296；再往下是空白，直到分页点。
    assert!(!frame.differs(180, 297, background, 1));

    // 整个设置页的内容都落在圆屏的内切圆里，不会被圆形边框裁掉。
    for y in 0..360u32 {
        for x in 0..360u32 {
            if !frame.differs(x, y, background, 2) {
                continue;
            }
            let dx = x as f32 - 180.0;
            let dy = y as f32 - 180.0;
            assert!(
                (dx * dx + dy * dy).sqrt() <= 178.0,
                "设置页内容越出圆屏：({x}, {y})"
            );
        }
    }
}

#[test]
fn battery_indicator_follows_the_bindings() {
    let ui = app();
    ui.set_page(1);
    ui.set_battery_status("57%".into());
    settle();

    let idle = snapshot(&ui);
    let battery_drawn =
        (230..300).any(|x| (28..60).any(|y| idle.differs(x, y, idle.pixel(2, 2), 30)));
    assert!(battery_drawn, "电池状态应画在设置页顶部");

    ui.set_battery_charging(true);
    settle();
    let charging = snapshot(&ui);
    // 充电时填充变成绿色；未充电时是灰色。
    let mut green_pixels = 0;
    for x in 180..320 {
        for y in 28..60 {
            let [r, g, b, _] = charging.pixel(x, y);
            if g > r.saturating_add(40) && g > b.saturating_add(40) {
                green_pixels += 1;
            }
        }
    }
    assert!(green_pixels > 0, "充电中应显示绿色电量填充");
    let changed = (230..300).any(|x| {
        (28..60).any(|y| {
            let before = idle.pixel(x, y);
            let after = charging.pixel(x, y);
            before != after
        })
    });
    assert!(changed, "充电状态应改变顶部电池显示");
}

#[test]
fn touch_wakes_the_screen_and_sleep_blanks_the_panel() {
    let ui = app();
    let wakes = Rc::new(Cell::new(0));
    {
        let wakes = wakes.clone();
        ui.on_screen_wake(move || wakes.set(wakes.get() + 1));
    }

    tap(&ui, (180.0, 180.0));
    assert_eq!(wakes.get(), 1, "触摸按下应触发 screen-wake");

    // 熄屏时界面不再画内容。
    ui.set_screen_asleep(true);
    settle();
    let dark = snapshot(&ui);
    assert!(
        !dark.differs(180, 180, dark.pixel(2, 2), 8),
        "熄屏后不应留下界面内容"
    );

    tap(&ui, (60.0, 60.0));
    assert_eq!(wakes.get(), 2, "熄屏后触摸仍应唤醒");
}
