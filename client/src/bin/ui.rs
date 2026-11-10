//! 客户端界面测试快照与交互测试夹具。
//!
//! `URSA_UI_SCREENSHOT` saves a software snapshot; `URSA_UI_CAPTURE_SECONDS`
//! saves a numbered 60fps sequence in that directory, replaying fixed 1/60s steps.
//! 背光由 `screen-brightness` / `screen-asleep` 两个属性表示，宿主没有真背光，
//! 这里只做与固件同一套的闲置熄屏状态机。

slint::include_modules!();

#[path = "../face_ui.rs"]
mod face_ui;

#[path = "../ui_settings.rs"]
mod ui_settings;

use protocol::BusinessState;
use ui_settings::{
    DEFAULT_BRIGHTNESS, DEFAULT_VOLUME, next_clock_format, step_brightness, step_volume,
};

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

/// 闲置这么久没有触控和音频就熄屏；`URSA_UI_IDLE_SECS` 只用于手工验证。
fn idle_sleep() -> Duration {
    let seconds = std::env::var("URSA_UI_IDLE_SECS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(60);
    Duration::from_secs(seconds)
}

static AWAKE: AtomicBool = AtomicBool::new(true);
static LAST_ACTIVITY: LazyLock<Mutex<Instant>> = LazyLock::new(|| Mutex::new(Instant::now()));

fn main() {
    let screenshot = std::env::var("URSA_UI_SCREENSHOT").ok();
    if screenshot.is_some() {
        slint::BackendSelector::new()
            .renderer_name("software".into())
            .select()
            .unwrap_or_else(|err| {
                eprintln!("{err}");
                std::process::exit(1);
            });
    }
    let ui = AppWindow::new().unwrap_or_else(|err| {
        eprintln!("{err}");
        std::process::exit(1);
    });
    ui.set_intercom_mode(protocol::intercom_mode().as_str().into());
    ui.set_volume(DEFAULT_VOLUME);
    ui.set_screen_brightness(DEFAULT_BRIGHTNESS);
    ui.on_intercom_mode_tapped({
        let weak = ui.as_weak();
        move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            let mode = protocol::toggle_intercom_mode();
            ui.set_intercom_mode(mode.as_str().into());
        }
    });
    ui.on_volume_up(volume_step(&ui, true));
    ui.on_volume_down(volume_step(&ui, false));
    ui.on_brightness_up(brightness_step(&ui, true));
    ui.on_brightness_down(brightness_step(&ui, false));
    ui.on_clock_format_tapped({
        let weak = ui.as_weak();
        move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            let next = next_clock_format(ui.get_clock_format().as_str());
            ui.set_clock_format(next.into());
        }
    });
    ui.on_screen_wake({
        let weak = ui.as_weak();
        move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            note_activity(&ui);
        }
    });

    let initial = std::env::var("URSA_UI_STATE")
        .map(|value| parse_state(&value))
        .unwrap_or(Ok(BusinessState::Offline))
        .unwrap_or_else(preview_error);
    ui.set_talk_state(initial.into());
    let frozen = std::env::var("URSA_UI_TIME")
        .ok()
        .map(|value| parse_time(&value).unwrap_or_else(preview_error));
    let transitions = std::env::var("URSA_UI_TRANSITIONS")
        .ok()
        .map(|value| parse_transitions(&value))
        .unwrap_or(Ok(Vec::new()))
        .unwrap_or_else(preview_error);
    let mut driver = face_ui::FaceDriver::new(initial);
    let mut scene = Scene {
        transitions,
        index: 0,
        raw: initial,
        debounce: (std::env::var("URSA_UI_DEBOUNCE").ok().as_deref() == Some("1"))
            .then(protocol::debounce::StateDebouncer::default),
        next_presentation_ms: 0,
        output: initial,
    };
    render_scene(&ui, &mut driver, &mut scene, 0.0);
    if let Ok(page) = std::env::var("URSA_UI_PAGE")
        && let Ok(page) = page.parse()
    {
        ui.set_page(page);
    }
    if std::env::var("URSA_UI_WIFI").ok().as_deref() == Some("1") {
        ui.set_page(1);
        ui.set_settings_level(SettingsLevel::Wifi);
    }
    if std::env::var("URSA_UI_MORE").ok().as_deref() == Some("1") {
        ui.set_page(1);
        ui.set_settings_level(SettingsLevel::More);
    }
    if let Ok(battery) = std::env::var("URSA_UI_BATTERY") {
        ui.set_battery_status(battery.into());
    }
    if std::env::var("URSA_UI_CHARGING").ok().as_deref() == Some("1") {
        ui.set_battery_charging(true);
    }

    if let Some(path) = screenshot {
        ui.window().set_size(slint::LogicalSize::new(360.0, 360.0));
        if let Ok(duration) = std::env::var("URSA_UI_CAPTURE_SECONDS") {
            let duration = parse_time(&duration).unwrap_or_else(preview_error);
            if duration == 0.0 {
                preview_error::<()>("Capture duration must be positive".into());
            }
            std::fs::create_dir_all(&path).unwrap_or_else(|err| preview_error(err.to_string()));
            for frame in 0..(duration * 60.0).ceil() as u64 {
                let time = frame as f64 / 60.0;
                render_scene(&ui, &mut driver, &mut scene, time);
                save_snapshot(
                    &ui,
                    &std::path::Path::new(&path).join(format!("{frame:05}.png")),
                );
            }
        } else {
            let time = frozen.unwrap_or(0.0);
            for frame in 1..=(time * 60.0).floor() as u64 {
                render_scene(&ui, &mut driver, &mut scene, frame as f64 / 60.0);
            }
            if time * 60.0 != (time * 60.0).floor() {
                render_scene(&ui, &mut driver, &mut scene, time);
            }
            save_snapshot(&ui, std::path::Path::new(&path));
        }
        return;
    }
    if let Some(time) = frozen {
        for frame in 1..=(time * 60.0).floor() as u64 {
            render_scene(&ui, &mut driver, &mut scene, frame as f64 / 60.0);
        }
        render_scene(&ui, &mut driver, &mut scene, time);
    }

    let animation = std::rc::Rc::new(slint::Timer::default());
    if frozen.is_none() {
        let weak = ui.as_weak();
        let epoch = Instant::now();
        let animation_weak = std::rc::Rc::downgrade(&animation);
        animation.start(
            slint::TimerMode::Repeated,
            face_ui::timer_interval(),
            move || {
                let Some(ui) = weak.upgrade() else {
                    return;
                };
                if let Some(timer) = animation_weak.upgrade() {
                    let interval = face_ui::timer_interval();
                    if timer.interval() != interval {
                        timer.set_interval(interval);
                    }
                }
                let visible = face_ui::face_visible(&ui);
                let seconds = epoch.elapsed().as_secs_f64();
                face_ui::set_visible(visible);
                if visible {
                    render_scene(&ui, &mut driver, &mut scene, seconds);
                } else {
                    driver.skip(seconds);
                }
            },
        );
    }

    let sleepy = ui.as_weak();
    let timer = slint::Timer::default();
    timer.start(
        slint::TimerMode::Repeated,
        Duration::from_millis(250),
        move || {
            let Some(ui) = sleepy.upgrade() else {
                return;
            };
            poll_idle(&ui);
        },
    );

    let _ = timer;
    if let Err(err) = ui.run() {
        eprintln!("{err}");
        std::process::exit(1);
    }
    std::mem::forget(timer);
}

fn preview_error<T>(message: String) -> T {
    eprintln!("{message}");
    std::process::exit(1);
}

fn parse_state(value: &str) -> Result<BusinessState, String> {
    match value {
        "Offline" => Ok(BusinessState::Offline),
        "Connecting" => Ok(BusinessState::Connecting),
        "Listening" => Ok(BusinessState::Listening),
        "Thinking" => Ok(BusinessState::Thinking),
        "Working" => Ok(BusinessState::Working),
        "Speaking" => Ok(BusinessState::Speaking),
        "Error" => Ok(BusinessState::Error),
        _ => Err(format!("Invalid face state: {value}")),
    }
}

fn parse_time(value: &str) -> Result<f64, String> {
    value
        .parse::<f64>()
        .ok()
        .filter(|time| time.is_finite() && *time >= 0.0)
        .ok_or_else(|| format!("Invalid nonnegative face time: {value}"))
}

fn parse_transitions(value: &str) -> Result<Vec<(f64, BusinessState)>, String> {
    let mut transitions = Vec::new();
    for event in value.split(',') {
        let (time, state) = event
            .split_once(':')
            .ok_or_else(|| format!("Invalid transition: {event}"))?;
        let time = parse_time(time)?;
        if transitions
            .last()
            .is_some_and(|(previous, _)| *previous > time)
        {
            return Err("Face transitions must be chronological".into());
        }
        transitions.push((time, parse_state(state)?));
    }
    Ok(transitions)
}

struct Scene {
    transitions: Vec<(f64, BusinessState)>,
    index: usize,
    raw: BusinessState,
    debounce: Option<protocol::debounce::StateDebouncer>,
    next_presentation_ms: u64,
    output: BusinessState,
}

fn render_scene(ui: &AppWindow, driver: &mut face_ui::FaceDriver, scene: &mut Scene, time: f64) {
    let now_ms = (time * 1000.0).round() as u64;
    if let Some(debounce) = scene.debounce.as_mut() {
        while scene.next_presentation_ms <= now_ms {
            while let Some(&(at, state)) = scene.transitions.get(scene.index) {
                if at * 1000.0 > scene.next_presentation_ms as f64 {
                    break;
                }
                scene.raw = state;
                scene.index += 1;
            }
            scene.output = debounce.update(scene.raw, scene.next_presentation_ms);
            scene.next_presentation_ms += 33;
        }
    } else {
        while let Some(&(at, state)) = scene.transitions.get(scene.index) {
            if at > time {
                break;
            }
            scene.raw = state;
            scene.index += 1;
        }
        scene.output = scene.raw;
    }
    ui.set_talk_state(scene.output.into());
    driver.render(ui, time);
}

fn save_snapshot(ui: &AppWindow, path: &std::path::Path) {
    let image = ui
        .window()
        .take_snapshot()
        .unwrap_or_else(|err| preview_error(err.to_string()));
    image::save_buffer(
        path,
        image.as_bytes(),
        image.width(),
        image.height(),
        image::ExtendedColorType::Rgba8,
    )
    .unwrap_or_else(|err| preview_error(err.to_string()));
}

/// 设置里的音量按钮：按一下走一档，界面自己按当前值决定按钮是否可用。
/// 改档也是一次活动，和亮度一样要把闲置熄屏的计时清零。
fn volume_step(ui: &AppWindow, up: bool) -> impl Fn() + 'static {
    let weak = ui.as_weak();
    move || {
        let Some(ui) = weak.upgrade() else {
            return;
        };
        let volume = step_volume(ui.get_volume(), up);
        ui.set_volume(volume);
        note_activity(&ui);
    }
}

/// 设置里的亮度按钮：改档同时算一次活动，熄着屏也亮起来。
fn brightness_step(ui: &AppWindow, up: bool) -> impl Fn() + 'static {
    let weak = ui.as_weak();
    move || {
        let Some(ui) = weak.upgrade() else {
            return;
        };
        let brightness = step_brightness(ui.get_screen_brightness(), up);
        ui.set_screen_brightness(brightness);
        note_activity(&ui);
    }
}

/// 触控或按键：清零闲置计时，熄屏了就恢复背光。
fn note_activity(ui: &AppWindow) {
    *LAST_ACTIVITY.lock().expect("idle") = Instant::now();
    if !AWAKE.swap(true, Ordering::Relaxed) {
        ui.set_screen_asleep(false);
        eprintln!("屏幕唤醒 亮度{}%", ui.get_screen_brightness());
    }
}

/// 没有触控、没有音频，超过 60 秒就把屏幕熄掉。
fn poll_idle(ui: &AppWindow) {
    let idle = {
        let mut last = LAST_ACTIVITY.lock().expect("idle");
        if ui.get_talk_state() != UiBusinessState::Offline {
            *last = Instant::now();
        }
        last.elapsed()
    };
    if idle >= idle_sleep() && AWAKE.swap(false, Ordering::Relaxed) {
        ui.set_screen_asleep(true);
        eprintln!("闲置熄屏");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        AppWindow::new().expect("界面")
    }

    /// 把上次活动时间推到熄屏门限之前，用来确认调节真的把计时清零了。
    fn age_idle() {
        *LAST_ACTIVITY.lock().expect("idle") = Instant::now() - idle_sleep();
    }

    fn idle_age() -> Duration {
        LAST_ACTIVITY.lock().expect("idle").elapsed()
    }

    #[test]
    fn settings_changes_refresh_the_idle_deadline() {
        let ui = app();
        ui.on_volume_up(volume_step(&ui, true));
        ui.on_brightness_up(brightness_step(&ui, true));
        ui.set_volume(80);
        ui.set_screen_brightness(60);

        age_idle();
        ui.invoke_volume_up();
        assert_eq!(ui.get_volume(), 100, "音量按一下走一档");
        assert!(
            idle_age() < Duration::from_secs(1),
            "音量调节要算一次活动，不能刚调完就熄屏"
        );

        age_idle();
        ui.invoke_brightness_up();
        assert_eq!(ui.get_screen_brightness(), 80, "亮度按一下走一档");
        assert!(idle_age() < Duration::from_secs(1), "亮度调节要算一次活动");
    }
}
