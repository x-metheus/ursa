//! 客户端界面测试快照与交互测试夹具。
//!
//! `URSA_UI_SCREENSHOT` saves a software snapshot; `URSA_UI_CAPTURE_SECONDS`
//! saves a numbered 60fps sequence in that directory, replaying fixed 1/60s steps.
//! 背光由 `screen-brightness` / `screen-asleep` 两个属性表示，宿主没有真背光，
//! 这里只做与固件同一套的闲置熄屏状态机。

slint::include_modules!();

#[path = "../face_ui.rs"]
mod face_ui;
use protocol::BusinessState;

use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};

/// 设置里的音量档，与 `ursa_loopback::VOLUME_STEPS` 同一组；从满格往下走。
const VOLUME_STEPS: [i32; 6] = [100, 80, 60, 40, 20, 0];
/// 设置里的亮度档。
const BRIGHTNESS_STEPS: [i32; 5] = [100, 80, 60, 40, 20];
/// 闲置这么久没有触控和音频就熄屏；`URSA_UI_IDLE_SECS` 只用于手工验证。
fn idle_sleep() -> Duration {
    let seconds = std::env::var("URSA_UI_IDLE_SECS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(60);
    Duration::from_secs(seconds)
}

static VOLUME: AtomicI32 = AtomicI32::new(100);
static BRIGHTNESS: AtomicI32 = AtomicI32::new(80);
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
    set_setting_detail(&ui, "对讲模式", protocol::intercom_mode().as_str());
    ui.on_intercom_mode_tapped({
        let weak = ui.as_weak();
        move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            let mode = protocol::toggle_intercom_mode();
            set_setting_detail(&ui, "对讲模式", mode.as_str());
        }
    });
    ui.on_volume_tapped({
        let weak = ui.as_weak();
        move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            let volume = step(&VOLUME, &VOLUME_STEPS);
            set_setting_detail(&ui, "喇叭音量", &volume.to_string());
        }
    });
    ui.on_clock_format_tapped({
        let weak = ui.as_weak();
        move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            toggle_setting_detail(&ui, "时钟", "24小时制", "12小时制");
        }
    });
    ui.on_brightness_tapped({
        let weak = ui.as_weak();
        move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            let brightness = step(&BRIGHTNESS, &BRIGHTNESS_STEPS);
            ui.set_screen_brightness(brightness);
            set_setting_detail(&ui, "屏幕亮度", &format!("{brightness}%"));
            note_activity(&ui);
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
        ui.set_wifi_open(true);
    }
    if let Ok(battery) = std::env::var("URSA_UI_BATTERY") {
        ui.set_battery_status(battery.into());
    }
    if std::env::var("URSA_UI_CHARGING").ok().as_deref() == Some("1") {
        ui.set_battery_charging(true);
    }
    ui.set_screen_brightness(BRIGHTNESS.load(Ordering::Relaxed));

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
                let visible = ui.window().is_visible()
                    && ui.get_page() == 0
                    && !ui.get_wifi_open()
                    && !ui.get_screen_asleep();
                face_ui::set_visible(visible);
                if visible {
                    render_scene(&ui, &mut driver, &mut scene, epoch.elapsed().as_secs_f64());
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

/// 一档一档地走；未接上的值落到第一档。
fn step(value: &AtomicI32, steps: &[i32]) -> i32 {
    let current = value.load(Ordering::Relaxed);
    let next = steps
        .iter()
        .position(|step| *step == current)
        .map(|index| steps[(index + 1) % steps.len()])
        .unwrap_or(steps[0]);
    value.store(next, Ordering::Relaxed);
    next
}

/// 触控或按键：清零闲置计时，熄屏了就恢复背光。
fn note_activity(ui: &AppWindow) {
    *LAST_ACTIVITY.lock().expect("idle") = Instant::now();
    if !AWAKE.swap(true, Ordering::Relaxed) {
        ui.set_screen_asleep(false);
        eprintln!("屏幕唤醒 亮度{}%", BRIGHTNESS.load(Ordering::Relaxed));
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

fn set_setting_detail(ui: &AppWindow, title: &str, detail: &str) {
    use slint::Model;

    let mut items: Vec<SettingItem> = ui.get_settings().iter().collect();
    let mut changed = false;
    for item in &mut items {
        if item.title.as_str() == title && item.detail.as_str() != detail {
            item.detail = detail.into();
            changed = true;
        }
    }
    if changed {
        ui.set_settings(slint::ModelRc::new(slint::VecModel::from(items)));
    }
}

/// 在两种 detail 之间来回。
fn toggle_setting_detail(ui: &AppWindow, title: &str, first: &str, second: &str) {
    use slint::Model;

    let current = ui
        .get_settings()
        .iter()
        .find(|item| item.title.as_str() == title)
        .map(|item| item.detail.to_string())
        .unwrap_or_default();
    let next = if current == first { second } else { first };
    set_setting_detail(ui, title, next);
}
