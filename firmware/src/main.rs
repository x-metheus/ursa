mod battery;
mod face_debug;
mod loopback;
mod platform;
mod provision;
mod screen;
mod talk;
mod volume;
mod web;

#[path = "../../client/src/face_ui.rs"]
mod face_ui;

slint::include_modules!();

fn main() {
    esp_idf_svc::sys::link_patches();
    esp_idf_svc::log::EspLogger::initialize_default();

    let panel = platform::Panel::new();
    slint::platform::set_platform(panel).expect("界面平台");

    let ui = AppWindow::new().expect("界面");
    let _face_animation = face_ui::start(&ui);
    let weak = ui.as_weak();
    set_setting_detail(&ui, "对讲模式", protocol::intercom_mode().as_str());
    battery::refresh(&ui);
    set_setting_detail(&ui, "屏幕亮度", &screen::detail(screen::brightness()));
    ui.set_screen_brightness(screen::brightness());
    let weak_intercom = weak.clone();
    ui.on_intercom_mode_tapped(move || {
        let Some(ui) = weak_intercom.upgrade() else {
            return;
        };
        let mode = protocol::toggle_intercom_mode();
        set_setting_detail(&ui, "对讲模式", mode.as_str());
    });
    let weak_volume = weak.clone();
    ui.on_volume_tapped(move || {
        let Some(ui) = weak_volume.upgrade() else {
            return;
        };
        if let Some(detail) = volume::step_volume() {
            set_setting_detail(&ui, "喇叭音量", &detail);
        }
    });
    let weak_clock = weak.clone();
    ui.on_clock_format_tapped(move || {
        let Some(ui) = weak_clock.upgrade() else {
            return;
        };
        toggle_setting_detail(&ui, "时钟", "24小时制", "12小时制");
    });
    let weak_brightness = weak.clone();
    ui.on_brightness_tapped(move || {
        let Some(ui) = weak_brightness.upgrade() else {
            return;
        };
        let level = screen::step_brightness();
        ui.set_screen_brightness(screen::brightness());
        set_setting_detail(&ui, "屏幕亮度", &level);
    });
    let weak_wake = weak.clone();
    ui.on_screen_wake(move || {
        let Some(ui) = weak_wake.upgrade() else {
            return;
        };
        screen::note_activity();
        ui.set_screen_asleep(false);
    });
    ui.on_wifi_opened(|| log::info!("配网页已打开"));
    ui.on_wifi_closed(|| log::info!("配网页已关闭"));

    provision::start();
    talk::start();

    let presentation_timer = slint::Timer::default();
    let presentation_ui = weak.clone();
    let presentation_started = std::time::Instant::now();
    let mut state_debouncer = protocol::debounce::StateDebouncer::new();
    presentation_timer.start(
        slint::TimerMode::Repeated,
        std::time::Duration::from_millis(33),
        move || {
            let Some(ui) = presentation_ui.upgrade() else {
                return;
            };
            if talk::is_active() {
                screen::note_activity();
            }
            ui.set_screen_asleep(screen::is_asleep());
            let raw = talk::status();
            let now_ms = presentation_started.elapsed().as_millis() as u64;
            let output = state_debouncer.update(raw, now_ms);
            ui.set_talk_state(output.into());
            face_debug::observe(
                raw,
                output,
                ui.window().is_visible()
                    && ui.get_page() == 0
                    && !ui.get_wifi_open()
                    && !ui.get_screen_asleep(),
            );
        },
    );

    let battery_timer = slint::Timer::default();
    let battery_ui = weak.clone();
    battery_timer.start(
        slint::TimerMode::Repeated,
        std::time::Duration::from_secs(5),
        move || {
            if let Some(ui) = battery_ui.upgrade() {
                battery::refresh(&ui);
            }
        },
    );

    let timer = slint::Timer::default();
    timer.start(
        slint::TimerMode::Repeated,
        std::time::Duration::from_millis(screen::TICK_MS),
        move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
            set_setting_detail(&ui, "对讲模式", protocol::intercom_mode().as_str());
            if let Some(detail) = volume::take_volume_detail() {
                set_setting_detail(&ui, "喇叭音量", &detail);
            }
            let refresh = provision::poll();
            if let Some(image) = refresh.qr {
                ui.set_wifi_qr(image);
                ui.set_qr_ready(true);
            }
            if let Some(name) = refresh.name {
                ui.set_wifi_name(name.into());
            }
            if let Some(signal) = refresh.signal {
                ui.set_wifi_signal(signal.into());
            }
            if let Some(portal) = refresh.portal {
                ui.set_wifi_portal(portal.into());
            }
            screen::tick(talk::is_active());
        },
    );

    if let Err(err) = ui.run() {
        log::error!("{err}");
    }
    std::mem::forget(timer);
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
