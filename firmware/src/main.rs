#[cfg(any(target_os = "espidf", test))]
mod audio;
#[cfg(target_os = "espidf")]
mod battery;
#[cfg(all(test, not(target_os = "espidf")))]
#[path = "talk/capture.rs"]
mod capture;
#[cfg(target_os = "espidf")]
mod face_debug;
#[cfg(target_os = "espidf")]
mod platform;
#[cfg(target_os = "espidf")]
mod screen;
#[cfg(target_os = "espidf")]
mod settings;
#[cfg(target_os = "espidf")]
mod talk;
mod ui;
#[cfg(any(target_os = "espidf", test))]
mod voice;
#[cfg(any(target_os = "espidf", test))]
mod wake;
#[cfg(target_os = "espidf")]
mod web;
#[cfg(target_os = "espidf")]
mod wifi;

#[cfg(target_os = "espidf")]
fn main() {
    use std::sync::Arc;

    use slint::ComponentHandle;
    use ui::{face_ui, AppWindow};
    esp_idf_svc::sys::link_patches();
    esp_idf_svc::log::EspLogger::initialize_default();

    let panel = platform::Panel::new(settings::brightness());
    slint::platform::set_platform(panel).expect("界面平台");

    let ui = AppWindow::new().expect("界面");
    let _face_animation = face_ui::start(&ui);
    let weak = ui.as_weak();
    ui.set_clock_format(settings::clock_format().into());
    ui.set_min_volume(settings::MIN_VOLUME);
    ui.set_max_volume(settings::MAX_VOLUME);
    ui.set_min_brightness(settings::MIN_BRIGHTNESS);
    ui.set_max_brightness(settings::MAX_BRIGHTNESS);
    ui.set_screen_brightness(settings::brightness());
    ui.set_volume(settings::volume());
    battery::refresh(&ui);
    let weak_volume = weak.clone();
    ui.on_volume_up(move || {
        let Some(ui) = weak_volume.upgrade() else {
            return;
        };
        if let Some(volume) = settings::step_volume(true) {
            ui.set_volume(volume);
        }
    });
    let weak_volume = weak.clone();
    ui.on_volume_down(move || {
        let Some(ui) = weak_volume.upgrade() else {
            return;
        };
        if let Some(volume) = settings::step_volume(false) {
            ui.set_volume(volume);
        }
    });
    let weak_clock = weak.clone();
    ui.on_clock_format_tapped(move || {
        let Some(ui) = weak_clock.upgrade() else {
            return;
        };
        ui.set_clock_format(settings::toggle_clock_format().into());
    });
    let weak_brightness = weak.clone();
    ui.on_brightness_up(move || {
        let Some(ui) = weak_brightness.upgrade() else {
            return;
        };
        let level = settings::step_brightness(true);
        ui.set_screen_brightness(level);
    });
    let weak_brightness = weak.clone();
    ui.on_brightness_down(move || {
        let Some(ui) = weak_brightness.upgrade() else {
            return;
        };
        let level = settings::step_brightness(false);
        ui.set_screen_brightness(level);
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

    let device = Arc::new(voice::Device::new(talk::mute_and_latch_pcm));
    wifi::start(Arc::clone(&device));
    talk::start(&device);

    let presentation_timer = slint::Timer::default();
    let presentation_ui = weak.clone();
    let presentation_device = Arc::clone(&device);
    let presentation_started = std::time::Instant::now();
    let mut state_debouncer = protocol::debounce::StateDebouncer::new();
    let mut last_input = 0;
    presentation_timer.start(
        slint::TimerMode::Repeated,
        std::time::Duration::from_millis(33),
        move || {
            let Some(ui) = presentation_ui.upgrade() else {
                return;
            };
            let (active, raw, input) = presentation_device.with_session(|session| {
                (
                    session.is_active(),
                    session.status(),
                    session.presentation_serial(),
                )
            });
            if active {
                screen::note_activity();
            }
            ui.set_screen_asleep(screen::is_asleep());
            let now_ms = presentation_started.elapsed().as_millis() as u64;
            let output = if input != last_input {
                last_input = input;
                state_debouncer.settle(raw, now_ms)
            } else {
                state_debouncer.update(raw, now_ms)
            };
            ui.set_talk_state(output.into());
            face_debug::observe(
                raw,
                output,
                ui.window().is_visible()
                    && ui.get_page() == 0
                    && !ui.get_wifi_open()
                    && !ui.get_screen_asleep(),
                &presentation_device,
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
            let refresh = wifi::poll(&device);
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
            screen::tick(device.with_session(|session| session.is_active()));
        },
    );

    if let Err(err) = ui.run() {
        log::error!("{err}");
    }
    std::mem::forget(timer);
}
