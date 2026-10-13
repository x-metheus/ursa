mod platform;
mod provision;

slint::include_modules!();

fn main() {
    esp_idf_svc::sys::link_patches();
    esp_idf_svc::log::EspLogger::initialize_default();

    let panel = platform::Panel::new();
    slint::platform::set_platform(panel).expect("界面平台");

    let ui = AppWindow::new().expect("界面");
    let weak = ui.as_weak();
    ui.on_wifi_opened(move || provision::request_open());

    provision::start();

    let timer = slint::Timer::default();
    timer.start(
        slint::TimerMode::Repeated,
        std::time::Duration::from_millis(400),
        move || {
            let Some(ui) = weak.upgrade() else {
                return;
            };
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
        },
    );

    if let Err(err) = ui.run() {
        log::error!("{err}");
    }
    std::mem::forget(timer);
}
