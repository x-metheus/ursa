mod loopback;
mod platform;
mod provision;
mod talk;
mod volume;

slint::include_modules!();

fn main() {
    esp_idf_svc::sys::link_patches();
    esp_idf_svc::log::EspLogger::initialize_default();

    let panel = platform::Panel::new();
    slint::platform::set_platform(panel).expect("界面平台");

    let ui = AppWindow::new().expect("界面");
    let weak = ui.as_weak();
    set_setting_detail(&ui, "对讲模式", protocol::intercom_mode().as_str());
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

    provision::start();
    talk::start();

    let timer = slint::Timer::default();
    timer.start(
        slint::TimerMode::Repeated,
        std::time::Duration::from_millis(400),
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
            ui.set_talk_status(talk::status().into());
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
