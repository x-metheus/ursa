//! Desktop preview of the 客户端界面. Only the 对讲模式 row is wired.

slint::include_modules!();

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
    if let Ok(page) = std::env::var("URSA_UI_PAGE")
        && let Ok(page) = page.parse()
    {
        ui.set_page(page);
    }
    if std::env::var("URSA_UI_WIFI").ok().as_deref() == Some("1") {
        ui.set_page(1);
        ui.set_wifi_open(true);
    }
    if let Ok(scroll) = std::env::var("URSA_UI_SCROLL")
        && let Ok(scroll) = scroll.parse()
    {
        ui.set_settings_scroll(scroll);
    }
    if let Some(path) = screenshot {
        ui.window().set_size(slint::LogicalSize::new(360.0, 360.0));
        let image = ui
            .window()
            .take_snapshot()
            .unwrap_or_else(|err| {
                eprintln!("{err}");
                std::process::exit(1);
            });
        if let Err(err) = image::save_buffer(
            &path,
            image.as_bytes(),
            image.width(),
            image.height(),
            image::ExtendedColorType::Rgba8,
        ) {
            eprintln!("{err}");
            std::process::exit(1);
        }
        return;
    }
    if let Err(err) = ui.run() {
        eprintln!("{err}");
        std::process::exit(1);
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
