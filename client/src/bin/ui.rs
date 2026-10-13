//! Desktop preview of the 客户端界面. Actions are not wired yet.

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
