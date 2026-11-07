//! 设置卡片改值的两处小逻辑。
//!
//! 电脑客户端和固件各自编译同一份 `client/ui/app.slint`，所以各自有一份生成的
//! `AppWindow` / `SettingItem` 类型。这个文件用 `#[path]` 被两个 crate 分别包含，
//! 逻辑只有一份，类型各自解析到本 crate 生成的那份——与 `face_ui.rs` 同一套做法。

use crate::{AppWindow, SettingItem};

pub fn set_setting_detail(ui: &AppWindow, title: &str, detail: &str) {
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
pub fn toggle_setting_detail(ui: &AppWindow, title: &str, first: &str, second: &str) {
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
