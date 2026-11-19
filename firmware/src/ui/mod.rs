//! 设备界面的 Slint 布局与熊脸动画。
//!
//! 固件编译这份界面并驱动板端软件渲染；主机测试用同一份 `app.slint` 和驱动验证
//! 界面契约。界面类型由 `slint::include_modules!()` 生成。

slint::include_modules!();

pub mod face_ui;

#[cfg(all(test, not(target_os = "espidf")))]
mod tests;
