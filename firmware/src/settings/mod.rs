//! 设备设置的读写入口。

pub mod network;
mod preferences;

#[cfg(target_os = "espidf")]
mod controls;
#[cfg(target_os = "espidf")]
mod nvs;

pub use preferences::{
    clock_format, toggle_clock_format, MAX_BRIGHTNESS, MAX_VOLUME, MIN_BRIGHTNESS, MIN_VOLUME,
};

#[cfg(target_os = "espidf")]
pub use controls::{brightness, note_audio_ready, step_brightness, step_volume, volume};
#[cfg(target_os = "espidf")]
#[expect(unused_imports, reason = "保留原有的设备设置读取入口")]
pub use nvs::server_url;
#[cfg(target_os = "espidf")]
pub use nvs::{
    load_network_settings, save_server, server_settings_json, server_url_snapshot, NvsWifiStore,
};
