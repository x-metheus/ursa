//! 设备设置的读写入口。

pub mod network;
mod preferences;

#[cfg(target_os = "espidf")]
mod controls;
#[cfg(target_os = "espidf")]
mod nvs;

pub use preferences::{
    clock_format, intercom_mode, toggle_clock_format, toggle_intercom_mode, IntercomMode,
    MAX_BRIGHTNESS, MAX_VOLUME, MIN_BRIGHTNESS, MIN_VOLUME,
};

#[cfg(target_os = "espidf")]
pub use controls::{brightness, note_audio_ready, step_brightness, step_volume, volume};
#[cfg(target_os = "espidf")]
pub use nvs::{load_network_settings, save_server, server_settings_json, server_url, NvsWifiStore};
