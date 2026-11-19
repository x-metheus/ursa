//! 设置页电量来自 BQ27220；正电流表示正在充电，不把 USB 连接当作充电。

use crate::ui::AppWindow;

unsafe extern "C" {
    fn ursa_battery_read(percent: *mut u16, current_ma: *mut i16, voltage_mv: *mut u16) -> i32;
}

pub fn refresh(ui: &AppWindow) {
    let mut percent = 0;
    let mut current_ma = 0;
    let mut voltage_mv = 0;
    let result = unsafe { ursa_battery_read(&mut percent, &mut current_ma, &mut voltage_mv) };
    let (status, charging) = if result == 0 {
        (format!("{percent}%"), current_ma > 0)
    } else {
        (String::new(), false)
    };
    if ui.get_battery_status().as_str() != status || ui.get_battery_charging() != charging {
        if result == 0 {
            log::info!("电池 {percent}% {voltage_mv}mV {current_ma}mA");
        } else {
            log::warn!("电池读取失败 {result}");
        }
        ui.set_battery_status(status.into());
        ui.set_battery_charging(charging);
    }
}
