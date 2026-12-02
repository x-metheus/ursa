//! 管理页的网页服务：静态资源随固件放在 Flash 里，管理接口读配网状态。
//!
//! 一个 HTTP 服务贯穿热点和站点两种模式（ADR-0013）：热点只在没有可用配置时开，
//! 站点拿到地址之后这个服务也不停，手机在同一条链路上还能继续管理。
//!
//! 路由顺序有讲究：ESP-IDF 按注册顺序匹配，精确路径必须排在通配 `*` 之前，
//! 否则探测地址那条会把 `/api/...` 抢走。
//!
//! 新增管理接口的落点（现有 02 服务端设置、03 扫描就是例子）：
//!
//! - 路由写进 `web/api.rs` 的 [`api::register`]；
//! - 前端调用写进 `web/src/lib/api.ts`；
//! - 页面组件放在 `web/src/lib/components/`。

mod api;
mod assets;

use std::sync::Arc;

use esp_idf_svc::http::server::{Configuration as HttpConfig, EspHttpServer};

use crate::voice::Device;

/// 建立网页服务并常驻。服务对象必须一直活着，drop 掉就停了。
pub fn start(device: Arc<Device>) {
    let _ = std::thread::Builder::new()
        .name("web".into())
        .stack_size(12_288)
        .spawn(move || serve(device));
}

fn serve(device: Arc<Device>) {
    let Ok(mut server) = EspHttpServer::new(&HttpConfig {
        http_port: 80,
        stack_size: 12288,
        uri_match_wildcard: true,
        ..Default::default()
    }) else {
        log::error!("网页服务没起来");
        return;
    };
    // 精确路由在前，通配在后。
    if let Err(err) = api::register(&mut server, device) {
        log::error!("管理接口没注册上 {err}");
    }
    if let Err(err) = assets::register(&mut server) {
        log::error!("静态资源路由没注册上 {err}");
    }
    log::info!(
        "管理页已就绪，静态资源 {} 项 {} 字节",
        assets::ASSETS.len(),
        assets::total_bytes()
    );
    loop {
        std::thread::sleep(std::time::Duration::from_secs(3600));
    }
}
