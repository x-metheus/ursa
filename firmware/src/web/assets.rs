//! 管理页的静态资源：构建期从 `web/dist` 编成一张表，运行期按固定大小缓冲发送。
//!
//! 页面本体在 Flash 里（`include_bytes!` 落进 `.rodata`，走缓存映射，不占 RAM）。
//! 构建期压好的 `.gz` 直接发送并声明 `Content-Encoding: gzip`，设备端不解压。

use esp_idf_svc::http::server::{EspHttpConnection, EspHttpServer, Method, Request};
use esp_idf_svc::io::{EspIOError, Write};
use esp_idf_svc::sys::EspError;

/// 一条随固件提供的资源。
pub struct Asset {
    /// 请求路径，以 `/` 开头。
    pub path: &'static str,
    /// 压缩后（或原样）的字节。
    pub bytes: &'static [u8],
    pub content_type: &'static str,
    /// `bytes` 是不是 gzip。构建期没有压缩副本时按原样发送。
    pub compressed: bool,
}

include!(concat!(env!("OUT_DIR"), "/assets.rs"));

/// 一次发送搬一块。固定大小，不按资源大小在堆上再复制一份。
const CHUNK: usize = 2048;

/// 所有资源的传输体积。
pub fn total_bytes() -> usize {
    ASSETS.iter().map(|asset| asset.bytes.len()).sum()
}

/// 按请求路径找一条资源。查询串不算路径。
fn find(uri: &str) -> Option<&'static Asset> {
    let path = uri.split('?').next().unwrap_or(uri);
    let path = if path == "/" { "/index.html" } else { path };
    ASSETS.iter().find(|asset| asset.path == path)
}

pub fn register(server: &mut EspHttpServer) -> Result<(), EspError> {
    server.fn_handler("/", Method::Get, |request| {
        let Some(asset) = find("/") else {
            return not_found(request);
        };
        serve(request, asset)
    })?;
    // 精确匹配要排在通配之前。静态资源逐个注册，剩下的交给探测跳转。
    for asset in ASSETS {
        let path: &'static str = asset.path;
        server.fn_handler(path, Method::Get, move |request| {
            let Some(asset) = find(path) else {
                return not_found(request);
            };
            serve(request, asset)
        })?;
    }
    // 手机探测地址（/generate_204、/hotspot-detect.html 等）：设备热点下没有
    // 互联网，回到管理页，手机才会弹出登录提示。
    server.fn_handler("*", Method::Get, |request| {
        match crate::wifi::portal_address() {
            Some(ip) => {
                let location = crate::settings::network::redirect_location(ip);
                let mut response =
                    request.into_response(302, Some("Found"), &[("Location", &location)])?;
                response.write_all(location.as_bytes())?;
            }
            None => {
                // 热点已经关了，管理页就在同一个地址上，直接给首页。
                let Some(asset) = find("/") else {
                    return not_found(request);
                };
                return serve(request, asset);
            }
        }
        Ok(())
    })?;
    Ok(())
}

fn serve(
    request: Request<&mut EspHttpConnection>,
    asset: &'static Asset,
) -> Result<(), EspIOError> {
    let free_before = unsafe { esp_idf_svc::sys::esp_get_free_heap_size() };
    let mut response = if asset.compressed {
        request.into_response(
            200,
            Some("OK"),
            &[
                ("Content-Type", asset.content_type),
                ("Content-Encoding", "gzip"),
                ("Cache-Control", "no-cache"),
            ],
        )?
    } else {
        request.into_response(
            200,
            Some("OK"),
            &[
                ("Content-Type", asset.content_type),
                ("Cache-Control", "no-cache"),
            ],
        )?
    };
    for chunk in asset.bytes.chunks(CHUNK) {
        response.write_all(chunk)?;
    }
    drop(response);
    let free_after = unsafe { esp_idf_svc::sys::esp_get_free_heap_size() };
    let minimum = unsafe { esp_idf_svc::sys::esp_get_minimum_free_heap_size() };
    // 实测的空闲堆与最低空闲堆，用于报告管理页的传输占用。
    log::info!(
        "资源 {} {} 字节 空闲堆 {} -> {} 最低 {}",
        asset.path,
        asset.bytes.len(),
        free_before,
        free_after,
        minimum
    );
    Ok(())
}

fn not_found(request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    request
        .into_response(404, Some("Not Found"), &[])?
        .write_all(b"not found")?;
    Ok(())
}
