//! 管理接口。路由按精确路径注册，必须排在 `web/assets.rs` 的通配之前。
//!
//! 现有的接口（01 离线管理页与首次配网）：
//!
//! - `GET  /api/status`  —— 结构化设备状态，字段见 `ursa_provision::Status`；
//! - `POST /api/connect` —— 表单 `ssid`、`password`、`security`、`hidden`，
//!   开放网络留空密码。
//!
//! 扫描与隐藏网络（03）：
//!
//! - `GET  /api/networks` —— 合并后的附近网络与扫描状态，字段见
//!   `ursa_provision::networks_json`；
//! - `POST /api/scan`     —— 手动刷新。`202` 表示已排队；扫描不在这条请求里
//!   执行，结果从 `GET /api/networks` 读；
//! - `POST /api/presence` —— 表单 `presence`（`visible` / `background` /
//!   `away`），页面用它开启或暂停 15 秒周期扫描。
//!
//! 服务端设置（02）：
//!
//! - `GET  /api/server` —— `host`、`port`、`path`、`url`、`defaultPort`，回显
//!   已保存的地址；
//! - `POST /api/server` —— 表单 `host`、`port`（空端口用默认端口）和 `path`
//!   （旧配置可能带的一段路径，回显时原样带回），独立保存。
//!
//! 两个读取接口不碰无线网络状态机；保存服务端地址也不要求先提交 Wi-Fi 凭据。
//!
//! 两个写接口（`POST /api/connect`、`POST /api/server`）的请求体契约相同：
//! 必须有合法的 `Content-Length`（缺了 411），不超过 [`FORM_BUDGET`]（超了 413），
//! 按长度读满（读不够 400），百分号编码必须完整（否则 400）。凭据和地址的
//! 有效性在 `provision` 里校验：`ssid-too-long` / `password-too-long`、
//! `security-unsupported` / `password`，`host`（主机为空）/ `address`
//! （拼不成地址）/ `address-too-long`（超过存放上限）/ `store`（写不进 NVS）。
//!
//! 没有一个接口在请求里等 Wi-Fi：连接和扫描都只是排队，配置、30 秒等待和扫描
//! 执行都在后台推进，HTTP 处理不占着状态锁。

use esp_idf_svc::http::server::{EspHttpConnection, EspHttpServer, Method, Request};
use esp_idf_svc::io::{EspIOError, Write};
use esp_idf_svc::sys::EspError;
use ursa_provision::{Credentials, InvalidCredentials, NetworkId, Presence, Security};

/// 表单体最多读这么多。SSID 32 字节、密码 64 字节，编码之后留足余量；
/// 超过它的请求直接 413，不按对端给的长度开缓冲。
const FORM_BUDGET: usize = 512;

pub fn register(server: &mut EspHttpServer) -> Result<(), EspError> {
    server.fn_handler("/api/status", Method::Get, status)?;
    server.fn_handler("/api/connect", Method::Post, connect)?;
    server.fn_handler("/api/networks", Method::Get, networks)?;
    server.fn_handler("/api/scan", Method::Post, scan)?;
    server.fn_handler("/api/presence", Method::Post, presence)?;
    // 已保存网络：列表、详情，以及连接、更新密码、自动加入和忘记。
    server.fn_handler("/api/saved", Method::Get, saved)?;
    server.fn_handler("/api/saved/detail", Method::Get, saved_detail)?;
    server.fn_handler("/api/saved/connect", Method::Post, saved_connect)?;
    server.fn_handler("/api/saved/password", Method::Post, saved_password)?;
    server.fn_handler("/api/saved/autojoin", Method::Post, saved_autojoin)?;
    server.fn_handler("/api/saved/forget", Method::Post, saved_forget)?;
    // 服务端设置独立于配网：读和写都只碰 `provision` 里那一份服务端地址。
    server.fn_handler("/api/server", Method::Get, read_server)?;
    server.fn_handler("/api/server", Method::Post, save_server)?;
    Ok(())
}

fn read_server(request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    let body = crate::provision::server_settings_json();
    respond_json(request, 200, &body)
}

/// 保存服务端地址。请求体契约和 `POST /api/connect` 一样；主机、端口和可选
/// 路径都按原文交给 `provision`：主机为空不是地址，端口留空用默认端口，
/// 路径由回显读到的值原样带回。
fn save_server(mut request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    let mut buf = [0u8; FORM_BUDGET];
    let Some(length) = content_length(&request) else {
        return respond_json(request, 411, r#"{"error":"length"}"#);
    };
    if length == 0 {
        return respond_json(request, 400, r#"{"error":"host"}"#);
    }
    if length > buf.len() {
        return respond_json(request, 413, r#"{"error":"body"}"#);
    }
    let Some(read) = read_form(&mut request, &mut buf[..length]) else {
        return respond_json(request, 400, r#"{"error":"body"}"#);
    };
    let Some(form) = parse_form(&buf[..read]) else {
        return respond_json(request, 400, r#"{"error":"body"}"#);
    };
    let host = form.host.unwrap_or_default();
    let port = form.port.unwrap_or_default();
    let path = form.path.unwrap_or_default();
    match crate::provision::save_server(&host, &port, &path) {
        Ok(()) => {
            let body = crate::provision::server_settings_json();
            respond_json(request, 200, &body)
        }
        Err(error) => respond_json(
            request,
            400,
            &format!(r#"{{"error":"{}"}}"#, error.as_str()),
        ),
    }
}

fn status(request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    let body = crate::provision::management_status_json();
    respond_json(request, 200, &body)
}

fn connect(mut request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    let mut buf = [0u8; FORM_BUDGET];
    let Some(length) = content_length(&request) else {
        return respond_json(request, 411, r#"{"error":"length"}"#);
    };
    if length == 0 {
        // 空表单没有网络名。
        return respond_json(request, 400, r#"{"error":"ssid"}"#);
    }
    if length > buf.len() {
        return respond_json(request, 413, r#"{"error":"body"}"#);
    }
    let Some(read) = read_form(&mut request, &mut buf[..length]) else {
        // 长度有，实际没读够：半截的请求不能当成一份表单。
        return respond_json(request, 400, r#"{"error":"body"}"#);
    };
    let Some(form) = parse_form(&buf[..read]) else {
        // 不是合法 UTF-8 的表单不能用，凭据也不能靠替换字符猜。
        return respond_json(request, 400, r#"{"error":"body"}"#);
    };
    let Some(ssid) = form.ssid else {
        return respond_error(request, 400, InvalidCredentials::BlankName);
    };
    // 列表里点的那一行带安全类型；手动填写没带，按密码推断。
    let security = match form.security.as_deref() {
        Some(key) => match Security::parse(key) {
            Some(security) => security,
            None => return respond_json(request, 400, r#"{"error":"security"}"#),
        },
        None if form.password.is_empty() => Security::Open,
        None => Security::Wpa2Personal,
    };
    let credentials = Credentials::with_security(&ssid, &form.password, security, form.hidden);
    match crate::provision::request_connect(credentials) {
        Ok(()) => {
            let body = crate::provision::management_status_json();
            respond_json(request, 202, &body)
        }
        Err(crate::provision::SavedRequestError::Invalid(invalid)) => {
            respond_error(request, 400, invalid)
        }
        Err(error) => respond_saved_error(request, 400, error),
    }
}

/// `GET /api/saved`：全部已保存网络，按最近成功连接排序。没有密码。
fn saved(request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    let body = crate::provision::saved_networks_json();
    respond_json(request, 200, &body)
}

/// `GET /api/saved/detail?ssid=…&security=…`：一条记录的详情。没有密码。
fn saved_detail(request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    let Some(id) = saved_id(request.uri()) else {
        return respond_json(request, 400, r#"{"error":"ssid"}"#);
    };
    match crate::provision::saved_detail_json(&id) {
        Some(body) => respond_json(request, 200, &body),
        None => respond_json(request, 404, r#"{"error":"missing"}"#),
    }
}

/// `POST /api/saved/connect`：用记录里的凭据连接，不需要密码。
fn saved_connect(mut request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    let mut buf = [0u8; FORM_BUDGET];
    let id = match read_saved_id(&mut request, &mut buf) {
        Ok(Some(id)) => id,
        Ok(None) => return respond_json(request, 400, r#"{"error":"ssid"}"#),
        Err((status, error)) => return respond_json(request, status, error),
    };
    match crate::provision::request_saved(id) {
        Ok(()) => {
            let body = crate::provision::management_status_json();
            respond_json(request, 202, &body)
        }
        Err(error) => respond_saved_error(request, 400, error),
    }
}

/// `POST /api/saved/password`：验证成功后才替换旧密码。
fn saved_password(mut request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    let mut buf = [0u8; FORM_BUDGET];
    let form = match read_form_into(&mut request, &mut buf) {
        Ok(Some(form)) => form,
        Ok(None) => return respond_json(request, 400, r#"{"error":"body"}"#),
        Err((status, error)) => return respond_json(request, status, error),
    };
    let Some(id) = form.saved_id() else {
        return respond_json(request, 400, r#"{"error":"ssid"}"#);
    };
    match crate::provision::request_password(id, form.password) {
        Ok(()) => {
            let body = crate::provision::management_status_json();
            respond_json(request, 202, &body)
        }
        Err(error) => respond_saved_error(request, 400, error),
    }
}

/// `POST /api/saved/autojoin`：打开或关闭自动加入。关闭当前网络不会断开。
fn saved_autojoin(mut request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    let mut buf = [0u8; FORM_BUDGET];
    let form = match read_form_into(&mut request, &mut buf) {
        Ok(Some(form)) => form,
        Ok(None) => return respond_json(request, 400, r#"{"error":"body"}"#),
        Err((status, error)) => return respond_json(request, status, error),
    };
    if form.autojoin_invalid {
        return respond_json(request, 400, r#"{"error":"autojoin"}"#);
    }
    let Some(id) = form.saved_id() else {
        return respond_json(request, 400, r#"{"error":"ssid"}"#);
    };
    let Some(autojoin) = form.autojoin else {
        return respond_json(request, 400, r#"{"error":"autojoin"}"#);
    };
    // 自动加入在请求里就写完：接口回的是真实结果，不是「已排队」。
    match crate::provision::request_autojoin(id, autojoin) {
        Ok(()) => {
            let body = crate::provision::saved_networks_json();
            respond_json(request, 200, &body)
        }
        Err(error) => respond_saved_error(request, 400, error),
    }
}

/// `POST /api/saved/forget`：忘记一条非当前网络。当前网络由 07 交付。
fn saved_forget(mut request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    let mut buf = [0u8; FORM_BUDGET];
    let form = match read_form_into(&mut request, &mut buf) {
        Ok(Some(form)) => form,
        Ok(None) => return respond_json(request, 400, r#"{"error":"body"}"#),
        Err((status, error)) => return respond_json(request, status, error),
    };
    let Some(id) = form.saved_id() else {
        return respond_json(request, 400, r#"{"error":"ssid"}"#);
    };
    match crate::provision::request_forget(id) {
        Ok(()) => {
            let body = crate::provision::saved_networks_json();
            respond_json(request, 200, &body)
        }
        Err(error) => respond_saved_error(request, 409, error),
    }
}

/// 按 `Content-Length` 读一份表单。缺长度 411，长度不对或编码写坏 400。
///
/// 失败时返回状态码和错误字段；请求本身仍归调用方，可以继续回响应。
fn read_form_into(
    request: &mut Request<&mut EspHttpConnection>,
    buf: &mut [u8],
) -> Result<Option<Form>, (u16, &'static str)> {
    let Some(length) = content_length(request) else {
        return Err((411, r#"{"error":"length"}"#));
    };
    if length == 0 || length > buf.len() {
        return Err((400, r#"{"error":"body"}"#));
    }
    let Some(read) = read_form(request, &mut buf[..length]) else {
        return Err((400, r#"{"error":"body"}"#));
    };
    match parse_form(&buf[..read]) {
        Some(form) => Ok(Some(form)),
        None => Err((400, r#"{"error":"body"}"#)),
    }
}

/// 读一份带身份的表单。身份缺字段或写坏时 400。
fn read_saved_id(
    request: &mut Request<&mut EspHttpConnection>,
    buf: &mut [u8],
) -> Result<Option<NetworkId>, (u16, &'static str)> {
    let Some(form) = read_form_into(request, buf)? else {
        return Ok(None);
    };
    match form.saved_id() {
        Some(id) => Ok(Some(id)),
        None => Err((400, r#"{"error":"ssid"}"#)),
    }
}

/// `?ssid=…&security=…`：详情接口用查询串指一条记录。
fn saved_id(uri: &str) -> Option<NetworkId> {
    let query = uri.split_once('?')?.1;
    let form = parse_form(query.as_bytes())?;
    form.saved_id()
}

fn respond_saved_error(
    request: Request<&mut EspHttpConnection>,
    status: u16,
    error: crate::provision::SavedRequestError,
) -> Result<(), EspIOError> {
    respond_json(
        request,
        status,
        &format!(r#"{{"error":"{}"}}"#, error.as_str()),
    )
}

/// 附近网络和扫描状态。读的是后台扫描线程留下的快照，不碰 Wi-Fi。
fn networks(request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    let body = crate::provision::networks_json();
    respond_json(request, 200, &body)
}

/// 手动刷新。只排队一次扫描，不在这条请求里扫，也不等结果。
fn scan(request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    if !crate::provision::request_scan() {
        // 页面还没报告可见，或者正在连接：扫描现在不开始。
        return respond_json(request, 409, r#"{"error":"paused"}"#);
    }
    let body = crate::provision::networks_json();
    respond_json(request, 202, &body)
}

/// 页面可见性。解析不了的值 400；合法值即使当前重复也返回 200。
fn presence(mut request: Request<&mut EspHttpConnection>) -> Result<(), EspIOError> {
    let mut buf = [0u8; FORM_BUDGET];
    let Some(length) = content_length(&request) else {
        return respond_json(request, 411, r#"{"error":"length"}"#);
    };
    if length == 0 || length > buf.len() {
        return respond_json(request, 400, r#"{"error":"presence"}"#);
    }
    let Some(read) = read_form(&mut request, &mut buf[..length]) else {
        return respond_json(request, 400, r#"{"error":"presence"}"#);
    };
    let Some(form) = parse_form(&buf[..read]) else {
        return respond_json(request, 400, r#"{"error":"presence"}"#);
    };
    let Some(presence) = form.presence.as_deref().and_then(Presence::parse) else {
        return respond_json(request, 400, r#"{"error":"presence"}"#);
    };
    crate::provision::set_presence(presence);
    let body = crate::provision::networks_json();
    respond_json(request, 200, &body)
}

/// 请求体的字节数。缺头或写坏都不猜：表单是定长的，没有长度就收不下来。
fn content_length(request: &Request<&mut EspHttpConnection>) -> Option<usize> {
    request
        .header("Content-Length")?
        .trim()
        .parse::<usize>()
        .ok()
}

/// 按长度把请求体读完。一个请求体可能分几片到达，读一次拿不全。
fn read_form(request: &mut Request<&mut EspHttpConnection>, buf: &mut [u8]) -> Option<usize> {
    let mut filled = 0;
    while filled < buf.len() {
        match request.read(&mut buf[filled..]) {
            Ok(0) => return None,
            Ok(read) => filled += read,
            Err(_) => return None,
        }
    }
    Some(filled)
}

fn respond_error(
    request: Request<&mut EspHttpConnection>,
    status: u16,
    invalid: InvalidCredentials,
) -> Result<(), EspIOError> {
    respond_json(
        request,
        status,
        &format!(r#"{{"error":"{}"}}"#, invalid.as_str()),
    )
}

fn respond_json(
    request: Request<&mut EspHttpConnection>,
    status: u16,
    body: &str,
) -> Result<(), EspIOError> {
    let message = match status {
        202 => "Accepted",
        400 => "Bad Request",
        409 => "Conflict",
        411 => "Length Required",
        413 => "Payload Too Large",
        _ => "OK",
    };
    let mut response = request.into_response(
        status,
        Some(message),
        &[
            ("Content-Type", "application/json; charset=utf-8"),
            ("Cache-Control", "no-store"),
        ],
    )?;
    response.write_all(body.as_bytes())?;
    Ok(())
}

/// 一份解析过的表单。没写或空白的框留在 `None` 里。
#[derive(Default)]
struct Form {
    /// 网络名。只判空白不算填了；前后的空格可能是名字本身。
    ssid: Option<String>,
    /// 密码。没写就是开放网络。
    password: String,
    /// 扫描结果里的安全类型键。没写时按密码推断。
    security: Option<String>,
    /// 手动添加的隐藏网络。
    hidden: bool,
    /// 服务端主机。
    host: Option<String>,
    /// 服务端端口。空串表示用默认端口。
    port: Option<String>,
    /// 旧配置里可选的一段路径，回显时原样带回。
    path: Option<String>,
    /// 页面可见性。`visible` / `background` / `away`。
    presence: Option<String>,
    /// 自动加入开关：`1` / `0`。没写时不改。
    autojoin: Option<bool>,
    /// 自动加入的值认不出来。接口据此回 400，不按 false 处理。
    autojoin_invalid: bool,
}

impl Form {
    /// 表单里的网络身份。名称和安全类型缺一个都不算。
    fn saved_id(&self) -> Option<NetworkId> {
        let ssid = self.ssid.as_deref()?;
        let security = self.security.as_deref().and_then(Security::parse)?;
        Some(NetworkId::new(ssid, security))
    }
}

/// 解析 `application/x-www-form-urlencoded`。
///
/// 返回 `None` 表示这份表单根本不能用：某个百分号编码写坏了。不做有损
/// 解码——凭据和地址都不能靠替换字符猜。同一字段出现多次时取最后一次。
fn parse_form(body: &[u8]) -> Option<Form> {
    let mut form = Form::default();
    for pair in body.split(|byte| *byte == b'&') {
        let Some(separator) = pair.iter().position(|byte| *byte == b'=') else {
            continue;
        };
        let key = &pair[..separator];
        let value = percent_decode(&pair[separator + 1..])?;
        match key {
            b"ssid" if !value.trim().is_empty() => form.ssid = Some(value),
            b"password" => form.password = value,
            b"security" => form.security = Some(value),
            b"hidden" => form.hidden = value == "1" || value == "true",
            b"host" if !value.trim().is_empty() => form.host = Some(value),
            b"port" => form.port = Some(value),
            b"path" => form.path = Some(value),
            b"presence" => form.presence = Some(value),
            b"autojoin" => match value.as_str() {
                "1" | "true" => form.autojoin = Some(true),
                "0" | "false" => form.autojoin = Some(false),
                _ => form.autojoin_invalid = true,
            },
            // 认不出的字段忽略：表单只读自己认识的键，新页面多带字段不会
            // 让旧固件拒掉整个请求。
            _ => {}
        }
    }
    Some(form)
}

/// 百分号解码。`+` 是空格；`%` 后面必须是两位十六进制。
///
/// 逐字节处理，所以在 `%` 后面遇到多字节字符也不会切坏字符串。
fn percent_decode(value: &[u8]) -> Option<String> {
    let mut bytes = Vec::with_capacity(value.len());
    let mut index = 0;
    while index < value.len() {
        match value[index] {
            b'+' => {
                bytes.push(b' ');
                index += 1;
            }
            b'%' => {
                let high = hex(value.get(index + 1).copied()?)?;
                let low = hex(value.get(index + 2).copied()?)?;
                bytes.push(high << 4 | low);
                index += 3;
            }
            byte => {
                bytes.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8(bytes).ok()
}

fn hex(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}
