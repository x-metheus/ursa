//! 服务端地址：整台设备共用一份，独立于无线网络读取和保存。
//!
//! 这里只放不碰板子的规则：主机、端口和可选路径怎么拼成存放里的值、什么算
//! 有效的地址、空端口用哪个默认端口、存放里的值有多长。固件负责写 NVS，网页
//! 服务只把结果转成 JSON。
//!
//! 和 [`super::Credentials`] 没有任何共享状态：改服务端不经过配网状态机，
//! 换无线网络也不经过这里。

use super::DEFAULT_PORT;

/// 服务端地址在存放里的字节上限。固件读 NVS 用同一个上限：写得进、读得出的
/// 才是同一份配置，不能保存一个重启后就消失的地址。
pub const MAX_SERVER_BYTES: usize = 160;

/// 服务端地址不成立的原因。字段就够网页用了，不需要文案。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InvalidServerAddress {
    /// 主机是空的或只有空白。
    BlankHost,
    /// 拼出来的地址不是 `host:port[/path]`。
    Address,
    /// 拼出来的地址超过 [`MAX_SERVER_BYTES`] 字节。
    TooLong,
}

impl InvalidServerAddress {
    /// `POST /api/server` 的 `error` 字段。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BlankHost => "host",
            Self::Address => "address",
            Self::TooLong => "address-too-long",
        }
    }
}

/// 保存一次服务端地址为什么没成。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SaveServerError {
    /// 输入不是一份能用的地址，什么都没有写。
    Invalid(InvalidServerAddress),
    /// 地址成立，但没能写进存放。重启之后不会保留，不能报告成功。
    Store,
}

impl SaveServerError {
    /// `POST /api/server` 的 `error` 字段。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Invalid(invalid) => invalid.as_str(),
            Self::Store => "store",
        }
    }
}

/// 一份已经校验过的服务端地址。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ServerAddress {
    /// 回显用的主机。IPv6 带方括号。
    pub host: String,
    /// 回显用的端口。永远不会是空串。
    pub port: String,
    /// URL 里可选的一段路径：空串表示没有，否则以 `/` 开头。
    pub path: String,
    /// 存进存放的 `host:port[/path]`，不带 `ws://`。
    pub raw: String,
    /// 设备实际连接使用的 `ws://` 地址。
    pub url: String,
}

/// 把网页上「主机」「端口」和可选的路径拼成一份地址。
///
/// 主机为空不是地址；端口为空（只有空白）用 [`DEFAULT_PORT`]。拼出来的
/// `host:port[/path]` 还要过 [`session_url`]：那里才是「什么算地址」
/// 的唯一约定。存放里的形式和旧版一致——同一条地址去掉 `ws://`。
pub fn parse_server(
    host: &str,
    port: &str,
    path: &str,
) -> Result<ServerAddress, InvalidServerAddress> {
    let mut joined =
        super::server_address(host, port.trim()).ok_or(InvalidServerAddress::BlankHost)?;
    let path = path.trim();
    if !path.is_empty() {
        if !path.starts_with('/') {
            return Err(InvalidServerAddress::Address);
        }
        joined.push_str(path);
    }
    if joined.len() > MAX_SERVER_BYTES {
        return Err(InvalidServerAddress::TooLong);
    }
    let url = session_url(&joined).ok_or(InvalidServerAddress::Address)?;
    address_from_url(&url).ok_or(InvalidServerAddress::Address)
}

/// 存放里原来的值。失效或超长的旧值当作没有设置，不让网页把它当成还能用的
/// 地址。
fn stored_address(raw: &str) -> Option<ServerAddress> {
    address_from_url(&session_url(raw)?)
}

/// 从一条连接地址里拆出回显用的主机、端口和可选路径，以及存放里要写的形式。
///
/// 路径是旧版就允许的（`host:port/session`），读取、保存和重新加载都保留它，
/// 不会把一条能用的旧配置读成「没有设置」。
fn address_from_url(url: &str) -> Option<ServerAddress> {
    let rest = url.strip_prefix("ws://")?;
    let (authority, path) = match rest.split_once('/') {
        Some((authority, tail)) => (authority, format!("/{tail}")),
        None => (rest, String::new()),
    };
    let (host, port) = if let Some(rest) = authority.strip_prefix('[') {
        let (inner, after) = rest.split_once(']')?;
        let port = after.strip_prefix(':')?;
        (format!("[{inner}]"), port.to_string())
    } else {
        let (host, port) = authority.rsplit_once(':')?;
        (host.to_string(), port.to_string())
    };
    if host.is_empty() || port.is_empty() {
        return None;
    }
    let raw = format!("{authority}{path}");
    if raw.len() > MAX_SERVER_BYTES {
        return None;
    }
    Some(ServerAddress {
        host,
        port,
        path,
        raw,
        url: url.to_string(),
    })
}

/// 服务端地址的存放。固件写 NVS，主机测试写内存。
pub trait ServerStore {
    /// 存放里原来的原始值（`host:port[/path]`，不带 `ws://`）。
    fn saved(&self) -> Option<String>;
    /// 写入一份已经校验过的 `host:port[/path]`。
    ///
    /// 实现必须让旧值在写入失败时仍然可用：设备不能宣告保存成功之后丢掉
    /// 原来能用的地址。
    fn save(&mut self, raw: &str) -> Result<(), String>;
}

/// 设备共用的服务端地址。与无线网络状态机互相独立。
pub struct ServerSettings<S> {
    store: S,
    saved: Option<ServerAddress>,
}

impl<S: ServerStore> ServerSettings<S> {
    /// 从存放里读回已有的地址。读不回来的旧值视为没有设置。
    pub fn new(store: S) -> Self {
        let saved = store.saved().as_deref().and_then(stored_address);
        Self { store, saved }
    }

    /// 当前保存的地址；没有可用地址就是 `None`。
    pub fn saved(&self) -> Option<&ServerAddress> {
        self.saved.as_ref()
    }

    /// 设备连接服务端用的 `ws://` 地址。连接的另一侧只看这一个值。
    pub fn url(&self) -> Option<&str> {
        self.saved.as_ref().map(|saved| saved.url.as_str())
    }

    /// 保存一对输入框（主机、端口）和已有的路径。
    ///
    /// 地址成立且写进存放才算成功。失败时已保存的地址原样保留：无效输入和
    /// 写不进去都不能顶掉原来能用的值。
    pub fn save(&mut self, host: &str, port: &str, path: &str) -> Result<(), SaveServerError> {
        let address = parse_server(host, port, path).map_err(SaveServerError::Invalid)?;
        if let Err(err) = self.store.save(&address.raw) {
            eprintln!("服务端地址没能保存: {err}");
            return Err(SaveServerError::Store);
        }
        self.saved = Some(address);
        Ok(())
    }

    /// `GET /api/server`、`POST /api/server` 的响应体。
    pub fn json(&self) -> String {
        server_settings_json(self.saved())
    }
}

/// 管理接口里的服务端设置。字段名固定，网页按字段读，不按文案推断。
///
/// 没有保存过地址时主机是空串、端口是默认端口、`url` 是 `null`：网页据此
/// 知道设备还没有可连接的服务端，而不是拿一个猜出来的地址去保存。`path`
/// 是旧配置可能带的一段路径；网页原样带回，保存时不会丢。
pub fn server_settings_json(saved: Option<&ServerAddress>) -> String {
    let mut out = String::with_capacity(160);
    match saved {
        Some(saved) => {
            out.push_str("{\"host\":");
            super::json::push_json_string(&mut out, Some(&saved.host));
            out.push_str(",\"port\":");
            super::json::push_json_string(&mut out, Some(&saved.port));
            out.push_str(",\"path\":");
            super::json::push_json_string(&mut out, Some(&saved.path));
            out.push_str(",\"url\":");
            super::json::push_json_string(&mut out, Some(&saved.url));
        }
        None => {
            out.push_str("{\"host\":\"\",\"port\":\"");
            out.push_str(DEFAULT_PORT);
            out.push_str("\",\"path\":\"\",\"url\":null");
        }
    }
    out.push_str(",\"defaultPort\":\"");
    out.push_str(DEFAULT_PORT);
    out.push_str("\"}");
    out
}

/// `ws://` URL for the 连接, from a settings address.
///
/// Accepts `host:port`, `ws://host:port`, and an optional path. Anything else,
/// including an empty value or the placeholder 未接上, is not an address.
pub(super) fn session_url(address: &str) -> Option<String> {
    let address = address.trim();
    if address.is_empty() || address == "未接上" {
        return None;
    }
    // `get(..5)` 只在第 5 个字节是字符边界时返回值：多字节主机名（如 `你好:8080`）
    // 不能按字节切片，否则会 panic。
    let rest = match address.get(..5) {
        Some(prefix) if prefix.eq_ignore_ascii_case("ws://") => &address[5..],
        _ if address.contains("://") => return None,
        _ => address,
    };
    let (host, after_host) = if let Some(rest) = rest.strip_prefix('[') {
        let (inner, after) = rest.split_once(']')?;
        if inner.is_empty() {
            return None;
        }
        (format!("[{inner}]"), after.strip_prefix(':')?)
    } else {
        let (host, after) = rest.split_once(':')?;
        if host.is_empty() || host.contains('/') {
            return None;
        }
        (host.to_string(), after)
    };
    if host.contains(char::is_whitespace) {
        return None;
    }
    let port: String = after_host
        .chars()
        .take_while(|c| c.is_ascii_digit())
        .collect();
    if port.is_empty() || port.len() > 5 {
        return None;
    }
    let suffix = &after_host[port.len()..];
    if !(suffix.is_empty() || suffix.starts_with('/')) {
        return None;
    }
    Some(format!("ws://{host}:{port}{suffix}"))
}

#[cfg(test)]
mod tests;
