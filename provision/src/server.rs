//! 服务端地址：整台设备共用一份，独立于无线网络读取和保存。
//!
//! 这里只放不碰板子的规则：主机、端口和可选路径怎么拼成存放里的值、什么算
//! 有效的地址、空端口用哪个默认端口、存放里的值有多长。固件负责写 NVS，网页
//! 服务只把结果转成 JSON。地址能不能用沿用 [`protocol::session_url`] 的约定。
//!
//! 和 [`crate::Credentials`] 没有任何共享状态：改服务端不经过配网状态机，
//! 换无线网络也不经过这里。

use crate::DEFAULT_PORT;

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
/// `host:port[/path]` 还要过 [`protocol::session_url`]：那里才是「什么算地址」
/// 的唯一约定。存放里的形式和旧版一致——同一条地址去掉 `ws://`。
pub fn parse_server(
    host: &str,
    port: &str,
    path: &str,
) -> Result<ServerAddress, InvalidServerAddress> {
    let mut joined =
        crate::server_address(host, port.trim()).ok_or(InvalidServerAddress::BlankHost)?;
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
    let url = protocol::session_url(&joined).ok_or(InvalidServerAddress::Address)?;
    address_from_url(&url).ok_or(InvalidServerAddress::Address)
}

/// 存放里原来的值。失效或超长的旧值当作没有设置，不让网页把它当成还能用的
/// 地址。
fn stored_address(raw: &str) -> Option<ServerAddress> {
    address_from_url(&protocol::session_url(raw)?)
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
            crate::manage::push_json_string(&mut out, Some(&saved.host));
            out.push_str(",\"port\":");
            crate::manage::push_json_string(&mut out, Some(&saved.port));
            out.push_str(",\"path\":");
            crate::manage::push_json_string(&mut out, Some(&saved.path));
            out.push_str(",\"url\":");
            crate::manage::push_json_string(&mut out, Some(&saved.url));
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Credentials, Provision, SavedNetwork, StoredCredentials};
    use std::net::Ipv4Addr;
    use std::time::Duration;

    struct MemoryServer(Option<String>);

    impl ServerStore for MemoryServer {
        fn saved(&self) -> Option<String> {
            self.0.clone()
        }

        fn save(&mut self, raw: &str) -> Result<(), String> {
            self.0 = Some(raw.to_string());
            Ok(())
        }
    }

    /// 写不进去的存放：模拟 NVS 故障。旧值仍留在盘上。
    struct BrokenServer(Option<String>);

    impl ServerStore for BrokenServer {
        fn saved(&self) -> Option<String> {
            self.0.clone()
        }

        fn save(&mut self, _raw: &str) -> Result<(), String> {
            Err("nvs".to_string())
        }
    }

    fn settings(saved: Option<&str>) -> ServerSettings<MemoryServer> {
        ServerSettings::new(MemoryServer(saved.map(str::to_string)))
    }

    #[test]
    fn a_saved_address_is_echoed_as_host_and_port() {
        let server = settings(Some("192.168.1.10:9000"));
        assert_eq!(
            server
                .saved()
                .map(|saved| (saved.host.as_str(), saved.port.as_str())),
            Some(("192.168.1.10", "9000"))
        );
        assert_eq!(server.url(), Some("ws://192.168.1.10:9000"));
        assert_eq!(
            server.json(),
            r#"{"host":"192.168.1.10","port":"9000","path":"","url":"ws://192.168.1.10:9000","defaultPort":"8080"}"#
        );
    }

    #[test]
    fn nothing_saved_echoes_the_default_port_and_no_url() {
        let server = settings(None);
        assert_eq!(server.url(), None);
        assert_eq!(
            server.json(),
            r#"{"host":"","port":"8080","path":"","url":null,"defaultPort":"8080"}"#
        );
    }

    #[test]
    fn saving_with_a_blank_port_uses_the_default_port() {
        let mut server = settings(None);
        server.save("192.168.1.10", "  ", "").expect("地址成立");
        assert_eq!(server.url(), Some("ws://192.168.1.10:8080"));
        assert_eq!(
            server.json(),
            r#"{"host":"192.168.1.10","port":"8080","path":"","url":"ws://192.168.1.10:8080","defaultPort":"8080"}"#
        );
        // 存的是不带 ws:// 的 host:port，和旧版 NVS 的写法一致。
        assert_eq!(server.store.0.as_deref(), Some("192.168.1.10:8080"));
    }

    #[test]
    fn an_invalid_address_is_refused_and_changes_nothing() {
        let mut server = settings(Some("192.168.1.10:9000"));

        assert_eq!(
            server.save("", "9000", ""),
            Err(SaveServerError::Invalid(InvalidServerAddress::BlankHost))
        );
        assert_eq!(
            server.save("   ", "", ""),
            Err(SaveServerError::Invalid(InvalidServerAddress::BlankHost))
        );
        for (host, port, path) in [
            ("bad host", "9000", ""),
            ("192.168.1.10", "http", ""),
            ("http://192.168.1.10", "9000", ""),
            ("192.168.1.10", "9000:1", ""),
            ("192.168.1.10:9000", "", ""),
            ("192.168.1.10", "9000", "session"),
        ] {
            assert_eq!(
                server.save(host, port, path),
                Err(SaveServerError::Invalid(InvalidServerAddress::Address)),
                "{host} / {port} / {path}"
            );
        }

        assert_eq!(server.url(), Some("ws://192.168.1.10:9000"));
        assert_eq!(server.store.0.as_deref(), Some("192.168.1.10:9000"));
        assert_eq!(
            server.json(),
            r#"{"host":"192.168.1.10","port":"9000","path":"","url":"ws://192.168.1.10:9000","defaultPort":"8080"}"#
        );
    }

    #[test]
    fn an_address_that_fits_the_read_budget_is_saved() {
        // `raw` 是 `host:port`，不含 `ws://`：155 + 1 + 4 = 160。
        let long_host = "a".repeat(MAX_SERVER_BYTES - 5);
        let mut server = settings(None);
        server.save(&long_host, "8080", "").expect("刚好放得下");

        // 重启：读 NVS 用的就是这个上限，读得回来才是真的保存了。
        let reloaded = settings(server.store.0.as_deref());
        assert_eq!(
            reloaded.saved().map(|saved| saved.host.as_str()),
            Some(long_host.as_str())
        );
        assert_eq!(
            server.store.0.as_deref(),
            reloaded.saved().map(|s| s.raw.as_str())
        );
    }

    #[test]
    fn an_address_longer_than_the_read_budget_is_refused_before_writing() {
        let mut server = settings(Some("192.168.1.10:9000"));
        let long_host = "a".repeat(MAX_SERVER_BYTES - 4);
        assert_eq!(
            server.save(&long_host, "8080", ""),
            Err(SaveServerError::Invalid(InvalidServerAddress::TooLong))
        );
        // 没有被写进存放，也没有顶掉原来的地址。
        assert_eq!(server.store.0.as_deref(), Some("192.168.1.10:9000"));
        assert_eq!(server.url(), Some("ws://192.168.1.10:9000"));
    }

    #[test]
    fn a_stored_value_longer_than_the_read_budget_is_not_reported_as_usable() {
        let oversized = format!("{}:8080", "a".repeat(MAX_SERVER_BYTES));
        let server = settings(Some(&oversized));
        assert_eq!(server.url(), None);
    }

    #[test]
    fn a_save_that_never_reached_the_store_is_not_reported_as_saved() {
        let mut server = ServerSettings::new(BrokenServer(Some("10.0.0.8:9000".to_string())));
        assert_eq!(
            server.save("192.168.1.10", "9000", ""),
            Err(SaveServerError::Store)
        );
        // 设备上仍然读得到旧值；接口回的是旧值，不是这次没写成的输入。
        assert_eq!(server.url(), Some("ws://10.0.0.8:9000"));
        assert_eq!(
            server.json(),
            r#"{"host":"10.0.0.8","port":"9000","path":"","url":"ws://10.0.0.8:9000","defaultPort":"8080"}"#
        );
        // 重启后读到的也还是旧值。
        let reloaded = ServerSettings::new(BrokenServer(Some("10.0.0.8:9000".to_string())));
        assert_eq!(reloaded.url(), Some("ws://10.0.0.8:9000"));
    }

    #[test]
    fn a_saved_address_survives_a_reload_and_is_used_for_the_connection() {
        let mut first = settings(None);
        first.save("10.0.0.7", "9001", "").expect("地址成立");
        let raw = first.store.0.clone();

        // 重启：同一份存放，重新构造一遍。
        let reloaded = settings(raw.as_deref());
        assert_eq!(reloaded.url(), Some("ws://10.0.0.7:9001"));
        assert_eq!(
            protocol::session_url(raw.as_deref().expect("保存过")).as_deref(),
            reloaded.url()
        );
    }

    // 旧版允许地址带一段路径（`host:port/session`）。这种配置能连接，所以
    // 重新加载时仍是同一份可用地址，保存主机和端口也不丢掉它。
    #[test]
    fn a_legacy_path_stays_part_of_the_loaded_address() {
        let mut server = settings(Some("192.168.1.10:9000/session"));
        assert_eq!(
            server
                .saved()
                .map(|saved| (saved.path.as_str(), saved.url.as_str())),
            Some(("/session", "ws://192.168.1.10:9000/session"))
        );
        assert!(server.json().contains(r#""path":"/session""#));

        server
            .save("192.168.1.11", "9000", "/session")
            .expect("地址成立");
        assert_eq!(server.url(), Some("ws://192.168.1.11:9000/session"));
        assert_eq!(server.store.0.as_deref(), Some("192.168.1.11:9000/session"));

        let reloaded = settings(server.store.0.as_deref());
        assert_eq!(reloaded.url(), Some("ws://192.168.1.11:9000/session"));
    }

    #[test]
    fn a_corrupt_stored_value_is_treated_as_unset() {
        let mut server = settings(Some("未接上"));
        assert_eq!(server.url(), None);
        assert_eq!(
            server.save("192.168.1.10", "8080", ""),
            Ok(()),
            "旧的坏值不挡住新的保存"
        );
    }

    #[test]
    fn an_ipv6_host_keeps_its_brackets_when_echoed() {
        let server = settings(Some("[::1]:9000"));
        assert_eq!(
            server
                .saved()
                .map(|saved| (saved.host.as_str(), saved.port.as_str())),
            Some(("[::1]", "9000"))
        );
        assert_eq!(server.url(), Some("ws://[::1]:9000"));
    }

    // 多字节主机名不能把地址校验弄崩：保存、回显和重载都照常工作。
    #[test]
    fn a_multibyte_host_saves_and_reloads_without_panicking() {
        let mut server = settings(None);
        server.save("你好", "8080", "").expect("地址成立");
        assert_eq!(server.url(), Some("ws://你好:8080"));
        assert_eq!(
            server.json(),
            r#"{"host":"你好","port":"8080","path":"","url":"ws://你好:8080","defaultPort":"8080"}"#
        );
        let reloaded = settings(server.store.0.as_deref());
        assert_eq!(reloaded.url(), Some("ws://你好:8080"));
    }

    // 服务端地址和无线网络凭据各存各的：换网不改地址，改地址不动能用的凭据。
    #[test]
    fn server_settings_and_network_credentials_do_not_share_state() {
        struct MemoryCredentials(Vec<SavedNetwork>);

        impl crate::CredentialStore for MemoryCredentials {
            fn load(&self) -> Result<StoredCredentials, String> {
                Ok(StoredCredentials {
                    networks: self.0.clone(),
                    legacy: None,
                })
            }

            fn save(&mut self, networks: &[SavedNetwork]) -> Result<(), String> {
                self.0 = networks.to_vec();
                Ok(())
            }

            fn clear_legacy(&mut self) -> Result<(), String> {
                Ok(())
            }
        }

        let mut network = Provision::new(MemoryCredentials(Vec::new()));
        let mut server = settings(Some("192.168.1.10:9000"));

        network
            .request(Credentials::new("Home", "pass"))
            .expect("网络名成立");
        network.next_request().expect("交给驱动的凭据");
        network.tick(Some(Ipv4Addr::new(192, 168, 1, 20)), true, Duration::ZERO);

        assert_eq!(server.url(), Some("ws://192.168.1.10:9000"));
        assert_eq!(
            network.saved_networks().first().map(SavedNetwork::ssid),
            Some("Home")
        );

        server.save("192.168.1.11", "9000", "").expect("地址成立");
        assert_eq!(
            network.saved_networks().first().map(SavedNetwork::ssid),
            Some("Home"),
            "改服务端地址不覆盖无线网络凭据"
        );
    }
}
