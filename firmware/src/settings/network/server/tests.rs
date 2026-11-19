use super::super::{Credentials, Provision, SavedNetwork, StoredCredentials};
use super::*;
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
        session_url(raw.as_deref().expect("保存过")).as_deref(),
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

    impl super::super::CredentialStore for MemoryCredentials {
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

#[test]
fn session_url_accepts_host_port_or_ws_url() {
    assert_eq!(
        session_url("192.168.10.25:8080").as_deref(),
        Some("ws://192.168.10.25:8080")
    );
    assert_eq!(
        session_url("  ws://192.168.10.25:8080/ ").as_deref(),
        Some("ws://192.168.10.25:8080/")
    );
    assert_eq!(
        session_url("WS://192.168.10.25:8080").as_deref(),
        Some("ws://192.168.10.25:8080")
    );
    assert_eq!(
        session_url("[::1]:8080").as_deref(),
        Some("ws://[::1]:8080")
    );
}

// 主机名不是 ASCII 时，`ws://` 前缀判断不能按字节切片。
#[test]
fn session_url_handles_a_multibyte_host_without_panicking() {
    assert_eq!(session_url("你好:8080").as_deref(), Some("ws://你好:8080"));
    assert_eq!(
        session_url("ws://你好:8080/session").as_deref(),
        Some("ws://你好:8080/session")
    );
    assert_eq!(session_url("你好"), None);
    assert_eq!(session_url("é"), None);
    assert_eq!(session_url("未接上"), None);
}

#[test]
fn session_url_rejects_a_missing_or_non_ws_address() {
    assert_eq!(session_url(""), None);
    assert_eq!(session_url("未接上"), None);
    assert_eq!(session_url("http://192.168.10.25:8080"), None);
    assert_eq!(session_url("192.168.10.25"), None);
    assert_eq!(session_url("ws://192.168.10.25"), None);
}
