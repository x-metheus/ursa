//! 配网里不碰板子的部分：热点地址、手机上的回答、拿到地址之前的信号，以及
//! 自动加入与配网热点恢复的顺序和节奏。

mod autojoin;
mod json;
mod manage;
mod scan;
mod server;

pub use autojoin::{Action, AutoPhase, AutoStatus, Recovery, RecoveryInput, RETRY_INTERVAL};
pub use manage::{
    decode_saved, encode_saved, management_status_json, saved_network_json, saved_networks_json,
    CredentialStore, Credentials, ForgetError, ForgottenNetwork, InvalidCredentials, LastAttempt,
    Link, NetworkId, Outcome, Provision, RequestError, SavedEncodeError, SavedError, SavedNetwork,
    SavedNetworkInfo, Status, StoredCredentials, MAX_SAVED_BYTES, MAX_SAVED_NETWORKS,
    PASSWORD_MAX_BYTES, SSID_MAX_BYTES,
};
pub use scan::{
    merge, networks_json, AccessPoint, Presence, ScanSchedule, Security, VisibleNetwork,
    SCAN_INTERVAL,
};
pub use server::{
    parse_server, server_settings_json, InvalidServerAddress, SaveServerError, ServerAddress,
    ServerSettings, ServerStore, MAX_SERVER_BYTES,
};

use std::net::Ipv4Addr;
use std::time::Duration;

/// 发起连接后，这么久还没有地址就不再等。
pub const CONNECT_WAIT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LinkPhase {
    Connecting,
    Online,
    Failed,
}

pub fn link_phase(has_ip: bool, waited: Duration) -> LinkPhase {
    if has_ip {
        LinkPhase::Online
    } else if waited >= CONNECT_WAIT {
        LinkPhase::Failed
    } else {
        LinkPhase::Connecting
    }
}

/// 只有站点已经拿到地址，才可以读信号。
pub fn reads_signal(phase: LinkPhase) -> bool {
    phase == LinkPhase::Online
}

/// 服务端默认监听的端口，与 `server/src/config.rs` 的 `DEFAULT_BIND_ADDR`
/// (`0.0.0.0:8080`) 的最后一段一致。手机网页上端口框的初始值就是它。
pub const DEFAULT_PORT: &str = "8080";

/// 把网页上「主机」和「端口」两个框拼成存进 NVS 的 `host:port`。
///
/// 主机为空（只有空白）不是地址，返回 [`None`]；端口为空用
/// [`DEFAULT_PORT`]。拼接结果不校验，能不能用交给
/// [`protocol::session_url`]。
pub fn server_address(host: &str, port: &str) -> Option<String> {
    let host = host.trim();
    if host.is_empty() {
        return None;
    }
    let port = match port.trim() {
        "" => DEFAULT_PORT,
        port => port,
    };
    Some(format!("{host}:{port}"))
}

pub fn signal_line(phase: LinkPhase, rssi: Option<i32>) -> String {
    match phase {
        LinkPhase::Connecting => "连接中".to_string(),
        LinkPhase::Failed => "未接上".to_string(),
        LinkPhase::Online => match rssi {
            Some(rssi) => format!("{rssi} dBm"),
            None => "未接上".to_string(),
        },
    }
}

pub fn name_line(phase: LinkPhase, ssid: &str) -> String {
    match phase {
        LinkPhase::Failed => "没连上".to_string(),
        LinkPhase::Connecting | LinkPhase::Online => ssid.to_string(),
    }
}
// 这次开机是否在线过不再决定热点：热点由 [`Recovery`] 在候选耗尽时打开，
// 即使本次开机曾经在线也允许，开过之后留到重启。

/// 站点地址是否可用：没地址（`0.0.0.0`）和链路本地地址（`169.254.0.0/16`）都不算。
pub fn usable_station_address(ip: Ipv4Addr) -> bool {
    !ip.is_unspecified() && !ip.is_link_local()
}

pub fn portal_caption(portal: Ipv4Addr) -> String {
    format!("打开 {portal}")
}

/// 板屏那行没有地址可显示时的样子。和 `WifiPage.portal-line` 的初值一致。
pub const PORTAL_PLACEHOLDER: &str = "打开";

/// 热点现在开着没有。开着时带着它的地址。
///
/// 把地址放进 `Up` 里，就不用另外传一个可能过期的地址：热点关掉之后热点网卡上
/// 还读得到它留下的旧地址，那不是热点地址，接口已经不在了，敲进浏览器打不开。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Hotspot {
    /// 热点现在开着。
    Up(Ipv4Addr),
    /// 热点现在没开。
    Down,
}

impl Hotspot {
    /// 热点开着的地址；没开就是 `None`。
    pub fn address(self) -> Option<Ipv4Addr> {
        match self {
            Self::Up(ip) => Some(ip),
            Self::Down => None,
        }
    }
}

/// 从固件观察到的两个事实推出热点状态：Wi-Fi 是不是 AP / APSTA 模式，热点网卡上
/// 读到什么地址。
///
/// 地址单独看不算数：热点关掉之后网卡上还留着旧地址（`get_ip_info` 只读地址，
/// 网卡停了它也不会变成 `0.0.0.0`），而那个接口已经不在了。所以模式不是 AP 就是
/// `Down`，地址再读到什么也不当热点地址用。
pub fn hotspot_state(ap_enabled: bool, ap: Option<Ipv4Addr>) -> Hotspot {
    match (ap_enabled, ap) {
        (true, Some(ip)) => Hotspot::Up(ip),
        _ => Hotspot::Down,
    }
}

/// 板屏该打开的地址：站点在线就是板子拿到的地址，否则热点开着时是热点地址；
/// 两种都在时站点地址优先。都没有就没什么可打开的。
pub fn openable_address(hotspot: Hotspot, sta: Option<Ipv4Addr>) -> Option<Ipv4Addr> {
    sta.or(match hotspot {
        Hotspot::Up(ap) => Some(ap),
        Hotspot::Down => None,
    })
}

/// 板屏那行「打开 <地址>」。没有可打开的地址时回到占位，不停在旧地址上。
/// 地址文案仍由 `portal_caption` 产出。
pub fn portal_line(hotspot: Hotspot, sta: Option<Ipv4Addr>) -> String {
    match openable_address(hotspot, sta) {
        Some(ip) => portal_caption(ip),
        None => PORTAL_PLACEHOLDER.to_string(),
    }
}

pub fn redirect_location(portal: Ipv4Addr) -> String {
    format!("http://{portal}/")
}

fn skip_name(packet: &[u8], mut index: usize) -> Option<usize> {
    for _ in 0..16 {
        let len = *packet.get(index)? as usize;
        if len == 0 {
            return Some(index + 1);
        }
        if len & 0xC0 == 0xC0 {
            return Some(index + 2);
        }
        if len & 0xC0 != 0 {
            return None;
        }
        index += 1 + len;
    }
    None
}

/// A 记录回答热点实际地址。AAAA 和其他类型回答空结果，让手机改用 IPv4。
pub fn dns_reply(query: &[u8], out: &mut [u8], portal: Ipv4Addr) -> Option<usize> {
    if query.len() < 12 || query[2] & 0x80 != 0 {
        return None;
    }
    let questions = u16::from_be_bytes([query[4], query[5]]);
    if questions != 1 {
        return None;
    }
    let after = skip_name(query, 12)?;
    if after + 4 > query.len() {
        return None;
    }
    let qtype = u16::from_be_bytes([query[after], query[after + 1]]);
    let qclass = u16::from_be_bytes([query[after + 2], query[after + 3]]);
    let end = after + 4;
    if end > out.len() {
        return None;
    }
    out[..end].copy_from_slice(&query[..end]);
    out[2] = 0x84 | (query[2] & 0x01);
    out[3] = 0x80;
    out[6] = 0;
    out[7] = 0;
    out[8] = 0;
    out[9] = 0;
    out[10] = 0;
    out[11] = 0;
    if qclass == 1 && qtype == 1 {
        if end + 16 > out.len() {
            return None;
        }
        out[7] = 1;
        let octets = portal.octets();
        out[end..end + 16].copy_from_slice(&[
            0xC0, 0x0C, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x3C, 0x00, 0x04, octets[0],
            octets[1], octets[2], octets[3],
        ]);
        return Some(end + 16);
    }
    Some(end)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Clone, Default)]
    struct MemoryStore {
        networks: Vec<SavedNetwork>,
        legacy: Option<Credentials>,
        /// 写入永远失败时的板子：NVS 满了之类。
        refuses: bool,
        /// 新列表写成功、但旧键删不掉。模拟迁移后的清理失败。
        refuses_cleanup: bool,
    }

    impl CredentialStore for MemoryStore {
        fn load(&self) -> Result<StoredCredentials, String> {
            Ok(StoredCredentials {
                networks: self.networks.clone(),
                legacy: self.legacy.clone(),
            })
        }

        fn save(&mut self, networks: &[SavedNetwork]) -> Result<(), String> {
            if self.refuses {
                return Err("nvs full".to_string());
            }
            self.networks = networks.to_vec();
            Ok(())
        }

        fn clear_legacy(&mut self) -> Result<(), String> {
            if self.refuses || self.refuses_cleanup {
                return Err("nvs full".to_string());
            }
            self.legacy = None;
            Ok(())
        }
    }

    fn record(ssid: &str, password: &str, security: Security, last_success: u64) -> SavedNetwork {
        SavedNetwork::new(
            &Credentials::with_security(ssid, password, security, false),
            true,
            last_success,
        )
    }

    /// 一张桌子：管理状态机加一块可控时间的板子。
    struct Board {
        provision: Provision<MemoryStore>,
        address: Option<Ipv4Addr>,
        /// 固件这一拍有没有在等地址。
        waiting: bool,
    }

    impl Board {
        fn new() -> Self {
            Self::with_store(MemoryStore::default())
        }

        /// 板子开机时 NVS 里只有旧版的一组凭据。
        fn with_legacy(ssid: &str, password: &str) -> Self {
            Self::with_store(MemoryStore {
                legacy: Some(Credentials::new(ssid, password)),
                ..Default::default()
            })
        }

        fn with_networks(networks: Vec<SavedNetwork>) -> Self {
            Self::with_store(MemoryStore {
                networks,
                ..Default::default()
            })
        }

        /// 存放写不进去的板子。
        fn refusing_store() -> Self {
            Self::with_store(MemoryStore {
                refuses: true,
                ..Default::default()
            })
        }

        fn with_store(store: MemoryStore) -> Self {
            Self {
                provision: Provision::new(store),
                address: None,
                waiting: false,
            }
        }

        /// 手机提交一次连接，并把凭据交给驱动。
        fn start(&mut self, ssid: &str, password: &str) {
            self.provision
                .request(Credentials::new(ssid, password))
                .expect("新网络可以排队");
            self.provision.next_request().expect("待配置的凭据");
            self.waiting = true;
        }

        /// 站点拿到一个可用的个人网络地址。
        fn link_up(&mut self) {
            self.address = Some(Ipv4Addr::new(192, 168, 10, 58));
        }

        fn advance(&mut self, elapsed: Duration) {
            let address = self.address;
            self.provision.tick(address, self.waiting, elapsed);
            // 一次尝试有了结论，就不再等地址了。
            let settled = self
                .provision
                .last_attempt()
                .is_some_and(|last| last.outcome.settled());
            if settled {
                self.waiting = false;
            }
        }

        fn networks(&self) -> &[SavedNetwork] {
            self.provision.saved_networks()
        }

        fn ids(&self) -> Vec<NetworkId> {
            self.provision.saved_ids().collect()
        }

        fn status(&self) -> &Status {
            self.provision.status()
        }

        fn last_attempt(&self) -> Option<&LastAttempt> {
            self.provision.last_attempt()
        }
    }

    // 管理页第一次配网：凭据只在拿到可用地址之后才提交保存，失败不动旧值。
    #[test]
    fn a_fresh_attempt_does_not_touch_the_saved_record_until_an_ip_arrives() {
        let mut board =
            Board::with_networks(vec![record("Home", "old-pass", Security::Wpa2Personal, 1)]);
        board.start("Home", "new-pass");
        board.advance(CONNECT_WAIT / 2);
        assert_eq!(
            board.networks()[0].credentials(),
            Credentials::new("Home", "old-pass")
        );
        assert_eq!(board.status().link, Link::Connecting);
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert_eq!(
            board.networks()[0].credentials(),
            Credentials::new("Home", "new-pass")
        );
        assert_eq!(board.status().link, Link::Online);
    }

    #[test]
    fn a_failed_attempt_keeps_the_previous_credentials() {
        let mut board =
            Board::with_networks(vec![record("Home", "old-pass", Security::Wpa2Personal, 1)]);
        board.start("Home", "wrong-pass");
        board.advance(CONNECT_WAIT);
        assert_eq!(
            board.networks()[0].credentials(),
            Credentials::new("Home", "old-pass")
        );
        assert_eq!(
            board.last_attempt(),
            Some(&LastAttempt {
                ssid: "Home".to_string(),
                outcome: Outcome::TimedOut,
            })
        );
    }

    #[test]
    fn an_open_network_connects_without_a_password() {
        let mut board = Board::new();
        board.start("Cafe", "");
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert_eq!(board.status().link, Link::Online);
        assert_eq!(board.networks().len(), 1);
        assert!(board.networks()[0].credentials().is_open());
    }

    #[test]
    fn a_link_local_address_is_not_a_usable_ip() {
        let mut board = Board::new();
        board.start("Home", "pass");
        board.address = Some(Ipv4Addr::new(169, 254, 3, 4));
        board.advance(Duration::from_secs(1));
        assert_eq!(board.status().link, Link::Connecting);
        assert_eq!(board.status().address, None);
        assert!(board.networks().is_empty());
    }

    #[test]
    fn waiting_stops_at_the_attempt_budget() {
        let mut board = Board::new();
        board.start("Home", "pass");
        board.advance(CONNECT_WAIT - Duration::from_millis(1));
        assert_eq!(board.status().link, Link::Connecting);
        board.advance(CONNECT_WAIT);
        assert_eq!(board.status().link, Link::Offline);
        assert_eq!(
            board.last_attempt().map(|last| last.outcome),
            Some(Outcome::TimedOut)
        );
    }

    // 管理页按字段读状态，不靠文案推导。
    #[test]
    fn the_management_status_reports_the_structured_phases_in_order() {
        let mut board = Board::new();
        board.start("Home", "pass");
        assert_eq!(board.status().link, Link::Connecting);
        assert_eq!(
            board.last_attempt().map(|last| last.outcome),
            Some(Outcome::Connecting)
        );
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert_eq!(board.status().link, Link::Online);
        assert_eq!(
            board.last_attempt().map(|last| last.outcome),
            Some(Outcome::Online)
        );
    }

    #[test]
    fn an_idle_board_reports_no_last_attempt() {
        let board = Board::new();
        assert_eq!(board.status().link, Link::Offline);
        assert_eq!(board.last_attempt(), None);
    }

    #[test]
    fn a_request_without_a_name_is_refused() {
        let mut board = Board::new();
        assert_eq!(
            board.provision.request(Credentials::new("  ", "pass")),
            Err(RequestError::Invalid(InvalidCredentials::BlankName))
        );
        assert_eq!(board.last_attempt(), None);
    }

    // 再往下是 `HeapString<32>` / `<64>`：超长会被静默截断，所以在这里就拒绝。
    #[test]
    fn a_name_past_the_driver_buffer_is_refused() {
        let mut board = Board::new();
        let long = "n".repeat(SSID_MAX_BYTES + 1);
        assert_eq!(
            board.provision.request(Credentials::new(&long, "pass")),
            Err(RequestError::Invalid(InvalidCredentials::NameTooLong))
        );
        let longest = "n".repeat(SSID_MAX_BYTES);
        assert_eq!(
            board.provision.request(Credentials::new(&longest, "pass")),
            Ok(())
        );
    }

    #[test]
    fn a_password_past_the_driver_buffer_is_refused() {
        let mut board = Board::new();
        let long = "p".repeat(PASSWORD_MAX_BYTES + 1);
        assert_eq!(
            board.provision.request(Credentials::new("Home", &long)),
            Err(RequestError::Invalid(InvalidCredentials::PasswordTooLong))
        );
        let longest = "p".repeat(PASSWORD_MAX_BYTES);
        assert_eq!(
            board.provision.request(Credentials::new("Home", &longest)),
            Ok(())
        );
    }

    // 每次接受的手动请求有自己的序号：网页靠它区分同名网络的新旧结果。
    #[test]
    fn each_accepted_request_gets_a_new_attempt_number() {
        let mut board = Board::new();
        assert_eq!(board.status().attempt_id, 0);
        board.start("Home", "pass");
        assert_eq!(board.status().attempt_id, 1);
        board.advance(CONNECT_WAIT);
        board.start("Home", "other");
        assert_eq!(board.status().attempt_id, 2);
        // 被拒绝的请求不占序号。
        assert_eq!(
            board.provision.request(Credentials::new("  ", "pass")),
            Err(RequestError::Invalid(InvalidCredentials::BlankName))
        );
        assert_eq!(board.status().attempt_id, 2);
    }

    // 扫描列表里点了哪一行：安全类型跟着凭据走，个人网络必须有密码。
    #[test]
    fn a_scanned_personal_network_needs_its_password() {
        let mut board = Board::new();
        assert_eq!(
            board.provision.request(Credentials::with_security(
                "Home",
                "",
                Security::Wpa2Personal,
                false
            )),
            Err(RequestError::Invalid(InvalidCredentials::PasswordRequired))
        );
        assert_eq!(
            board.provision.request(Credentials::with_security(
                "Home",
                "pass",
                Security::Wpa2Personal,
                false
            )),
            Ok(())
        );
        assert_eq!(
            board.provision.next_request(),
            Some(Credentials::with_security(
                "Home",
                "pass",
                Security::Wpa2Personal,
                false
            ))
        );
    }

    #[test]
    fn a_scanned_open_network_keeps_no_password() {
        let mut board = Board::new();
        let credentials = Credentials::with_security("Cafe", "ignored", Security::Open, false);
        assert!(credentials.is_open());
        assert_eq!(board.provision.request(credentials.clone()), Ok(()));
        board.provision.next_request().expect("待配置的凭据");
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert_eq!(board.networks()[0].credentials(), credentials);
    }

    // 驱动不支持的认证方式在连接边界就拒绝，不去反复尝试。
    #[test]
    fn an_unsupported_security_type_is_refused_before_the_driver() {
        let mut board = Board::new();
        for security in [
            Security::Wep,
            Security::Wpa2Enterprise,
            Security::WapiPersonal,
            Security::Unknown,
        ] {
            assert_eq!(
                board.provision.request(Credentials::with_security(
                    "Office", "pass", security, false
                )),
                Err(RequestError::Invalid(
                    InvalidCredentials::UnsupportedSecurity
                )),
                "{security:?}"
            );
        }
        assert_eq!(board.provision.next_request(), None);
    }

    #[test]
    fn a_manual_hidden_network_keeps_its_flag_through_saving() {
        let mut board = Board::new();
        let credentials =
            Credentials::with_security("Hidden", "pass", Security::Wpa2Personal, true);
        assert_eq!(board.provision.request(credentials.clone()), Ok(()));
        board.provision.next_request().expect("待配置的凭据");
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert_eq!(board.networks()[0].credentials(), credentials);
        assert!(board.networks()[0].hidden());
    }

    #[test]
    fn a_name_keeps_its_leading_and_trailing_spaces() {
        let mut board = Board::new();
        board.start(" Cafe ", "pass");
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert_eq!(board.networks()[0].ssid(), " Cafe ");
    }

    // 换网失败之后链路可能已经恢复，网页仍要能看到那次尝试的结果。
    #[test]
    fn a_timed_out_attempt_is_kept_after_a_later_attempt_has_settled() {
        let mut board = Board::new();
        board.start("Gone", "pass");
        board.advance(CONNECT_WAIT);
        assert_eq!(
            board.last_attempt().map(|last| last.outcome),
            Some(Outcome::TimedOut)
        );
        // 用户回到原来那张网络：这是普通自动连接，不是新的手动尝试。
        board.link_up();
        board.advance(CONNECT_WAIT);
        assert_eq!(board.status().link, Link::Online);
        assert_eq!(
            board.last_attempt(),
            Some(&LastAttempt {
                ssid: "Gone".to_string(),
                outcome: Outcome::TimedOut,
            })
        );
    }

    // ---- 手动换网失败：撤回切换前的网络 ----

    /// 在线于 `Home`（关闭自动加入）时手动换到 `Away`，等满一次尝试。
    fn a_failed_switch_away_from_home() -> Board {
        let mut board = Board::with_networks(vec![
            record("Home", "home-pass", Security::Wpa2Personal, 4),
            record("Cafe", "cafe-pass", Security::Wpa2Personal, 9),
        ]);
        board
            .provision
            .note_connected(&Credentials::new("Home", "home-pass"));
        board.address = Some(Ipv4Addr::new(192, 168, 10, 58));
        board.advance(Duration::from_millis(1));
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        board
            .provision
            .set_autojoin(&home, false)
            .expect("关闭自动加入");
        board.address = None;
        board.start("Away", "typo");
        board.advance(CONNECT_WAIT);
        board
    }

    // 失败的目标不新增记录；换网前真正在用的凭据（即使关闭了自动加入）
    // 通过 `take_restore` 交给恢复流程，只交一次。
    #[test]
    fn a_failed_manual_switch_hands_back_the_previous_credentials_once() {
        let mut board = a_failed_switch_away_from_home();
        assert_eq!(board.networks().len(), 2);
        assert!(!board
            .networks()
            .iter()
            .any(|network| network.ssid() == "Away"));
        assert_eq!(
            board.provision.take_restore(),
            Some(Credentials::new("Home", "home-pass"))
        );
        assert_eq!(board.provision.take_restore(), None);
    }

    // 恢复目标是切换前那条网络，即使它关闭了自动加入；这次例外之后，普通
    // 自动选择仍只按开关挑候选，最后没有候选就开热点。
    #[test]
    fn the_restore_ignores_the_previous_autojoin_then_normal_rules_resume() {
        let mut board = a_failed_switch_away_from_home();
        let previous = board.provision.take_restore().expect("撤回目标");
        let mut recovery = Recovery::new();
        recovery.restore_first(previous);
        let visible = [
            VisibleNetwork {
                ssid: "Home".to_string(),
                security: Security::Wpa2Personal,
                signal: -40,
            },
            VisibleNetwork {
                ssid: "Cafe".to_string(),
                security: Security::Wpa2Personal,
                signal: -60,
            },
        ];
        let current = board.provision.current_id();
        let input = RecoveryInput {
            online: false,
            manual: false,
            visible: &visible,
            networks: board.provision.saved_networks(),
            legacy: board.provision.legacy_credentials(),
            current: current.as_ref(),
            ap_up: false,
        };
        // 撤回不要求扫描可见，也不看 Home 的自动加入开关。
        assert_eq!(
            recovery.advance(Duration::ZERO, &input),
            Action::Connect(Credentials::new("Home", "home-pass"))
        );
        // 撤回也失败：之后只按普通规则试允许自动加入的 Cafe。
        assert_eq!(recovery.advance(CONNECT_WAIT, &input), Action::Scan);
        recovery.scanned();
        assert_eq!(
            recovery.advance(Duration::ZERO, &input),
            Action::Connect(Credentials::new("Cafe", "cafe-pass"))
        );
        assert_eq!(recovery.advance(CONNECT_WAIT, &input), Action::Hotspot);
        assert!(recovery.wants_hotspot());
    }

    // 恢复成功不抹掉目标失败的结果：最近一次手动尝试仍是 Away 超时。
    #[test]
    fn a_successful_restore_keeps_the_failed_target_result() {
        let mut board = a_failed_switch_away_from_home();
        assert_eq!(
            board.last_attempt(),
            Some(&LastAttempt {
                ssid: "Away".to_string(),
                outcome: Outcome::TimedOut,
            })
        );
        board
            .provision
            .note_connected(&Credentials::new("Home", "home-pass"));
        board.address = Some(Ipv4Addr::new(192, 168, 10, 58));
        board.advance(Duration::from_millis(1));
        assert_eq!(board.status().link, Link::Online);
        assert_eq!(
            board.last_attempt(),
            Some(&LastAttempt {
                ssid: "Away".to_string(),
                outcome: Outcome::TimedOut,
            })
        );
        let json = management_status_json(board.status(), Hotspot::Down);
        assert!(json.contains(r#""last":{"ssid":"Away","outcome":"timed-out"}"#));
        assert!(json.contains(r#""link":"online""#));
    }

    // 驱动拒绝目标同样撤回；没有在线过的原网络就没什么可恢复的。
    #[test]
    fn a_rejected_target_restores_the_previous_and_an_offline_board_restores_nothing() {
        let mut board =
            Board::with_networks(vec![record("Home", "home-pass", Security::Wpa2Personal, 4)]);
        board
            .provision
            .note_connected(&Credentials::new("Home", "home-pass"));
        board.address = Some(Ipv4Addr::new(192, 168, 10, 58));
        board.advance(Duration::from_millis(1));
        assert_eq!(
            board.provision.request(Credentials::new("Away", "pass")),
            Ok(())
        );
        board.provision.next_request().expect("待配置的凭据");
        board.provision.rejected();
        assert_eq!(
            board.provision.take_restore(),
            Some(Credentials::new("Home", "home-pass"))
        );

        let mut offline = Board::new();
        offline.start("Away", "pass");
        offline.provision.rejected();
        assert_eq!(offline.provision.take_restore(), None);
    }

    // 恢复期间来了新的手动操作：旧的撤回目标被丢掉，不插到新目标前面。
    #[test]
    fn a_new_manual_operation_discards_a_pending_restore() {
        let mut board = a_failed_switch_away_from_home();
        let previous = board.provision.take_restore().expect("撤回目标");
        let mut recovery = Recovery::new();
        recovery.restore_first(previous);
        let current = board.provision.current_id();
        let input = RecoveryInput {
            online: false,
            manual: true,
            visible: &[],
            networks: board.provision.saved_networks(),
            legacy: board.provision.legacy_credentials(),
            current: current.as_ref(),
            ap_up: false,
        };
        assert_eq!(recovery.advance(Duration::ZERO, &input), Action::None);
        let idle = RecoveryInput {
            manual: false,
            ..input
        };
        // 手动让位之后从头开始：先扫描，而不是先连旧的撤回目标。
        assert_eq!(recovery.advance(Duration::ZERO, &idle), Action::Scan);
    }

    // 撤回目标在尝试期间被忘记（非当前网络）：不再拿它恢复。
    #[test]
    fn a_forgotten_previous_network_is_not_restored() {
        let mut board = a_failed_switch_away_from_home();
        // 撤回还没取走时记录被忘记：交出的恢复目标不能是已删除的凭据。
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        board.provision.forget(&home).expect("非当前网络");
        assert_eq!(board.provision.take_restore(), None);
    }

    // 密码更新接上了但没能写进存放：记录里还是旧密码，撤回必须用真正连上的
    // 新密码；写盘失败不影响这条链路算当前网络。
    #[test]
    fn a_failed_save_still_restores_the_password_that_actually_connected() {
        let mut board =
            Board::with_networks(vec![record("Home", "old-pass", Security::Wpa2Personal, 1)]);
        board
            .provision
            .note_connected(&Credentials::new("Home", "old-pass"));
        board.address = Some(Ipv4Addr::new(192, 168, 10, 58));
        board.advance(Duration::from_millis(1));
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        // 存放从这一刻起写不进去：新密码能连上，但替换不了旧记录。
        board.provision.store_mut().refuses = true;
        board
            .provision
            .request_password(&home, "new-pass")
            .expect("排队");
        board.provision.next_request().expect("待配置的凭据");
        board.waiting = true;
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert_eq!(board.status().link, Link::Online);
        assert!(board.status().save_failed);
        assert_eq!(board.networks()[0].credentials().password, "old-pass");
        // 再换到别处失败：撤回拿的是真正连上的 new-pass，而不是记录里的旧密码。
        board.address = None;
        board.start("Away", "typo");
        board.advance(CONNECT_WAIT);
        assert_eq!(
            board.provision.take_restore(),
            Some(Credentials::new("Home", "new-pass"))
        );
    }

    // 新网络连上但第一次就没写进存放：没有记录可查，撤回仍要交出这份凭据。
    #[test]
    fn an_unsaved_active_network_can_still_be_restored() {
        let mut board = Board::new();
        board.start("Home", "home-pass");
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert_eq!(board.status().link, Link::Online);
        // 先把它从列表里弄掉，模拟「连上了但没保存」：只留实际连上的凭据。
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        board.provision.forget(&home).expect("当前网络也能忘记");
        // 忘记当前网络会清掉当前链路与实际凭据：没有可撤回的了。
        assert_eq!(board.provision.take_restore(), None);

        // 正常路径：连上但写盘失败，记录不存在，撤回仍给出实际凭据。
        let mut unsaved = Board::refusing_store();
        unsaved.start("Cafe", "cafe-pass");
        unsaved.link_up();
        unsaved.advance(Duration::from_millis(1));
        assert_eq!(unsaved.status().link, Link::Online);
        assert!(unsaved.status().save_failed);
        assert!(unsaved.networks().is_empty());
        unsaved.address = None;
        unsaved.start("Away", "typo");
        unsaved.advance(CONNECT_WAIT);
        assert_eq!(
            unsaved.provision.take_restore(),
            Some(Credentials::new("Cafe", "cafe-pass"))
        );
    }

    #[test]
    fn the_driver_rejecting_a_configuration_does_not_save_it() {
        let mut board =
            Board::with_networks(vec![record("Home", "old-pass", Security::Wpa2Personal, 1)]);
        assert_eq!(
            board.provision.request(Credentials::new("Away", "pass")),
            Ok(())
        );
        board.provision.rejected();
        assert_eq!(board.networks().len(), 1);
        assert_eq!(board.networks()[0].ssid(), "Home");
        assert_eq!(
            board.last_attempt().map(|last| last.outcome),
            Some(Outcome::Rejected)
        );
    }

    // 链路通了但记录没写进去：连接结果照实报在线，另外标出保存失败，
    // 免得网页把这次当成「已保存网络」。
    #[test]
    fn a_save_that_fails_is_reported_apart_from_the_online_link() {
        let mut board = Board::refusing_store();
        board.start("Home", "pass");
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert_eq!(board.status().link, Link::Online);
        assert!(board.status().save_failed);
        assert!(board.networks().is_empty());
        assert_eq!(
            board.last_attempt().map(|last| last.outcome),
            Some(Outcome::Online)
        );
        let json = management_status_json(board.status(), Hotspot::Down);
        assert!(json.contains(r#""link":"online""#));
        assert!(json.contains(r#""saveFailed":true"#));
    }

    #[test]
    fn a_new_request_clears_the_previous_save_failure() {
        let mut board = Board::refusing_store();
        board.start("Home", "pass");
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert!(board.status().save_failed);
        board.start("Cafe", "");
        assert!(!board.status().save_failed);
    }

    // 状态 JSON 是网页的接口：字段固定，密码不出现在里面。
    #[test]
    fn the_status_json_carries_structured_fields_and_no_password() {
        let mut board =
            Board::with_networks(vec![record("Home", "old-pass", Security::Wpa2Personal, 1)]);
        board.start("Home", "new-pass");
        board.link_up();
        board.advance(Duration::from_millis(1));
        let json = management_status_json(board.status(), Hotspot::Down);
        assert_eq!(
            json,
            r#"{"link":"online","ssid":"Home","address":"192.168.10.58","security":"wpa2","signal":null,"attempt":1,"last":{"ssid":"Home","outcome":"online"},"saved":"Home","saveFailed":false,"hotspot":null,"portal":"192.168.10.58","auto":{"phase":"scanning","trying":null,"retryIn":null}}"#
        );
        assert!(!json.contains("new-pass"));
        assert!(!json.contains("old-pass"));
    }

    #[test]
    fn the_status_json_keeps_the_failed_attempt_after_the_link_returns() {
        let mut board =
            Board::with_networks(vec![record("Home", "pass", Security::Wpa2Personal, 1)]);
        board.start("Away", "typo");
        board.advance(CONNECT_WAIT);
        board.link_up();
        board.advance(Duration::from_millis(1));
        let json = management_status_json(board.status(), Hotspot::Down);
        assert!(json.contains(r#""last":{"ssid":"Away","outcome":"timed-out"}"#));
        assert!(json.contains(r#""link":"online""#));
    }

    #[test]
    fn the_status_json_quotes_a_network_name_with_a_quote_in_it() {
        let mut board = Board::new();
        board.start("Ca\"fe", "pass");
        let json = management_status_json(board.status(), Hotspot::Down);
        assert!(json.contains(r#""ssid":"Ca\"fe""#));
    }

    #[test]
    fn the_hotspot_address_is_reported_while_it_is_up() {
        let mut board = Board::new();
        board.start("Home", "pass");
        let hotspot = Hotspot::Up(Ipv4Addr::new(192, 168, 71, 1));
        let json = management_status_json(board.status(), hotspot);
        assert!(json.contains(r#""hotspot":"192.168.71.1""#));
        assert!(json.contains(r#""portal":"192.168.71.1""#));
    }

    // ---- 已保存网络：身份、容量、自动加入、顺序与迁移 ----

    fn succeed(board: &mut Board, ssid: &str, password: &str) {
        board.start(ssid, password);
        board.link_up();
        board.advance(Duration::from_millis(1));
    }

    #[test]
    fn successful_connections_accumulate_new_records() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "home-pass");
        board.address = None;
        succeed(&mut board, "Cafe", "");
        assert_eq!(board.networks().len(), 2);
        assert_eq!(
            board.ids(),
            vec![
                NetworkId::new("Cafe", Security::Open),
                NetworkId::new("Home", Security::Wpa2Personal),
            ]
        );
    }

    // 同身份再次成功更新原记录，不额外占位；旧密码只在新密码验证成功后替换。
    #[test]
    fn the_same_identity_updates_one_record_only_after_success() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "old-pass");
        board.address = None;
        board.start("Home", "wrong-pass");
        board.advance(CONNECT_WAIT);
        assert_eq!(board.networks().len(), 1);
        assert_eq!(board.networks()[0].credentials().password, "old-pass");
        board.start("Home", "new-pass");
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert_eq!(board.networks().len(), 1);
        assert_eq!(board.networks()[0].credentials().password, "new-pass");
    }

    // 更新密码失败时记录里的旧密码不动。
    #[test]
    fn a_failed_password_update_keeps_the_old_credential() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "old-pass");
        board.address = None;
        let id = NetworkId::new("Home", Security::Wpa2Personal);
        assert_eq!(board.provision.request_password(&id, "typo"), Ok(()));
        board.provision.next_request().expect("待配置的凭据");
        board.waiting = true;
        board.advance(CONNECT_WAIT);
        assert_eq!(board.networks()[0].credentials().password, "old-pass");
    }

    // 身份只按名称和安全类型区分；同名不同安全类型是两条。
    #[test]
    fn the_identity_is_the_name_and_security_not_the_access_point() {
        let mut board = Board::new();
        board
            .provision
            .request(Credentials::with_security(
                "Home",
                "pass",
                Security::Wpa2Personal,
                false,
            ))
            .expect("个人网络");
        board.provision.next_request().expect("待配置的凭据");
        board.waiting = true;
        board.link_up();
        board.advance(Duration::from_millis(1));
        board.address = None;
        board
            .provision
            .request(Credentials::with_security(
                "Home",
                "pass",
                Security::Open,
                false,
            ))
            .expect("开放网络");
        board.provision.next_request().expect("待配置的凭据");
        board.waiting = true;
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert_eq!(board.networks().len(), 2);
        assert_eq!(
            board.ids(),
            vec![
                NetworkId::new("Home", Security::Open),
                NetworkId::new("Home", Security::Wpa2Personal),
            ]
        );
    }

    // 10 条上限：满额新增直接拒绝，不自动淘汰；已有身份更新不占名额。
    #[test]
    fn the_saved_list_is_capped_at_ten_without_eviction() {
        let records: Vec<SavedNetwork> = (0..MAX_SAVED_NETWORKS)
            .map(|index| {
                record(
                    &format!("Network-{index}"),
                    "pass",
                    Security::Wpa2Personal,
                    index as u64 + 1,
                )
            })
            .collect();
        let mut board = Board::with_networks(records);
        assert_eq!(
            board.provision.request(Credentials::new("OneMore", "pass")),
            Err(RequestError::Full)
        );
        // 已有身份还能更新，不占新名额。
        assert_eq!(
            board
                .provision
                .request(Credentials::new("Network-3", "new-pass")),
            Ok(())
        );
        assert_eq!(board.provision.next_request().is_some(), true);
        board.waiting = true;
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert_eq!(board.networks().len(), MAX_SAVED_NETWORKS);
        // 忘记一条之后空出的名额可以再用。
        let id = NetworkId::new("Network-0", Security::Wpa2Personal);
        board.provision.forget(&id).expect("非当前网络");
        assert_eq!(
            board.provision.request(Credentials::new("OneMore", "pass")),
            Ok(())
        );
    }

    // 最近成功连接优先：后连上的排前面，自动加入候选按同一顺序。
    #[test]
    fn the_most_recent_success_comes_first_and_drives_autojoin() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        board.address = None;
        succeed(&mut board, "Cafe", "");
        assert_eq!(board.networks()[0].ssid(), "Cafe");
        assert_eq!(
            board
                .provision
                .autojoin_candidates()
                .map(SavedNetwork::ssid)
                .collect::<Vec<_>>(),
            vec!["Cafe", "Home"]
        );
        assert_eq!(
            board
                .provision
                .startup_credentials()
                .map(|saved| saved.ssid),
            Some("Cafe".to_string())
        );
    }

    // 自动加入默认开启；关闭后仍可手动连接，且当前链路不因此断开。
    #[test]
    fn autojoin_defaults_on_and_can_be_turned_off_without_dropping_the_link() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        assert!(board.networks()[0].autojoin());
        assert_eq!(board.status().link, Link::Online);
        let id = NetworkId::new("Home", Security::Wpa2Personal);
        board
            .provision
            .set_autojoin(&id, false)
            .expect("关闭自动加入");
        assert!(!board.networks()[0].autojoin());
        // 关掉自动加入不会立即断开当前连接。
        assert_eq!(board.status().link, Link::Online);
        assert_eq!(board.provision.autojoin_candidates().count(), 0);
        // 仍可手动连接。
        assert_eq!(board.provision.request_saved(&id), Ok(()));
        assert_eq!(
            board.provision.next_request().map(|saved| saved.ssid),
            Some("Home".to_string())
        );
    }

    #[test]
    fn autojoin_settings_survive_a_reload() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        let id = NetworkId::new("Home", Security::Wpa2Personal);
        board
            .provision
            .set_autojoin(&id, false)
            .expect("关闭自动加入");
        let store = board.provision.store_mut().clone();
        let reloaded = Provision::new(store);
        assert!(!reloaded.saved_networks()[0].autojoin());
        assert_eq!(reloaded.autojoin_candidates().count(), 0);
    }

    #[test]
    fn a_failed_autojoin_write_keeps_the_previous_setting() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        board.provision.store_mut().refuses = true;
        let id = NetworkId::new("Home", Security::Wpa2Personal);
        assert_eq!(
            board.provision.set_autojoin(&id, false),
            Err(SavedError::Store)
        );
        assert!(board.networks()[0].autojoin());
    }

    // 忘记非当前网络只删记录，当前链路不变；重复忘记同一身份报 missing。
    // 忘记当前网络同样成功，并请求固件立即断开。
    #[test]
    fn forgetting_a_non_current_network_removes_only_that_record() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        board.address = None;
        succeed(&mut board, "Cafe", "");
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        let cafe = NetworkId::new("Cafe", Security::Open);
        board.provision.forget(&home).expect("非当前网络");
        assert_eq!(board.ids(), vec![cafe.clone()]);
        assert_eq!(board.provision.current_id(), Some(cafe.clone()));
        assert_eq!(board.status().link, Link::Online);
        assert_eq!(
            board.provision.take_forgotten(),
            vec![ForgottenNetwork {
                id: home.clone(),
                current: false,
            }]
        );
        assert_eq!(board.provision.forget(&home), Err(ForgetError::Missing));
        // 当前网络也能忘记：记录删掉，链路立刻不再指向它，交给固件断开。
        board.provision.forget(&cafe).expect("当前网络也能忘记");
        assert!(board.ids().is_empty());
        assert_eq!(board.provision.current_id(), None);
        assert_eq!(board.status().link, Link::Offline);
        assert_eq!(
            board.provision.take_forgotten(),
            vec![ForgottenNetwork {
                id: cafe,
                current: true,
            }]
        );
        assert!(board.provision.take_forgotten().is_empty());
    }

    #[test]
    fn a_failed_forget_keeps_the_record() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        board.address = None;
        succeed(&mut board, "Cafe", "");
        board.provision.store_mut().refuses = true;
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        assert_eq!(board.provision.forget(&home), Err(ForgetError::Store));
        assert_eq!(board.networks().len(), 2);
    }

    #[test]
    fn clicking_a_missing_saved_network_is_refused() {
        let mut board = Board::new();
        assert_eq!(
            board
                .provision
                .request_saved(&NetworkId::new("Gone", Security::Wpa2Personal)),
            Err(RequestError::Missing)
        );
    }

    // 列表、详情和状态都不回传密码。
    #[test]
    fn the_saved_json_lists_metadata_and_never_the_password() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "home-pass");
        let json = board.provision.saved_json();
        assert_eq!(
            json,
            r#"{"networks":[{"ssid":"Home","security":"wpa2","hidden":false,"autojoin":true,"lastSuccess":1,"current":true}],"max":10,"full":false}"#
        );
        assert!(!json.contains("home-pass"));
        let id = NetworkId::new("Home", Security::Wpa2Personal);
        let detail = board.provision.saved_detail_json(&id).expect("详情");
        assert_eq!(
            detail,
            r#"{"ssid":"Home","security":"wpa2","hidden":false,"autojoin":true,"lastSuccess":1,"current":true}"#
        );
        assert!(!detail.contains("home-pass"));
        assert!(board.provision.saved_detail_json(&id).is_some());
        assert_eq!(
            board
                .provision
                .saved_detail_json(&NetworkId::new("Gone", Security::Open)),
            None
        );
    }

    // 旧版只有一组凭据：先照常接入；成功之后以默认自动加入纳入列表，
    // 并且不再重复迁移。
    #[test]
    fn a_legacy_credential_is_migrated_once_after_a_successful_connection() {
        let mut board = Board::with_legacy("Home", "old-pass");
        let startup = board.provision.startup_credentials().expect("旧凭据");
        assert_eq!(startup, Credentials::new("Home", "old-pass"));
        assert!(board.networks().is_empty());
        assert!(board.provision.note_connected(&startup));
        assert_eq!(board.networks().len(), 1);
        assert!(board.networks()[0].autojoin());
        assert!(board.provision.store_mut().legacy.is_none());
        // 重复迁移不会多出一条。
        assert!(board.provision.note_connected(&startup));
        assert_eq!(board.networks().len(), 1);
    }

    // 迁移失败不丢原配置：旧凭据仍留在存放里，下次启动还能接入。
    #[test]
    fn a_failed_migration_keeps_the_legacy_credential() {
        let mut board = Board::with_legacy("Home", "old-pass");
        board.provision.store_mut().refuses = true;
        let startup = board.provision.startup_credentials().expect("旧凭据");
        assert!(!board.provision.note_connected(&startup));
        assert!(board.status().save_failed);
        assert_eq!(
            board.provision.store_mut().legacy,
            Some(Credentials::new("Home", "old-pass"))
        );
        assert_eq!(
            board.provision.startup_credentials(),
            Some(Credentials::new("Home", "old-pass"))
        );
    }

    // 旧版按密码推断成 wpa2；实际协商出 WPA/WPA2 混合时迁移记录用实际类型，
    // 免得下次扫描到的 `wpa-wpa2` 又被当成另一条。
    #[test]
    fn migration_reconciles_the_legacy_security_with_the_negotiated_type() {
        let mut board = Board::with_legacy("Home", "old-pass");
        let startup = board.provision.startup_credentials().expect("旧凭据");
        board
            .provision
            .note_negotiated_security(Some(Security::WpaWpa2Personal));
        assert!(board.provision.note_connected(&startup));
        assert_eq!(
            board.ids(),
            vec![NetworkId::new("Home", Security::WpaWpa2Personal)]
        );
        assert_eq!(board.status().security, Some(Security::WpaWpa2Personal));
    }

    #[test]
    fn the_negotiated_security_only_overrides_a_legacy_identity() {
        let mut board = Board::new();
        board
            .provision
            .note_negotiated_security(Some(Security::WpaWpa2Personal));
        succeed(&mut board, "Home", "pass");
        // 普通连接的身份仍按请求里的安全类型。
        assert_eq!(
            board.ids(),
            vec![NetworkId::new("Home", Security::Wpa2Personal)]
        );
    }

    // 已保存列表跨重启保留：记录、自动加入和最近成功顺序都读回来。
    #[test]
    fn saved_records_reload_in_recent_success_order() {
        let records = vec![
            record("Home", "home-pass", Security::Wpa2Personal, 2),
            record("Cafe", "", Security::Open, 7),
            record("Office", "work", Security::Wpa3Personal, 4),
        ];
        let board = Board::with_networks(records);
        assert_eq!(
            board
                .networks()
                .iter()
                .map(SavedNetwork::ssid)
                .collect::<Vec<_>>(),
            vec!["Cafe", "Office", "Home"]
        );
        assert_eq!(board.provision.saved_revision(), 0);
    }

    #[test]
    fn a_record_that_cannot_be_written_does_not_replace_the_previous_list() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        let before = board.networks().to_vec();
        board.provision.store_mut().refuses = true;
        board.address = None;
        succeed(&mut board, "Cafe", "");
        assert_eq!(board.networks(), before.as_slice());
        assert!(board.status().save_failed);
    }

    // 读不出存放时不能当成空列表：新记录不许盖掉读不回来的旧列表。
    #[test]
    fn an_unreadable_store_refuses_writes_until_recovered() {
        struct BrokenStore;

        impl CredentialStore for BrokenStore {
            fn load(&self) -> Result<StoredCredentials, String> {
                Err("nvs read".to_string())
            }

            fn save(&mut self, _networks: &[SavedNetwork]) -> Result<(), String> {
                panic!("读不出来时不该写入");
            }

            fn clear_legacy(&mut self) -> Result<(), String> {
                panic!("读不出来时不该清理旧键");
            }
        }

        let mut provision = Provision::new(BrokenStore);
        assert_eq!(provision.request(Credentials::new("Home", "pass")), Ok(()));
        provision.next_request().expect("交给驱动的凭据");
        provision.tick(Some(Ipv4Addr::new(192, 168, 10, 58)), true, Duration::ZERO);
        assert!(provision.status().save_failed);
        assert!(provision.saved_networks().is_empty());
        assert_eq!(
            provision.set_autojoin(&NetworkId::new("Home", Security::Wpa2Personal), false),
            Err(SavedError::Store)
        );
    }

    // 自动选择每换一个候选，当前链路就指向真正在试的网络；失败后不留在
    // 正在连接上，最近一次手动尝试的结果也不被抹掉。
    #[test]
    fn an_auto_attempt_reports_the_candidate_it_is_trying_and_clears_on_failure() {
        let mut board = Board::with_networks(vec![
            record("Home", "pass", Security::Wpa2Personal, 1),
            record("Cafe", "pass", Security::Wpa2Personal, 2),
        ]);
        let home = Credentials::with_security("Home", "pass", Security::Wpa2Personal, false);
        let cafe = Credentials::with_security("Cafe", "pass", Security::Wpa2Personal, false);
        board.provision.begin_auto_attempt(&home);
        assert_eq!(board.status().link, Link::Connecting);
        assert_eq!(board.status().ssid.as_deref(), Some("Home"));
        assert_eq!(board.status().security, Some(Security::Wpa2Personal));
        assert_eq!(
            board.provision.current_id(),
            Some(NetworkId::new("Home", Security::Wpa2Personal))
        );
        // 同一个候选超时：链路不再指向它，也没有假的「最近手动尝试」。
        board.provision.auto_failed();
        assert_eq!(board.status().link, Link::Offline);
        assert_eq!(board.status().ssid, None);
        assert_eq!(board.provision.current_id(), None);
        assert_eq!(board.provision.last_attempt(), None);
        // 下一个候选立刻成为当前在试的网络。
        board.provision.begin_auto_attempt(&cafe);
        assert_eq!(board.status().ssid.as_deref(), Some("Cafe"));
        // 手动请求的序号只由手动请求推进。
        assert_eq!(board.status().attempt_id, 0);
    }

    // 旧版凭据按密码推断成 wpa2，接入点报 wpa-wpa2：驱动协商出的类型校正
    // 身份，只存一条记录，旧键可靠清除。
    #[test]
    fn a_legacy_wpa2_identity_is_corrected_to_the_negotiated_mixed_type() {
        let mut board = Board::with_legacy("Home", "old-pass");
        board
            .provision
            .note_negotiated_security(Some(Security::WpaWpa2Personal));
        let startup = board.provision.startup_credentials().expect("旧凭据");
        assert!(board.provision.note_connected(&startup));
        assert_eq!(
            board.ids(),
            vec![NetworkId::new("Home", Security::WpaWpa2Personal)]
        );
        assert!(board.provision.legacy_credentials().is_none());
    }

    // 迁移用协商类型校正过身份、清理旧键又失败时，旧凭据不能重新参与
    // 自动选择：下次启动按名称和密码认定它已经迁移。
    #[test]
    fn a_corrected_legacy_identity_is_not_resurrected_after_a_failed_cleanup() {
        let mut board = Board::with_legacy("Home", "old-pass");
        let startup = board.provision.startup_credentials().expect("旧凭据");
        board
            .provision
            .note_negotiated_security(Some(Security::WpaWpa2Personal));
        board.provision.store_mut().refuses_cleanup = true;
        assert!(board.provision.note_connected(&startup));
        assert_eq!(
            board.provision.store_mut().legacy,
            Some(Credentials::new("Home", "old-pass"))
        );
        let id = NetworkId::new("Home", Security::WpaWpa2Personal);
        board
            .provision
            .set_autojoin(&id, false)
            .expect("关闭自动加入");
        // 重启：读回混合模式的记录和没删掉的旧键。
        let store = board.provision.store_mut().clone();
        let reloaded = Provision::new(store);
        assert_eq!(reloaded.saved_networks().len(), 1);
        assert_eq!(reloaded.autojoin_candidates().count(), 0);
        assert_eq!(reloaded.legacy_credentials(), None);
        assert_eq!(reloaded.startup_credentials(), None);
    }

    // 旧凭据被同名记录以新密码取代后也算过时：即使清理旧键失败，重启后
    // 关闭了自动加入的记录也不能让旧密码重新参与接入。
    #[test]
    fn a_new_password_supersedes_the_legacy_credential_across_a_reload() {
        let mut board = Board::with_legacy("Home", "old-pass");
        let startup = board.provision.startup_credentials().expect("旧凭据");
        assert!(board.provision.note_connected(&startup));
        board.provision.store_mut().refuses_cleanup = true;
        board.address = None;
        let id = NetworkId::new("Home", Security::Wpa2Personal);
        assert_eq!(board.provision.request_password(&id, "new-pass"), Ok(()));
        board.provision.next_request().expect("待配置的凭据");
        board.waiting = true;
        board.link_up();
        board.advance(Duration::from_millis(1));
        assert_eq!(board.networks()[0].credentials().password, "new-pass");
        // 旧键没删掉：读回时同名记录压掉它。
        board
            .provision
            .set_autojoin(&id, false)
            .expect("关闭自动加入");
        let store = board.provision.store_mut().clone();
        let reloaded = Provision::new(store);
        assert_eq!(reloaded.saved_networks().len(), 1);
        assert_eq!(reloaded.legacy_credentials(), None);
        assert_eq!(reloaded.startup_credentials(), None);
    }

    // 迁移后清理旧键失败：同名记录被忘记时仍要把旧键退掉，否则重启后
    // 旧凭据会把刚忘记的网络带回来。
    #[test]
    fn forgetting_a_migrated_record_retires_the_stale_legacy_keys() {
        let mut board = Board::with_legacy("Home", "old-pass");
        let startup = board.provision.startup_credentials().expect("旧凭据");
        board.provision.store_mut().refuses_cleanup = true;
        assert!(board.provision.note_connected(&startup));
        assert_eq!(
            board.provision.store_mut().legacy,
            Some(Credentials::new("Home", "old-pass")),
            "清理失败时键仍在"
        );
        // 连到别处，Home 不再是当前网络。
        board.provision.store_mut().refuses_cleanup = false;
        board.address = None;
        succeed(&mut board, "Cafe", "");
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        board.provision.forget(&home).expect("非当前网络");
        assert_eq!(board.provision.store_mut().legacy, None);
        let store = board.provision.store_mut().clone();
        let reloaded = Provision::new(store);
        assert_eq!(
            reloaded.saved_ids().collect::<Vec<_>>(),
            vec![NetworkId::new("Cafe", Security::Open)]
        );
        assert_eq!(reloaded.legacy_credentials(), None);
    }

    // 清理旧键失败时忘记不宣告成功：记录留着，下次还能再试。
    #[test]
    fn a_failed_legacy_cleanup_keeps_the_record_on_forget() {
        let mut board = Board::with_legacy("Home", "old-pass");
        let startup = board.provision.startup_credentials().expect("旧凭据");
        board.provision.store_mut().refuses_cleanup = true;
        assert!(board.provision.note_connected(&startup));
        board.address = None;
        succeed(&mut board, "Cafe", "");
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        assert_eq!(board.provision.forget(&home), Err(ForgetError::Store));
        assert!(board.networks().iter().any(|network| network.id() == home));
    }

    // 接受 B 的请求但还没下发给驱动时，A 仍是当前网络：排队中的目标不算
    // 当前链路。忘记 A 会删记录并请求断开；B 的排队请求仍照常下发。
    #[test]
    fn a_queued_target_does_not_replace_the_active_network() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        assert_eq!(board.provision.current_id().as_ref(), Some(&home));
        // 只排队，不取走：驱动还没开始重配。
        assert_eq!(
            board.provision.request(Credentials::new("Away", "pass")),
            Ok(())
        );
        assert_eq!(board.provision.current_id().as_ref(), Some(&home));
        board.provision.forget(&home).expect("当前网络也能忘记");
        assert_eq!(board.provision.current_id(), None);
        // 交给驱动之后才轮到 Away。
        board.provision.next_request().expect("待配置的凭据");
        assert_eq!(
            board.provision.current_id(),
            Some(NetworkId::new("Away", Security::Wpa2Personal))
        );
    }

    #[test]
    fn the_host_and_port_boxes_become_one_address() {
        assert_eq!(
            server_address("192.168.1.10", "9000").as_deref(),
            Some("192.168.1.10:9000")
        );
    }

    #[test]
    fn a_blank_port_box_keeps_the_default_port() {
        assert_eq!(
            server_address("192.168.1.10", "  ").as_deref(),
            Some("192.168.1.10:8080")
        );
    }

    #[test]
    fn a_blank_host_box_is_not_an_address() {
        assert_eq!(server_address("", "8080"), None);
        assert_eq!(server_address("   ", "8080"), None);
    }

    /// 端口框的默认值要和服务端实际监听的端一致，所以就去看那一条。
    #[test]
    fn the_default_port_is_the_one_the_server_binds() {
        let config = include_str!("../../server/src/config.rs");
        let bind_addr = config
            .lines()
            .find(|line| line.contains("DEFAULT_BIND_ADDR: &str"))
            .and_then(|line| line.split('"').nth(1))
            .expect("server/src/config.rs 里找不到 DEFAULT_BIND_ADDR");
        assert_eq!(bind_addr.rsplit(':').next(), Some(DEFAULT_PORT));
    }

    #[test]
    fn the_joined_address_round_trips_through_the_session_url() {
        let address = server_address("192.168.1.10", "8080").unwrap();
        assert_eq!(
            protocol::session_url(&address).as_deref(),
            Some("ws://192.168.1.10:8080")
        );
    }

    fn query(labels: &[&str], qtype: u16) -> Vec<u8> {
        let mut packet = vec![
            0x12, 0x34, 0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        for label in labels {
            packet.push(label.len() as u8);
            packet.extend(label.as_bytes());
        }
        packet.push(0);
        packet.extend(qtype.to_be_bytes());
        packet.extend(1u16.to_be_bytes());
        packet
    }

    #[test]
    fn dns_a_record_uses_the_measured_hotspot_address() {
        let query = query(&["ursa", "local"], 1);
        let mut out = [0u8; 512];
        let len = dns_reply(&query, &mut out, Ipv4Addr::new(192, 168, 71, 1)).unwrap();
        assert_eq!(u16::from_be_bytes([out[6], out[7]]), 1);
        assert_eq!(&out[len - 4..len], &[192, 168, 71, 1]);
        assert!(!out[..len].windows(4).any(|bytes| bytes == [192, 168, 4, 1]));
    }

    #[test]
    fn dns_a_record_follows_the_address_it_is_given() {
        let query = query(&["x"], 1);
        let mut out = [0u8; 512];
        let len = dns_reply(&query, &mut out, Ipv4Addr::new(10, 1, 2, 3)).unwrap();
        assert_eq!(&out[len - 4..len], &[10, 1, 2, 3]);
    }

    #[test]
    fn dns_aaaa_has_no_answer() {
        let query = query(&["ursa", "local"], 28);
        let mut out = [0u8; 512];
        let len = dns_reply(&query, &mut out, Ipv4Addr::new(192, 168, 71, 1)).unwrap();
        assert_eq!(u16::from_be_bytes([out[6], out[7]]), 0);
        assert_eq!(len, query.len());
        assert!(!out[..len]
            .windows(4)
            .any(|bytes| bytes == [192, 168, 71, 1]));
    }

    #[test]
    fn redirect_and_caption_use_the_hotspot_address() {
        let portal = Ipv4Addr::new(192, 168, 71, 1);
        assert_eq!(redirect_location(portal), "http://192.168.71.1/");
        assert_eq!(portal_caption(portal), "打开 192.168.71.1");
    }

    #[test]
    fn signal_stays_connecting_until_the_station_has_an_ip() {
        let phase = link_phase(false, Duration::from_secs(1));
        assert_eq!(phase, LinkPhase::Connecting);
        assert!(!reads_signal(phase));
        assert_eq!(signal_line(phase, Some(-40)), "连接中");
        assert_eq!(name_line(phase, "Home"), "Home");
        assert_eq!(
            link_phase(false, Duration::from_secs(29)),
            LinkPhase::Connecting
        );
    }

    #[test]
    fn a_station_address_must_be_routable() {
        assert!(usable_station_address(Ipv4Addr::new(192, 168, 1, 5)));
        assert!(!usable_station_address(Ipv4Addr::UNSPECIFIED));
        assert!(!usable_station_address(Ipv4Addr::new(169, 254, 3, 4)));
    }

    // 板屏那行「打开 <地址>」跟着「现在该打开的接口」走：站点在线就是板子拿到的
    // 地址，否则热点开着时是热点地址；两种都在时站点地址优先。
    #[test]
    fn the_hotspot_address_is_opened_while_the_hotspot_is_the_only_one() {
        let ap = Ipv4Addr::new(192, 168, 71, 1);
        assert_eq!(openable_address(Hotspot::Up(ap), None), Some(ap));
    }

    #[test]
    fn the_station_address_is_opened_while_the_station_is_online() {
        let sta = Ipv4Addr::new(192, 168, 1, 10);
        assert_eq!(openable_address(Hotspot::Down, Some(sta)), Some(sta));
    }

    #[test]
    fn the_station_address_wins_when_both_are_there() {
        let ap = Ipv4Addr::new(192, 168, 71, 1);
        let sta = Ipv4Addr::new(192, 168, 1, 10);
        assert_eq!(openable_address(Hotspot::Up(ap), Some(sta)), Some(sta));
    }

    // 审查指出的场景：热点已经关掉，热点网卡上还读得到它留下的旧地址。
    // 那个地址不算热点地址：接口不在了，敲进浏览器打不开。
    #[test]
    fn a_hotspot_that_is_no_longer_up_has_nothing_to_open() {
        let stale_ap = Ipv4Addr::new(192, 168, 71, 1);
        assert_eq!(hotspot_state(false, Some(stale_ap)), Hotspot::Down);
        // 站点也还没有地址：没有可打开的。
        let hotspot = hotspot_state(false, Some(stale_ap));
        assert_eq!(openable_address(hotspot, None), None);
        assert_eq!(portal_line(hotspot, None), PORTAL_PLACEHOLDER);
    }

    #[test]
    fn the_hotspot_address_only_counts_while_the_hotspot_is_up() {
        let ap = Ipv4Addr::new(192, 168, 71, 1);
        assert_eq!(hotspot_state(true, Some(ap)), Hotspot::Up(ap));
        // 模式是 AP 但地址还没出来：没什么可打开的，等下一轮。
        assert_eq!(hotspot_state(true, None), Hotspot::Down);
    }

    #[test]
    fn there_is_nothing_to_open_without_an_address() {
        assert_eq!(openable_address(Hotspot::Down, None), None);
    }

    #[test]
    fn the_caption_follows_the_address_that_would_be_opened() {
        let ap = Ipv4Addr::new(192, 168, 71, 1);
        let sta = Ipv4Addr::new(10, 0, 0, 7);
        assert_eq!(portal_line(Hotspot::Up(ap), Some(sta)), "打开 10.0.0.7");
        assert_eq!(portal_line(Hotspot::Up(ap), None), "打开 192.168.71.1");
    }

    // 站点掉地址、热点也没开：那行不能停在旧地址上，要回到占位。
    #[test]
    fn the_line_goes_back_to_the_placeholder_when_the_address_is_gone() {
        assert_eq!(portal_line(Hotspot::Down, None), PORTAL_PLACEHOLDER);
    }

    // ---- 07 忘记当前网络：删除、断开、恢复与旧凭据 ----

    fn recovery_input<'a>(
        board: &'a Board,
        visible: &'a [VisibleNetwork],
        current: Option<&'a NetworkId>,
    ) -> RecoveryInput<'a> {
        RecoveryInput {
            online: false,
            manual: false,
            visible,
            networks: board.provision.saved_networks(),
            legacy: board.provision.legacy_credentials(),
            current,
            ap_up: false,
        }
    }

    // 确认忘记当前网络后：记录和凭据都删掉，固件拿到一次断开请求；之后的
    // 恢复轮次只试剩下的允许自动加入记录，绝不把删掉的凭据再交出去。
    #[test]
    fn forgetting_the_current_network_never_offers_its_credentials_again() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "home-pass");
        board.address = None;
        succeed(&mut board, "Cafe", "cafe-pass");
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        let cafe = NetworkId::new("Cafe", Security::Wpa2Personal);
        board.provision.forget(&cafe).expect("当前网络也能忘记");
        assert_eq!(
            board.provision.take_forgotten(),
            vec![ForgottenNetwork {
                id: cafe.clone(),
                current: true,
            }]
        );
        assert_eq!(board.provision.current_id(), None);
        assert_eq!(board.status().link, Link::Offline);
        // 删除之后页面不能再停在旧链路上：当前网络、地址和凭据一起消失。
        assert_eq!(board.status().ssid, None);
        assert_eq!(board.status().address, None);
        assert_eq!(board.provision.store_mut().networks.len(), 1);
        // 恢复流程拿到删除通知：当前网络和还没用上的凭据都丢掉。
        let mut recovery = Recovery::new();
        recovery.forget(&cafe, true);
        let visible = [VisibleNetwork {
            ssid: "Home".to_string(),
            security: Security::Wpa2Personal,
            signal: -50,
        }];
        let input = recovery_input(&board, &visible, None);
        assert_eq!(recovery.advance(Duration::ZERO, &input), Action::Scan);
        recovery.scanned();
        assert_eq!(
            recovery.advance(Duration::ZERO, &input),
            Action::Connect(Credentials::new("Home", "home-pass"))
        );
        // Home 也失败：没有别的候选，热点照常开启。
        assert_eq!(recovery.advance(CONNECT_WAIT, &input), Action::Hotspot);
        assert!(recovery.wants_hotspot());
        // 重启后读回列表：删掉的网络不在，也不会从旧版键回来。
        let store = board.provision.store_mut().clone();
        let reloaded = Provision::new(store);
        assert_eq!(
            reloaded.saved_ids().collect::<Vec<_>>(),
            vec![NetworkId::new("Home", Security::Wpa2Personal)]
        );
        assert_eq!(
            reloaded.startup_credentials().map(|saved| saved.ssid),
            Some("Home".to_string())
        );
    }

    // 取消忘记不改变记录或连接：什么都不调用就是原样，这里断言取消前后一致，
    // 并确认成功路径之外不会留下待断开的通知。
    #[test]
    fn forgetting_nothing_leaves_the_record_and_link_untouched() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        assert_eq!(board.provision.current_id(), Some(home.clone()));
        assert_eq!(board.status().link, Link::Online);
        assert!(board.provision.take_forgotten().is_empty());
        // 用户取消：没有调用 forget，记录、当前标记和链路都不变。
        assert_eq!(board.networks().len(), 1);
        assert_eq!(board.provision.current_id(), Some(home));
        assert_eq!(board.status().link, Link::Online);
    }

    // 忘记非当前网络不碰链路，也不请求断开。
    #[test]
    fn forgetting_another_network_keeps_the_link_up() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        board.address = None;
        succeed(&mut board, "Cafe", "");
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        board.provision.forget(&home).expect("非当前网络");
        assert_eq!(board.status().link, Link::Online);
        assert_eq!(
            board.provision.current_id(),
            Some(NetworkId::new("Cafe", Security::Open))
        );
        assert_eq!(
            board.provision.take_forgotten(),
            vec![ForgottenNetwork {
                id: home,
                current: false,
            }]
        );
    }

    // 删除写不进存放：记录和链路都保留，也不请求断开。
    #[test]
    fn a_failed_current_forget_keeps_the_link() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        board.provision.store_mut().refuses = true;
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        assert_eq!(board.provision.forget(&home), Err(ForgetError::Store));
        assert_eq!(board.networks().len(), 1);
        assert_eq!(board.provision.current_id(), Some(home));
        assert_eq!(board.status().link, Link::Online);
        assert!(board.provision.take_forgotten().is_empty());
    }

    // 同名的旧版键要先退掉：忘记当前网络之后重启，旧凭据不能把网络带回来。
    #[test]
    fn forgetting_the_current_network_retires_the_legacy_keys() {
        let mut board = Board::with_legacy("Home", "old-pass");
        let startup = board.provision.startup_credentials().expect("旧凭据");
        assert!(board.provision.note_connected(&startup));
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        board.provision.forget(&home).expect("当前网络也能忘记");
        assert_eq!(board.provision.store_mut().legacy, None);
        let store = board.provision.store_mut().clone();
        let reloaded = Provision::new(store);
        assert!(reloaded.saved_networks().is_empty());
        assert_eq!(reloaded.startup_credentials(), None);
    }

    // 目标正是被忘记网络的排队请求一并取消：它不会在删除之后又把记录写回来。
    #[test]
    fn forgetting_a_queued_target_cancels_that_request() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        board.address = None;
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        assert_eq!(board.provision.request_saved(&home), Ok(()));
        assert!(board.provision.connecting());
        board.provision.forget(&home).expect("忘记排队中的目标");
        assert!(!board.provision.connecting());
        assert_eq!(board.provision.next_request(), None);
        assert!(board.provision.last_attempt().is_none());
        assert!(board.networks().is_empty());
        assert_eq!(board.status().ssid, None);
        assert_eq!(board.status().link, Link::Offline);
    }

    // 当前网络 A 在线时排一个 B 的请求，还没下发就忘记 B：取消之后状态要
    // 还原成 A，而不是停在这条已经删掉的网络上。
    #[test]
    fn cancelling_a_queued_target_restores_the_current_network_in_status() {
        let mut board = Board::with_networks(vec![
            record("Cafe", "cafe-pass", Security::Wpa2Personal, 9),
            record("Home", "home-pass", Security::Wpa2Personal, 4),
        ]);
        board
            .provision
            .note_connected(&Credentials::new("Home", "home-pass"));
        board.address = Some(Ipv4Addr::new(192, 168, 10, 58));
        board.advance(Duration::from_millis(1));
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        let cafe = NetworkId::new("Cafe", Security::Wpa2Personal);
        // 排队一个 Cafe 的请求，还没交给驱动：当前仍是 Home。
        board.provision.request_saved(&cafe).expect("已保存网络");
        assert_eq!(board.provision.current_id(), Some(home.clone()));
        assert_eq!(board.status().ssid.as_deref(), Some("Cafe"));
        // 忘记 Cafe：取消这次排队，显示要回到仍在用的 Home。
        board.provision.forget(&cafe).expect("排队中的目标");
        assert_eq!(board.status().ssid.as_deref(), Some("Home"));
        assert_eq!(board.status().security, Some(Security::Wpa2Personal));
        assert_eq!(board.status().saved_ssid.as_deref(), Some("Home"));
        assert_eq!(board.provision.current_id(), Some(home));
        // 下一次 tick 按地址报在线，仍是 Home。
        board.advance(Duration::from_millis(1));
        assert_eq!(board.status().link, Link::Online);
        assert_eq!(board.status().ssid.as_deref(), Some("Home"));
    }

    // 已保存记录都关闭自动加入时开机没有当前网络（`current_id` 为 `None`）。
    // 这时排一个手动请求再忘记它：删除后页面不能停在已经删掉的网络上。
    #[test]
    fn forgetting_the_only_queued_target_clears_its_status() {
        let mut board = Board::with_networks(vec![SavedNetwork::new(
            &Credentials::new("Home", "pass"),
            false,
            1,
        )]);
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        assert_eq!(board.provision.current_id(), None);
        board.provision.request_saved(&home).expect("已保存网络");
        assert_eq!(board.status().ssid.as_deref(), Some("Home"));
        board.provision.forget(&home).expect("忘记排队中的目标");
        assert_eq!(board.status().ssid, None);
        assert_eq!(board.status().link, Link::Offline);
        assert_eq!(board.status().saved_ssid, None);
        assert!(!board.provision.connecting());
    }

    // 忘记的正是已经交给驱动、还在等地址的那条网络：删除之后这次尝试不能
    // 继续挂着（固件清完站点配置后等待会归零，`connecting()` 若还是真，恢复
    // 流程就永远被手动闸门挡住），地址回来也不能把它再写回列表。
    #[test]
    fn forgetting_an_applied_attempt_settles_it() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        board.address = None;
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        board.provision.request_saved(&home).expect("已保存网络");
        board.provision.next_request().expect("待配置的凭据");
        assert!(board.provision.connecting());
        board.provision.forget(&home).expect("当前网络也能忘记");
        assert!(!board.provision.connecting());
        assert_eq!(board.provision.current_id(), None);
        // 固件清配置后不再有等待：下一拍不能结算成成功，也不能把记录写回来。
        board.advance(Duration::from_millis(1));
        assert!(board.networks().is_empty());
        assert_eq!(board.status().link, Link::Offline);
        assert!(board.provision.next_request().is_none());
    }

    // 当前链路还没连上新的密码、写盘又失败时，忘记它要把「保存失败」一起
    // 收掉：没有当前网络，就没有没保存的凭据可报。
    #[test]
    fn forgetting_the_current_network_clears_the_save_failure() {
        let mut board =
            Board::with_networks(vec![record("Home", "old-pass", Security::Wpa2Personal, 1)]);
        board
            .provision
            .note_connected(&Credentials::new("Home", "old-pass"));
        board.link_up();
        board.advance(Duration::from_millis(1));
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        board.provision.store_mut().refuses = true;
        board
            .provision
            .request_password(&home, "new-pass")
            .expect("排队");
        board.provision.next_request().expect("待配置的凭据");
        board.waiting = true;
        board.advance(Duration::from_millis(1));
        assert!(board.status().save_failed);
        board.provision.store_mut().refuses = false;
        board.provision.forget(&home).expect("当前网络也能忘记");
        assert!(!board.status().save_failed);
        assert_eq!(board.status().address, None);
    }

    // 迁移把身份从推断出的 `wpa2` 校正成驱动协商出的类型之后，撤回目标里
    // 仍是旧的那一种。忘记这条记录要把这次撤回一起丢掉，不能按删除的凭据
    // 再连一次；按名称和密码认定是同一条网络。
    #[test]
    fn forgetting_a_corrected_identity_drops_the_restore_target() {
        let mut board = Board::with_legacy("Home", "old-pass");
        board
            .provision
            .note_negotiated_security(Some(Security::WpaWpa2Personal));
        let startup = board.provision.startup_credentials().expect("旧凭据");
        assert!(board.provision.note_connected(&startup));
        board.link_up();
        board.advance(Duration::from_millis(1));
        let home = NetworkId::new("Home", Security::WpaWpa2Personal);
        // 换网失败：撤回目标是一次成功用过的旧版凭据（`wpa2` 身份）。
        board.address = None;
        board.start("Away", "typo");
        board.advance(CONNECT_WAIT);
        board.provision.forget(&home).expect("当前网络也能忘记");
        assert_eq!(board.provision.take_restore(), None);
        assert!(board.networks().is_empty());
    }

    // 关闭当前网络的自动加入不断开链路，之后也不再是自动候选。
    #[test]
    fn turning_autojoin_off_for_the_current_network_keeps_the_link() {
        let mut board = Board::new();
        succeed(&mut board, "Home", "pass");
        let home = NetworkId::new("Home", Security::Wpa2Personal);
        board
            .provision
            .set_autojoin(&home, false)
            .expect("关闭自动加入");
        assert_eq!(board.status().link, Link::Online);
        assert_eq!(board.provision.current_id(), Some(home));
        assert!(board.provision.take_forgotten().is_empty());
        let mut recovery = Recovery::new();
        let input = recovery_input(&board, &[], None);
        assert_eq!(recovery.advance(Duration::ZERO, &input), Action::Hotspot);
    }
    #[test]
    fn giving_up_does_not_invent_a_signal() {
        let phase = link_phase(false, Duration::from_secs(30));
        assert_eq!(phase, LinkPhase::Failed);
        assert!(!reads_signal(phase));
        assert_eq!(signal_line(phase, Some(-63)), "未接上");
        assert_eq!(name_line(phase, "Home"), "没连上");
    }
}
