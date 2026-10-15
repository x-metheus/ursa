//! 配网里不碰板子的部分：热点地址、手机上的回答、拿到地址之前的信号。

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

/// 这次开机站点的经历。热点只看它，不看当前的瞬时地址。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum StationState {
    /// 这次开机还没拿到过可用地址，也没有在等的连接。
    NeverOnline,
    /// 正在等一次连接尝试出结果。
    Connecting,
    /// 这次开机已经拿到过可用地址。
    WasOnline,
}

/// 从固件观察到的两个事实推出站点状态：有没有在等连接、这次开机在线过没有。
///
/// 第一次开机（没存过的网络）和启动时存档网络连不上都是 `NeverOnline`——
/// 前者从来没等过，后者等完了没拿到地址。
pub fn station_state(waiting_for_address: bool, ever_online: bool) -> StationState {
    if waiting_for_address {
        StationState::Connecting
    } else if ever_online {
        StationState::WasOnline
    } else {
        StationState::NeverOnline
    }
}

/// 热点什么时候该开：站点这次开机还没在线过，热点也还没起来。
///
/// 站点在线过之后就不再开：掉一下地址或改网络失败，都不值得再重启一次 Wi-Fi。
/// 热点一旦起来就留到下次重启，所以 `ap_up` 为真时不再重开。
pub fn starts_hotspot(station: StationState, ap_up: bool) -> bool {
    !ap_up && station == StationState::NeverOnline
}

/// 站点地址是否可用：没地址（`0.0.0.0`）和链路本地地址（`169.254.0.0/16`）都不算。
pub fn usable_station_address(ip: Ipv4Addr) -> bool {
    !ip.is_unspecified() && !ip.is_link_local()
}

/// 网页上那一行链路状态。固件只把这个字符串写进 JSON。
pub const STATUS_CONNECTING: &str = "连接中";
pub const STATUS_ONLINE: &str = "已连上";
pub const STATUS_FAILED: &str = "没连上";

pub fn status_text(phase: LinkPhase) -> &'static str {
    match phase {
        LinkPhase::Connecting => STATUS_CONNECTING,
        LinkPhase::Online => STATUS_ONLINE,
        LinkPhase::Failed => STATUS_FAILED,
    }
}

/// `GET /status` 的响应体：只有状态文案，不含板子地址。
pub fn status_json(phase: LinkPhase) -> String {
    format!("{{\"status\":\"{}\"}}", status_text(phase))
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

pub struct ConnectResponse {
    pub content_type: &'static str,
    pub body: String,
}

/// `POST /connect` 成功后的页面：自带内联脚本轮询 `/status`，
/// 到「已连上」或「没连上」就停。不加载任何外部资源。
/// 停止条件从 [`status_text`] 取，文案改了这里跟着改。
pub fn connect_page() -> ConnectResponse {
    let body = format!(
        r#"<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width"><title>手机设置</title><p id=status>{connecting}</p><script>
var settled=["{online}","{failed}"];
function poll(){{
  fetch("/status",{{cache:"no-store"}}).then(function(r){{return r.json()}}).then(function(s){{
    document.getElementById("status").textContent=s.status;
    if(settled.indexOf(s.status)<0){{setTimeout(poll,1000)}}
  }}).catch(function(){{setTimeout(poll,1000)}});
}}
poll();
</script>"#,
        connecting = status_text(LinkPhase::Connecting),
        online = status_text(LinkPhase::Online),
        failed = status_text(LinkPhase::Failed),
    );
    ConnectResponse {
        content_type: "text/html; charset=utf-8",
        body,
    }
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
    fn status_of_a_connecting_link_is_connecting() {
        assert_eq!(status_text(LinkPhase::Connecting), "连接中");
    }

    #[test]
    fn status_of_an_online_link_is_connected() {
        assert_eq!(status_text(LinkPhase::Online), "已连上");
    }

    #[test]
    fn status_of_a_failed_link_is_not_connected() {
        assert_eq!(status_text(LinkPhase::Failed), "没连上");
    }

    #[test]
    fn status_json_carries_the_status_text_and_nothing_else() {
        assert_eq!(status_json(LinkPhase::Connecting), r#"{"status":"连接中"}"#);
        assert_eq!(status_json(LinkPhase::Online), r#"{"status":"已连上"}"#);
        assert_eq!(status_json(LinkPhase::Failed), r#"{"status":"没连上"}"#);
    }

    #[test]
    fn connect_page_polls_status_with_an_inline_script() {
        let page = connect_page();
        assert_eq!(page.content_type, "text/html; charset=utf-8");
        assert!(page.body.contains("<script>"));
        assert!(page.body.contains("fetch(\"/status\""));
        assert!(!page.body.contains("<script src"));
        assert!(!page.body.contains("http://"));
        assert!(!page.body.contains("https://"));
    }

    #[test]
    fn connect_page_stops_on_the_two_settled_states() {
        let page = connect_page();
        assert!(page.body.contains(r#"["已连上","没连上"]"#));
        assert!(page.body.contains("连接中"));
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
    fn signal_is_rssi_after_the_station_has_an_ip() {
        let phase = link_phase(true, Duration::from_secs(30));
        assert_eq!(phase, LinkPhase::Online);
        assert!(reads_signal(phase));
        assert_eq!(signal_line(phase, Some(-63)), "-63 dBm");
        assert_eq!(signal_line(phase, None), "未接上");
        assert_eq!(name_line(phase, "Home"), "Home");
    }

    // 热点开关看的是「这次开机的站点经历」，不是当前瞬时地址：
    // 掉一下地址、或从网页改网络失败，都不能把热点拉起来。
    #[test]
    fn first_boot_without_a_saved_network_opens_the_hotspot() {
        let station = station_state(false, false);
        assert_eq!(station, StationState::NeverOnline);
        assert!(starts_hotspot(station, false));
    }

    #[test]
    fn a_saved_network_gets_its_wait_before_the_hotspot_opens() {
        let station = station_state(true, false);
        assert_eq!(station, StationState::Connecting);
        assert!(!starts_hotspot(station, false));
    }

    #[test]
    fn a_startup_saved_network_that_never_connects_opens_the_hotspot() {
        // 等待窗口结束（link_wait 清空）之后就是 NeverOnline，和第一次开机同一条路。
        let station = station_state(false, false);
        assert_eq!(station, StationState::NeverOnline);
        assert!(starts_hotspot(station, false));
    }

    #[test]
    fn a_network_change_after_the_station_was_online_never_opens_the_hotspot() {
        // 在线过之后就算地址掉了、或改网络失败在等，也不能把热点拉起来。
        assert!(!starts_hotspot(station_state(false, true), false));
        assert!(!starts_hotspot(station_state(true, true), false));
        assert_eq!(station_state(true, true), StationState::Connecting);
    }

    #[test]
    fn a_hotspot_that_is_up_is_left_alone() {
        for station in [
            StationState::NeverOnline,
            StationState::Connecting,
            StationState::WasOnline,
        ] {
            assert!(!starts_hotspot(station, true));
        }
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
    #[test]
    fn giving_up_does_not_invent_a_signal() {
        let phase = link_phase(false, Duration::from_secs(30));
        assert_eq!(phase, LinkPhase::Failed);
        assert!(!reads_signal(phase));
        assert_eq!(signal_line(phase, Some(-63)), "未接上");
        assert_eq!(name_line(phase, "Home"), "没连上");
    }
}
