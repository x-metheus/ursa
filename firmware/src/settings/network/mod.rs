//! 配网里不碰板子的部分：热点地址、手机上的回答、拿到地址之前的信号，以及
//! 自动加入与配网热点恢复的顺序和节奏。

mod autojoin;
mod json;
mod manage;
mod scan;
mod server;

pub use autojoin::{Action, Recovery, RecoveryInput};
pub use manage::{
    decode_saved, encode_saved, management_status_json, saved_network_json, saved_networks_json,
    CredentialStore, Credentials, ForgetError, ForgottenNetwork, InvalidCredentials, NetworkId,
    Provision, RequestError, SavedError, SavedNetwork, SavedNetworkInfo, StoredCredentials,
    MAX_SAVED_BYTES,
};
pub use scan::{
    merge, networks_json, AccessPoint, Presence, ScanSchedule, Security, VisibleNetwork,
};
pub use server::{
    server_settings_json, SaveServerError, ServerSettings, ServerStore, MAX_SERVER_BYTES,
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
/// [`server::session_url`]。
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
mod tests;
