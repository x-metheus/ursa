//! 管理页读到的设备状态，以及 `/api/saved` 与 `/api/status` 的响应体。
//!
//! 状态只描述设备现在和最近一次手动尝试，不改任何记录。字段名固定，网页按
//! 字段读，不按文案推断。

use std::net::Ipv4Addr;

use super::super::autojoin::AutoStatus;
use super::super::json::push_json_string;
use super::super::scan::Security;
use super::super::{openable_address, Hotspot};
use super::{NetworkId, SavedNetworkInfo, MAX_SAVED_NETWORKS};

/// 当前链路。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Link {
    /// 站点没有可用地址，也没有在等连接。
    Offline,
    /// 正在等地址。
    Connecting,
    /// 站点有可用地址。
    Online,
}

impl Link {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Offline => "offline",
            Self::Connecting => "connecting",
            Self::Online => "online",
        }
    }
}

/// 最近一次手动尝试的进度。结构化字段，网页不按文案推断。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    /// 还在等地址。
    Connecting,
    /// 拿到可用地址，凭据已提交保存。
    Online,
    /// 等满 [`CONNECT_WAIT`] 仍没有可用地址。已保存的凭据没有被改动。
    TimedOut,
    /// 驱动没接受这次配置。已保存的凭据没有被改动。
    Rejected,
}

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Connecting => "connecting",
            Self::Online => "online",
            Self::TimedOut => "timed-out",
            Self::Rejected => "rejected",
        }
    }

    /// 这次尝试已经有结论了。
    #[cfg(test)]
    pub fn settled(self) -> bool {
        matches!(self, Self::Online | Self::TimedOut | Self::Rejected)
    }
}

/// 最近一次手动尝试。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LastAttempt {
    pub ssid: String,
    pub outcome: Outcome,
}

/// 管理页读到的设备状态。前端按字段取值，不按文案推断。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Status {
    /// 当前链路。
    pub link: Link,
    /// 正在连接或已连上的网络名。
    pub ssid: Option<String>,
    /// 站点可用地址。
    pub address: Option<Ipv4Addr>,
    /// 当前网络的安全类型。还没接入过时是 `None`。
    pub security: Option<Security>,
    /// 当前网络的信号强度（dBm）。没有可用地址时不读。
    pub signal: Option<i16>,
    /// 接受过的手动连接请求序号。网页用它区分「这次提交之后」的状态快照，
    /// 不靠同名网络猜哪条结果属于哪次操作。
    pub attempt_id: u64,
    /// 最近一次手动尝试的结果。与当前链路分开，链路恢复后仍留着。
    pub last_attempt: Option<LastAttempt>,
    /// 当前网络在已保存列表里的名称。密码不回显。
    pub saved_ssid: Option<String>,
    /// 链路已经通了，但这条记录没能写进存放。重启之后不会保留。
    pub save_failed: bool,
    /// 自动选择与恢复现在处在哪一步。热点开着时也继续按轮次重试。
    pub auto: AutoStatus,
}

/// `GET /api/saved` 的响应体。字段名固定；没有密码。
pub fn saved_networks_json(networks: &[SavedNetworkInfo], current: Option<&NetworkId>) -> String {
    let mut out = String::with_capacity(48 + networks.len() * 96);
    out.push_str("{\"networks\":[");
    for (index, network) in networks.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        push_saved_info(&mut out, network, current);
    }
    out.push_str("],\"max\":");
    out.push_str(&MAX_SAVED_NETWORKS.to_string());
    out.push_str(",\"full\":");
    out.push_str(if networks.len() >= MAX_SAVED_NETWORKS {
        "true"
    } else {
        "false"
    });
    out.push('}');
    out
}

/// 一条已保存网络的详情。字段和列表里的一项相同；没有密码。
pub fn saved_network_json(network: &SavedNetworkInfo, current: Option<&NetworkId>) -> String {
    let mut out = String::with_capacity(128);
    push_saved_info(&mut out, network, current);
    out
}

fn push_saved_info(out: &mut String, network: &SavedNetworkInfo, current: Option<&NetworkId>) {
    out.push_str("{\"ssid\":");
    push_json_string(out, Some(&network.ssid));
    out.push_str(",\"security\":\"");
    out.push_str(network.security.as_str());
    out.push_str("\",\"hidden\":");
    out.push_str(if network.hidden { "true" } else { "false" });
    out.push_str(",\"autojoin\":");
    out.push_str(if network.autojoin { "true" } else { "false" });
    out.push_str(",\"lastSuccess\":");
    out.push_str(&network.last_success.to_string());
    out.push_str(",\"current\":");
    let is_current = current.is_some_and(|current| {
        current.ssid == network.ssid && current.security == network.security
    });
    out.push_str(if is_current { "true" } else { "false" });
    out.push('}');
}

/// `GET /api/status` 的响应体。字段名固定，前端按字段读，不按文案。
pub fn management_status_json(status: &Status, hotspot: Hotspot) -> String {
    let station = status.address;
    let mut out = String::with_capacity(192);
    out.push_str("{\"link\":\"");
    out.push_str(status.link.as_str());
    out.push_str("\",\"ssid\":");
    push_json_string(&mut out, status.ssid.as_deref());
    out.push_str(",\"address\":");
    push_json_address(&mut out, station);
    out.push_str(",\"security\":");
    push_json_string(&mut out, status.security.map(Security::as_str));
    out.push_str(",\"signal\":");
    match status.signal {
        Some(signal) => out.push_str(&signal.to_string()),
        None => out.push_str("null"),
    }
    out.push_str(",\"attempt\":");
    out.push_str(&status.attempt_id.to_string());
    out.push_str(",\"last\":");
    match &status.last_attempt {
        Some(last) => {
            out.push_str("{\"ssid\":");
            push_json_string(&mut out, Some(&last.ssid));
            out.push_str(",\"outcome\":\"");
            out.push_str(last.outcome.as_str());
            out.push_str("\"}");
        }
        None => out.push_str("null"),
    }
    out.push_str(",\"saved\":");
    push_json_string(&mut out, status.saved_ssid.as_deref());
    out.push_str(",\"saveFailed\":");
    out.push_str(if status.save_failed { "true" } else { "false" });
    out.push_str(",\"hotspot\":");
    push_json_address(&mut out, hotspot.address());
    out.push_str(",\"portal\":");
    push_json_address(&mut out, openable_address(hotspot, station));
    out.push_str(",\"auto\":{\"phase\":\"");
    out.push_str(status.auto.phase.as_str());
    out.push_str("\",\"trying\":");
    push_json_string(&mut out, status.auto.trying.as_deref());
    out.push_str(",\"retryIn\":");
    match status.auto.retry_in {
        Some(seconds) => out.push_str(&seconds.to_string()),
        None => out.push_str("null"),
    }
    out.push_str("}}");
    out
}

fn push_json_address(out: &mut String, address: Option<Ipv4Addr>) {
    match address {
        Some(address) => {
            out.push('"');
            out.push_str(&address.to_string());
            out.push('"');
        }
        None => out.push_str("null"),
    }
}
