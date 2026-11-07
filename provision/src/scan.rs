//! 附近网络：按名称和安全类型合并接入点，以及页面可见性驱动的扫描节奏。
//!
//! 板子上的扫描本身在固件里跑；这里只放不碰板子的规则：
//!
//! - 一次扫描结果怎么合并（同名同安全类型的多个接入点只留一行，信号取最强）；
//! - 哪些安全类型可以尝试接入，哪些只能在列表里标出来；
//! - 什么时候该扫：进入页面立刻扫，页面可见且没在连接时每 [`SCAN_INTERVAL`]
//!   扫一次，离开、后台、连接期间都停；扫描不重叠，手动刷新最多排一次。
//!
//! 设备不绑定接入点硬件地址：合并键只有名称和安全类型。

use std::time::Duration;

use crate::json::push_json_string;

/// 页面可见时的刷新间隔。
pub const SCAN_INTERVAL: Duration = Duration::from_secs(15);

/// 扫描结果里的安全类型。字符串是对网页和存放的稳定键，不是文案。
#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash)]
pub enum Security {
    Open,
    Wep,
    Wpa,
    WpaWpa2Personal,
    Wpa2Personal,
    Wpa3Personal,
    Wpa2Wpa3Personal,
    Wpa2Enterprise,
    WapiPersonal,
    /// 驱动报了不认识的认证方式。
    Unknown,
}

impl Security {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Wep => "wep",
            Self::Wpa => "wpa",
            Self::WpaWpa2Personal => "wpa-wpa2",
            Self::Wpa2Personal => "wpa2",
            Self::Wpa3Personal => "wpa3",
            Self::Wpa2Wpa3Personal => "wpa2-wpa3",
            Self::Wpa2Enterprise => "wpa2-enterprise",
            Self::WapiPersonal => "wapi",
            Self::Unknown => "unknown",
        }
    }

    /// 存放和网页传回来的键。
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "open" => Self::Open,
            "wep" => Self::Wep,
            "wpa" => Self::Wpa,
            "wpa-wpa2" => Self::WpaWpa2Personal,
            "wpa2" => Self::Wpa2Personal,
            "wpa3" => Self::Wpa3Personal,
            "wpa2-wpa3" => Self::Wpa2Wpa3Personal,
            "wpa2-enterprise" => Self::Wpa2Enterprise,
            "wapi" => Self::WapiPersonal,
            "unknown" => Self::Unknown,
            _ => return None,
        })
    }

    /// 这块板子能尝试接入的类型：开放，以及个人密码的 WPA 系。
    ///
    /// WEP 已经过时，企业账号认证和需要浏览器登录的网络不在支持范围。
    /// WPA2/WPA3 具体模式以板上实测为准，这里只如实标出扫描报上来的模式。
    pub fn supported(self) -> bool {
        matches!(
            self,
            Self::Open
                | Self::Wpa
                | Self::WpaWpa2Personal
                | Self::Wpa2Personal
                | Self::Wpa3Personal
                | Self::Wpa2Wpa3Personal
        )
    }

    /// 列表里这一行要不要密码。不支持的也按密码网络展示，但不可选。
    pub fn requires_password(self) -> bool {
        self != Self::Open
    }
}

/// 驱动报上来的一个接入点。这里刻意没有硬件地址：合并和展示都不需要它。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AccessPoint {
    pub ssid: String,
    pub security: Security,
    /// dBm，越接近 0 越强。
    pub signal: i16,
}

/// 合并之后的一行。同一名称与安全类型的多个接入点合成一行，信号取最强。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct VisibleNetwork {
    pub ssid: String,
    pub security: Security,
    pub signal: i16,
}

impl VisibleNetwork {
    pub fn supported(&self) -> bool {
        self.security.supported()
    }
}

/// 按名称与安全类型合并接入点。没有名称的（隐藏接入点）不占列表位置；
/// 隐藏网络要从手动入口添加。信号从强到弱排列，同强度按名称稳定排序。
pub fn merge(access_points: &[AccessPoint]) -> Vec<VisibleNetwork> {
    let mut merged: Vec<VisibleNetwork> = Vec::new();
    for ap in access_points {
        if ap.ssid.trim().is_empty() {
            continue;
        }
        match merged
            .iter_mut()
            .find(|seen| seen.ssid == ap.ssid && seen.security == ap.security)
        {
            Some(seen) => {
                if ap.signal > seen.signal {
                    seen.signal = ap.signal;
                }
            }
            None => merged.push(VisibleNetwork {
                ssid: ap.ssid.clone(),
                security: ap.security,
                signal: ap.signal,
            }),
        }
    }
    merged.sort_by(|a, b| {
        b.signal
            .cmp(&a.signal)
            .then_with(|| a.ssid.cmp(&b.ssid))
            .then_with(|| a.security.as_str().cmp(b.security.as_str()))
    });
    merged
}

/// `GET /api/networks` 的响应体。字段固定，前端按字段读；没有密码。
pub fn networks_json(networks: &[VisibleNetwork], scanning: bool, failed: bool) -> String {
    let mut out = String::with_capacity(64 + networks.len() * 64);
    out.push_str("{\"networks\":[");
    for (index, network) in networks.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        out.push_str("{\"ssid\":");
        push_json_string(&mut out, Some(&network.ssid));
        out.push_str(",\"security\":\"");
        out.push_str(network.security.as_str());
        out.push_str("\",\"signal\":");
        out.push_str(&network.signal.to_string());
        out.push_str(",\"supported\":");
        out.push_str(if network.supported() { "true" } else { "false" });
        out.push('}');
    }
    out.push_str("],\"scanning\":");
    out.push_str(if scanning { "true" } else { "false" });
    out.push_str(",\"failed\":");
    out.push_str(if failed { "true" } else { "false" });
    out.push('}');
    out
}

/// 页面现在在哪儿。后台和离开都暂停周期扫描，分开只是让调用方如实上报。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Presence {
    /// 已经离开 Wi-Fi 页。
    Away,
    /// 页面还开着，但浏览器在后台。
    Background,
    /// 页面可见。
    Visible,
}

impl Presence {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Away => "away",
            Self::Background => "background",
            Self::Visible => "visible",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "away" => Self::Away,
            "background" => Self::Background,
            "visible" => Self::Visible,
            _ => return None,
        })
    }
}

/// 扫描什么时候开始。时间由调用方推进，不读墙上时钟。
///
/// 一次扫描从 [`ScanSchedule::begin`] 到 [`ScanSchedule::finish`] 之间算在飞；
/// 在飞期间不会再开始第二次，因此多个刷新请求不会让驱动重叠扫描。
#[derive(Clone, Debug)]
pub struct ScanSchedule {
    presence: Presence,
    connecting: bool,
    in_flight: bool,
    pending: bool,
    /// 自动恢复要的一次扫描：页面不可见也要跑完。
    recovery: bool,
    idle: Duration,
}

impl Default for ScanSchedule {
    fn default() -> Self {
        Self::new()
    }
}

impl ScanSchedule {
    pub const fn new() -> Self {
        Self {
            presence: Presence::Away,
            connecting: false,
            in_flight: false,
            pending: false,
            recovery: false,
            idle: Duration::ZERO,
        }
    }

    /// 页面切换。进入可见状态时自动排一次扫描；后台和离开丢掉排队中的扫描。
    pub fn set_presence(&mut self, presence: Presence) {
        if self.presence == presence {
            return;
        }
        let entered = presence == Presence::Visible;
        self.presence = presence;
        if entered {
            self.pending = true;
        } else if !self.recovery {
            self.pending = false;
        }
    }

    /// 连接期间暂停扫描，手动连接优先于排队中的刷新。
    pub fn set_connecting(&mut self, connecting: bool) {
        if self.connecting == connecting {
            return;
        }
        self.connecting = connecting;
        if connecting {
            // 手动连接优先：普通刷新让位；恢复流程要的扫描留着，连接有结论后
            // 仍然要跑完，否则自动选择会停在等扫描上。
            if !self.recovery {
                self.pending = false;
            }
        } else if self.presence == Presence::Visible || self.recovery {
            // 连接有结论后，页面上的列表或恢复流程的扫描值得立刻跑一次。
            self.pending = true;
        }
    }

    /// 手动刷新。页面可见且没在连接时才收；已经在扫时只排一次，不叠加。
    pub fn refresh(&mut self) -> bool {
        if self.connecting || self.presence != Presence::Visible {
            return false;
        }
        self.pending = true;
        true
    }

    /// 自动恢复要一次扫描：与页面可见性无关，也不因连接标志暂时为真而丢掉。
    ///
    /// 请求先排队；真正开始由 [`ScanSchedule::begin`] 在驱动空闲时取走。
    /// 这样即使调用方在同一拍稍后才更新连接状态，也不会留下一个永远等不到
    /// 结果的恢复扫描。
    pub fn refresh_for_recovery(&mut self) {
        self.recovery = true;
        self.pending = true;
    }

    /// 恢复流程那次扫描结束了（成功、失败或被连接打断都算）。
    pub fn recovery_finished(&mut self) {
        self.recovery = false;
    }

    /// 有恢复流程的扫描在排队或在飞。
    pub fn recovery_pending(&self) -> bool {
        self.recovery
    }

    /// 过了多久。只在可见、没在连接、也没有扫描在飞时累计。
    pub fn advance(&mut self, elapsed: Duration) {
        if self.in_flight || self.presence != Presence::Visible || self.connecting {
            return;
        }
        self.idle += elapsed;
    }

    /// 该开始下一次扫描了吗。取到 `true` 时扫描算在飞，调用方必须配一次
    /// [`ScanSchedule::finish`]。
    pub fn begin(&mut self) -> bool {
        if self.in_flight || self.connecting {
            return false;
        }
        if !self.recovery && self.presence != Presence::Visible {
            return false;
        }
        if !self.pending && self.idle < SCAN_INTERVAL {
            return false;
        }
        self.in_flight = true;
        self.pending = false;
        self.idle = Duration::ZERO;
        true
    }

    /// 一次扫描结束（成功、失败或被连接打断都算）。
    pub fn finish(&mut self) {
        self.in_flight = false;
        self.idle = Duration::ZERO;
    }

    pub fn in_flight(&self) -> bool {
        self.in_flight
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ap(ssid: &str, security: Security, signal: i16) -> AccessPoint {
        AccessPoint {
            ssid: ssid.to_string(),
            security,
            signal,
        }
    }

    // 同名同安全类型的 Mesh 接入点合成一行，信号取最强；不同安全类型分开。
    #[test]
    fn access_points_merge_by_name_and_security_with_the_strongest_signal() {
        let merged = merge(&[
            ap("Home", Security::Wpa2Personal, -70),
            ap("Home", Security::Wpa2Personal, -48),
            ap("Home", Security::Open, -60),
            ap("Cafe", Security::Open, -55),
        ]);
        assert_eq!(
            merged,
            vec![
                VisibleNetwork {
                    ssid: "Home".to_string(),
                    security: Security::Wpa2Personal,
                    signal: -48,
                },
                VisibleNetwork {
                    ssid: "Cafe".to_string(),
                    security: Security::Open,
                    signal: -55,
                },
                VisibleNetwork {
                    ssid: "Home".to_string(),
                    security: Security::Open,
                    signal: -60,
                },
            ]
        );
    }

    #[test]
    fn an_access_point_without_a_name_does_not_fill_the_list() {
        assert!(merge(&[ap("  ", Security::Wpa2Personal, -40)]).is_empty());
    }

    // 不支持的类型仍然出现在列表里，但明确标成不可选。
    #[test]
    fn unsupported_security_types_are_listed_and_marked() {
        let merged = merge(&[
            ap("Office", Security::Wpa2Enterprise, -50),
            ap("Old", Security::Wep, -51),
            ap("Home", Security::Wpa3Personal, -52),
        ]);
        let json = networks_json(&merged, false, false);
        assert!(json.contains(
            r#"{"ssid":"Office","security":"wpa2-enterprise","signal":-50,"supported":false}"#
        ));
        assert!(json.contains(r#"{"ssid":"Old","security":"wep","signal":-51,"supported":false}"#));
        assert!(json.contains(r#"{"ssid":"Home","security":"wpa3","signal":-52,"supported":true}"#));
        assert!(!Security::Wpa2Enterprise.supported());
        assert!(!Security::Wep.supported());
        assert!(Security::Wpa2Wpa3Personal.supported());
    }

    #[test]
    fn security_keys_round_trip() {
        for security in [
            Security::Open,
            Security::Wep,
            Security::Wpa,
            Security::WpaWpa2Personal,
            Security::Wpa2Personal,
            Security::Wpa3Personal,
            Security::Wpa2Wpa3Personal,
            Security::Wpa2Enterprise,
            Security::WapiPersonal,
            Security::Unknown,
        ] {
            assert_eq!(Security::parse(security.as_str()), Some(security));
        }
        assert_eq!(Security::parse("wpa4"), None);
    }

    #[test]
    fn the_networks_json_carries_the_scan_state_and_escapes_names() {
        let merged = merge(&[ap("Ca\"fe", Security::Open, -44)]);
        let json = networks_json(&merged, true, true);
        assert_eq!(
            json,
            r#"{"networks":[{"ssid":"Ca\"fe","security":"open","signal":-44,"supported":true}],"scanning":true,"failed":true}"#
        );
    }

    // 进入页面立刻扫一次，之后每 15 秒一次；在飞期间绝不重叠。
    #[test]
    fn entering_the_page_scans_immediately_then_every_fifteen_seconds() {
        let mut schedule = ScanSchedule::new();
        assert!(!schedule.begin());
        schedule.set_presence(Presence::Visible);
        assert!(schedule.begin());
        assert!(!schedule.begin());
        schedule.finish();
        schedule.advance(SCAN_INTERVAL - Duration::from_millis(1));
        assert!(!schedule.begin());
        schedule.advance(Duration::from_millis(1));
        assert!(schedule.begin());
    }

    #[test]
    fn background_and_leaving_pause_the_periodic_scan() {
        let mut schedule = ScanSchedule::new();
        schedule.set_presence(Presence::Visible);
        assert!(schedule.begin());
        schedule.finish();
        schedule.set_presence(Presence::Background);
        schedule.advance(SCAN_INTERVAL * 4);
        assert!(!schedule.begin());
        schedule.set_presence(Presence::Away);
        schedule.advance(SCAN_INTERVAL * 4);
        assert!(!schedule.begin());
        // 回到页面时马上补一次，不用再等 15 秒。
        schedule.set_presence(Presence::Visible);
        assert!(schedule.begin());
    }

    // 手动连接优先：排队中的刷新被丢掉，连接期间不扫，连接有结论后刷新一次。
    #[test]
    fn connecting_pauses_the_scan_and_drops_a_queued_refresh() {
        let mut schedule = ScanSchedule::new();
        schedule.set_presence(Presence::Visible);
        assert!(schedule.begin());
        schedule.finish();
        assert!(schedule.refresh());
        schedule.set_connecting(true);
        assert!(!schedule.begin());
        assert!(!schedule.refresh());
        schedule.advance(SCAN_INTERVAL * 3);
        assert!(!schedule.begin());
        schedule.set_connecting(false);
        assert!(schedule.begin());
    }

    #[test]
    fn a_refresh_during_a_scan_runs_once_more_after_it_finishes() {
        let mut schedule = ScanSchedule::new();
        schedule.set_presence(Presence::Visible);
        assert!(schedule.begin());
        assert!(schedule.refresh());
        assert!(!schedule.begin());
        schedule.finish();
        assert!(schedule.begin());
        assert!(!schedule.begin());
    }

    #[test]
    fn a_refresh_while_the_page_is_not_visible_is_refused() {
        let mut schedule = ScanSchedule::new();
        assert!(!schedule.refresh());
        schedule.set_presence(Presence::Background);
        assert!(!schedule.refresh());
    }

    // 手动连接刚失败的那一拍：连接标志还没清，恢复流程已经要扫。请求必须
    // 留着，连接标志落下后立刻能开始，不能停在等扫描上。
    #[test]
    fn a_recovery_scan_survives_a_stale_connecting_flag() {
        let mut schedule = ScanSchedule::new();
        schedule.set_presence(Presence::Away);
        schedule.set_connecting(true);
        schedule.refresh_for_recovery();
        assert!(schedule.recovery_pending());
        assert!(!schedule.begin());
        // 同一拍稍后主循环把连接标志落下。
        schedule.set_connecting(false);
        assert!(schedule.begin());
        schedule.finish();
        schedule.recovery_finished();
        assert!(!schedule.recovery_pending());
        // 恢复扫描结束后，后台页面不再周期扫描。
        schedule.advance(SCAN_INTERVAL * 3);
        assert!(!schedule.begin());
    }

    // 连接期间普通刷新仍然让位；恢复扫描结束后才丢。
    #[test]
    fn connecting_still_drops_an_ordinary_refresh_but_keeps_the_recovery_one() {
        let mut schedule = ScanSchedule::new();
        schedule.set_presence(Presence::Visible);
        assert!(schedule.refresh());
        schedule.set_connecting(true);
        assert!(!schedule.begin());
        schedule.refresh_for_recovery();
        schedule.set_connecting(false);
        assert!(schedule.begin());
    }
}
