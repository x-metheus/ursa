//! 自动加入与配网热点恢复。
//!
//! 这里只放不碰板子的规则：掉线或开机之后按什么顺序试已保存网络、每次等多久、
//! 什么时候算一轮结束、什么时候开热点，以及热点开着的时候怎么继续重试。
//!
//! 时间由调用方推进：固件把主循环的一拍传进来，主机测试传可控的经过时长。
//! 这里不读墙上时钟，也不用真实的 30 秒或 60 秒等待。
//!
//! 一轮里每个候选最多试一次。整轮失败后开启热点并留到重启，等
//! [`RETRY_INTERVAL`] 再开始下一轮。站点恢复成功就结束当前轮次。
//!
//! 普通候选要求扫描可见；标记隐藏的记录即使扫描不可见也参与尝试。当前网络
//! 正常时什么都不做，掉线后先给它一次恢复机会，再按最近成功顺序试其他候选。

use std::time::Duration;

use super::manage::{Credentials, NetworkId, SavedNetwork};
use super::scan::{Security, VisibleNetwork};

/// 一轮失败后，等这么久再开始下一轮。热点开着也照常重试。
pub const RETRY_INTERVAL: Duration = Duration::from_secs(60);

/// 热点该开着却读到它已经不在时，隔这么久再恢复一次。
///
/// 重配 Wi-Fi 失败（例如 `ESP_ERR_NO_MEM`）会把已有的 AP 一起停掉；不马上
/// 恢复，管理入口就没了。留一点间隔，避免每一拍都重启一次射频。
pub const HOTSPOT_RETRY: Duration = Duration::from_secs(5);

/// 连续恢复热点都失败时，等待间隔翻倍到这个上限就不再增长。
///
/// 每次恢复都要 stop → set_configuration → start，一条在线链路会跟着断。
/// 驱动一直开不起来（例如内存不足）时，固定 5 秒重试等于每 5 秒踢掉一次
/// 语音链路；退避到一分钟，既保留管理入口的承诺，也不反复打断正在用的连接。
pub const HOTSPOT_RETRY_MAX: Duration = Duration::from_secs(60);

/// 自动选择现在处在哪一步。字段值给网页和圆屏读，不是文案。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum AutoPhase {
    /// 站点有可用地址；不主动切换。
    Online,
    /// 这一轮正在等扫描结果。
    Scanning,
    /// 正在等一个自动候选的连接结果。
    Connecting,
    /// 这一轮失败或没有候选，热点开着；等下一轮。
    Waiting,
}

impl AutoPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Online => "online",
            Self::Scanning => "scanning",
            Self::Connecting => "connecting",
            Self::Waiting => "waiting",
        }
    }
}

/// 自动选择的状态快照。网页按字段读，不按文案推断。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct AutoStatus {
    pub phase: AutoPhase,
    /// 正在自动尝试的网络名。不在连接中时是 `None`。
    pub trying: Option<String>,
    /// 距下一轮还有多少秒。只在 [`AutoPhase::Waiting`] 时有值。
    pub retry_in: Option<u64>,
}

impl AutoStatus {
    /// 状态机还没开始推进时的样子。
    pub const fn starting() -> Self {
        Self {
            phase: AutoPhase::Scanning,
            trying: None,
            retry_in: None,
        }
    }
}

/// 主循环这一拍看到的事实。
#[derive(Clone, Copy, Debug)]
pub struct RecoveryInput<'a> {
    /// 站点现在有没有可用地址。
    pub online: bool,
    /// 管理页的手动操作正在进行。手动优先，自动选择让位。
    pub manual: bool,
    /// 最近一次合并后的附近网络。
    pub visible: &'a [VisibleNetwork],
    /// 已保存网络，按最近成功连接从近到远。
    pub networks: &'a [SavedNetwork],
    /// 当前链路的身份。掉线后先给它一次恢复机会。
    pub current: Option<&'a NetworkId>,
    /// 驱动里实际开着的热点。重配 Wi-Fi 失败会把已有的 AP 停掉，必须按这个
    /// 事实恢复，而不是只看「已经要求开过」。
    pub ap_up: bool,
}

/// 这一拍该做什么。调用方按动作配置驱动或开热点，不在这里碰 Wi-Fi。
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Action {
    /// 什么都不用做。
    None,
    /// 这一轮还缺扫描结果：先扫一次附近网络，扫完调用 [`Recovery::scanned`]。
    Scan,
    /// 把这份凭据下发给站点，开始等地址。
    Connect(Credentials),
    /// 没有候选或这一轮全部失败：开配网热点。开过就一直留着。
    Hotspot,
}

/// 自动加入与热点恢复的状态机。
#[derive(Clone, Debug)]
pub struct Recovery {
    phase: Phase,
    /// 这一轮已经试过的身份，保证每个候选最多一次。
    tried: Vec<NetworkId>,
    /// 自动发起、还没结算的尝试。
    attempt: Option<NetworkId>,
    /// 这一轮已经拿到过扫描结果。
    scanned: bool,
    /// 这一轮已经请求过扫描。
    scan_requested: bool,
    /// 失败轮次结束之后经过的时间。
    waited: Duration,
    /// 热点已经被要求开启。留到重启，不会在这里关掉。
    hotspot: bool,
    /// 距上次尝试恢复热点过了多久。
    ap_waited: Duration,
    /// 下一次恢复热点前要等多久。连续失败会翻倍，封顶
    /// [`HOTSPOT_RETRY_MAX`]；热点真的回来之后回到 [`HOTSPOT_RETRY`]。
    ap_delay: Duration,
    /// 上一次恢复热点的尝试还没见效。下一次等待到点时据此把间隔翻倍。
    ap_restore_tried: bool,
    /// 手动换网失败后的恢复目标：只在这一轮先用它。
    forced: Option<Credentials>,
    /// 掉线前在线的网络。掉线后的第一轮先试它。
    current: Option<NetworkId>,
    prefer_current: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Phase {
    /// 站点在线。
    Online,
    /// 正在一轮里：等扫描或等候选。
    Round,
    /// 一轮结束，等下一轮。
    Waiting,
}

impl Recovery {
    pub fn new() -> Self {
        Self {
            // 开机就当作一轮的开始：有候选就选，没有就开热点。
            phase: Phase::Round,
            tried: Vec::new(),
            attempt: None,
            scanned: false,
            scan_requested: false,
            waited: Duration::ZERO,
            hotspot: false,
            ap_waited: Duration::ZERO,
            ap_delay: HOTSPOT_RETRY,
            ap_restore_tried: false,
            forced: None,
            current: None,
            prefer_current: false,
        }
    }
    /// 这一拍推进一次。`elapsed` 是距上一拍的经过时长，由调用方推进。
    pub fn advance(&mut self, elapsed: Duration, input: &RecoveryInput<'_>) -> Action {
        if input.ap_up {
            self.hotspot_started();
        }
        if input.manual {
            self.yield_to_manual();
            return Action::None;
        }
        if input.online {
            self.current = input.current.cloned().or_else(|| self.current.clone());
            self.phase = Phase::Online;
            self.waited = Duration::ZERO;
            self.tried.clear();
            self.scan_requested = false;
            self.scanned = false;
            self.forced = None;
            self.prefer_current = false;
            self.attempt = None;
        }
        // 热点已经要求开过，但驱动里现在没有它：重配 Wi-Fi 失败会把 AP 一起
        // 停掉。热点恢复优先于继续等扫描或等下一轮，否则管理入口一直不在，
        // 扫描又因为驱动停了永远等不到结果。等一次连接尝试结算之后再动，
        // 重配期间 AP 暂时不在是正常的。
        //
        // 站点在线也要恢复丢失的管理入口。
        if self.hotspot && !input.ap_up && self.attempt.is_none() {
            self.ap_waited += elapsed;
            if self.ap_waited >= self.ap_delay {
                self.ap_waited = Duration::ZERO;
                // 上一次要求恢复之后热点仍不在：拉长下一次的间隔，别把一条
                // 正常链路连同 Wi-Fi 每 5 秒重启一次。
                if self.ap_restore_tried {
                    self.ap_delay = (self.ap_delay * 2).min(HOTSPOT_RETRY_MAX);
                }
                self.ap_restore_tried = true;
                self.scan_requested = false;
                return Action::Hotspot;
            }
        } else {
            self.ap_waited = Duration::ZERO;
        }
        if input.online {
            return Action::None;
        }
        match self.phase {
            Phase::Online => {
                // 刚掉线：这一轮先给当前网络一次恢复机会。
                self.begin_round();
                self.prefer_current = self.current.is_some();
            }
            Phase::Waiting => {
                self.waited += elapsed;
                if self.waited < RETRY_INTERVAL {
                    return Action::None;
                }
                self.begin_round();
            }
            Phase::Round => {}
        }
        if self.attempt.is_some() {
            return Action::None;
        }
        if let Some(credentials) = self.forced.take() {
            return self.begin_attempt(credentials);
        }
        if !self.scanned && self.needs_scan(input) {
            if self.scan_requested {
                // 扫描还在进行，等结果。
                return Action::None;
            }
            self.scan_requested = true;
            return Action::Scan;
        }
        match self.next_candidate(input) {
            Some(credentials) => self.begin_attempt(credentials),
            None => self.exhausted(),
        }
    }

    /// 这一轮的扫描有结果了（成功或失败都算）。下一拍按可见列表选候选。
    pub fn scanned(&mut self) {
        self.scanned = true;
        self.scan_requested = false;
    }

    /// 重配取消了扫描。这一轮仍要等新结果再选可见网络。
    pub fn scan_cancelled(&mut self) {
        self.scan_requested = false;
    }

    /// 手动优先。操作有结论后从新一轮开始。
    pub fn yield_to_manual(&mut self) {
        self.begin_round();
        self.forced = None;
        self.prefer_current = false;
    }

    /// 自动候选没能连接。本轮继续试下一个候选。
    pub fn attempt_failed(&mut self) {
        self.attempt = None;
    }

    /// 一条已保存网络刚被忘记。还没用上的凭据、这一轮的记录和当前网络都
    /// 要丢掉，之后的轮次不能再拿它去连。
    ///
    /// `current` 表示忘记的就是站点正在用的那条：这一拍要当作一次新的开始，
    /// 重新扫描并试剩下的允许自动加入的记录；没有候选时照常开热点。热点
    /// 已经开着的保持开着，留到重启。
    pub fn forget(&mut self, id: &NetworkId, current: bool) {
        if self.current.as_ref() == Some(id) {
            self.current = None;
        }
        if self
            .forced
            .as_ref()
            .is_some_and(|forced| forced.id() == *id)
        {
            self.forced = None;
        }
        self.tried.retain(|tried| tried != id);
        if self.attempt.as_ref() == Some(id) {
            self.attempt = None;
        }
        if current {
            self.prefer_current = false;
            self.begin_round();
        }
    }

    /// 手动换网失败后的恢复：这一轮先试这组凭据，允许忽略自动加入关闭。
    /// 它失败之后照常按普通候选继续；再没有候选就开热点。
    pub fn restore_first(&mut self, credentials: Credentials) {
        self.begin_round();
        self.forced = Some(credentials);
        self.prefer_current = false;
    }

    /// 驱动确认热点已启动时复位恢复间隔。
    pub fn hotspot_started(&mut self) {
        self.ap_waited = Duration::ZERO;
        self.ap_delay = HOTSPOT_RETRY;
        self.ap_restore_tried = false;
    }

    /// 热点是不是已经该开着。开过之后一直是真，留到重启。
    pub fn wants_hotspot(&self) -> bool {
        self.hotspot
    }

    /// 网页和圆屏读的状态。
    pub fn status(&self) -> AutoStatus {
        let phase = match self.phase {
            Phase::Online => AutoPhase::Online,
            Phase::Round if self.attempt.is_some() => AutoPhase::Connecting,
            Phase::Round => AutoPhase::Scanning,
            Phase::Waiting => AutoPhase::Waiting,
        };
        AutoStatus {
            phase,
            trying: self.attempt.as_ref().map(|id| id.ssid.clone()),
            retry_in: (phase == AutoPhase::Waiting)
                .then(|| RETRY_INTERVAL.saturating_sub(self.waited).as_secs()),
        }
    }

    fn begin_round(&mut self) {
        self.phase = Phase::Round;
        self.tried.clear();
        self.scanned = false;
        self.scan_requested = false;
        self.attempt = None;
        self.waited = Duration::ZERO;
    }

    fn begin_attempt(&mut self, credentials: Credentials) -> Action {
        let id = credentials.id();
        self.tried.push(id.clone());
        self.attempt = Some(id);
        Action::Connect(credentials)
    }

    fn exhausted(&mut self) -> Action {
        self.phase = Phase::Waiting;
        self.waited = Duration::ZERO;
        self.attempt = None;
        self.scan_requested = false;
        if self.hotspot {
            Action::None
        } else {
            self.hotspot = true;
            Action::Hotspot
        }
    }

    /// 还有没试过的普通候选时，这一轮要先拿到扫描结果。只有隐藏候选时不用扫。
    fn needs_scan(&self, input: &RecoveryInput<'_>) -> bool {
        input.networks.iter().any(|network| {
            network.autojoin() && !network.hidden() && !self.tried.contains(&network.id())
        })
    }

    fn next_candidate(&mut self, input: &RecoveryInput<'_>) -> Option<Credentials> {
        if self.prefer_current {
            self.prefer_current = false;
            if let Some(current) = &self.current {
                if let Some(network) = input.networks.iter().find(|network| {
                    network.autojoin() && network.id() == *current && self.eligible(network, input)
                }) {
                    return Some(network.credentials());
                }
            }
        }
        input
            .networks
            .iter()
            .find(|network| network.autojoin() && self.eligible(network, input))
            .map(SavedNetwork::credentials)
    }

    /// 这一轮里没试过、而且扫描可见（隐藏记录不要求可见）。
    ///
    /// 可见性按安全类型族判断：记录里存的是 `wpa2`，接入点可能报
    /// `wpa-wpa2` 或 `wpa2-wpa3`。要求完全相等会让同一族里唯一可见的那个
    /// 接入点永远轮不到，掉线后只剩热点。
    fn eligible(&self, network: &SavedNetwork, input: &RecoveryInput<'_>) -> bool {
        !self.tried.contains(&network.id())
            && (network.hidden()
                || input.visible.iter().any(|seen| {
                    seen.ssid == network.ssid()
                        && compatible_security(network.security(), seen.security)
                }))
    }
}

impl Default for Recovery {
    fn default() -> Self {
        Self::new()
    }
}

/// 存放里记录的类型能不能试扫描到的这个网络。
///
/// 同一种网络在不同接入点上可能报成 WPA2、WPA/WPA2 或 WPA2/WPA3。
/// 记录里的认证方式要能被扫描到的模式接受。
fn compatible_security(stored: Security, seen: Security) -> bool {
    use Security::*;
    match stored {
        Open => seen == Open,
        Wpa => matches!(seen, Wpa | WpaWpa2Personal),
        WpaWpa2Personal => matches!(
            seen,
            Wpa | WpaWpa2Personal | Wpa2Personal | Wpa2Wpa3Personal
        ),
        Wpa2Personal => matches!(seen, WpaWpa2Personal | Wpa2Personal | Wpa2Wpa3Personal),
        Wpa3Personal => matches!(seen, Wpa3Personal | Wpa2Wpa3Personal),
        Wpa2Wpa3Personal => matches!(
            seen,
            WpaWpa2Personal | Wpa2Personal | Wpa3Personal | Wpa2Wpa3Personal
        ),
        Wep | Wpa2Enterprise | WapiPersonal | Unknown => false,
    }
}

#[cfg(test)]
mod tests;
