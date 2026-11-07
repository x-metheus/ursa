//! 自动加入与配网热点恢复。
//!
//! 这里只放不碰板子的规则：掉线或开机之后按什么顺序试已保存网络、每次等多久、
//! 什么时候算一轮结束、什么时候开热点，以及热点开着的时候怎么继续重试。
//!
//! 时间由调用方推进：固件把主循环的一拍传进来，主机测试传可控的经过时长。
//! 这里不读墙上时钟，也不用真实的 30 秒或 60 秒等待。
//!
//! 一轮里每个候选最多试一次，每次最多等 [`CONNECT_WAIT`]；一轮失败后热点
//! 打开并留到重启，等 [`RETRY_INTERVAL`] 再开始下一轮。站点恢复成功就结束
//! 当前轮次，不因为别的网络信号更强再切；热点不会被关掉。
//!
//! 普通候选要求扫描可见；标记隐藏的记录即使扫描不可见也参与尝试。当前网络
//! 正常时什么都不做，掉线后先给它一次恢复机会，再按最近成功顺序试其他候选。

use std::time::Duration;

use crate::manage::{Credentials, NetworkId, SavedNetwork};
use crate::scan::{Security, VisibleNetwork};
use crate::CONNECT_WAIT;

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
    /// 还没迁移的旧版单条凭据。
    pub legacy: Option<&'a Credentials>,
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
    attempt: Option<Credentials>,
    attempt_elapsed: Duration,
    /// 这一轮已经拿到过扫描结果。
    scanned: bool,
    /// 这一轮已经请求过扫描。
    scan_requested: bool,
    /// 失败轮次结束之后经过的时间。
    waited: Duration,
    /// 热点已经被要求开启。留到重启，不会在这里关掉。
    hotspot: bool,
    /// 驱动里实际读到的热点状态。`hotspot` 为真而这里为假，说明重配 Wi-Fi
    /// 把 AP 停了，要尽快恢复，不能因为「已经要求过」就再也不管。
    ap_up: bool,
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
            attempt_elapsed: Duration::ZERO,
            scanned: false,
            scan_requested: false,
            waited: Duration::ZERO,
            hotspot: false,
            ap_up: false,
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
        if input.manual {
            // 手动优先：自动选择让位。手动有结论之后从这里重新开始；上一次
            // 失败留下的恢复目标也一起丢掉，不能在新手动操作期间插进来。
            self.attempt = None;
            self.attempt_elapsed = Duration::ZERO;
            self.tried.clear();
            self.scan_requested = false;
            self.scanned = false;
            self.forced = None;
            self.prefer_current = false;
            self.phase = Phase::Round;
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
            self.attempt_elapsed = Duration::ZERO;
        }
        // 热点已经要求开过，但驱动里现在没有它：重配 Wi-Fi 失败会把 AP 一起
        // 停掉。热点恢复优先于继续等扫描或等下一轮，否则管理入口一直不在，
        // 扫描又因为驱动停了永远等不到结果。等一次连接尝试结算之后再动，
        // 重配期间 AP 暂时不在是正常的。
        //
        // 这一条在「站点在线」之后也要跑：恢复成功时 `start_client` 可能因为
        // 当时读到的 AP 不在而选了 Client 模式；热点是已经要求过的入口，不能
        // 因为站点后来连上就永远不补。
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
            self.attempt_elapsed += elapsed;
            if self.attempt_elapsed < CONNECT_WAIT {
                return Action::None;
            }
            // 这个候选没拿到地址：本轮到下一个，不再重试它。
            self.attempt = None;
            self.attempt_elapsed = Duration::ZERO;
        }
        if let Some(credentials) = self.forced.take() {
            return self.begin_attempt(credentials);
        }
        if !self.has_candidates(input) {
            return self.exhausted();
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

    /// 驱动没接受这次自动配置。这个候选立刻算失败，下一拍换下一个。
    pub fn rejected(&mut self) {
        self.attempt = None;
        self.attempt_elapsed = Duration::ZERO;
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
        // 撤回目标可能还带着迁移前的安全类型（旧版凭据推断成 `wpa2`，记录
        // 已被协商结果校正成 `wpa-wpa2`）。只比身份会漏掉它，下一轮又会拿
        // 删掉的凭据去连；同名就丢掉这次例外，普通候选仍只按已保存列表选。
        // 这里拿不到记录密码，同名不同安全类型的另一条记录被忘记时也会一并
        // 丢掉撤回：宁可少一次例外，也不要复用已删除的凭据。
        if self
            .forced
            .as_ref()
            .is_some_and(|forced| forced.id() == *id || forced.ssid == id.ssid)
        {
            self.forced = None;
        }
        self.tried.retain(|tried| tried != id);
        if self
            .attempt
            .as_ref()
            .is_some_and(|attempt| attempt.id() == *id)
        {
            self.attempt = None;
            self.attempt_elapsed = Duration::ZERO;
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

    /// 这次开热点没成功。**保留**「热点要留着」的意图：管理入口是已经承诺过
    /// 的，不能因为一次重启失败就永远不补。只清掉实际状态，下一次按当前的
    /// 恢复间隔再试；连续失败会把这个间隔翻倍，封顶 [`HOTSPOT_RETRY_MAX`]，
    /// 免得每 5 秒把一条正常链路连同 Wi-Fi 一起重启。候选轮次照旧继续。
    pub fn hotspot_failed(&mut self) {
        self.ap_up = false;
        self.ap_waited = Duration::ZERO;
    }

    /// 驱动里实际的热点状态。重配 Wi-Fi 之后由固件每拍报告；已经要求开过而
    /// 现在不在时，[`Recovery::advance`] 会重新要求一次，直到它真的回来。
    ///
    /// 热点真的回来了就把恢复间隔复位：下一次意外丢失仍然可以很快补上。
    pub fn note_hotspot(&mut self, up: bool) {
        self.ap_up = up;
        if up {
            self.ap_waited = Duration::ZERO;
            self.ap_delay = HOTSPOT_RETRY;
            self.ap_restore_tried = false;
        }
    }

    /// 热点是不是已经该开着。开过之后一直是真，留到重启。
    pub fn wants_hotspot(&self) -> bool {
        self.hotspot
    }

    /// 热点是不是真的还在驱动里。`wants_hotspot` 为真而这里为假时，固件正在
    /// 恢复它；网页和圆屏按实际状态显示地址。
    pub fn hotspot_up(&self) -> bool {
        self.hotspot && self.ap_up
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
            trying: self.attempt.as_ref().map(|attempt| attempt.ssid.clone()),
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
        self.attempt_elapsed = Duration::ZERO;
        self.waited = Duration::ZERO;
    }

    fn begin_attempt(&mut self, credentials: Credentials) -> Action {
        self.tried.push(credentials.id());
        self.attempt = Some(credentials.clone());
        self.attempt_elapsed = Duration::ZERO;
        Action::Connect(credentials)
    }

    fn exhausted(&mut self) -> Action {
        self.phase = Phase::Waiting;
        self.waited = Duration::ZERO;
        self.attempt = None;
        self.attempt_elapsed = Duration::ZERO;
        self.scan_requested = false;
        if self.hotspot {
            Action::None
        } else {
            self.hotspot = true;
            Action::Hotspot
        }
    }

    /// 有没有任何还能试的候选：已保存的自动加入记录或旧版凭据。
    fn has_candidates(&self, input: &RecoveryInput<'_>) -> bool {
        input.networks.iter().any(|network| network.autojoin()) || input.legacy.is_some()
    }

    /// 还有没试过的普通候选时，这一轮要先拿到扫描结果。只有隐藏候选时不用扫。
    fn needs_scan(&self, input: &RecoveryInput<'_>) -> bool {
        let saved = input.networks.iter().any(|network| {
            network.autojoin() && !network.hidden() && !self.tried.contains(&network.id())
        });
        let legacy = input.legacy.is_some_and(|legacy| {
            !legacy.hidden
                && !self.tried.contains(&legacy.id())
                && !input
                    .networks
                    .iter()
                    .any(|network| network.ssid() == legacy.ssid)
        });
        saved || legacy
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
        if let Some(network) = input
            .networks
            .iter()
            .find(|network| network.autojoin() && self.eligible(network, input))
        {
            return Some(network.credentials());
        }
        if let Some(legacy) = input.legacy {
            let duplicate = input
                .networks
                .iter()
                .any(|network| network.ssid() == legacy.ssid);
            let tried = self.tried.contains(&legacy.id());
            let visible = legacy.hidden
                || input.visible.iter().any(|seen| {
                    seen.ssid == legacy.ssid && compatible_security(legacy.security, seen.security)
                });
            if !duplicate && !tried && visible {
                return Some(legacy.clone());
            }
        }
        None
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
/// 同一种网络在不同接入点上可能报成 WPA2、WPA/WPA2 或 WPA2/WPA3；旧版凭据
/// 按密码推断出的 `wpa2` 也要能接上这类接入点。两种类型必须属于同一族，且
/// 记录里的认证方式要能被扫描到的模式接受；WPA3 与 WPA2 互不冒充，开放网络
/// 只对开放网络。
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
mod tests {
    use super::*;
    use crate::manage::SavedNetwork;
    use crate::scan::Security;

    fn network(ssid: &str, hidden: bool, autojoin: bool, last_success: u64) -> SavedNetwork {
        SavedNetwork::new(
            &Credentials::with_security(ssid, "pass", Security::Wpa2Personal, hidden),
            autojoin,
            last_success,
        )
    }

    fn seen(ssid: &str) -> VisibleNetwork {
        VisibleNetwork {
            ssid: ssid.to_string(),
            security: Security::Wpa2Personal,
            signal: -50,
        }
    }

    struct Board {
        recovery: Recovery,
        networks: Vec<SavedNetwork>,
        visible: Vec<VisibleNetwork>,
        online: bool,
        manual: bool,
        current: Option<NetworkId>,
        legacy: Option<Credentials>,
        ap_up: bool,
    }

    impl Board {
        fn new(networks: Vec<SavedNetwork>, visible: &[&str]) -> Self {
            Self {
                recovery: Recovery::new(),
                networks,
                visible: visible.iter().map(|ssid| seen(ssid)).collect(),
                online: false,
                manual: false,
                current: None,
                legacy: None,
                ap_up: false,
            }
        }

        fn step(&mut self, elapsed: Duration) -> Action {
            let input = RecoveryInput {
                online: self.online,
                manual: self.manual,
                visible: &self.visible,
                networks: &self.networks,
                legacy: self.legacy.as_ref(),
                current: self.current.as_ref(),
                ap_up: self.ap_up,
            };
            self.recovery.advance(elapsed, &input)
        }

        /// 驱动接受了开热点的动作：AP 真的起来了。
        fn ap_started(&mut self) {
            self.ap_up = true;
            self.recovery.note_hotspot(true);
        }

        /// 这一轮先扫一次，再拿结果。
        fn scan(&mut self) {
            assert_eq!(self.step(Duration::ZERO), Action::Scan);
            self.recovery.scanned();
        }
    }

    #[test]
    fn a_fresh_board_without_candidates_opens_the_hotspot() {
        let mut board = Board::new(Vec::new(), &[]);
        assert_eq!(board.step(Duration::ZERO), Action::Hotspot);
        assert!(board.recovery.wants_hotspot());
        board.ap_started();
        assert!(board.recovery.hotspot_up());
        // 热点留着：下一轮没有候选也不会重复要求开。
        assert_eq!(board.step(RETRY_INTERVAL), Action::None);
        assert!(board.recovery.wants_hotspot());
    }

    // 重配 Wi-Fi 失败把 AP 停掉：即使已经要求开过，也要按实际状态恢复。
    #[test]
    fn a_hotspot_that_vanished_is_restored() {
        let mut board = Board::new(Vec::new(), &[]);
        assert_eq!(board.step(Duration::ZERO), Action::Hotspot);
        board.ap_started();
        // 驱动报 AP 已经不在（例如 esp_wifi_start 返回 ESP_ERR_NO_MEM）。
        board.ap_up = false;
        assert_eq!(board.step(HOTSPOT_RETRY / 2), Action::None);
        assert_eq!(board.step(HOTSPOT_RETRY / 2), Action::Hotspot);
        // 恢复成功之后不再重复要求。
        board.ap_started();
        assert_eq!(board.step(HOTSPOT_RETRY * 2), Action::None);
        assert!(board.recovery.hotspot_up());
    }

    // 恢复热点本身失败：意图要保留，不能等 60 秒或等站点连上之后永远不补。
    #[test]
    fn a_failed_hotspot_restore_keeps_the_intent_and_retries() {
        let mut board = Board::new(Vec::new(), &[]);
        assert_eq!(board.step(Duration::ZERO), Action::Hotspot);
        board.ap_started();
        // 重配失败：AP 不在了，热点也没开起来。
        board.ap_up = false;
        board.recovery.hotspot_failed();
        assert!(board.recovery.wants_hotspot());
        assert!(!board.recovery.hotspot_up());
        assert_eq!(board.step(HOTSPOT_RETRY), Action::Hotspot);
        // 这次开成了。
        board.ap_started();
        assert!(board.recovery.hotspot_up());
    }

    // 恢复热点连续失败：每次都要再等更久，避免每 5 秒把一条在线链路连同
    // Wi-Fi 一起重启。热点真的回来之后间隔复位。
    #[test]
    fn repeated_hotspot_failures_wait_longer_each_time() {
        let mut board = Board::new(Vec::new(), &[]);
        assert_eq!(board.step(Duration::ZERO), Action::Hotspot);
        board.ap_started();
        // 第一次丢失：5 秒后要求恢复，没成。
        board.ap_up = false;
        assert_eq!(board.step(HOTSPOT_RETRY), Action::Hotspot);
        board.recovery.hotspot_failed();
        // 第二次丢失也失败：下一次要等 10 秒。
        assert_eq!(board.step(HOTSPOT_RETRY), Action::Hotspot);
        board.recovery.hotspot_failed();
        assert_eq!(board.step(HOTSPOT_RETRY), Action::None);
        assert_eq!(board.step(HOTSPOT_RETRY), Action::Hotspot);
        // 起来了：间隔回到最短，下一次丢失仍能很快补上。
        board.ap_started();
        board.ap_up = false;
        assert_eq!(board.step(HOTSPOT_RETRY), Action::Hotspot);
    }

    // 站点恢复成功之后，曾经要求过的热点如果不在，也要补回来。
    #[test]
    fn an_online_link_still_restores_a_missing_required_hotspot() {
        let mut board = Board::new(vec![network("Home", false, true, 1)], &["Home"]);
        assert_eq!(board.step(Duration::ZERO), Action::Scan);
        board.recovery.scanned();
        assert!(matches!(board.step(Duration::ZERO), Action::Connect(_)));
        assert_eq!(board.step(CONNECT_WAIT), Action::Hotspot);
        board.ap_started();
        board.online = true;
        assert_eq!(board.step(Duration::ZERO), Action::None);
        // 下一次重配把 AP 停了，站点仍在线。
        board.ap_up = false;
        assert_eq!(board.step(HOTSPOT_RETRY), Action::Hotspot);
        board.ap_started();
        assert!(board.recovery.hotspot_up());
        assert_eq!(board.recovery.status().phase, AutoPhase::Online);
    }

    #[test]
    fn candidates_are_tried_most_recent_first_and_each_only_once() {
        let mut board = Board::new(
            vec![
                network("Cafe", false, true, 9),
                network("Home", false, true, 4),
            ],
            &["Cafe", "Home"],
        );
        board.scan();
        assert_eq!(
            board.step(Duration::ZERO),
            Action::Connect(Credentials::with_security(
                "Cafe",
                "pass",
                Security::Wpa2Personal,
                false
            ))
        );
        // 每次最多等 30 秒；还没到就继续等同一个候选。
        assert_eq!(board.step(CONNECT_WAIT / 2), Action::None);
        assert_eq!(
            board.step(CONNECT_WAIT / 2),
            Action::Connect(Credentials::with_security(
                "Home",
                "pass",
                Security::Wpa2Personal,
                false
            ))
        );
        assert_eq!(board.step(CONNECT_WAIT), Action::Hotspot);
        assert!(board.recovery.wants_hotspot());
        board.ap_started();
        assert!(board.recovery.hotspot_up());
    }

    #[test]
    fn an_invisible_regular_network_is_skipped_but_a_hidden_one_is_tried() {
        let mut board = Board::new(
            vec![
                network("Elsewhere", false, true, 9),
                network("Hidden", true, true, 4),
            ],
            &[],
        );
        board.scan();
        assert_eq!(
            board.step(Duration::ZERO),
            Action::Connect(Credentials::with_security(
                "Hidden",
                "pass",
                Security::Wpa2Personal,
                true
            ))
        );
        assert_eq!(board.step(CONNECT_WAIT), Action::Hotspot);
        board.ap_started();
    }

    #[test]
    fn a_disabled_autojoin_record_is_not_a_candidate() {
        let mut board = Board::new(vec![network("Home", false, false, 9)], &["Home"]);
        assert_eq!(board.step(Duration::ZERO), Action::Hotspot);
        board.ap_started();
        assert!(!board.recovery.status().trying.is_some());
    }

    #[test]
    fn an_online_link_is_never_roamed_for_a_stronger_network() {
        let mut board = Board::new(
            vec![
                network("Stronger", false, true, 9),
                network("Home", false, true, 4),
            ],
            &["Stronger", "Home"],
        );
        board.online = true;
        board.current = Some(NetworkId::new("Home", Security::Wpa2Personal));
        for _ in 0..3 {
            assert_eq!(board.step(CONNECT_WAIT), Action::None);
        }
        assert_eq!(board.recovery.status().phase, AutoPhase::Online);
    }

    #[test]
    fn a_drop_gives_the_current_network_the_first_chance() {
        let mut board = Board::new(
            vec![
                network("Cafe", false, true, 9),
                network("Home", false, true, 4),
            ],
            &["Cafe", "Home"],
        );
        board.online = true;
        board.current = Some(NetworkId::new("Home", Security::Wpa2Personal));
        assert_eq!(board.step(Duration::ZERO), Action::None);
        board.online = false;
        board.scan();
        assert_eq!(
            board.step(Duration::ZERO),
            Action::Connect(Credentials::with_security(
                "Home",
                "pass",
                Security::Wpa2Personal,
                false
            ))
        );
    }

    #[test]
    fn a_failed_round_waits_sixty_seconds_before_trying_again() {
        let mut board = Board::new(vec![network("Home", false, true, 1)], &["Home"]);
        board.scan();
        assert!(matches!(board.step(Duration::ZERO), Action::Connect(_)));
        assert_eq!(board.step(CONNECT_WAIT), Action::Hotspot);
        board.ap_started();
        assert_eq!(board.recovery.status().phase, AutoPhase::Waiting);
        assert_eq!(board.recovery.status().retry_in, Some(60));
        assert_eq!(board.step(Duration::from_secs(59)), Action::None);
        assert_eq!(board.recovery.status().retry_in, Some(1));
        // 60 秒后开始下一轮：重新扫描，然后重试同一个候选。
        assert_eq!(board.step(Duration::from_secs(1)), Action::Scan);
        board.recovery.scanned();
        assert!(matches!(board.step(Duration::ZERO), Action::Connect(_)));
        // 热点在恢复成功后也不会被要求关掉。
        assert!(board.recovery.wants_hotspot());
        assert!(board.recovery.hotspot_up());
    }

    #[test]
    fn a_manual_operation_holds_back_automatic_selection() {
        let mut board = Board::new(vec![network("Home", false, true, 1)], &["Home"]);
        board.scan();
        board.manual = true;
        assert_eq!(board.step(CONNECT_WAIT), Action::None);
        board.manual = false;
        assert_eq!(board.step(Duration::ZERO), Action::Scan);
        board.recovery.scanned();
        assert!(matches!(board.step(Duration::ZERO), Action::Connect(_)));
    }

    #[test]
    fn a_failed_manual_switch_restores_the_previous_network_first() {
        let mut board = Board::new(
            vec![
                network("Home", false, false, 4),
                network("Cafe", false, true, 9),
            ],
            &["Home", "Cafe"],
        );
        // Home 关闭了自动加入，但手动换网失败后允许本次恢复用它。
        board.recovery.restore_first(Credentials::with_security(
            "Home",
            "pass",
            Security::Wpa2Personal,
            false,
        ));
        // 恢复目标不要求扫描可见：先直接试它。
        assert_eq!(
            board.step(Duration::ZERO),
            Action::Connect(Credentials::with_security(
                "Home",
                "pass",
                Security::Wpa2Personal,
                false
            ))
        );
        // 恢复也失败：之后要扫描，再按普通规则只试允许自动加入的 Cafe。
        assert_eq!(board.step(CONNECT_WAIT), Action::Scan);
        board.recovery.scanned();
        assert_eq!(
            board.step(CONNECT_WAIT),
            Action::Connect(Credentials::with_security(
                "Cafe",
                "pass",
                Security::Wpa2Personal,
                false
            ))
        );
        assert_eq!(board.step(CONNECT_WAIT), Action::Hotspot);
        board.ap_started();
    }

    #[test]
    fn only_hidden_candidates_need_no_scan() {
        let mut board = Board::new(vec![network("Hidden", true, true, 1)], &[]);
        assert!(matches!(board.step(Duration::ZERO), Action::Connect(_)));
    }

    #[test]
    fn a_legacy_credential_participates_until_it_is_migrated() {
        let mut board = Board::new(Vec::new(), &["Home"]);
        board.legacy = Some(Credentials::new("Home", "old-pass"));
        board.scan();
        assert_eq!(
            board.step(Duration::ZERO),
            Action::Connect(Credentials::new("Home", "old-pass"))
        );
        board.legacy = None;
        assert_eq!(board.step(CONNECT_WAIT), Action::Hotspot);
        board.ap_started();
    }

    // 板上复现：旧版凭据按密码推断成 wpa2，接入点报 wpa-wpa2。同一族必须
    // 能试，否则旧配置永远连不上，只能开热点。
    #[test]
    fn a_legacy_wpa2_credential_tries_a_wpa_wpa2_access_point() {
        let mut board = Board::new(Vec::new(), &[]);
        board.visible.push(VisibleNetwork {
            ssid: "Home".to_string(),
            security: Security::WpaWpa2Personal,
            signal: -60,
        });
        board.legacy = Some(Credentials::new("Home", "old-pass"));
        board.scan();
        assert_eq!(
            board.step(Duration::ZERO),
            Action::Connect(Credentials::new("Home", "old-pass"))
        );
    }

    #[test]
    fn security_families_do_not_impersonate_each_other() {
        use Security::*;
        assert!(compatible_security(Wpa2Personal, WpaWpa2Personal));
        assert!(compatible_security(Wpa2Personal, Wpa2Wpa3Personal));
        assert!(compatible_security(Wpa3Personal, Wpa2Wpa3Personal));
        assert!(!compatible_security(Wpa2Personal, Wpa3Personal));
        assert!(!compatible_security(Wpa3Personal, Wpa2Personal));
        assert!(!compatible_security(Open, Wpa2Personal));
        assert!(!compatible_security(Wpa2Personal, Open));
        assert!(!compatible_security(Wep, Wpa2Personal));
    }

    // 本次开机在线过，掉线后候选全部失败，热点仍要开；恢复成功后热点留着。
    #[test]
    fn a_late_drop_opens_the_hotspot_and_recovery_keeps_it() {
        let mut board = Board::new(vec![network("Home", false, true, 1)], &["Home"]);
        board.online = true;
        board.current = Some(NetworkId::new("Home", Security::Wpa2Personal));
        assert_eq!(board.step(Duration::ZERO), Action::None);
        board.online = false;
        board.scan();
        assert!(matches!(board.step(Duration::ZERO), Action::Connect(_)));
        assert_eq!(board.step(CONNECT_WAIT), Action::Hotspot);
        board.ap_started();
        assert!(board.recovery.wants_hotspot());
        // 60 秒后下一轮连上：热点不被要求关掉。
        assert_eq!(board.step(RETRY_INTERVAL), Action::Scan);
        board.recovery.scanned();
        assert!(matches!(board.step(Duration::ZERO), Action::Connect(_)));
        board.online = true;
        assert_eq!(board.step(Duration::ZERO), Action::None);
        assert!(board.recovery.wants_hotspot());
        assert!(board.recovery.hotspot_up());
        assert_eq!(board.recovery.status().phase, AutoPhase::Online);
    }

    // 撤回目标还没用上就被忘记：这一轮不能再把它交给驱动。撤回凭据可能
    // 带着迁移前的安全类型，身份对不上也要按同名丢掉。
    #[test]
    fn a_forgotten_restore_target_is_not_tried() {
        let mut board = Board::new(vec![network("Cafe", false, true, 9)], &["Cafe"]);
        board.recovery.restore_first(Credentials::with_security(
            "Home",
            "pass",
            Security::Wpa2Personal,
            false,
        ));
        board
            .recovery
            .forget(&NetworkId::new("Home", Security::WpaWpa2Personal), false);
        // 这一轮先扫一次，然后只按普通规则试 Cafe。
        assert_eq!(board.step(Duration::ZERO), Action::Scan);
        board.recovery.scanned();
        assert_eq!(
            board.step(Duration::ZERO),
            Action::Connect(Credentials::with_security(
                "Cafe",
                "pass",
                Security::Wpa2Personal,
                false
            ))
        );
    }

    // 已保存记录存的是 `wpa2`，接入点报 `wpa-wpa2`：同一族里唯一可见的
    // 接入点必须能轮到，否则掉线后只能开热点。
    #[test]
    fn a_saved_wpa2_record_tries_its_visible_mixed_access_point() {
        let mut board = Board::new(vec![network("Home", false, true, 1)], &[]);
        board.visible.push(VisibleNetwork {
            ssid: "Home".to_string(),
            security: Security::WpaWpa2Personal,
            signal: -60,
        });
        board.scan();
        assert_eq!(
            board.step(Duration::ZERO),
            Action::Connect(Credentials::with_security(
                "Home",
                "pass",
                Security::Wpa2Personal,
                false
            ))
        );
    }

    // 记录是 WPA3、接入点只报 WPA2：不是同一族，不能拿它去试。
    #[test]
    fn a_saved_wpa3_record_skips_a_wpa2_only_access_point() {
        let mut board = Board::new(
            vec![SavedNetwork::new(
                &Credentials::with_security("Home", "pass", Security::Wpa3Personal, false),
                true,
                1,
            )],
            &[],
        );
        board.visible.push(VisibleNetwork {
            ssid: "Home".to_string(),
            security: Security::Wpa2Personal,
            signal: -40,
        });
        board.scan();
        assert_eq!(board.step(Duration::ZERO), Action::Hotspot);
    }
}
