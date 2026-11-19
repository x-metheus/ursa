use super::super::manage::SavedNetwork;
use super::super::scan::Security;
use super::*;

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
