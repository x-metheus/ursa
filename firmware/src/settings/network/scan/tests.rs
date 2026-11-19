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
