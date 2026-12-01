use std::mem;

use super::super::autojoin::{HOTSPOT_RETRY, RETRY_INTERVAL};
use super::super::manage::{Link, Outcome, SavedNetwork};
use super::super::{portal_line, Security, CONNECT_WAIT};
use super::*;

const STATION_IP: Ipv4Addr = Ipv4Addr::new(192, 168, 10, 58);
const HOTSPOT_IP: Ipv4Addr = Ipv4Addr::new(192, 168, 4, 1);

#[derive(Default)]
struct Store {
    saved: Vec<SavedNetwork>,
    writes: usize,
    refuses_write: bool,
}

impl CredentialStore for Store {
    fn load(&self) -> Result<Vec<SavedNetwork>, String> {
        Ok(self.saved.clone())
    }

    fn save(&mut self, networks: &[SavedNetwork]) -> Result<(), String> {
        self.writes += 1;
        if self.refuses_write {
            return Err("store full".into());
        }
        self.saved = networks.to_vec();
        Ok(())
    }
}

#[derive(Debug, Eq, PartialEq)]
enum Call {
    Configure(RadioMode, Option<Credentials>),
    Scan,
    StopScan,
    ClearScanResults,
}

#[derive(Default)]
struct FakeRadio {
    station: StationObservation,
    hotspot: HotspotObservation,
    reject: bool,
    refuse_scan: bool,
    scan: Option<ScanResult>,
    calls: Vec<Call>,
}

impl Radio for FakeRadio {
    fn configure(&mut self, mode: RadioMode, credentials: Option<&Credentials>) -> Option<u32> {
        self.calls.push(Call::Configure(mode, credentials.cloned()));
        // Restart can leave the old IP and association in the observations until ESP events arrive.
        self.hotspot.started = !self.reject && mode == RadioMode::StationAndHotspot;
        self.hotspot.address = Some(HOTSPOT_IP);
        (!self.reject).then_some(self.station.ip_serial)
    }

    fn station(&self) -> StationObservation {
        self.station
    }

    fn signal(&self) -> Option<i16> {
        Some(-57)
    }

    fn hotspot(&self) -> HotspotObservation {
        self.hotspot
    }

    fn start_scan(&mut self) -> bool {
        self.calls.push(Call::Scan);
        !self.refuse_scan
    }

    fn scan_result(&mut self) -> ScanResult {
        self.scan.take().unwrap_or(ScanResult::Pending)
    }

    fn stop_scan(&mut self) {
        self.calls.push(Call::StopScan);
        self.scan = None;
    }

    fn clear_scan_results(&mut self) {
        self.calls.push(Call::ClearScanResults);
    }
}

struct Device {
    wifi: WifiLifecycle<Store>,
    radio: FakeRadio,
    now: Instant,
    demand: ScanDemand,
}

impl Device {
    fn new(saved: Vec<SavedNetwork>) -> Self {
        let mut radio = FakeRadio::default();
        let now = Instant::now();
        let store = Store {
            saved,
            ..Store::default()
        };
        let wifi = WifiLifecycle::new(Provision::new(store), &mut radio, now);
        assert_eq!(radio.calls, [Call::Configure(RadioMode::Station, None)]);
        radio.calls.clear();
        Self {
            wifi,
            radio,
            now,
            demand: ScanDemand {
                presence: Presence::Away,
                refresh: false,
            },
        }
    }

    fn poll(&mut self, elapsed: Duration) -> WifiUpdate {
        self.now += elapsed;
        let update = self.wifi.poll(&mut self.radio, self.now, self.demand);
        self.demand.refresh = false;
        update
    }

    fn request(&mut self, credentials: Credentials) {
        self.wifi
            .settings_mut()
            .request(credentials)
            .expect("test credentials are valid");
    }

    fn assign_ip(&mut self) {
        self.radio.station.connected = true;
        self.radio.station.address = Some(STATION_IP);
        self.radio.station.ip_serial = self.radio.station.ip_serial.wrapping_add(1);
    }

    fn calls(&mut self) -> Vec<Call> {
        mem::take(&mut self.radio.calls)
    }
}

fn saved(name: &str, hidden: bool, order: u64) -> SavedNetwork {
    let credentials = Credentials::with_security(name, "password", Security::Wpa2Personal, hidden);
    SavedNetwork::new(&credentials, true, order)
}

fn access_point(ssid: &str, signal: i16) -> AccessPoint {
    AccessPoint {
        ssid: ssid.into(),
        security: Security::Wpa2Personal,
        signal,
    }
}

#[test]
fn a_manual_attempt_uses_one_fresh_address_for_saving_display_and_voice() {
    let candidate = saved("Saved", true, 1);
    let mut device = Device::new(vec![candidate]);
    device.radio.station = StationObservation {
        connected: true,
        address: Some(STATION_IP),
        ip_serial: u32::MAX,
    };
    let manual = Credentials::new("Manual", "password");
    device.request(manual.clone());

    let waiting = device.poll(CONNECT_WAIT);
    assert_eq!(
        device.calls(),
        [Call::Configure(RadioMode::Station, Some(manual.clone()))]
    );
    assert_eq!(waiting.link, Some(LinkPhase::Connecting));
    assert!(waiting.busy);
    let status = device.wifi.settings().status();
    assert_eq!(status.address, None);
    assert_eq!(status.signal, None);
    assert_eq!(portal_line(waiting.hotspot, status.address), "打开");
    assert!(!device.wifi.station_ready(&device.radio));
    assert_eq!(device.wifi.settings().saved_networks().len(), 1);

    device.assign_ip();
    device.radio.station.connected = false;
    assert_eq!(
        device.poll(Duration::ZERO).link,
        Some(LinkPhase::Connecting)
    );
    device.radio.station.connected = true;
    device.radio.station.address = Some(Ipv4Addr::new(169, 254, 1, 1));
    assert_eq!(
        device.poll(Duration::ZERO).link,
        Some(LinkPhase::Connecting)
    );
    device.radio.station.address = Some(STATION_IP);
    assert_eq!(device.poll(Duration::ZERO).link, Some(LinkPhase::Online));
    assert!(device.wifi.station_ready(&device.radio));
    let status = device.wifi.settings().status();
    assert_eq!(status.address, Some(STATION_IP));
    assert_eq!(status.signal, Some(-57));
    assert_eq!(
        device.wifi.settings().saved_networks()[0].credentials(),
        manual
    );
}

#[test]
fn recovery_scans_while_away_and_times_each_candidate_from_its_own_start() {
    let recent = saved("Recent", false, 2);
    let older = saved("Older", false, 1);
    let mut device = Device::new(vec![older.clone(), recent.clone()]);
    device.poll(Duration::ZERO);
    assert_eq!(device.calls(), [Call::Scan]);
    assert!(device.wifi.scan_snapshot().0.scanning);
    device.radio.scan = Some(ScanResult::Complete {
        access_points: vec![access_point("Recent", -79), access_point("Older", -46)],
        truncated: false,
    });
    device.poll(Duration::from_secs(10));
    assert!(!device.wifi.scan_snapshot().0.scanning);
    device.radio.reject = true;
    assert_eq!(device.poll(Duration::ZERO).link, Some(LinkPhase::Failed));
    assert_eq!(
        device.calls(),
        [Call::Configure(
            RadioMode::Station,
            Some(recent.credentials())
        )]
    );
    device.radio.reject = false;
    assert_eq!(device.poll(CONNECT_WAIT).link, Some(LinkPhase::Connecting));
    assert_eq!(
        device.calls(),
        [Call::Configure(
            RadioMode::Station,
            Some(older.credentials())
        )]
    );
    assert_eq!(device.wifi.settings().status().link, Link::Connecting);

    device.radio.station.connected = true;
    device.radio.station.address = Some(STATION_IP);
    assert_eq!(
        device.poll(CONNECT_WAIT - Duration::from_millis(1)).link,
        Some(LinkPhase::Connecting)
    );
    assert!(device.calls().is_empty());
    let update = device.poll(Duration::from_millis(1));
    assert_eq!(update.link, Some(LinkPhase::Failed));
    assert_eq!(update.hotspot, Hotspot::Up(HOTSPOT_IP));
    assert!(update.show_qr);
    assert_eq!(
        device.calls(),
        [Call::Configure(RadioMode::StationAndHotspot, None)]
    );
    device.assign_ip();
    device.poll(Duration::ZERO);
    assert_eq!(device.wifi.settings().status().address, None);
    assert!(!device.wifi.station_ready(&device.radio));
    assert_eq!(device.wifi.settings_mut().store_mut().writes, 0);
    device.poll(RETRY_INTERVAL);
    assert_eq!(device.calls(), [Call::Scan]);
}

#[test]
fn forgetting_the_current_network_retries_the_clear_before_consuming_requests() {
    let mut device = Device::new(Vec::new());
    device.poll(Duration::ZERO);
    let home = Credentials::new("Home", "password");
    device.request(home.clone());
    device.poll(Duration::ZERO);
    device.assign_ip();
    device.poll(Duration::ZERO);
    device.calls();

    device
        .wifi
        .settings_mut()
        .forget(&home.id())
        .expect("saved network");
    assert!(!device.wifi.station_ready(&device.radio));
    let next = Credentials::new("Next", "password");
    device.request(next.clone());
    device.demand.presence = Presence::Visible;
    device.radio.reject = true;
    let update = device.poll(Duration::ZERO);
    assert_eq!(
        device.calls(),
        [Call::Configure(RadioMode::StationAndHotspot, None)]
    );
    assert_eq!(update.hotspot, Hotspot::Down);
    assert!(update.busy);
    assert_eq!(device.wifi.settings().status().address, None);
    assert!(device.wifi.settings().saved_networks().is_empty());
    assert!(device.wifi.settings_mut().store_mut().saved.is_empty());

    for seconds in [1, 2, 4, 8, 16, 30, 30] {
        device.poll(Duration::from_secs(seconds) - Duration::from_millis(1));
        assert!(device.calls().is_empty());
        device.poll(Duration::from_millis(1));
        assert_eq!(
            device.calls(),
            [Call::Configure(RadioMode::StationAndHotspot, None)]
        );
    }
    device.radio.reject = false;
    assert!(device.poll(FORGET_RETRY_MAX).busy);
    assert_eq!(
        device.calls(),
        [
            Call::Configure(RadioMode::StationAndHotspot, None),
            Call::Configure(RadioMode::StationAndHotspot, Some(next)),
        ]
    );
    assert!(device.wifi.settings().saved_networks().is_empty());
    assert_eq!(device.wifi.settings().status().address, None);
}

#[test]
fn forgetting_a_different_security_keeps_the_restore_target() {
    let home = Credentials::with_security("Home", "password", Security::Wpa2Personal, true);
    let other = Credentials::with_security("Home", "password", Security::Wpa3Personal, true);
    let mut device = Device::new(vec![
        SavedNetwork::new(&home, false, 1),
        SavedNetwork::new(&other, false, 0),
    ]);
    device.request(home.clone());
    device.poll(Duration::ZERO);
    device.assign_ip();
    device.poll(Duration::ZERO);
    device.calls();

    let target = Credentials::new("Away", "password");
    device.request(target.clone());
    device
        .wifi
        .settings_mut()
        .forget(&other.id())
        .expect("saved network with a different security type");
    device.poll(Duration::ZERO);
    assert_eq!(
        device.calls(),
        [Call::Configure(RadioMode::Station, Some(target))]
    );
    device.poll(CONNECT_WAIT);
    assert_eq!(
        device.calls(),
        [Call::Configure(RadioMode::Station, Some(home.clone()))]
    );
    device.assign_ip();
    device.poll(Duration::ZERO);
    assert_eq!(device.wifi.settings().current_id(), Some(home.id()));
    let last = device
        .wifi
        .settings()
        .last_attempt()
        .expect("manual attempt recorded");
    assert_eq!(last.ssid, "Away");
    assert_eq!(last.outcome, Outcome::TimedOut);
}

fn device_with_unsaved_live_password() -> Device {
    let mut device = Device::new(Vec::new());
    device.poll(Duration::ZERO);
    let home = Credentials::new("Home", "old-password");
    device.request(home.clone());
    device.poll(Duration::ZERO);
    device.assign_ip();
    device.poll(Duration::ZERO);
    device.wifi.settings_mut().store_mut().refuses_write = true;
    device
        .wifi
        .settings_mut()
        .request_password(&home.id(), "new-password")
        .expect("saved network");
    device.poll(Duration::ZERO);
    device.assign_ip();
    device.poll(Duration::ZERO);
    device.calls();
    assert!(device.wifi.settings().status().save_failed);
    assert_eq!(
        device.wifi.settings().saved_networks()[0].credentials(),
        home
    );
    device.radio.hotspot.started = false;
    device
}

#[test]
fn restarting_a_missing_hotspot_uses_the_password_that_connected() {
    let mut device = device_with_unsaved_live_password();
    let missing = device.poll(HOTSPOT_RETRY / 2);
    assert_eq!(
        missing.hotspot,
        Hotspot::Down,
        "even with a stale AP address"
    );
    assert!(device.calls().is_empty());
    let restarting = device.poll(HOTSPOT_RETRY / 2);
    assert_eq!(restarting.hotspot, Hotspot::Up(HOTSPOT_IP));
    assert_eq!(restarting.link, Some(LinkPhase::Connecting));
    assert_eq!(
        device.calls(),
        [Call::Configure(
            RadioMode::StationAndHotspot,
            Some(Credentials::new("Home", "new-password")),
        )]
    );
    assert_eq!(device.wifi.settings().status().address, None);
    assert!(!device.wifi.station_ready(&device.radio));
    device.assign_ip();
    assert_eq!(device.poll(Duration::ZERO).link, Some(LinkPhase::Online));
    assert_eq!(device.wifi.settings_mut().store_mut().writes, 2);
    assert!(device.wifi.settings().status().save_failed);
}

#[test]
fn failed_hotspot_restart_retries_the_live_password_once() {
    for rejects_configuration in [true, false] {
        let mut device = device_with_unsaved_live_password();
        let live = Credentials::new("Home", "new-password");
        device.radio.reject = rejects_configuration;
        device.poll(HOTSPOT_RETRY);
        assert_eq!(
            device.calls(),
            [Call::Configure(
                RadioMode::StationAndHotspot,
                Some(live.clone())
            )]
        );
        device.radio.reject = false;
        device.poll(if rejects_configuration {
            Duration::ZERO
        } else {
            CONNECT_WAIT
        });
        assert_eq!(
            device.calls(),
            [Call::Configure(RadioMode::StationAndHotspot, Some(live))]
        );
        device.assign_ip();
        device.poll(Duration::ZERO);
        assert!(device.wifi.station_ready(&device.radio));
    }
}

#[test]
fn forgetting_the_network_cancels_pending_hotspot_restore() {
    let mut device = device_with_unsaved_live_password();
    device.radio.reject = true;
    device.poll(HOTSPOT_RETRY);
    device.calls();
    device.wifi.settings_mut().store_mut().refuses_write = false;
    device
        .wifi
        .settings_mut()
        .forget(&Credentials::new("Home", "old-password").id())
        .unwrap();
    device.radio.reject = false;
    device.poll(HOTSPOT_RETRY);
    assert_eq!(
        device.calls(),
        [Call::Configure(RadioMode::StationAndHotspot, None)]
    );
}

#[test]
fn leaving_the_page_and_a_manual_connection_cancel_and_release_scans() {
    let mut device = Device::new(Vec::new());
    device.poll(Duration::ZERO);
    device.calls();
    device.demand.presence = Presence::Visible;
    device.poll(Duration::ZERO);
    assert_eq!(device.calls(), [Call::Scan]);
    device.demand.presence = Presence::Background;
    device.poll(Duration::ZERO);
    assert_eq!(device.calls(), [Call::StopScan, Call::ClearScanResults]);
    assert!(!device.wifi.scan_snapshot().0.scanning);

    device.demand.presence = Presence::Visible;
    device.poll(Duration::ZERO);
    let connect = Credentials::new("Home", "password");
    device.request(connect.clone());
    device.demand.refresh = true;
    device.poll(Duration::ZERO);
    assert_eq!(
        device.calls(),
        [
            Call::Scan,
            Call::StopScan,
            Call::ClearScanResults,
            Call::Configure(RadioMode::StationAndHotspot, Some(connect)),
        ]
    );
    device.poll(CONNECT_WAIT);
    assert_eq!(
        device
            .wifi
            .settings()
            .last_attempt()
            .map(|last| last.outcome),
        Some(Outcome::TimedOut)
    );
    assert_eq!(device.calls(), [Call::Scan]);
}

#[test]
fn scans_release_driver_records_after_failure_timeout_and_truncation() {
    let mut device = Device::new(Vec::new());
    device.poll(Duration::ZERO);
    device.calls();
    device.demand.presence = Presence::Visible;
    device.radio.refuse_scan = true;
    device.poll(Duration::ZERO);
    assert_eq!(device.calls(), [Call::Scan, Call::ClearScanResults]);
    assert!(device.wifi.scan_snapshot().0.failed);

    device.radio.refuse_scan = false;
    device.demand.refresh = true;
    device.poll(Duration::ZERO);
    device.radio.scan = Some(ScanResult::Failed);
    device.poll(Duration::ZERO);
    assert_eq!(
        device.calls(),
        [Call::Scan, Call::StopScan, Call::ClearScanResults]
    );
    assert!(device.wifi.scan_snapshot().0.failed);

    device.demand.refresh = true;
    device.poll(Duration::ZERO);
    device.poll(SCAN_LIMIT);
    assert_eq!(
        device.calls(),
        [Call::Scan, Call::StopScan, Call::ClearScanResults]
    );
    assert!(device.wifi.scan_snapshot().0.failed);

    device.demand.refresh = true;
    device.poll(Duration::ZERO);
    device.radio.scan = Some(ScanResult::Complete {
        access_points: vec![access_point("Cafe", -60), access_point("Cafe", -40)],
        truncated: true,
    });
    device.poll(Duration::ZERO);
    assert_eq!(device.calls(), [Call::Scan, Call::ClearScanResults]);
    let (version, networks) = device.wifi.scan_snapshot();
    assert!(!version.scanning && !version.failed);
    assert_eq!(networks.len(), 1);
    assert_eq!(networks[0].signal, -40);
}
