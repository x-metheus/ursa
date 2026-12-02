//! 设备 Wi-Fi 生命周期。主循环提供时间，驱动提供配置、地址事件与扫描结果。

use std::net::Ipv4Addr;
use std::time::{Duration, Instant};

use super::autojoin::{Action, Recovery, RecoveryInput};
use super::manage::{CredentialStore, Credentials, Provision};
use super::scan::{merge, AccessPoint, Presence, ScanSchedule, VisibleNetwork};
use super::{hotspot_state, link_phase, usable_station_address, Hotspot, LinkPhase};

/// 忘记当前网络后，清站点配置失败时的退避范围。
const FORGET_RETRY_MIN: Duration = Duration::from_secs(1);
const FORGET_RETRY_MAX: Duration = Duration::from_secs(30);
/// 扫描完成事件丢失时，停止扫描并释放驱动记录。
const SCAN_LIMIT: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RadioMode {
    Station,
    StationAndHotspot,
}

/// 同一次站点观察中的关联、网卡地址与 DHCP 事件序号。
#[derive(Clone, Copy, Debug, Default)]
pub struct StationObservation {
    pub connected: bool,
    pub address: Option<Ipv4Addr>,
    pub ip_serial: u32,
}

/// 热点的启动事件和地址是独立的，已停止的网卡上可能还读得到旧地址。
#[derive(Clone, Copy, Debug, Default)]
pub struct HotspotObservation {
    pub started: bool,
    pub address: Option<Ipv4Addr>,
}

#[derive(Debug)]
pub enum ScanResult {
    Pending,
    Complete {
        access_points: Vec<AccessPoint>,
        truncated: bool,
    },
    Failed,
}

/// Wi-Fi 驱动的配置与观察。驱动负责记录平台错误，生命周期负责处理失败。
pub trait Radio {
    /// 重配并启动 Wi-Fi。有凭据时发起连接并返回发起之前的 DHCP 事件序号。
    /// `None` 表示配置或连接请求失败。
    fn configure(&mut self, mode: RadioMode, credentials: Option<&Credentials>) -> Option<u32>;
    fn station(&self) -> StationObservation;
    fn signal(&self) -> Option<i16>;
    fn hotspot(&self) -> HotspotObservation;
    fn start_scan(&mut self) -> bool;
    fn scan_result(&mut self) -> ScanResult;
    fn stop_scan(&mut self);
    fn clear_scan_results(&mut self);
}

/// 管理页可见性及已经排队的手动刷新。
#[derive(Clone, Copy, Debug)]
pub struct ScanDemand {
    pub presence: Presence,
    pub refresh: bool,
}

/// 同一拍的屏幕和热点状态。当前地址与信号来自同一拍的设备设置状态。
#[derive(Clone, Copy, Debug)]
pub struct WifiUpdate {
    pub link: Option<LinkPhase>,
    pub hotspot: Hotspot,
    pub show_qr: bool,
    pub busy: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ScanVersion {
    serial: u32,
    pub scanning: bool,
    pub failed: bool,
}

enum AttemptKind {
    Manual,
    Automatic(Credentials),
    /// 恢复管理入口时重启了已有站点；凭据已结算过。
    HotspotRestart,
}

struct Attempt {
    kind: AttemptKind,
    started: Instant,
    ip_serial: u32,
}

enum Station {
    Unconfigured,
    Joining(Attempt),
    Online,
}

struct ClearStation {
    next_retry: Instant,
    delay: Duration,
}

/// 手动换网、自动恢复、热点和扫描共用同一个重配与地址结算流程。
pub struct WifiLifecycle<S> {
    provision: Provision<S>,
    recovery: Recovery,
    station: Station,
    clear_station: Option<ClearStation>,
    scan: ScanSchedule,
    scan_started: Option<Instant>,
    scan_failed: bool,
    scan_serial: u32,
    networks: Vec<VisibleNetwork>,
    hotspot_started: bool,
    last_tick: Instant,
}

impl<S: CredentialStore> WifiLifecycle<S> {
    /// 开机先启动空站点，自动选择才能扫描。第一拍开始选择候选。
    pub fn new(provision: Provision<S>, radio: &mut impl Radio, now: Instant) -> Self {
        radio.configure(RadioMode::Station, None);
        Self {
            provision,
            recovery: Recovery::new(),
            station: Station::Unconfigured,
            clear_station: None,
            scan: ScanSchedule::new(),
            scan_started: None,
            scan_failed: false,
            scan_serial: 0,
            networks: Vec::new(),
            hotspot_started: false,
            last_tick: now,
        }
    }

    pub fn settings(&self) -> &Provision<S> {
        &self.provision
    }

    /// HTTP 可以在两拍之间提交设备设置。驱动操作由下一拍推进。
    pub fn settings_mut(&mut self) -> &mut Provision<S> {
        &mut self.provision
    }

    /// 已结算的站点还可用时，语音连接才能使用它。
    pub fn station_ready(&self, radio: &impl Radio) -> bool {
        matches!(self.station, Station::Online)
            && self.provision.active_credentials().is_some()
            && self.station_address(radio).is_some()
    }

    /// 版本跟随扫描状态和结果。调用方据此按需生成管理页的 JSON。
    pub fn scan_snapshot(&self) -> (ScanVersion, &[VisibleNetwork]) {
        (
            ScanVersion {
                serial: self.scan_serial,
                scanning: self.scan_started.is_some(),
                failed: self.scan_failed,
            },
            &self.networks,
        )
    }

    /// 推进一步。先处理忘记和手动连接，再结算地址、恢复连接与热点，最后扫描。
    pub fn poll(&mut self, radio: &mut impl Radio, now: Instant, demand: ScanDemand) -> WifiUpdate {
        let elapsed = now.duration_since(self.last_tick);
        self.last_tick = now;
        let mut link = self.apply_forgotten(radio, now);

        self.scan.set_presence(demand.presence);
        if demand.presence != Presence::Visible && !self.scan.recovery_pending() {
            self.cancel_scan(radio);
        }
        if self.clear_station.is_none() {
            if let Some(credentials) = self.provision.next_request() {
                self.recovery.yield_to_manual();
                if let Some(ip_serial) = self.configure_station(radio, &credentials) {
                    self.station = Station::Joining(Attempt {
                        kind: AttemptKind::Manual,
                        started: now,
                        ip_serial,
                    });
                    link = Some(LinkPhase::Connecting);
                } else {
                    self.provision.rejected();
                    link = Some(LinkPhase::Failed);
                }
            }
        }
        link = self.observe_station(radio, now).or(link);

        let mut ap = radio.hotspot();
        match self.advance_recovery(elapsed, ap.started) {
            Action::None => {}
            Action::Scan => self.scan.refresh_for_recovery(),
            Action::Connect(credentials) => {
                link = Some(self.start_auto(radio, now, credentials));
                ap = radio.hotspot();
            }
            Action::Hotspot => {
                link = self.start_hotspot(radio, now).or(link);
                ap = radio.hotspot();
            }
        }
        if ap.started {
            self.recovery.hotspot_started();
        }
        let show_qr = ap.started && !self.hotspot_started;
        self.hotspot_started = ap.started;
        self.provision.note_auto(self.recovery.status());
        let signal = self.provision.status().address.and_then(|_| radio.signal());
        self.provision.note_signal(signal);

        let busy = self.provision.connecting()
            || matches!(self.station, Station::Joining(_))
            || self.clear_station.is_some();
        self.scan.set_connecting(busy);
        if demand.refresh {
            self.scan.refresh();
        }
        self.advance_scan(radio, now, elapsed);
        WifiUpdate {
            link,
            hotspot: hotspot_state(ap.started, ap.address),
            show_qr,
            busy,
        }
    }

    fn apply_forgotten(&mut self, radio: &mut impl Radio, now: Instant) -> Option<LinkPhase> {
        for entry in self.provision.take_forgotten() {
            self.recovery.forget(&entry.id, entry.current);
            if entry.current {
                self.station = Station::Unconfigured;
                self.clear_station = Some(ClearStation {
                    next_retry: now,
                    delay: FORGET_RETRY_MIN,
                });
            }
        }
        if now < self.clear_station.as_ref()?.next_retry {
            return None;
        }
        self.cancel_scan(radio);
        let mode = self.radio_mode();
        if radio.configure(mode, None).is_some() {
            self.clear_station = None;
        } else if let Some(clear) = &mut self.clear_station {
            clear.next_retry = now + clear.delay;
            clear.delay = (clear.delay * 2).min(FORGET_RETRY_MAX);
        }
        Some(LinkPhase::Failed)
    }

    fn station_address(&self, radio: &impl Radio) -> Option<Ipv4Addr> {
        if matches!(self.station, Station::Unconfigured) {
            return None;
        }
        let observation = radio.station();
        if !observation.connected {
            return None;
        }
        // 只认发起本次连接后的 DHCP 事件。序号允许回绕，所以比较是否变化。
        if let Station::Joining(attempt) = &self.station {
            if attempt.ip_serial == observation.ip_serial {
                return None;
            }
        }
        observation.address.filter(|ip| usable_station_address(*ip))
    }

    fn observe_station(&mut self, radio: &impl Radio, now: Instant) -> Option<LinkPhase> {
        let address = self.station_address(radio);
        let Station::Joining(attempt) = &self.station else {
            let lost = address.is_none() && self.provision.status().address.is_some();
            self.provision.tick(address, false, Duration::ZERO);
            return if lost {
                Some(LinkPhase::Failed)
            } else {
                address.map(|_| LinkPhase::Online)
            };
        };
        let waited = now.duration_since(attempt.started);
        let phase = link_phase(address.is_some(), waited);
        match phase {
            LinkPhase::Online => {
                if let AttemptKind::Automatic(credentials) = &attempt.kind {
                    self.provision.note_connected(credentials);
                }
                self.station = Station::Online;
            }
            LinkPhase::Failed => {
                match attempt.kind {
                    AttemptKind::Manual => {}
                    AttemptKind::Automatic(_) => {
                        self.provision.auto_failed();
                        self.recovery.attempt_failed();
                    }
                    AttemptKind::HotspotRestart => {
                        self.failed_hotspot_restart(self.provision.active_credentials().cloned());
                    }
                }
                self.station = Station::Unconfigured;
            }
            LinkPhase::Connecting => {}
        }
        self.provision
            .tick(address, phase == LinkPhase::Connecting, waited);
        Some(phase)
    }

    fn advance_recovery(&mut self, elapsed: Duration, ap_up: bool) -> Action {
        if matches!(
            self.station,
            Station::Joining(Attempt {
                kind: AttemptKind::HotspotRestart,
                ..
            })
        ) {
            return Action::None;
        }
        let manual = self.provision.connecting() || self.clear_station.is_some();
        if !manual {
            if let Some(previous) = self.provision.take_restore() {
                self.recovery.restore_first(previous);
            }
        }
        let current = self.provision.current_id();
        self.recovery.advance(
            elapsed,
            &RecoveryInput {
                online: self.provision.status().address.is_some(),
                manual,
                visible: if self.scan_failed {
                    &[]
                } else {
                    &self.networks
                },
                networks: self.provision.saved_networks(),
                current: current.as_ref(),
                ap_up,
            },
        )
    }

    fn radio_mode(&self) -> RadioMode {
        if self.recovery.wants_hotspot() {
            RadioMode::StationAndHotspot
        } else {
            RadioMode::Station
        }
    }

    fn configure_station(
        &mut self,
        radio: &mut impl Radio,
        credentials: &Credentials,
    ) -> Option<u32> {
        self.cancel_scan(radio);
        self.station = Station::Unconfigured;
        radio.configure(self.radio_mode(), Some(credentials))
    }

    fn start_auto(
        &mut self,
        radio: &mut impl Radio,
        now: Instant,
        credentials: Credentials,
    ) -> LinkPhase {
        if let Some(ip_serial) = self.configure_station(radio, &credentials) {
            self.provision.begin_auto_attempt(&credentials);
            self.station = Station::Joining(Attempt {
                kind: AttemptKind::Automatic(credentials),
                started: now,
                ip_serial,
            });
            LinkPhase::Connecting
        } else {
            self.provision.auto_failed();
            self.recovery.attempt_failed();
            LinkPhase::Failed
        }
    }

    fn start_hotspot(&mut self, radio: &mut impl Radio, now: Instant) -> Option<LinkPhase> {
        self.cancel_scan(radio);
        // 保留真正连上的密码，即使设备设置尚未能把它写入存放。
        let current = self
            .provision
            .status()
            .address
            .and(self.provision.active_credentials())
            .cloned();
        let result = radio.configure(RadioMode::StationAndHotspot, current.as_ref());
        self.station = Station::Unconfigured;
        match (current, result) {
            (Some(_), Some(ip_serial)) => {
                self.station = Station::Joining(Attempt {
                    kind: AttemptKind::HotspotRestart,
                    started: now,
                    ip_serial,
                });
                self.provision.tick(None, true, Duration::ZERO);
                Some(LinkPhase::Connecting)
            }
            (previous, _) => {
                let had_current = self.provision.current_id().is_some();
                self.failed_hotspot_restart(previous);
                had_current.then_some(LinkPhase::Failed)
            }
        }
    }

    fn failed_hotspot_restart(&mut self, previous: Option<Credentials>) {
        // Recovery owns the one retry and invalidates it on forget or manual connect.
        if let Some(credentials) = previous {
            self.recovery.restore_first(credentials);
        }
        self.provision.auto_failed();
    }

    fn advance_scan(&mut self, radio: &mut impl Radio, now: Instant, elapsed: Duration) {
        self.scan.advance(elapsed);
        if let Some(started) = self.scan_started {
            if now.duration_since(started) >= SCAN_LIMIT {
                self.scan_failed = true;
                self.stop_scan(radio);
                self.finish_scan();
                return;
            }
            match radio.scan_result() {
                ScanResult::Pending => return,
                ScanResult::Complete {
                    access_points,
                    truncated,
                } => {
                    if truncated {
                        radio.clear_scan_results();
                    }
                    self.networks = merge(&access_points);
                    self.scan_serial = self.scan_serial.wrapping_add(1);
                    self.scan_failed = false;
                }
                ScanResult::Failed => {
                    self.stop_scan(radio);
                    self.scan_failed = true;
                }
            }
            self.scan_started = None;
            self.finish_scan();
        } else if self.scan.begin() {
            if radio.start_scan() {
                self.scan_started = Some(now);
            } else {
                radio.clear_scan_results();
                self.scan_failed = true;
                self.finish_scan();
            }
        }
    }

    fn stop_scan(&mut self, radio: &mut impl Radio) {
        if self.scan_started.take().is_some() {
            radio.stop_scan();
            radio.clear_scan_results();
        }
    }

    fn cancel_scan(&mut self, radio: &mut impl Radio) {
        self.stop_scan(radio);
        self.scan.finish();
        if self.scan.recovery_pending() {
            self.scan.recovery_finished();
            self.recovery.scan_cancelled();
        }
    }

    fn finish_scan(&mut self) {
        self.scan.finish();
        if self.scan.recovery_pending() {
            self.scan.recovery_finished();
            self.recovery.scanned();
        }
    }
}

#[cfg(test)]
mod tests;
