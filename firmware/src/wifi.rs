//! 板端 Wi-Fi 驱动、配网热点、扫描与连接状态。
//!
//! HTTP 请求把连接和扫描操作排队，主循环的 `poll` 推进驱动和连接超时。
//! 设备保存的凭据与地址由 `settings` 管理。

use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use esp_idf_svc::hal::peripherals::Peripherals;
use esp_idf_svc::handle::RawHandle;
use esp_idf_svc::nvs::EspDefaultNvsPartition;
use esp_idf_svc::sys as idf;
use esp_idf_svc::wifi::{config::ScanConfig, AccessPointInfo, AuthMethod, EspWifi};

use crate::settings::network::{
    dns_reply, management_status_json as status_json, name_line,
    networks_json as build_networks_json, portal_line, saved_network_json,
    saved_networks_json as build_saved_json, signal_line, AccessPoint, Credentials, ForgetError,
    Hotspot, HotspotObservation, InvalidCredentials, NetworkId, Presence, Provision, Radio,
    RadioMode, RequestError, SavedError, SavedNetworkInfo, ScanDemand, ScanResult, ScanVersion,
    Security, StationObservation, WifiLifecycle,
};
use crate::settings::{self, NvsWifiStore};
use crate::voice::Device;

struct WifiState {
    radio: EspRadio,
    lifecycle: WifiLifecycle<NvsWifiStore>,
    scan_published: Option<ScanVersion>,
    saved_published: Option<(u64, Option<NetworkId>)>,
    portal_published: Option<String>,
}

#[derive(Default)]
pub struct Refresh {
    pub qr: Option<slint::Image>,
    pub name: Option<String>,
    pub signal: Option<String>,
    pub portal: Option<String>,
}

/// DHCP 事件序号由 ESP 系统事件循环更新。
static STA_IP_SERIAL: AtomicU32 = AtomicU32::new(0);
static STATE: Mutex<Option<WifiState>> = Mutex::new(None);
/// 主循环发布站点可用状态，语音链路无需获取 Wi-Fi 锁。
static STATION_READY: AtomicBool = AtomicBool::new(false);
/// DNS 和手机探测跳转只用实际热点的地址。
static PORTAL_IP: Mutex<Option<Ipv4Addr>> = Mutex::new(None);
/// 管理页读快照，无需等待驱动。
static SNAPSHOT: Mutex<Option<String>> = Mutex::new(None);
static SAVED: Mutex<Option<SavedSnapshot>> = Mutex::new(None);

struct SavedSnapshot {
    json: String,
    infos: Vec<SavedNetworkInfo>,
    current: Option<NetworkId>,
}

/// 页面现在可见、在后台还是已经离开。HTTP 写它，主循环下一拍才应用。
///
/// 可见带一段租约：浏览器被系统杀掉时来不及报 `away`，租约到期就当页面已经
/// 离开，周期扫描自然停下。页面每 15 秒读一次列表，读取会续租。
static PRESENCE: Mutex<PresenceLease> = Mutex::new(PresenceLease {
    presence: Presence::Away,
    until: None,
});
/// 手动刷新。只排一次，主循环取走。
static SCAN_REQUEST: AtomicBool = AtomicBool::new(false);
/// 正在等连接或正在重配 Wi-Fi。手动操作优先，扫描让位。
static WIFI_BUSY: AtomicBool = AtomicBool::new(false);
/// 附近网络快照。网页服务只读它，不碰 Wi-Fi 和状态锁。
static NETWORKS: Mutex<Option<String>> = Mutex::new(None);
/// 页面可见的租约。列表每 15 秒读一次会续租，所以 45 秒足以覆盖一次慢请求。
const VISIBLE_LEASE: Duration = Duration::from_secs(45);

/// 页面状态加一段可见租约。
struct PresenceLease {
    presence: Presence,
    until: Option<Instant>,
}

impl PresenceLease {
    /// 现在有效的页面状态。可见租约过期就当已经离开。
    fn effective(&self, now: Instant) -> Presence {
        match (self.presence, self.until) {
            (Presence::Visible, Some(until)) if now < until => Presence::Visible,
            (Presence::Visible, _) => Presence::Away,
            (presence, _) => presence,
        }
    }

    /// 页面还看得见：续租。后台和离开不续。
    fn touch(&mut self, now: Instant) {
        if self.presence == Presence::Visible {
            self.until = Some(now + VISIBLE_LEASE);
        }
    }
}

/// 一次扫描最多收这么多接入点，合并之后再交给网页。固定上限，堆占用有界。
const SCAN_APS: usize = 24;

pub fn start(device: Arc<Device>) {
    let modem = Peripherals::take().expect("外设").modem;
    let nvs = EspDefaultNvsPartition::take().expect("nvs");
    let sysloop = esp_idf_svc::eventloop::EspSystemEventLoop::take().expect("eventloop");
    let mut radio = EspRadio::new(modem, sysloop, &nvs);
    let lifecycle = WifiLifecycle::new(
        settings::load_network_settings(nvs, &device),
        &mut radio,
        Instant::now(),
    );
    let mut wifi_state = WifiState {
        radio,
        lifecycle,
        scan_published: None,
        saved_published: None,
        portal_published: None,
    };
    // 网页服务起来前发布 NVS 中已保存的记录。
    wifi_state.publish_saved();
    wifi_state.publish_status(Hotspot::Down);
    *STATE.lock().unwrap() = Some(wifi_state);
    // 实测值：管理页、网页服务起来之前和之后的空闲堆。
    log::info!(
        "空闲堆 {} 最低 {}",
        unsafe { esp_idf_svc::sys::esp_get_free_heap_size() },
        unsafe { esp_idf_svc::sys::esp_get_minimum_free_heap_size() }
    );
    crate::web::start(device);
    let _ = std::thread::Builder::new()
        .name("dns".into())
        .stack_size(4096)
        .spawn(dns);
}

pub fn poll(device: &Device) -> Refresh {
    let mut guard = STATE.lock().unwrap();
    let Some(state) = guard.as_mut() else {
        return Refresh::default();
    };
    let now = Instant::now();
    let demand = ScanDemand {
        presence: PRESENCE.lock().unwrap().effective(now),
        refresh: SCAN_REQUEST.swap(false, Ordering::Relaxed),
    };
    let update = state.lifecycle.poll(&mut state.radio, now, demand);
    WIFI_BUSY.store(update.busy, Ordering::Relaxed);
    state.publish_status(update.hotspot);
    state.publish_saved();
    state.publish_scan();
    let portal = state.publish_portal(update.hotspot);
    let status = state.lifecycle.settings().status();
    let name = update
        .link
        .map(|phase| name_line(phase, status.ssid.as_deref().unwrap_or_default()));
    let signal = update.link.map(|phase| signal_line(phase, status.signal));
    let qr = update
        .show_qr
        .then(|| format!("WIFI:T:nopass;S:{};;", state.radio.ap_ssid));
    let ready = state.lifecycle.station_ready(&state.radio);
    drop(guard);
    if station_ready() != ready {
        device.publish_network_change(|| {
            STATION_READY.store(ready, Ordering::Release);
            true
        });
    }
    Refresh {
        qr: qr.as_deref().and_then(qr_image),
        name,
        signal,
        portal,
    }
}

pub fn station_ready() -> bool {
    STATION_READY.load(Ordering::Acquire)
}

/// 排队的操作为什么没成立。接口把 `error` 字段直接交给网页。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SavedRequestError {
    Invalid(InvalidCredentials),
    Full,
    Missing,
    Store,
}

impl SavedRequestError {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Invalid(invalid) => invalid.as_str(),
            Self::Full => "full",
            Self::Missing => "missing",
            Self::Store => "store",
        }
    }
}

impl From<RequestError> for SavedRequestError {
    fn from(error: RequestError) -> Self {
        match error {
            RequestError::Invalid(invalid) => Self::Invalid(invalid),
            RequestError::Full => Self::Full,
            RequestError::Missing => Self::Missing,
        }
    }
}

impl From<SavedError> for SavedRequestError {
    fn from(error: SavedError) -> Self {
        match error {
            SavedError::Missing => Self::Missing,
            SavedError::Store => Self::Store,
        }
    }
}

impl From<ForgetError> for SavedRequestError {
    fn from(error: ForgetError) -> Self {
        match error {
            ForgetError::Missing => Self::Missing,
            ForgetError::Store => Self::Store,
        }
    }
}

/// 在管理状态机上执行一次操作，并立刻刷新已保存列表快照。
///
/// 这些操作只改状态机和 NVS，不等 Wi-Fi：连接本身仍由主循环推进。调用方
/// 拿到的就是最终结果，不会出现「接口说成功、实际没保存」。
fn with_state(
    operation: impl FnOnce(&mut Provision<NvsWifiStore>) -> Result<(), SavedRequestError>,
) -> Result<(), SavedRequestError> {
    let mut guard = STATE.lock().unwrap();
    let state = guard.as_mut().ok_or(SavedRequestError::Store)?;
    operation(state.lifecycle.settings_mut())?;
    state.publish_saved();
    Ok(())
}

/// 管理页提交的连接请求。只改状态机，配置和 30 秒等待都在主循环里推进。
pub fn request_connect(credentials: Credentials) -> Result<(), SavedRequestError> {
    with_state(|settings| settings.request(credentials).map_err(Into::into))
}

/// 点击一条已保存网络：用记录里的凭据连接，网页不用再提交密码。
pub fn request_saved(id: NetworkId) -> Result<(), SavedRequestError> {
    with_state(|settings| settings.request_saved(&id).map_err(Into::into))
}

/// 更新一条记录的密码。新密码验证成功后才替换旧值。
pub fn request_password(id: NetworkId, password: String) -> Result<(), SavedRequestError> {
    with_state(|settings| {
        settings
            .request_password(&id, &password)
            .map_err(Into::into)
    })
}

/// 修改自动加入。关闭当前网络的自动加入不会立即断开；写不进 NVS 就报错。
pub fn request_autojoin(id: NetworkId, autojoin: bool) -> Result<(), SavedRequestError> {
    with_state(|settings| settings.set_autojoin(&id, autojoin).map_err(Into::into))
}

/// 忘记一条已保存网络。当前网络也可以忘记：记录先可靠删除，接口返回真实的
/// 删除结果；断开和恢复在下一拍主循环里做，不在这条请求里等 Wi-Fi。
pub fn request_forget(id: NetworkId) -> Result<(), SavedRequestError> {
    with_state(|settings| settings.forget(&id).map_err(Into::into))
}

/// `GET /api/saved` 的响应体。读的是主循环留下的快照，不碰 Wi-Fi。
pub fn saved_networks_json() -> String {
    SAVED
        .lock()
        .unwrap()
        .as_ref()
        .map(|saved| saved.json.clone())
        .unwrap_or_else(|| build_saved_json(&[], None))
}

/// 一条已保存网络的详情。没有密码；不存在时是 `None`。
pub fn saved_detail_json(id: &NetworkId) -> Option<String> {
    let guard = SAVED.lock().unwrap();
    let saved = guard.as_ref()?;
    saved
        .infos
        .iter()
        .find(|network| network.ssid == id.ssid && network.security == id.security)
        .map(|network| saved_network_json(network, saved.current.as_ref()))
}

/// `POST /api/scan`：手动刷新。只排队，不在这条请求里扫。
///
/// 只在页面已经报告可见、且没有在连接或重配 Wi-Fi 时收这一次刷新，否则
/// 返回 `false`，接口回 409。这里不替页面改可见性：晚到的刷新请求不能把
/// 已经切到后台或离开的页面重新打开周期扫描。
pub fn request_scan() -> bool {
    let now = Instant::now();
    {
        let lease = PRESENCE.lock().unwrap();
        if lease.effective(now) != Presence::Visible {
            return false;
        }
    }
    if WIFI_BUSY.load(Ordering::Relaxed) {
        return false;
    }
    SCAN_REQUEST.store(true, Ordering::Relaxed);
    true
}

/// `POST /api/presence`：页面切到可见、后台或离开。主循环下一拍应用。
pub fn set_presence(presence: Presence) {
    let now = Instant::now();
    let mut lease = PRESENCE.lock().unwrap();
    lease.presence = presence;
    lease.until = match presence {
        Presence::Visible => Some(now + VISIBLE_LEASE),
        Presence::Background | Presence::Away => None,
    };
}

/// `GET /api/networks` 的响应体。读的是主循环留下的快照，不碰 Wi-Fi。
///
/// 页面可见时每 15 秒读一次，这次读取同时给可见租约续期；后台的页面不再
/// 轮询，租约到期后设备停止周期扫描。
pub fn networks_json() -> String {
    {
        let mut lease = PRESENCE.lock().unwrap();
        lease.touch(Instant::now());
    }
    NETWORKS
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_else(|| build_networks_json(&[], false, false))
}

/// `GET /api/status` 的响应体。读的是主循环留下的快照，不碰 Wi-Fi 和状态锁。
pub fn management_status_json() -> String {
    SNAPSHOT
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_else(|| "{}".to_string())
}

/// 探测请求跳转用的热点地址。热点没开就是 `None`。
pub fn portal_address() -> Option<Ipv4Addr> {
    *PORTAL_IP.lock().unwrap()
}

impl WifiState {
    fn publish_status(&self, hotspot: Hotspot) {
        *SNAPSHOT.lock().unwrap() = Some(status_json(self.lifecycle.settings().status(), hotspot));
    }

    fn publish_portal(&mut self, hotspot: Hotspot) -> Option<String> {
        *PORTAL_IP.lock().unwrap() = hotspot.address();
        let line = portal_line(hotspot, self.lifecycle.settings().status().address);
        if self.portal_published.as_deref() == Some(line.as_str()) {
            return None;
        }
        self.portal_published = Some(line.clone());
        Some(line)
    }

    fn publish_scan(&mut self) {
        let (version, networks) = self.lifecycle.scan_snapshot();
        if self.scan_published != Some(version) {
            let json = build_networks_json(networks, version.scanning, version.failed);
            *NETWORKS.lock().unwrap() = Some(json);
            self.scan_published = Some(version);
        }
    }

    fn publish_saved(&mut self) {
        let settings = self.lifecycle.settings();
        let current = settings.current_id();
        let signature = (settings.saved_revision(), current.clone());
        if self.saved_published.as_ref() != Some(&signature) {
            let infos = settings.saved_infos();
            let json = build_saved_json(&infos, current.as_ref());
            *SAVED.lock().unwrap() = Some(SavedSnapshot {
                json,
                infos,
                current,
            });
            self.saved_published = Some(signature);
        }
    }
}

struct EspRadio {
    wifi: EspWifi<'static>,
    ap_ssid: String,
    _ip_subscription: esp_idf_svc::eventloop::EspSystemSubscription<'static>,
}

impl EspRadio {
    fn new(
        modem: esp_idf_svc::hal::modem::Modem<'static>,
        sysloop: esp_idf_svc::eventloop::EspSystemEventLoop,
        nvs: &EspDefaultNvsPartition,
    ) -> Self {
        use esp_idf_svc::netif::IpEvent;
        use esp_idf_svc::sys::{esp_wifi_set_storage, wifi_storage_t_WIFI_STORAGE_RAM, EspError};

        let wifi = EspWifi::new(modem, sysloop.clone(), Some(nvs.clone())).expect("初始化 Wi-Fi");
        // SAFETY: ESP Wi-Fi 已初始化，RAM 是驱动支持的配置存储方式。
        // 只由设备设置在连接成功后持久化已保存网络。
        let result = unsafe { esp_wifi_set_storage(wifi_storage_t_WIFI_STORAGE_RAM) };
        EspError::check_and_return(result, ()).expect("设置 Wi-Fi 配置存储方式");
        let sta_handle = wifi.sta_netif().handle() as usize;
        let ip_subscription = sysloop
            .subscribe::<IpEvent<'static>, _>(move |event| {
                if matches!(event, IpEvent::DhcpIpAssigned(_))
                    && event
                        .handle()
                        .is_some_and(|handle| handle as usize == sta_handle)
                {
                    STA_IP_SERIAL.fetch_add(1, Ordering::Relaxed);
                }
            })
            .expect("IP 事件订阅");
        let mac = wifi
            .get_mac(esp_idf_svc::wifi::WifiDeviceId::Ap)
            .unwrap_or([0; 6]);
        Self {
            wifi,
            ap_ssid: format!("Ursa-{:02X}{:02X}{:02X}", mac[3], mac[4], mac[5]),
            _ip_subscription: ip_subscription,
        }
    }

    fn apply_configuration(
        &mut self,
        mode: RadioMode,
        credentials: Option<&Credentials>,
    ) -> Result<u32, idf::EspError> {
        let mut station = station_config(credentials)?;
        let mut hotspot = if mode == RadioMode::StationAndHotspot {
            Some(hotspot_config(&self.ap_ssid)?)
        } else {
            None
        };
        let mode = if hotspot.is_some() {
            idf::wifi_mode_t_WIFI_MODE_APSTA
        } else {
            idf::wifi_mode_t_WIFI_MODE_STA
        };
        self.wifi.stop()?;
        // SAFETY: The initialized EspWifi is owned by this adapter. Reconfiguration
        // is serialized and each union contains the member for its interface.
        unsafe {
            idf::EspError::check_and_return(idf::esp_wifi_set_mode(mode), ())?;
            idf::EspError::check_and_return(
                idf::esp_wifi_set_config(idf::wifi_interface_t_WIFI_IF_STA, &mut station),
                (),
            )?;
            if let Some(ap) = &mut hotspot {
                idf::EspError::check_and_return(
                    idf::esp_wifi_set_config(idf::wifi_interface_t_WIFI_IF_AP, ap),
                    (),
                )?;
            }
        }
        self.wifi.start()?;
        let serial = STA_IP_SERIAL.load(Ordering::Relaxed);
        if credentials.is_some() {
            self.wifi.connect()?;
        }
        Ok(serial)
    }
}

impl Radio for EspRadio {
    fn configure(&mut self, mode: RadioMode, credentials: Option<&Credentials>) -> Option<u32> {
        WIFI_BUSY.store(true, Ordering::Relaxed);
        match self.apply_configuration(mode, credentials) {
            Ok(serial) => Some(serial),
            Err(err) => {
                log::warn!("Wi-Fi 配置失败 {err}");
                None
            }
        }
    }

    fn station(&self) -> StationObservation {
        let connected = self.wifi.driver().is_sta_connected().unwrap_or(false);
        let ip_serial = STA_IP_SERIAL.load(Ordering::Relaxed);
        let address = if connected {
            self.wifi.sta_netif().get_ip_info().ok().map(|info| info.ip)
        } else {
            None
        };
        StationObservation {
            connected,
            address,
            ip_serial,
        }
    }

    fn signal(&self) -> Option<i16> {
        i16::try_from(self.wifi.get_rssi().ok()?).ok()
    }

    fn hotspot(&self) -> HotspotObservation {
        let started = self.wifi.driver().is_ap_started().unwrap_or(false);
        let address = if started {
            self.wifi.ap_netif().get_ip_info().ok().map(|info| info.ip)
        } else {
            None
        };
        HotspotObservation { started, address }
    }

    fn start_scan(&mut self) -> bool {
        match self.wifi.start_scan(&ScanConfig::default(), false) {
            Ok(()) => true,
            Err(err) => {
                log::warn!("扫描没开始 {err}");
                false
            }
        }
    }

    fn scan_result(&mut self) -> ScanResult {
        match self.wifi.is_scan_done() {
            Ok(false) => return ScanResult::Pending,
            Ok(true) => {}
            Err(err) => {
                log::warn!("扫描状态读不到 {err}");
                return ScanResult::Failed;
            }
        }
        match self.wifi.get_scan_result_n::<SCAN_APS>() {
            Ok((found, scanned)) => ScanResult::Complete {
                access_points: found
                    .iter()
                    .filter(|ap| !ap.ssid.is_empty())
                    .map(|ap| AccessPoint {
                        ssid: ap.ssid.to_string(),
                        security: ap_security(ap),
                        signal: i16::from(ap.signal_strength),
                    })
                    .collect(),
                truncated: scanned > found.len(),
            },
            Err(err) => {
                log::warn!("扫描结果读不到 {err}");
                ScanResult::Failed
            }
        }
    }

    fn stop_scan(&mut self) {
        let _ = self.wifi.stop_scan();
    }

    fn clear_scan_results(&mut self) {
        // SAFETY: 本驱动的扫描操作由持有 STATE 的主循环串行执行。
        unsafe { esp_idf_svc::sys::esp_wifi_clear_ap_list() };
    }
}

fn hotspot_config(ssid: &str) -> Result<idf::wifi_config_t, idf::EspError> {
    let mut ap = idf::wifi_ap_config_t {
        ssid_len: ssid.len() as u8,
        channel: 1,
        authmode: idf::wifi_auth_mode_t_WIFI_AUTH_OPEN,
        max_connection: 16,
        beacon_interval: 100,
        ..Default::default()
    };
    set_wifi_field(&mut ap.ssid, ssid)?;
    Ok(idf::wifi_config_t { ap })
}

/// Authentication and management frame protection are submitted in one configuration.
fn station_config(credentials: Option<&Credentials>) -> Result<idf::wifi_config_t, idf::EspError> {
    let mut sta = idf::wifi_sta_config_t {
        scan_method: idf::wifi_scan_method_t_WIFI_ALL_CHANNEL_SCAN,
        sort_method: idf::wifi_sort_method_t_WIFI_CONNECT_AP_BY_SIGNAL,
        threshold: idf::wifi_scan_threshold_t {
            rssi: -127,
            authmode: idf::wifi_auth_mode_t_WIFI_AUTH_WPA2_PSK,
            ..Default::default()
        },
        ..Default::default()
    };
    if let Some(credentials) = credentials {
        let (authmode, capable, required) = match credentials.security {
            Security::Open => (idf::wifi_auth_mode_t_WIFI_AUTH_OPEN, false, false),
            Security::Wpa => (idf::wifi_auth_mode_t_WIFI_AUTH_WPA_PSK, false, false),
            Security::Wpa2Personal => (idf::wifi_auth_mode_t_WIFI_AUTH_WPA2_PSK, false, false),
            Security::WpaWpa2Personal => {
                (idf::wifi_auth_mode_t_WIFI_AUTH_WPA_WPA2_PSK, false, false)
            }
            Security::Wpa3Personal => (idf::wifi_auth_mode_t_WIFI_AUTH_WPA3_PSK, true, true),
            Security::Wpa2Wpa3Personal => {
                (idf::wifi_auth_mode_t_WIFI_AUTH_WPA2_WPA3_PSK, true, false)
            }
            _ => return Err(idf::EspError::from_infallible::<{ idf::ESP_ERR_INVALID_ARG }>()),
        };
        set_wifi_field(&mut sta.ssid, &credentials.ssid)?;
        set_wifi_field(&mut sta.password, &credentials.password)?;
        sta.threshold.authmode = authmode;
        sta.pmf_cfg = idf::wifi_pmf_config_t { capable, required };
    }
    Ok(idf::wifi_config_t { sta })
}

fn set_wifi_field(field: &mut [u8], value: &str) -> Result<(), idf::EspError> {
    let destination = field
        .get_mut(..value.len())
        .ok_or_else(idf::EspError::from_infallible::<{ idf::ESP_ERR_INVALID_ARG }>)?;
    destination.copy_from_slice(value.as_bytes());
    Ok(())
}

/// 驱动报上来的认证方式映射成扫描结果里的类型。
fn ap_security(ap: &AccessPointInfo) -> Security {
    match ap.auth_method {
        Some(AuthMethod::None) => Security::Open,
        Some(AuthMethod::WEP) => Security::Wep,
        Some(AuthMethod::WPA) => Security::Wpa,
        Some(AuthMethod::WPA2Personal) => Security::Wpa2Personal,
        Some(AuthMethod::WPAWPA2Personal) => Security::WpaWpa2Personal,
        Some(AuthMethod::WPA2Enterprise) => Security::Wpa2Enterprise,
        Some(AuthMethod::WPA3Personal) => Security::Wpa3Personal,
        Some(AuthMethod::WPA2WPA3Personal) => Security::Wpa2Wpa3Personal,
        Some(AuthMethod::WAPIPersonal) => Security::WapiPersonal,
        None => Security::Unknown,
    }
}

fn qr_image(payload: &str) -> Option<slint::Image> {
    use qrcode::Color;
    let code = qrcode::QrCode::new(payload.as_bytes()).ok()?;
    let width = code.width();
    let scale = 4u32;
    let quiet = 2u32;
    let side = (width as u32 + quiet * 2) * scale;
    let mut buffer = slint::SharedPixelBuffer::<slint::Rgb8Pixel>::new(side, side);
    let pixels = buffer.make_mut_slice();
    for pixel in pixels.iter_mut() {
        *pixel = slint::Rgb8Pixel::new(255, 255, 255);
    }
    for y in 0..width {
        for x in 0..width {
            if code[(x, y)] != Color::Dark {
                continue;
            }
            for dy in 0..scale {
                for dx in 0..scale {
                    let px = (x as u32 + quiet) * scale + dx;
                    let py = (y as u32 + quiet) * scale + dy;
                    pixels[(py * side + px) as usize] = slint::Rgb8Pixel::new(0, 0, 0);
                }
            }
        }
    }
    Some(slint::Image::from_rgb8(buffer))
}

fn dns() {
    // 热点地址不是常量：重配 Wi-Fi 之后 AP 网卡可能拿到另一个地址，热点也会
    // 在关掉之后再开。绑定一次就再也不看，DNS 会一直回答一个已经不在的地址。
    // 跟着 [`portal_address`] 走：地址变了就重绑，热点不在就关掉套接字等它
    // 回来。读超时让这个循环能定期复查。
    let mut bound: Option<(Ipv4Addr, std::net::UdpSocket)> = None;
    let mut buf = [0u8; 512];
    let mut reply = [0u8; 512];
    loop {
        let portal = portal_address();
        if bound.as_ref().map(|(ip, _)| *ip) != portal {
            bound = None;
            if let Some(ip) = portal {
                match std::net::UdpSocket::bind((ip, 53)) {
                    Ok(socket) => {
                        // 读超时让这个循环在热点关掉后能空转复查地址。
                        if socket
                            .set_read_timeout(Some(std::time::Duration::from_secs(1)))
                            .is_ok()
                        {
                            log::info!("DNS 绑定 {ip}:53");
                            bound = Some((ip, socket));
                        }
                    }
                    Err(err) => {
                        log::warn!("DNS 还绑不上 {ip}: {err}");
                        std::thread::sleep(std::time::Duration::from_secs(1));
                        continue;
                    }
                }
            }
        }
        let Some((ip, socket)) = &bound else {
            std::thread::sleep(std::time::Duration::from_millis(200));
            continue;
        };
        let Ok((size, from)) = socket.recv_from(&mut buf) else {
            continue;
        };
        if size < 12 {
            continue;
        }
        let Some(len) = dns_reply(&buf[..size], &mut reply, *ip) else {
            continue;
        };
        let _ = socket.send_to(&reply[..len], from);
    }
}
