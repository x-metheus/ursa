//! 配网：二维码让手机连上这块板的热点，网页里填写要连接的网络。
//!
//! 管理页的状态规则在仓库的 `provision/`（主机可测），这里只做板子那一侧：
//! 真的配置 Wi-Fi、读地址、写 NVS。手机的连接请求只排队，配置和 30 秒等待都在
//! 主循环 `poll` 里推进，HTTP 处理不占着状态锁。
//!
//! 服务端地址是整台设备共用的一份，单独一把 NVS 句柄和一把锁：读取和保存都不
//! 经过无线网络的状态机，所以改地址不会重配 Wi-Fi，换网也不会动它。

use std::net::Ipv4Addr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Mutex;
use std::time::{Duration, Instant};

use esp_idf_svc::hal::peripherals::Peripherals;
use esp_idf_svc::handle::RawHandle;
use esp_idf_svc::nvs::{EspDefaultNvsPartition, EspNvs, NvsDefault};
use esp_idf_svc::wifi::{
    config::ScanConfig, AccessPointConfiguration, AccessPointInfo, AuthMethod, ClientConfiguration,
    Configuration, EspWifi, PmfConfiguration,
};
use heapless::String as HeapString;
use ursa_provision::{
    decode_saved, dns_reply, encode_saved, hotspot_state, link_phase,
    management_status_json as status_json, merge, name_line, networks_json as build_networks_json,
    portal_line, reads_signal, saved_network_json, saved_networks_json as build_saved_json,
    signal_line, usable_station_address, AccessPoint, Action, CredentialStore, Credentials,
    ForgetError, ForgottenNetwork, Hotspot, InvalidCredentials, LinkPhase, NetworkId, Presence,
    Provision, Recovery, RecoveryInput, RequestError, SaveServerError, SavedError, SavedNetwork,
    SavedNetworkInfo, ScanSchedule, Security, ServerSettings, ServerStore, StoredCredentials,
    VisibleNetwork, MAX_SAVED_BYTES, MAX_SERVER_BYTES,
};

/// NVS 里已保存网络的键。整份列表是一个 blob：一次写入，要么整份换成新的，
/// 要么旧值还在。旧版的 `ssid` / `pass` / `sec` / `hid` 只在迁移期间读。
const SAVED_KEY: &str = "nets";

/// 已保存网络的 NVS 存放。
///
/// `EspNvs::set_blob` 会先删键再写：写到一半失败旧列表就没了。这里直接调
/// SDK 的 `nvs_set_blob`——它按新值占位、失败时不动旧值——再提交。
struct NvsStore(EspNvs<NvsDefault>);

impl CredentialStore for NvsStore {
    fn load(&self) -> Result<StoredCredentials, String> {
        // 键不存在是空的已保存列表；读失败或内容损坏是错误。后者必须让
        // 状态机停止写入，否则一条新记录会盖掉读不出来的旧列表。
        let mut buf = [0u8; MAX_SAVED_BYTES];
        let networks = match self.0.get_blob(SAVED_KEY, &mut buf) {
            Ok(None) => Vec::new(),
            Ok(Some(bytes)) => decode_saved(bytes)
                .ok_or_else(|| format!("已保存网络损坏 ({} 字节)", bytes.len()))?,
            Err(err) => return Err(err.to_string()),
        };
        // 旧版只有名称和密码；`sec` / `hid` 是 01 之后才有的。按密码推断类型，
        // 升级后原有配置照常接入；成功之后由状态机纳入新列表。
        //
        // 读错误和键不存在要分开：读失败被当成「没有密码」会推出开放网络，
        // 万一同名开放接入点正好在附近，迁移就会用一份空密码记录覆盖并退掉
        // 原始凭据。读不出来就整份当成失败，保留原键、暂停写入。
        let legacy = match read_str_checked(&self.0, "ssid", 32)? {
            Some(ssid) if !ssid.is_empty() => {
                let password = read_str_checked(&self.0, "pass", 64)?.unwrap_or_default();
                let inferred = if password.is_empty() {
                    Security::Open
                } else {
                    Security::Wpa2Personal
                };
                let security = match read_str_checked(&self.0, "sec", 16)? {
                    Some(key) => Security::parse(&key).unwrap_or(inferred),
                    None => inferred,
                };
                let hidden = self.0.get_u8("hid").map_err(|err| err.to_string())? == Some(1);
                Some(Credentials {
                    ssid,
                    password,
                    security,
                    hidden,
                })
            }
            _ => None,
        };
        Ok(StoredCredentials { networks, legacy })
    }

    fn save(&mut self, networks: &[SavedNetwork]) -> Result<(), String> {
        let mut buf = [0u8; MAX_SAVED_BYTES];
        let len = encode_saved(networks, &mut buf).map_err(|err| format!("{err:?}"))?;
        use std::ffi::CString;
        let key = CString::new(SAVED_KEY).map_err(|err| err.to_string())?;
        let handle = self.0.handle();
        // 只改 RAM 里的条目；提交成功才算进盘。写入失败时旧列表仍在。
        let written = unsafe {
            esp_idf_svc::sys::nvs_set_blob(handle, key.as_ptr(), buf.as_ptr().cast(), len)
        };
        esp_idf_svc::sys::EspError::check_and_return(written, ()).map_err(|err| err.to_string())?;
        let committed = unsafe { esp_idf_svc::sys::nvs_commit(handle) };
        esp_idf_svc::sys::EspError::check_and_return(committed, ()).map_err(|err| err.to_string())
    }

    fn clear_legacy(&mut self) -> Result<(), String> {
        for key in ["ssid", "pass", "sec", "hid"] {
            self.0.remove(key).map_err(|err| err.to_string())?;
        }
        Ok(())
    }
}

struct WifiState {
    wifi: EspWifi<'static>,
    /// 热点 SSID。热点实际开没开只看驱动生命周期，不在这里另存一份。
    ap_ssid: String,
    provision: Provision<NvsStore>,
    /// 自动选择与热点恢复。时间由主循环每拍推进，不读墙上时钟。
    recovery: Recovery,
    /// 自动发起的连接、还没结算的凭据。拿到地址后由状态机纳入列表。
    auto_attempt: Option<Credentials>,
    link_wait: Option<Instant>,
    /// 下发这次连接时站点 IP 事件的序号。只有之后序号前进（真的收到
    /// 「拿到地址」），这次连接才可能算成功；重启 Wi-Fi 之前读到的旧地址
    /// 不算。`None` 表示没有在等一次新连接。
    link_epoch: Option<u32>,
    /// 扫描节奏。只在主循环里推进，HTTP 不碰它。
    scan: ScanSchedule,
    scan_started: Option<Instant>,
    /// 驱动里可能还攒着没取走的扫描记录。取消和失败之后要清掉。
    scan_records: bool,
    scan_failed: bool,
    networks: Vec<VisibleNetwork>,
    /// 扫描成功一次就加一。列表条数没变也要让快照更新。
    scan_serial: u32,
    /// 上一次发出去的列表状态。没变就不重建 JSON，省堆。
    published: Option<(u32, bool, bool)>,
    /// 上一次发出去的已保存列表：记录版本与当前身份。任一变化都要重建。
    saved_published: Option<(u64, Option<NetworkId>)>,
    /// 自动选择正等一次扫描结果。页面不可见时也要让这次扫描跑完。
    recovery_scan_waiting: bool,
    /// 已经删除、但驱动还没真正停掉站点配置的网络。清配置失败时留在这里，
    /// 下一拍重试；在它清掉之前不选新的候选，免得旧凭据又被连回去。
    pending_forget: Option<NetworkId>,
    /// 下次重试清站点配置前的剩余等待。失败后按 [`FORGET_RETRY_MIN`] 起
    /// 指数退避，封顶 [`FORGET_RETRY_MAX`]，避免每拍都 stop/start。
    forget_retry: Duration,
    /// 当前退避间隔。成功之后回到最小值。
    forget_retry_delay: Duration,
    last_tick: Instant,
}

/// 忘记网络后第一次重试清站点配置前等这么久。
const FORGET_RETRY_MIN: Duration = Duration::from_secs(1);
/// 重试退避的上限：驱动一直清不掉时也至少隔这么久才再动 stop/start，
/// 不让管理页和语音因为每拍重配 Wi-Fi 而卡住。
const FORGET_RETRY_MAX: Duration = Duration::from_secs(30);

/// 服务端地址的 NVS 存放。键沿用旧版：`server`，存 `host:port[/path]`。
///
/// `EspNvs::set_str` 会先删键再写：写到一半失败（比如空间不够）旧值就没了，
/// 和「失败时保留原来的地址」冲突。这里直接调 SDK 的 `nvs_set_str`——它按
/// 新值占位、失败时不动旧值——再提交。
struct NvsServerStore(EspNvs<NvsDefault>);

impl ServerStore for NvsServerStore {
    fn saved(&self) -> Option<String> {
        // 读的上限和保存的上限是同一个：写了读不回来的值不算保存。
        read_str(&self.0, "server", MAX_SERVER_BYTES)
    }

    fn save(&mut self, raw: &str) -> Result<(), String> {
        use esp_idf_svc::sys::EspError;
        use std::ffi::CString;
        let key = CString::new("server").map_err(|err| err.to_string())?;
        let value = CString::new(raw).map_err(|err| err.to_string())?;
        let handle = self.0.handle();
        // 只改 RAM 里的条目；提交成功才算进盘。写入失败时旧值仍在。
        let written =
            unsafe { esp_idf_svc::sys::nvs_set_str(handle, key.as_ptr(), value.as_ptr()) };
        EspError::check_and_return(written, ()).map_err(|err| err.to_string())?;
        let committed = unsafe { esp_idf_svc::sys::nvs_commit(handle) };
        EspError::check_and_return(committed, ()).map_err(|err| err.to_string())
    }
}

pub struct Refresh {
    pub qr: Option<slint::Image>,
    pub name: Option<String>,
    pub signal: Option<String>,
    pub portal: Option<String>,
}

/// 站点网卡拿到地址的事件序号。重配 Wi-Fi 会异步清掉旧地址，`sta_address`
/// 读到的值可能在事件处理之前仍是上一个网络的。每次新连接都记下当时的序号，
/// 只有之后真的收到「拿到地址」事件，才算这次连接自己的地址。
static STA_IP_SERIAL: AtomicU32 = AtomicU32::new(0);
/// 站点网卡的事件订阅。放在静态里只为活到进程结束；丢掉它就不再记序号。
static IP_SUBSCRIPTION: Mutex<Option<esp_idf_svc::eventloop::EspSystemSubscription<'static>>> =
    Mutex::new(None);
static STATE: Mutex<Option<WifiState>> = Mutex::new(None);
static PORTAL_LINE: Mutex<Option<String>> = Mutex::new(None);
static PENDING_QR: Mutex<Option<String>> = Mutex::new(None);
static PENDING_NAME: Mutex<Option<String>> = Mutex::new(None);
static PENDING_SIGNAL: Mutex<Option<String>> = Mutex::new(None);
static PENDING_PORTAL: Mutex<Option<String>> = Mutex::new(None);
/// 当前真正开着的热点地址，DNS 回答和手机探测跳转都用它。热点停掉就清空：
/// 网卡上残留的地址接口已经不在了，拿它当前的可访问入口只会打不开。
static PORTAL_IP: Mutex<Option<Ipv4Addr>> = Mutex::new(None);
/// 管理页读的状态快照。网页服务只读它，不去碰 Wi-Fi 和状态锁。
static SNAPSHOT: Mutex<Option<String>> = Mutex::new(None);
/// 已保存网络快照。网页服务只读它，不碰 Wi-Fi 和状态锁。
static SAVED: Mutex<Option<String>> = Mutex::new(None);
/// 已保存网络的元信息快照，详情接口按身份查它。没有密码。
static SAVED_INFOS: Mutex<Vec<SavedNetworkInfo>> = Mutex::new(Vec::new());
/// 当前网络身份。详情接口用它标 `current`。
static CURRENT: Mutex<Option<NetworkId>> = Mutex::new(None);
/// 设备共用的服务端地址。与 [`STATE`] 分开：管理接口读写它时不等 Wi-Fi，
/// 换网也不经过它。
static SERVER: Mutex<Option<ServerSettings<NvsServerStore>>> = Mutex::new(None);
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
/// 一次扫描最多等这么久。驱动正常会先报完成；这是兜底，不让扫描一直挂着。
const SCAN_LIMIT: Duration = Duration::from_secs(20);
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

pub fn start() {
    let modem = Peripherals::take().expect("外设").modem;
    let nvs = EspDefaultNvsPartition::take().expect("nvs");
    let sysloop = esp_idf_svc::eventloop::EspSystemEventLoop::take().expect("eventloop");
    let mut wifi = EspWifi::new(modem, sysloop.clone(), Some(nvs.clone())).expect("wifi");
    // 站点拿到地址的事件序号。`start_client` 重启 Wi-Fi 之后，旧地址可能还
    // 没被异步清掉；只有序号在重启之后前进，才说明这是新连接自己的地址。
    let sta_handle = wifi.sta_netif().handle() as usize;
    let subscription = sysloop
        .subscribe::<esp_idf_svc::netif::IpEvent<'static>, _>(move |event| {
            let assigned = matches!(event, esp_idf_svc::netif::IpEvent::DhcpIpAssigned(_));
            if assigned
                && event
                    .handle()
                    .is_some_and(|handle| handle as usize == sta_handle)
            {
                STA_IP_SERIAL.fetch_add(1, Ordering::Relaxed);
            }
        })
        .expect("IP 事件订阅");
    *IP_SUBSCRIPTION.lock().unwrap() = Some(subscription);
    let mac = wifi
        .get_mac(esp_idf_svc::wifi::WifiDeviceId::Ap)
        .unwrap_or([0; 6]);
    let ap_ssid = format!("Ursa-{:02X}{:02X}{:02X}", mac[3], mac[4], mac[5]);
    // 两个句柄指向同一个命名空间：一个给管理状态机写凭据，一个给服务端地址写
    // `server` 键。`EspNvs` 不是 `Clone`，drop 会关句柄。
    let credentials = EspNvs::new(nvs.clone(), "ursa", true).expect("nvs 命名空间");
    let server = EspNvs::new(nvs, "ursa", true).expect("nvs 命名空间");
    let mut provision = Provision::new(NvsStore(credentials));
    *SERVER.lock().unwrap() = Some(ServerSettings::new(NvsServerStore(server)));
    // 站点先起来，自动选择才能扫描。真正的候选顺序和 30 秒等待由主循环里的
    // `Recovery` 推进；没有候选时第一拍就会打开热点。
    if let Err(err) = apply_wifi(
        &mut wifi,
        &Configuration::Client(ClientConfiguration::default()),
        false,
    ) {
        log::warn!("站点没起来 {err}");
    }
    provision.note_auto(Recovery::new().status());
    publish_portal(&wifi);
    note_snapshot(&mut provision, &wifi);
    let now = Instant::now();
    let mut wifi_state = WifiState {
        wifi,
        ap_ssid,
        provision,
        recovery: Recovery::new(),
        auto_attempt: None,
        link_wait: None,
        link_epoch: None,
        scan: ScanSchedule::new(),
        scan_started: None,
        scan_records: false,
        scan_failed: false,
        networks: Vec::new(),
        scan_serial: 0,
        published: None,
        saved_published: None,
        recovery_scan_waiting: false,
        pending_forget: None,
        forget_retry: Duration::ZERO,
        forget_retry_delay: FORGET_RETRY_MIN,
        last_tick: now,
    };
    // 网页服务起来之前先发布已经读回来的已保存列表：第一次 `poll` 之前
    // `/api/saved` 和详情不能把重启前保存的记录报成空列表。
    publish_saved(&mut wifi_state);
    *STATE.lock().unwrap() = Some(wifi_state);
    // 实测值：管理页、网页服务起来之前和之后的空闲堆。
    log::info!(
        "空闲堆 {} 最低 {}",
        unsafe { esp_idf_svc::sys::esp_get_free_heap_size() },
        unsafe { esp_idf_svc::sys::esp_get_minimum_free_heap_size() }
    );
    crate::web::start();
    let _ = std::thread::Builder::new()
        .name("dns".into())
        .stack_size(4096)
        .spawn(dns);
}

pub fn poll() -> Refresh {
    let mut guard = STATE.lock().unwrap();
    let Some(state) = guard.as_mut() else {
        return Refresh {
            qr: None,
            name: None,
            signal: None,
            portal: None,
        };
    };
    let now = Instant::now();
    let tick = now.duration_since(state.last_tick);
    state.last_tick = now;
    // 刚在管理页忘记的网络：删除已经在请求里落盘，这里只做下一拍才该做的事。
    // 当前网络要立即断开并清掉站点配置，免得驱动按旧配置又连回去；非当前
    // 网络若正好是排队中的目标，也取消这次尝试。恢复流程同时丢掉这些凭据。
    let forgotten = state.provision.take_forgotten();
    if !forgotten.is_empty() {
        apply_forgotten(state, &forgotten);
    }
    // 上次清站点配置没成功：退避到期后再试。成功之前不选新候选，也不让
    // 手动请求重配 Wi-Fi，免得刚删掉的凭据又被连回去。
    if state.pending_forget.is_some() {
        retry_pending_forget(state, tick);
    }
    // 页面可见性由 HTTP 写、主循环下一拍应用。离开或切到后台立刻收起在飞的
    // 扫描：设备不该为看不见的页面继续占用射频。自动选择正等的那次扫描例外，
    // 它属于恢复流程，跑完才放下一次尝试。
    let presence = PRESENCE.lock().unwrap().effective(now);
    state.scan.set_presence(presence);
    if presence != Presence::Visible && !state.recovery_scan_waiting {
        // 收起在飞的扫描并把驱动里的接入点记录还回去；离开或后台时不能
        // 留着一批没人取走的记录占驱动内存。
        cancel_scan(state);
    }
    // 管理页提交的连接：热点开着就保持 Mixed（网页还在这块板上），否则只用
    // Client，不带 AP。这里只下发配置，凭据要等拿到可用地址才写 NVS。
    // 断开还没真正生效时先别下发新的手动目标：它会让驱动重配 Wi-Fi，
    // 把刚删掉的凭据又连回去。请求留在状态机里，断开成功后下一拍取走。
    if state.pending_forget.is_none() {
        if let Some(credentials) = state.provision.next_request() {
            cancel_scan(state);
            if start_client(state, &credentials, false) {
                note_link(LinkPhase::Connecting, &credentials.ssid, None);
            }
        }
    }
    let address = fresh_station_address(state);
    let has_ip = address.is_some();
    let waiting = state.link_wait.is_some();
    let waited = state
        .link_wait
        .map(|started| started.elapsed())
        .unwrap_or(Duration::ZERO);
    // 板屏那行字要显示这次尝试的网络名。tick 结算之后当前链路可能已经不再指向
    // 它（超时就会清掉），所以先记下来。
    let link_ssid = state
        .provision
        .status()
        .ssid
        .clone()
        .or_else(|| state.auto_attempt.as_ref().map(|saved| saved.ssid.clone()))
        .unwrap_or_default();
    // 等一次新连接时，只有重启之后真的收到「拿到地址」事件才算它的地址；
    // 还没等到时用 `None`，旧地址不能结算成这次连接的成功。
    // 自动接入：拿到可用地址后由状态机纳入已保存列表（含旧版迁移）。
    if has_ip {
        if let Some(credentials) = state.auto_attempt.take() {
            state
                .provision
                .note_negotiated_security(Some(negotiated_security(&state.wifi)));
            state.provision.note_connected(&credentials);
        }
    }
    // 管理边界：只有取得可用地址才提交保存这次尝试的凭据。
    state.provision.tick(address, waiting, waited);
    if state.link_wait.is_some() {
        let phase = link_phase(has_ip, waited);
        let ssid = link_ssid;
        let rssi = if reads_signal(phase) {
            state.wifi.get_rssi().ok()
        } else {
            None
        };
        if phase != LinkPhase::Connecting {
            state.link_wait = None;
            state.link_epoch = None;
            let auto = state.auto_attempt.take().is_some();
            if phase == LinkPhase::Online {
                log::info!("无线网络 {ssid} 已拿到地址");
            } else {
                log::warn!("无线网络 {ssid} 没拿到地址");
                if auto {
                    // 自动候选失败：本轮到下一个，不再重试它。当前链路不再
                    // 指向它，网页和圆屏不能停在正在连接上。
                    state.provision.auto_failed();
                    state.recovery.rejected();
                }
            }
        }
        note_link(phase, &ssid, rssi);
    } else if has_ip {
        if let Some(name) = state.provision.status().ssid.clone() {
            let rssi = state.wifi.get_rssi().ok();
            note_link(LinkPhase::Online, &name, rssi);
        }
    }
    // 自动选择与恢复。手动操作期间让位；热点开过就留到重启。
    let manual = state.provision.connecting()
        || state.pending_forget.is_some()
        || (state.link_wait.is_some() && state.auto_attempt.is_none());
    // 手动换网失败（超时或驱动拒绝）：撤回切换前真正在用的网络。这条恢复
    // 允许忽略它关闭了自动加入；之后普通自动选择仍只挑允许自动加入的记录。
    // 结果已经留在 `last_attempt` 里，恢复成功不会抹掉目标网络失败的那条。
    //
    // 手动闸门这一拍还立着（例如刚忘记当前网络、清站点配置还在退避重试）时
    // 先不取走：`Recovery::advance` 在手动期间会丢掉恢复目标，取走等于把它
    // 扔掉。留在状态机里，等闸门落下再交给恢复流程。
    if !manual {
        if let Some(previous) = state.provision.take_restore() {
            state.recovery.restore_first(previous);
        }
    }
    let visible: &[VisibleNetwork] = if state.scan_failed {
        // 上次扫描没完成：旧列表不能当成「现在看得见」。
        &[]
    } else {
        &state.networks
    };
    let legacy = state.provision.legacy_credentials().cloned();
    let current = state.provision.current_id();
    let ap_up = ap_enabled(&state.wifi);
    // 驱动里实际的热点状态：重配 Wi-Fi 可能已经把 AP 停掉，恢复要按事实来。
    state.recovery.note_hotspot(ap_up);
    let input = RecoveryInput {
        online: has_ip,
        manual,
        visible,
        networks: state.provision.saved_networks(),
        legacy: legacy.as_ref(),
        current: current.as_ref(),
        ap_up,
    };
    match state.recovery.advance(tick, &input) {
        Action::None => {}
        Action::Scan => begin_recovery_scan(state),
        Action::Connect(credentials) => {
            cancel_scan(state);
            if start_client(state, &credentials, true) {
                // 状态机立刻指向真正在试的网络，等地址期间网页和圆屏不再
                // 显示上一个候选或启动时的快照。
                state.provision.begin_auto_attempt(&credentials);
                note_link(LinkPhase::Connecting, &credentials.ssid, None);
            } else {
                // 驱动没接受这次自动配置：这个候选立刻算失败。
                state.provision.auto_failed();
                state.recovery.rejected();
            }
        }
        Action::Hotspot => match start_ap(state) {
            Ok(()) => {
                note_qr(&state.ap_ssid);
                log::info!("配网热点已开启，候选网络继续按轮次重试");
            }
            Err(err) => {
                log::error!("热点失败 {err}");
                state.recovery.hotspot_failed();
            }
        },
    }
    publish_portal(&state.wifi);
    state.provision.note_auto(state.recovery.status());
    note_snapshot(&mut state.provision, &state.wifi);
    publish_saved(state);
    // 连接状态落进扫描调度。恢复流程的扫描请求在 `refresh_for_recovery` 里
    // 已经排好队，不会因为这一拍稍后才清掉的 connecting 标志被丢掉。
    let busy = state.provision.connecting() || state.link_wait.is_some();
    state.scan.set_connecting(busy);
    WIFI_BUSY.store(busy, Ordering::Relaxed);
    if SCAN_REQUEST.swap(false, Ordering::Relaxed) {
        state.scan.refresh();
    }
    // 热点恢复这一拍也要能被扫描取走：驱动已经停掉时扫描会失败并回调
    // `recovery_scan_done`，恢复流程下一拍就会重开热点。
    advance_scan(state, tick, now);
    publish_scan(state);
    drop(guard);
    Refresh {
        qr: PENDING_QR
            .lock()
            .unwrap()
            .take()
            .and_then(|payload| qr_image(&payload)),
        name: PENDING_NAME.lock().unwrap().take(),
        signal: PENDING_SIGNAL.lock().unwrap().take(),
        portal: PENDING_PORTAL.lock().unwrap().take(),
    }
}

pub fn station_ready() -> bool {
    let guard = STATE.lock().unwrap();
    let Some(state) = guard.as_ref() else {
        return false;
    };
    if !state.wifi.is_connected().unwrap_or(false) {
        return false;
    }
    sta_address(&state.wifi).is_some()
}

/// 设备连接服务端用的地址。`talk` 每一轮读它；读的是服务端地址那一把锁，
/// 不等 Wi-Fi。没有可用地址就是 `None`。
pub fn saved_server() -> Option<String> {
    SERVER
        .lock()
        .unwrap()
        .as_ref()
        .and_then(|server| server.url().map(str::to_string))
}

/// `GET /api/server` 的响应体。读的是服务端地址那一把锁，不碰 Wi-Fi。
pub fn server_settings_json() -> String {
    SERVER
        .lock()
        .unwrap()
        .as_ref()
        .map(|server| server.json())
        .unwrap_or_else(|| ursa_provision::server_settings_json(None))
}

/// 保存服务端地址。校验和写入都在 `provision` 里；这里只把结果交给接口。
///
/// `path` 是回显里带回来的一段可选路径：旧配置可能有（`host:port/session`），
/// 保存主机和端口时不丢掉它。成功之后 `talk` 读 [`saved_server`] 就会拿到
/// 新地址。这里没有碰 Wi-Fi 配置，所以改地址不会触发重连，也不会动无线网络
/// 凭据。
pub fn save_server(host: &str, port: &str, path: &str) -> Result<(), SaveServerError> {
    SERVER
        .lock()
        .unwrap()
        .as_mut()
        .ok_or(SaveServerError::Store)?
        .save(host, port, path)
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

impl From<InvalidCredentials> for SavedRequestError {
    fn from(invalid: InvalidCredentials) -> Self {
        Self::Invalid(invalid)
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
    operation: impl FnOnce(&mut WifiState) -> Result<(), SavedRequestError>,
) -> Result<(), SavedRequestError> {
    let mut guard = STATE.lock().unwrap();
    let state = guard.as_mut().ok_or(SavedRequestError::Store)?;
    operation(state)?;
    publish_saved(state);
    Ok(())
}

/// 管理页提交的连接请求。只改状态机，配置和 30 秒等待都在主循环里推进。
pub fn request_connect(credentials: Credentials) -> Result<(), SavedRequestError> {
    credentials.validate()?;
    with_state(|state| state.provision.request(credentials).map_err(Into::into))
}

/// 点击一条已保存网络：用记录里的凭据连接，网页不用再提交密码。
pub fn request_saved(id: NetworkId) -> Result<(), SavedRequestError> {
    with_state(|state| state.provision.request_saved(&id).map_err(Into::into))
}

/// 更新一条记录的密码。新密码验证成功后才替换旧值。
pub fn request_password(id: NetworkId, password: String) -> Result<(), SavedRequestError> {
    with_state(|state| {
        state
            .provision
            .request_password(&id, &password)
            .map_err(Into::into)
    })
}

/// 修改自动加入。关闭当前网络的自动加入不会立即断开；写不进 NVS 就报错。
pub fn request_autojoin(id: NetworkId, autojoin: bool) -> Result<(), SavedRequestError> {
    with_state(|state| {
        state
            .provision
            .set_autojoin(&id, autojoin)
            .map_err(Into::into)
    })
}

/// 忘记一条已保存网络。当前网络也可以忘记：记录先可靠删除，接口返回真实的
/// 删除结果；断开和恢复在下一拍主循环里做，不在这条请求里等 Wi-Fi。
pub fn request_forget(id: NetworkId) -> Result<(), SavedRequestError> {
    with_state(|state| state.provision.forget(&id).map_err(Into::into))
}

/// `GET /api/saved` 的响应体。读的是主循环留下的快照，不碰 Wi-Fi。
pub fn saved_networks_json() -> String {
    SAVED
        .lock()
        .unwrap()
        .clone()
        .unwrap_or_else(|| build_saved_json(&[], None))
}

/// 一条已保存网络的详情。没有密码；不存在时是 `None`。
pub fn saved_detail_json(id: &NetworkId) -> Option<String> {
    let infos = SAVED_INFOS.lock().unwrap();
    infos
        .iter()
        .find(|network| network.ssid == id.ssid && network.security == id.security)
        .map(|network| saved_network_json(network, CURRENT.lock().unwrap().as_ref()))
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

/// 主循环每拍留一份管理页状态，HTTP 处理只读它，不抢 Wi-Fi 的状态锁。
fn note_snapshot(provision: &mut Provision<NvsStore>, wifi: &EspWifi<'static>) {
    let hotspot = hotspot(wifi, ap_address(wifi));
    // 只有拿到可用地址才读信号；读不到就不编一个值。
    let signal = match sta_address(wifi) {
        Some(_) => wifi.get_rssi().ok().map(|rssi| rssi as i16),
        None => None,
    };
    provision.note_signal(signal);
    *SNAPSHOT.lock().unwrap() = Some(status_json(provision.status(), hotspot));
}

fn note_qr(ssid: &str) {
    *PENDING_QR.lock().unwrap() = Some(format!("WIFI:T:nopass;S:{ssid};;"));
}

fn note_link(phase: LinkPhase, ssid: &str, rssi: Option<i32>) {
    *PENDING_NAME.lock().unwrap() = Some(name_line(phase, ssid));
    *PENDING_SIGNAL.lock().unwrap() = Some(signal_line(phase, rssi));
}

/// 板屏那行「打开 <地址>」跟着该打开的接口走：站点在线就是板子拿到的地址，
/// 否则热点开着时是热点地址，两种都在时站点地址优先。板屏不显示服务端地址。
///
/// 热点开没开要看 AP 生命周期（`is_ap_started`），不能用 `ap_netif` 读到的
/// 地址或 `esp_wifi_get_mode` 的配置模式代替：前者在热点关掉后还留着旧地址，
/// 后者在 `start` 失败后仍是 APSTA。接口已经不在了，敲进浏览器打不开。
fn publish_portal(wifi: &EspWifi<'static>) {
    let ap = ap_address(wifi);
    let state = hotspot(wifi, ap);
    // DNS 回答和手机探测跳转只能给真正的热点地址。热点停着时网卡上仍留着
    // 旧地址，照抄出去就是一个打不开的入口：清掉，等它真的回来再发布。
    let portal = state.address();
    {
        let mut guard = PORTAL_IP.lock().unwrap();
        if *guard != portal {
            if let Some(ip) = portal {
                log::info!("配网地址 {ip}");
            }
            *guard = portal;
        }
    }
    let line = portal_line(state, sta_address(wifi));
    let mut guard = PORTAL_LINE.lock().unwrap();
    if guard.as_deref() == Some(line.as_str()) {
        return;
    }
    *guard = Some(line.clone());
    drop(guard);
    *PENDING_PORTAL.lock().unwrap() = Some(line);
}

/// 热点网卡上的地址。热点关掉之后这里仍会读到它留下的旧值，所以单独用还不够。
fn ap_address(wifi: &EspWifi<'static>) -> Option<Ipv4Addr> {
    let info = wifi.ap_netif().get_ip_info().ok()?;
    (!info.ip.is_unspecified()).then_some(info.ip)
}

/// 驱动里热点是不是真的起来了。`is_ap_enabled` 只看 `esp_wifi_get_mode`：
/// `apply_wifi` 停掉驱动、设成 APSTA、再 `start()`，如果 `start` 失败，模式
/// 仍是 APSTA 但 AP 根本没起来。恢复流程和网页都要看生命周期状态。
fn ap_enabled(wifi: &EspWifi<'static>) -> bool {
    wifi.driver().is_ap_started().unwrap_or(false)
}

/// 热点现在开着没有。地址从 `ap_netif` 读，但「开着」看的是 AP 生命周期：
/// `get_ip_info` 只读地址，网卡停了它也不会变成 `0.0.0.0`，所以两者都要给。
fn hotspot(wifi: &EspWifi<'static>, ap: Option<Ipv4Addr>) -> Hotspot {
    hotspot_state(ap_enabled(wifi), ap)
}
/// 站点地址，`0.0.0.0` 和 `169.254.0.0/16` 都不算。
fn sta_address(wifi: &EspWifi<'static>) -> Option<Ipv4Addr> {
    let info = wifi.sta_netif().get_ip_info().ok()?;
    usable_station_address(info.ip).then_some(info.ip)
}

/// 这一拍能用来结算的站点地址。
///
/// 等一次新连接时，`link_epoch` 之后必须真的收到过「拿到地址」事件。重配
/// Wi-Fi 的 `stop()` 不等事件处理完就返回，旧地址可能还挂在网卡上；只看
/// `sta_address` 会把上一个网络的地址当成本次连接成功，顺手把目标凭据存进
/// 列表、清掉撤回目标。序号没前进就当作还没有地址，等满 30 秒照常超时。
///
/// 序号是 32 位并会回绕：这里只问「重启之后变过没有」，所以比较不等而不是
/// 大小。回绕一次需要约 40 亿次地址事件，一次连接最多记一次。
fn fresh_station_address(state: &WifiState) -> Option<Ipv4Addr> {
    // 驱动自己的关联状态也要对得上：重启之后只有真正重新关联到目标网络，
    // `sta` 才会回到 Connected。旧地址残留时这里仍是重启前的状态或已断开。
    if !state.wifi.driver().is_sta_connected().unwrap_or(false) {
        return None;
    }
    let address = sta_address(&state.wifi)?;
    match state.link_epoch {
        Some(epoch) if STA_IP_SERIAL.load(Ordering::Relaxed) == epoch => None,
        _ => Some(address),
    }
}

fn ap_config(ssid: &str) -> AccessPointConfiguration {
    let mut name: HeapString<32> = HeapString::new();
    let _ = name.push_str(ssid);
    AccessPointConfiguration {
        ssid: name,
        auth_method: AuthMethod::None,
        password: HeapString::new(),
        ..Default::default()
    }
}

/// 驱动配置按凭据里的安全类型下发。WPA3 需要 PMF；WPA2/3 混合两种都接受。
fn client_config(credentials: &Credentials) -> ClientConfiguration {
    let mut name: HeapString<32> = HeapString::new();
    let mut pass: HeapString<64> = HeapString::new();
    let _ = name.push_str(&credentials.ssid);
    let _ = pass.push_str(&credentials.password);
    let (auth_method, pmf_cfg) = match credentials.security {
        Security::Open => (AuthMethod::None, PmfConfiguration::NotCapable),
        Security::Wpa => (AuthMethod::WPA, PmfConfiguration::NotCapable),
        Security::WpaWpa2Personal => (AuthMethod::WPAWPA2Personal, PmfConfiguration::NotCapable),
        Security::Wpa3Personal => (AuthMethod::WPA3Personal, PmfConfiguration::new_required()),
        Security::Wpa2Wpa3Personal => (
            AuthMethod::WPA2WPA3Personal,
            PmfConfiguration::Capable { required: false },
        ),
        // 其余类型在 `Credentials::validate` 就拒了，这里不给驱动。
        Security::Wpa2Personal
        | Security::Wep
        | Security::Wpa2Enterprise
        | Security::WapiPersonal
        | Security::Unknown => (AuthMethod::WPA2Personal, PmfConfiguration::NotCapable),
    };
    ClientConfiguration {
        ssid: name,
        password: pass,
        auth_method,
        pmf_cfg,
        ..Default::default()
    }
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

/// 推进扫描：开始一次不阻塞的扫描，或者在超时兜底时收起这次扫描。
///
/// 扫描本身由驱动在后台做，主循环只轮询 `is_scan_done`，不在这里等。
/// 结果在 [`finish_scan`] 里一次取走，堆占用有界。
fn advance_scan(state: &mut WifiState, tick: Duration, now: Instant) {
    state.scan.advance(tick);
    if let Some(started) = state.scan_started {
        if now.duration_since(started) < SCAN_LIMIT {
            return;
        }
        // 兜底：驱动一直不报完成，收起这次扫描，不把后面的刷新都堵住。
        state.scan_failed = true;
        cancel_scan(state);
        recovery_scan_done(state);
        return;
    }
    if !state.scan.begin() {
        return;
    }
    // 驱动必须在 Client 或 Mixed 模式并且已经启动才能扫。热点还没起来时
    // 只有 Client；没有任何配置时也不能凭空开始，等下一拍。
    if !state.wifi.driver().is_sta_enabled().unwrap_or(false) {
        state.scan.finish();
        recovery_scan_done(state);
        return;
    }
    match state.wifi.start_scan(&ScanConfig::default(), false) {
        Ok(()) => {
            state.scan_started = Some(now);
            state.scan_records = true;
        }
        Err(err) => {
            log::warn!("扫描没开始 {err}");
            state.scan_failed = true;
            state.scan.finish();
            recovery_scan_done(state);
        }
    }
}

/// 收起一次扫描并把驱动攒下的接入点记录还回去。
///
/// ESP-IDF 要求扫描结束后取走或清空 AP 列表，停止的扫描也一样；只 `stop_scan`
/// 会把驱动里那批记录留着。取消、超时和读结果失败都走这里。
fn cancel_scan(state: &mut WifiState) {
    let was_running = state.scan_started.take().is_some();
    if was_running {
        let _ = state.wifi.stop_scan();
    }
    if was_running || state.scan_records {
        // 结果没取走就清掉：失败时列表可能半满，不能留在驱动里。
        unsafe {
            esp_idf_svc::sys::esp_wifi_clear_ap_list();
        }
        state.scan_records = false;
        state.scan.finish();
    }
    recovery_scan_done(state);
}

/// 扫描完成（或失败）后取一次结果并合并。只在主循环里调用。
fn finish_scan(state: &mut WifiState) {
    let Some(started) = state.scan_started.take() else {
        return;
    };
    if !state.wifi.is_scan_done().unwrap_or(false) {
        // 还没完成；放回去，下一拍再问。
        state.scan_started = Some(started);
        return;
    }
    match state.wifi.get_scan_result_n::<SCAN_APS>() {
        Ok((found, scanned)) => {
            let access_points: Vec<AccessPoint> = found
                .iter()
                .filter_map(|ap| {
                    let ssid = ap.ssid.as_str();
                    (!ssid.is_empty()).then(|| AccessPoint {
                        ssid: ssid.to_string(),
                        security: ap_security(ap),
                        signal: i16::from(ap.signal_strength),
                    })
                })
                .collect();
            state.networks = merge(&access_points);
            state.scan_serial = state.scan_serial.wrapping_add(1);
            state.scan_failed = false;
            // 只取到前 `SCAN_APS` 条时，驱动里剩下的记录也要还回去。
            if scanned > found.len() {
                unsafe {
                    esp_idf_svc::sys::esp_wifi_clear_ap_list();
                }
            }
            state.scan_records = false;
        }
        Err(err) => {
            log::warn!("扫描结果读不到 {err}");
            state.scan_failed = true;
            // 读失败时驱动里的记录还在，清掉再结束这次扫描。
            unsafe {
                esp_idf_svc::sys::esp_wifi_clear_ap_list();
            }
            state.scan_records = false;
        }
    }
    state.scan.finish();
    recovery_scan_done(state);
}

/// 有变化才重建 JSON：列表没变时不占堆。
fn publish_scan(state: &mut WifiState) {
    finish_scan(state);
    let signature = (
        state.scan_serial,
        state.scan_started.is_some(),
        state.scan_failed,
    );
    if state.published == Some(signature) {
        return;
    }
    state.published = Some(signature);
    let json = build_networks_json(&state.networks, signature.1, signature.2);
    *NETWORKS.lock().unwrap() = Some(json);
}

/// 已保存列表和当前标记变了才重建 JSON。当前网络可能在一次失败或超时后
/// 消失，而记录版本不变；两者都进签名，两个接口才不会各说各的。
fn publish_saved(state: &mut WifiState) {
    let current = state.provision.current_id();
    let signature = (state.provision.saved_revision(), current.clone());
    if state.saved_published.as_ref() == Some(&signature) {
        return;
    }
    state.saved_published = Some(signature);
    let infos = state.provision.saved_infos();
    let json = build_saved_json(&infos, current.as_ref());
    *SAVED_INFOS.lock().unwrap() = infos;
    *CURRENT.lock().unwrap() = current;
    *SAVED.lock().unwrap() = Some(json);
}

fn apply_wifi(
    wifi: &mut EspWifi<'static>,
    conf: &Configuration,
    connect: bool,
) -> Result<(), esp_idf_svc::sys::EspError> {
    // 重配 Wi-Fi 期间扫描让位：先收起在飞的扫描，再 stop → set_configuration。
    // 已知代价（ADR-0013）：stop → set_configuration → start 会重启 Wi-Fi，
    // WebSocket 随之断开，正在进行的连接被打断。所以开合热点不是免费的。
    WIFI_BUSY.store(true, Ordering::Relaxed);
    if wifi.is_started()? {
        wifi.stop()?;
    }
    wifi.set_configuration(conf)?;
    apply_pmf(conf);
    wifi.start()?;
    if connect {
        wifi.connect()?;
    }
    Ok(())
}

/// 把 PMF 设置真正写进站点配置。
///
/// esp-idf-svc 0.53 的 `ClientConfiguration -> wifi_sta_config_t` 转换把
/// `pmf_cfg` 固定成 `capable: false, required: false`，`PmfConfiguration`
/// 到不了 ESP-IDF。WPA3 与 WPA2/WPA3 个人网络需要 PMF，所以在 `set_configuration`
/// 之后、`start` 之前用原生接口补上。驱动重启配置时也会带着这份值。
///
/// 板上实测之前，WPA2/WPA3 的具体模式仍按扫描结果如实展示，不声称已经验证。
fn apply_pmf(conf: &Configuration) {
    use esp_idf_svc::sys::{
        esp_wifi_get_config, esp_wifi_set_config, wifi_config_t, wifi_interface_t_WIFI_IF_STA,
        ESP_OK,
    };
    let desired = match conf {
        Configuration::Client(client) | Configuration::Mixed(client, _) => client.pmf_cfg,
        _ => return,
    };
    let (capable, required) = match desired {
        PmfConfiguration::NotCapable => (false, false),
        PmfConfiguration::Capable { required } => (true, required),
    };
    let mut native: wifi_config_t = unsafe { core::mem::zeroed() };
    unsafe {
        if esp_wifi_get_config(wifi_interface_t_WIFI_IF_STA, &mut native) != ESP_OK {
            log::warn!("读不到站点配置，PMF 没有下发");
            return;
        }
        native.sta.pmf_cfg.capable = capable;
        native.sta.pmf_cfg.required = required;
        let err = esp_wifi_set_config(wifi_interface_t_WIFI_IF_STA, &mut native);
        if err != ESP_OK {
            log::warn!("PMF 设置没写进驱动 ({err})");
        }
    }
}

fn start_ap(state: &mut WifiState) -> Result<(), esp_idf_svc::sys::EspError> {
    // 重配 Wi-Fi 会停掉驱动，在飞的扫描结果一并作废，别把记录留在驱动里。
    cancel_scan(state);
    // 热点只开 AP 和站点。站点已经在线时用当前网络的凭据一起重连，别为了
    // 恢复热点把一条正常的语音链路丢在纯 AP 上；没有在线网络就保持空的
    // 站点配置，自动选择下一拍再下发候选（不绕过 Recovery 的顺序和去重）。
    //
    // 用这条链路实际成功过的凭据，而不是从记录重建：密码更新接上但写盘
    // 失败时，记录里仍是旧密码，按记录重配会把正在用的链路踢下线。
    // 自动候选还没结算时那份凭据就是唯一正确的来源。
    let current = state
        .provision
        .active_credentials()
        .cloned()
        .or_else(|| state.auto_attempt.clone());
    let (client, connect) = match &current {
        Some(credentials) => (client_config(credentials), true),
        None => (ClientConfiguration::default(), false),
    };
    apply_wifi(
        &mut state.wifi,
        &Configuration::Mixed(client, ap_config(&state.ap_ssid)),
        connect,
    )?;
    state.recovery.note_hotspot(ap_enabled(&state.wifi));
    publish_portal(&state.wifi);
    Ok(())
}

/// 管理页刚忘记的网络。记录已经落盘删除，这里只做下一拍才该做的事：
/// 当前网络立即断开并清掉站点配置，免得驱动拿着刚删掉的凭据又连回去；
/// 在等的地址作废；恢复流程丢掉还没用上的这份凭据。下一拍恢复流程按新的
/// 已保存列表重新扫描，试剩下的允许自动加入的记录，没有候选就开热点。
///
/// 清站点配置失败（驱动正忙、重启失败）时，这次断开留到下一拍重试：在它
/// 真正清掉之前不选新候选，否则旧凭据可能被连回去，管理页也会一直看到它。
fn apply_forgotten(state: &mut WifiState, forgotten: &[ForgottenNetwork]) {
    for entry in forgotten {
        state.recovery.forget(&entry.id, entry.current);
        let queued = state
            .auto_attempt
            .as_ref()
            .is_some_and(|attempt| attempt.id() == entry.id);
        if queued {
            state.auto_attempt = None;
            state.link_wait = None;
            state.link_epoch = None;
        }
        if entry.current {
            state.pending_forget = Some(entry.id.clone());
            // 新的一次忘记从最小间隔开始：上一轮失败留下的退避不该拖住它。
            state.forget_retry = Duration::ZERO;
            state.forget_retry_delay = FORGET_RETRY_MIN;
        }
    }
}

/// 重试还没真正生效的断开。成功之后清掉待办并把退避复位；失败就按
/// [`FORGET_RETRY_MIN`] 起指数退避（封顶 [`FORGET_RETRY_MAX`]）留到下一拍，
/// 期间 [`WifiState::pending_forget`] 挡住新的候选。不在每一拍都 stop/start：
/// 驱动一直失败时也要让管理页和语音保持响应。
fn retry_pending_forget(state: &mut WifiState, elapsed: Duration) {
    let Some(id) = state.pending_forget.clone() else {
        return;
    };
    if state.forget_retry > elapsed {
        state.forget_retry -= elapsed;
        return;
    }
    cancel_scan(state);
    state.link_wait = None;
    state.link_epoch = None;
    state.auto_attempt = None;
    // 热点要求开过就留到重启：清站点配置时保持 Mixed，管理页还在这块
    // 板上；否则回到纯 Client。
    let client = ClientConfiguration::default();
    let conf = if state.recovery.wants_hotspot() {
        Configuration::Mixed(client, ap_config(&state.ap_ssid))
    } else {
        Configuration::Client(client)
    };
    if let Err(err) = apply_wifi(&mut state.wifi, &conf, false) {
        log::warn!("忘记网络后还没能清掉站点配置 {err}，稍后再试");
        state.forget_retry = state.forget_retry_delay;
        state.forget_retry_delay = (state.forget_retry_delay * 2).min(FORGET_RETRY_MAX);
        return;
    }
    state.pending_forget = None;
    state.forget_retry = Duration::ZERO;
    state.forget_retry_delay = FORGET_RETRY_MIN;
    state.recovery.note_hotspot(ap_enabled(&state.wifi));
    note_link(LinkPhase::Failed, &id.ssid, None);
}

/// 把一组凭据下发给站点，并开始等地址。失败时状态机记成驱动拒绝。
///
/// `auto` 表示这是恢复流程挑的候选：它的凭据要留在 [`WifiState::auto_attempt`]，
/// 拿到地址后才纳入已保存列表。手动请求由状态机自己的尝试记录结算。
fn start_client(state: &mut WifiState, credentials: &Credentials, auto: bool) -> bool {
    // 热点一旦要求开过就留到重启。即使这一刻实际读不到 AP（刚失败的重启），
    // 也不能因此改用纯 Client：那样下一次成功连上后热点入口就永远没了。
    let conf = if state.recovery.wants_hotspot() {
        Configuration::Mixed(client_config(credentials), ap_config(&state.ap_ssid))
    } else {
        Configuration::Client(client_config(credentials))
    };
    // 重启之前记下站点 IP 事件的序号。重启会异步清掉旧地址；只有之后真的
    // 收到「拿到地址」，这次连接才算有了自己的地址。
    let epoch = STA_IP_SERIAL.load(Ordering::Relaxed);
    if apply_wifi(&mut state.wifi, &conf, true).is_ok() {
        state.link_wait = Some(Instant::now());
        state.link_epoch = Some(epoch);
        state.auto_attempt = auto.then(|| credentials.clone());
        publish_portal(&state.wifi);
        true
    } else {
        if !auto {
            state.provision.rejected();
        }
        state.link_wait = None;
        state.link_epoch = None;
        state.auto_attempt = None;
        note_link(LinkPhase::Failed, &credentials.ssid, None);
        false
    }
}

/// 自动选择这一轮先扫一次。真正的扫描由 [`advance_scan`] 在不阻塞主循环的
/// 情况下开始；结果由 [`finish_scan`] 取走并通知恢复状态机。
fn begin_recovery_scan(state: &mut WifiState) {
    state.scan.refresh_for_recovery();
    state.recovery_scan_waiting = true;
}

/// 恢复流程等的那次扫描有结论了（成功、失败、超时或被连接打断都算）。
fn recovery_scan_done(state: &mut WifiState) {
    if !state.recovery_scan_waiting {
        return;
    }
    state.recovery_scan_waiting = false;
    state.scan.recovery_finished();
    state.recovery.scanned();
}

/// 驱动当前关联的接入点认证方式。站点没连上时是 `Unknown`，迁移不会拿它
/// 覆盖推断出的类型。
fn negotiated_security(wifi: &EspWifi<'static>) -> Security {
    wifi.get_ap_info()
        .map(|ap| ap_security(&ap))
        .unwrap_or(Security::Unknown)
}

/// 读一个字符串键，把读错误和键不存在分开。凭据迁移必须用这个：读失败不能
/// 当成「没有这项」。
fn read_str_checked(
    store: &EspNvs<NvsDefault>,
    key: &str,
    max: usize,
) -> Result<Option<String>, String> {
    let mut buf = vec![0u8; max + 1];
    store
        .get_str(key, &mut buf)
        .map(|value| value.map(str::to_string))
        .map_err(|err| err.to_string())
}

/// 服务端地址的读取：读不出来和没有保存过都不算一个可用地址。
fn read_str(store: &EspNvs<NvsDefault>, key: &str, max: usize) -> Option<String> {
    read_str_checked(store, key, max).ok().flatten()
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
