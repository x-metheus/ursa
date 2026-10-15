//! 配网：二维码让手机连上这块板的热点，网页里填写要连接的网络。

use std::net::Ipv4Addr;
use std::sync::Mutex;
use std::time::Instant;

use esp_idf_svc::hal::peripherals::Peripherals;
use esp_idf_svc::http::server::{Configuration as HttpConfig, EspHttpServer, Method};
use esp_idf_svc::io::{EspIOError, Write};
use esp_idf_svc::nvs::{EspDefaultNvsPartition, EspNvs, NvsDefault};
use esp_idf_svc::wifi::{
    AccessPointConfiguration, AuthMethod, ClientConfiguration, Configuration, EspWifi,
};
use heapless::String as HeapString;
use ursa_provision::{
    connect_page, connect_response, dns_reply, hotspot_state, link_phase, name_line,
    portal_caption, portal_line, reads_signal, redirect_location, server_address, signal_line,
    starts_hotspot, station_state, status_json, usable_station_address, DEFAULT_PORT, Hotspot,
    LinkPhase,
};

struct WifiState {
    wifi: EspWifi<'static>,
    store: EspNvs<NvsDefault>,
    ap_ssid: String,
    ap_up: bool,
    /// 这次开机站点拿到过可用地址。掉地址或改网络失败都不回退。
    ever_online: bool,
    connect: Option<(String, String)>,
    link_wait: Option<Instant>,
}

pub struct Refresh {
    pub qr: Option<slint::Image>,
    pub name: Option<String>,
    pub signal: Option<String>,
    pub portal: Option<String>,
}

static STATE: Mutex<Option<WifiState>> = Mutex::new(None);
static PORTAL: Mutex<Option<Ipv4Addr>> = Mutex::new(None);
static PORTAL_LINE: Mutex<Option<String>> = Mutex::new(None);
static PENDING_QR: Mutex<Option<String>> = Mutex::new(None);
static PENDING_NAME: Mutex<Option<String>> = Mutex::new(None);
static PENDING_SIGNAL: Mutex<Option<String>> = Mutex::new(None);
static PENDING_PORTAL: Mutex<Option<String>> = Mutex::new(None);
/// 最近一次算出的链路阶段。网页的 `/status` 只读它，不自己算也不拼文案。
static LINK: Mutex<LinkPhase> = Mutex::new(LinkPhase::Connecting);

pub fn start() {
    let modem = Peripherals::take().expect("外设").modem;
    let nvs = EspDefaultNvsPartition::take().expect("nvs");
    let sysloop = esp_idf_svc::eventloop::EspSystemEventLoop::take().expect("eventloop");
    let mut wifi = EspWifi::new(modem, sysloop, Some(nvs.clone())).expect("wifi");
    let mac = wifi
        .get_mac(esp_idf_svc::wifi::WifiDeviceId::Ap)
        .unwrap_or([0; 6]);
    let ap_ssid = format!("Ursa-{:02X}{:02X}{:02X}", mac[3], mac[4], mac[5]);
    let store = EspNvs::new(nvs, "ursa", true).expect("nvs 命名空间");
    let mut link_wait = None;
    if let (Some(ssid), Some(pass)) = (read_str(&store, "ssid", 32), read_str(&store, "pass", 64)) {
        if connect_sta(&mut wifi, &ssid, &pass).is_ok() {
            link_wait = Some(Instant::now());
            note_link(LinkPhase::Connecting, &ssid, None);
        }
    }
    publish_portal(&wifi);
    *STATE.lock().unwrap() = Some(WifiState {
        wifi,
        store,
        ap_ssid,
        ap_up: false,
        ever_online: false,
        connect: None,
        link_wait,
    });
    let _ = std::thread::Builder::new()
        .name("portal".into())
        .stack_size(12_288)
        .spawn(portal);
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
    // 热点按需：这次开机站点还没在线过、也没有在等连接时才开。开一次就留到下次重启，
    // ap_up 为真时不再重开。重开会重启 Wi-Fi，代价见 apply_wifi。
    let station = station_state(state.link_wait.is_some(), state.ever_online);
    if starts_hotspot(station, state.ap_up) {
        match start_ap(state) {
            Ok(()) => {
                state.ap_up = true;
                note_qr(&state.ap_ssid);
                publish_portal(&state.wifi);
                let saved = read_str(&state.store, "ssid", 32).unwrap_or_default();
                if !saved.is_empty() {
                    state.link_wait = Some(Instant::now());
                    note_link(LinkPhase::Connecting, &saved, None);
                }
            }
            Err(err) => log::error!("热点失败 {err}"),
        }
    } else {
        publish_portal(&state.wifi);
    }
    if let Some((ssid, password)) = state.connect.take() {
        // 热点开着就保持 Mixed（网页还在这块板上），否则只用 Client，不带 AP：
        // 热点只在没有地址时才开，改无线网络不应当把热点拉起来。
        let conf = if state.ap_up {
            Configuration::Mixed(client_config(&ssid, &password), ap_config(&state.ap_ssid))
        } else {
            Configuration::Client(client_config(&ssid, &password))
        };
        if apply_wifi(&mut state.wifi, &conf, true).is_ok() {
            let _ = state.store.set_str("ssid", &ssid);
            let _ = state.store.set_str("pass", &password);
            state.link_wait = Some(Instant::now());
            note_link(LinkPhase::Connecting, &ssid, None);
            publish_portal(&state.wifi);
        } else {
            state.link_wait = None;
            note_link(LinkPhase::Failed, &ssid, None);
        }
    } else if let Some(started) = state.link_wait {
        let has_ip = sta_address(&state.wifi).is_some();
        if has_ip {
            state.ever_online = true;
        }
        let phase = link_phase(has_ip, started.elapsed());
        let ssid = read_str(&state.store, "ssid", 32).unwrap_or_default();
        let rssi = if reads_signal(phase) {
            state.wifi.get_rssi().ok()
        } else {
            None
        };
        if phase != LinkPhase::Connecting {
            state.link_wait = None;
            if phase == LinkPhase::Online {
                log::info!("无线网络 {ssid} 已拿到地址");
            } else {
                log::warn!("无线网络 {ssid} 没拿到地址");
            }
        }
        note_link(phase, &ssid, rssi);
    } else if sta_address(&state.wifi).is_some() {
        state.ever_online = true;
        if let Some(name) = read_str(&state.store, "ssid", 32) {
            let rssi = state.wifi.get_rssi().ok();
            note_link(LinkPhase::Online, &name, rssi);
        }
    }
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

pub fn saved_server() -> Option<String> {
    let guard = STATE.lock().unwrap();
    let state = guard.as_ref()?;
    let raw = read_str(&state.store, "server", 160)?;
    protocol::session_url(&raw)
}

fn note_qr(ssid: &str) {
    *PENDING_QR.lock().unwrap() = Some(format!("WIFI:T:nopass;S:{ssid};;"));
}

fn note_link(phase: LinkPhase, ssid: &str, rssi: Option<i32>) {
    *LINK.lock().unwrap() = phase;
    *PENDING_NAME.lock().unwrap() = Some(name_line(phase, ssid));
    *PENDING_SIGNAL.lock().unwrap() = Some(signal_line(phase, rssi));
}

/// 板屏那行「打开 <地址>」跟着该打开的接口走：站点在线就是板子拿到的地址，
/// 否则热点开着时是热点地址，两种都在时站点地址优先。板屏不显示服务端地址。
///
/// 热点开没开要看 `is_ap_enabled`，不能用 `ap_netif` 读到的地址代替：热点关掉之后
/// 那张网卡上还留着旧地址，接口已经不在了，敲进浏览器打不开。
fn publish_portal(wifi: &EspWifi<'static>) {
    // `PORTAL` 是 DNS 回答与 302 跳转用的热点地址，行为保持不变。
    let ap = ap_address(wifi);
    if let Some(ip) = ap {
        let mut guard = PORTAL.lock().unwrap();
        if *guard != Some(ip) {
            log::info!("配网地址 {ip}");
            *guard = Some(ip);
        }
    }
    let line = portal_line(hotspot(wifi, ap), sta_address(wifi));
    let mut guard = PORTAL_LINE.lock().unwrap();
    if guard.as_deref() == Some(line.as_str()) {
        return;
    }
    *guard = Some(line.clone());
    drop(guard);
    *PENDING_PORTAL.lock().unwrap() = Some(line);
}

fn portal_addr() -> Option<Ipv4Addr> {
    *PORTAL.lock().unwrap()
}

/// 热点网卡上的地址。热点关掉之后这里仍会读到它留下的旧值，所以单独用还不够。
fn ap_address(wifi: &EspWifi<'static>) -> Option<Ipv4Addr> {
    let info = wifi.ap_netif().get_ip_info().ok()?;
    (!info.ip.is_unspecified()).then_some(info.ip)
}

/// 热点现在开着没有。地址从 `ap_netif` 读，但「开着」看的是 Wi-Fi 模式：
/// `get_ip_info` 只读地址，网卡停了它也不会变成 `0.0.0.0`，所以两者都要给。
fn hotspot(wifi: &EspWifi<'static>, ap: Option<Ipv4Addr>) -> Hotspot {
    let up = wifi.driver().is_ap_enabled().unwrap_or(false);
    hotspot_state(up, ap)
}
/// 站点地址，`0.0.0.0` 和 `169.254.0.0/16` 都不算。
fn sta_address(wifi: &EspWifi<'static>) -> Option<Ipv4Addr> {
    let info = wifi.sta_netif().get_ip_info().ok()?;
    usable_station_address(info.ip).then_some(info.ip)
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

fn client_config(ssid: &str, password: &str) -> ClientConfiguration {
    let mut name: HeapString<32> = HeapString::new();
    let mut pass: HeapString<64> = HeapString::new();
    let _ = name.push_str(ssid);
    let _ = pass.push_str(password);
    ClientConfiguration {
        ssid: name,
        password: pass,
        auth_method: if password.is_empty() {
            AuthMethod::None
        } else {
            AuthMethod::WPA2Personal
        },
        ..Default::default()
    }
}

fn apply_wifi(
    wifi: &mut EspWifi<'static>,
    conf: &Configuration,
    connect: bool,
) -> Result<(), esp_idf_svc::sys::EspError> {
    // 已知代价（ADR-0013）：stop → set_configuration → start 会重启 Wi-Fi，
    // WebSocket 随之断开，正在进行的连接被打断。所以开合热点不是免费的。
    if wifi.is_started()? {
        wifi.stop()?;
    }
    wifi.set_configuration(conf)?;
    wifi.start()?;
    if connect {
        wifi.connect()?;
    }
    Ok(())
}

fn start_ap(state: &mut WifiState) -> Result<(), esp_idf_svc::sys::EspError> {
    let saved_ssid = read_str(&state.store, "ssid", 32).unwrap_or_default();
    let saved_pass = read_str(&state.store, "pass", 64).unwrap_or_default();
    let client = if saved_ssid.is_empty() {
        ClientConfiguration::default()
    } else {
        client_config(&saved_ssid, &saved_pass)
    };
    apply_wifi(
        &mut state.wifi,
        &Configuration::Mixed(client, ap_config(&state.ap_ssid)),
        !saved_ssid.is_empty(),
    )
}

fn connect_sta(
    wifi: &mut EspWifi<'static>,
    ssid: &str,
    password: &str,
) -> Result<(), esp_idf_svc::sys::EspError> {
    apply_wifi(
        wifi,
        &Configuration::Client(client_config(ssid, password)),
        true,
    )
}

fn read_str(store: &EspNvs<NvsDefault>, key: &str, max: usize) -> Option<String> {
    let mut buf = vec![0u8; max + 1];
    store
        .get_str(key, &mut buf)
        .ok()
        .flatten()
        .map(str::to_string)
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

fn portal() {
    // 网页服务在进程启动时就建立，并一直开着：它绑所有接口，AP / Mixed / STA 三种模式
    // 下都能访问。站点拿到地址、热点不再需要之后，这个服务也不停（ADR-0013）。
    let Ok(mut server) = EspHttpServer::new(&HttpConfig {
        http_port: 80,
        stack_size: 12288,
        uri_match_wildcard: true,
        ..Default::default()
    }) else {
        log::error!("网页服务没起来");
        return;
    };
    // 先注册 `/status`：精确匹配要排在通配 `*` 之前，否则请求会被探测地址那条抢走。
    let _ = server.fn_handler("/status", Method::Get, |request| {
        let body = status_json(*LINK.lock().unwrap());
        let mut response = request.into_response(
            200,
            Some("OK"),
            &[("Content-Type", "application/json; charset=utf-8")],
        )?;
        response.write_all(body.as_bytes())?;
        Ok::<(), EspIOError>(())
    });
    // 探测地址（/generate_204、/hotspot-detect.html 等）也要回到配网页，
    // 手机才会弹出登录，而不是只说连不上互联网。
    let _ = server.fn_handler("*", Method::Get, |request| {
        if request.uri() == "/" {
            let body = page_html();
            let mut response = request.into_response(
                200,
                Some("OK"),
                &[("Content-Type", "text/html; charset=utf-8")],
            )?;
            response.write_all(body.as_bytes())?;
        } else if let Some(ip) = portal_addr() {
            let location = redirect_location(ip);
            let mut response =
                request.into_response(302, Some("Found"), &[("Location", &location)])?;
            response.write_all(location.as_bytes())?;
        } else {
            let body = page_html();
            let mut response = request.into_response(
                200,
                Some("OK"),
                &[("Content-Type", "text/html; charset=utf-8")],
            )?;
            response.write_all(body.as_bytes())?;
        }
        Ok::<(), EspIOError>(())
    });
    let _ = server.fn_handler("/connect", Method::Post, |mut request| {
        let mut buf = [0u8; 512];
        let n = request.read(&mut buf).unwrap_or(0);
        let (ssid, password, host, port) = form_fields(&buf[..n]);
        if let Some(state) = STATE.lock().unwrap().as_mut() {
            if let Some(raw) = server_address(
                host.as_deref().unwrap_or_default(),
                port.as_deref().unwrap_or_default(),
            ) {
                match protocol::session_url(&raw) {
                    Some(url) => {
                        // NVS 的 `server` 存 `host:port`，不带 `ws://`。
                        let _ = state.store.set_str("server", &raw);
                        log::info!("服务端地址 {url}");
                    }
                    None => log::error!("服务端地址无效 {raw}"),
                }
            }
            if let Some(ssid) = ssid {
                state.connect = Some((ssid, password));
                // 新一次尝试排队时就把状态打回「连接中」，否则上一轮留下的
                // 终态会让刚打开的页面一上来就停轮询。
                *LINK.lock().unwrap() = LinkPhase::Connecting;
            }
        }
        let page = connect_page();
        let mut response =
            request.into_response(200, Some("OK"), &[("Content-Type", page.content_type)])?;
        response.write_all(page.body.as_bytes())?;
        Ok::<(), EspIOError>(())
    });
    let _ = std::thread::Builder::new()
        .name("dns".into())
        .stack_size(4096)
        .spawn(dns);
    loop {
        std::thread::sleep(std::time::Duration::from_secs(3600));
    }
}

fn page_html() -> String {
    let mut nets = String::new();
    if let Some(state) = STATE.lock().unwrap().as_mut() {
        if let Ok(list) = state.wifi.scan() {
            for ap in &list {
                let name = ap.ssid.as_str();
                if name.is_empty() {
                    continue;
                }
                let shown = escape(name);
                nets.push_str(&format!(
                    "<label><input type=\"radio\" name=\"ssid\" value=\"{shown}\"> {shown}</label><br>"
                ));
            }
        }
    }
    format!(
        "<!doctype html><meta charset=utf-8><meta name=viewport content=\"width=device-width\"><title>配网</title><form method=post action=/connect>{nets}<p>网络名字 <input name=ssid></p><p>密码 <input name=password type=password></p><p>主机 <input name=host placeholder=192.168.1.10></p><p>端口 <input name=port inputmode=numeric value={DEFAULT_PORT}></p><button>连接</button></form>"
    )
}

/// 表单里空掉的框（以及整个表单都不是 UTF-8 时）不会出现在返回值里。
fn form_fields(body: &[u8]) -> (Option<String>, String, Option<String>, Option<String>) {
    let Some(text) = std::str::from_utf8(body).ok() else {
        return (None, String::new(), None, None);
    };
    let mut ssid = None;
    let mut password = None;
    let mut host = None;
    let mut port = None;
    for pair in text.split('&') {
        let Some((key, value)) = pair.split_once('=') else {
            continue;
        };
        let value = decode(value);
        match key {
            "ssid" if !value.is_empty() => ssid = Some(value),
            "password" => password = Some(value),
            "host" if !value.is_empty() => host = Some(value),
            "port" if !value.is_empty() => port = Some(value),
            _ => {}
        }
    }
    (ssid, password.unwrap_or_default(), host, port)
}

fn decode(value: &str) -> String {
    let mut bytes = Vec::new();
    let raw = value.as_bytes();
    let mut index = 0;
    while index < raw.len() {
        match raw[index] {
            b'+' => {
                bytes.push(b' ');
                index += 1;
            }
            b'%' if index + 2 < raw.len() => {
                if let Ok(byte) = u8::from_str_radix(&value[index + 1..index + 3], 16) {
                    bytes.push(byte);
                }
                index += 3;
            }
            byte => {
                bytes.push(byte);
                index += 1;
            }
        }
    }
    String::from_utf8_lossy(&bytes).into_owned()
}

fn escape(value: &str) -> String {
    let mut out = String::new();
    for ch in value.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
    out
}

fn dns() {
    let ip = loop {
        if let Some(ip) = portal_addr() {
            break ip;
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    };
    log::info!("DNS 绑定 {ip}:53");
    let socket = loop {
        match std::net::UdpSocket::bind((ip, 53)) {
            Ok(socket) => break socket,
            Err(err) => {
                log::warn!("DNS 还绑不上 {ip}: {err}");
                std::thread::sleep(std::time::Duration::from_secs(1));
            }
        }
    };
    let mut buf = [0u8; 512];
    loop {
        let Ok((size, from)) = socket.recv_from(&mut buf) else {
            continue;
        };
        if size < 12 {
            continue;
        }
        let mut reply = [0u8; 512];
        let Some(len) = dns_reply(&buf[..size], &mut reply, ip) else {
            continue;
        };
        let _ = socket.send_to(&reply[..len], from);
    }
}
