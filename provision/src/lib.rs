//! 配网里不碰板子的部分：热点地址、手机上的回答、拿到地址之前的信号。

use std::net::Ipv4Addr;
use std::time::Duration;

/// 发起连接后，这么久还没有地址就不再等。
pub const CONNECT_WAIT: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum LinkPhase {
    Connecting,
    Online,
    Failed,
}

pub fn link_phase(has_ip: bool, waited: Duration) -> LinkPhase {
    if has_ip {
        LinkPhase::Online
    } else if waited >= CONNECT_WAIT {
        LinkPhase::Failed
    } else {
        LinkPhase::Connecting
    }
}

/// 只有站点已经拿到地址，才可以读信号。
pub fn reads_signal(phase: LinkPhase) -> bool {
    phase == LinkPhase::Online
}

pub fn signal_line(phase: LinkPhase, rssi: Option<i32>) -> String {
    match phase {
        LinkPhase::Connecting => "连接中".to_string(),
        LinkPhase::Failed => "未接上".to_string(),
        LinkPhase::Online => match rssi {
            Some(rssi) => format!("{rssi} dBm"),
            None => "未接上".to_string(),
        },
    }
}

pub fn name_line(phase: LinkPhase, ssid: &str) -> String {
    match phase {
        LinkPhase::Failed => "没连上".to_string(),
        LinkPhase::Connecting | LinkPhase::Online => ssid.to_string(),
    }
}

/// 网页上那一行链路状态。固件只把这个字符串写进 JSON。
pub const STATUS_CONNECTING: &str = "连接中";
pub const STATUS_ONLINE: &str = "已连上";
pub const STATUS_FAILED: &str = "没连上";

pub fn status_text(phase: LinkPhase) -> &'static str {
    match phase {
        LinkPhase::Connecting => STATUS_CONNECTING,
        LinkPhase::Online => STATUS_ONLINE,
        LinkPhase::Failed => STATUS_FAILED,
    }
}

/// `GET /status` 的响应体：只有状态文案，不含板子地址。
pub fn status_json(phase: LinkPhase) -> String {
    format!("{{\"status\":\"{}\"}}", status_text(phase))
}

pub fn portal_caption(portal: Ipv4Addr) -> String {
    format!("打开 {portal}")
}

pub fn redirect_location(portal: Ipv4Addr) -> String {
    format!("http://{portal}/")
}

pub struct ConnectResponse {
    pub content_type: &'static str,
    pub body: String,
}

/// `POST /connect` 成功后的页面：自带内联脚本轮询 `/status`，
/// 到「已连上」或「没连上」就停。不加载任何外部资源。
/// 停止条件从 [`status_text`] 取，文案改了这里跟着改。
pub fn connect_page() -> ConnectResponse {
    let body = format!(
        r#"<!doctype html><meta charset=utf-8><meta name=viewport content="width=device-width"><title>手机设置</title><p id=status>{connecting}</p><script>
var settled=["{online}","{failed}"];
function poll(){{
  fetch("/status",{{cache:"no-store"}}).then(function(r){{return r.json()}}).then(function(s){{
    document.getElementById("status").textContent=s.status;
    if(settled.indexOf(s.status)<0){{setTimeout(poll,1000)}}
  }}).catch(function(){{setTimeout(poll,1000)}});
}}
poll();
</script>"#,
        connecting = status_text(LinkPhase::Connecting),
        online = status_text(LinkPhase::Online),
        failed = status_text(LinkPhase::Failed),
    );
    ConnectResponse {
        content_type: "text/html; charset=utf-8",
        body,
    }
}

fn skip_name(packet: &[u8], mut index: usize) -> Option<usize> {
    for _ in 0..16 {
        let len = *packet.get(index)? as usize;
        if len == 0 {
            return Some(index + 1);
        }
        if len & 0xC0 == 0xC0 {
            return Some(index + 2);
        }
        if len & 0xC0 != 0 {
            return None;
        }
        index += 1 + len;
    }
    None
}

/// A 记录回答热点实际地址。AAAA 和其他类型回答空结果，让手机改用 IPv4。
pub fn dns_reply(query: &[u8], out: &mut [u8], portal: Ipv4Addr) -> Option<usize> {
    if query.len() < 12 || query[2] & 0x80 != 0 {
        return None;
    }
    let questions = u16::from_be_bytes([query[4], query[5]]);
    if questions != 1 {
        return None;
    }
    let after = skip_name(query, 12)?;
    if after + 4 > query.len() {
        return None;
    }
    let qtype = u16::from_be_bytes([query[after], query[after + 1]]);
    let qclass = u16::from_be_bytes([query[after + 2], query[after + 3]]);
    let end = after + 4;
    if end > out.len() {
        return None;
    }
    out[..end].copy_from_slice(&query[..end]);
    out[2] = 0x84 | (query[2] & 0x01);
    out[3] = 0x80;
    out[6] = 0;
    out[7] = 0;
    out[8] = 0;
    out[9] = 0;
    out[10] = 0;
    out[11] = 0;
    if qclass == 1 && qtype == 1 {
        if end + 16 > out.len() {
            return None;
        }
        out[7] = 1;
        let octets = portal.octets();
        out[end..end + 16].copy_from_slice(&[
            0xC0, 0x0C, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, 0x00, 0x3C, 0x00, 0x04, octets[0],
            octets[1], octets[2], octets[3],
        ]);
        return Some(end + 16);
    }
    Some(end)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(labels: &[&str], qtype: u16) -> Vec<u8> {
        let mut packet = vec![
            0x12, 0x34, 0x01, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        for label in labels {
            packet.push(label.len() as u8);
            packet.extend(label.as_bytes());
        }
        packet.push(0);
        packet.extend(qtype.to_be_bytes());
        packet.extend(1u16.to_be_bytes());
        packet
    }

    #[test]
    fn dns_a_record_uses_the_measured_hotspot_address() {
        let query = query(&["ursa", "local"], 1);
        let mut out = [0u8; 512];
        let len = dns_reply(&query, &mut out, Ipv4Addr::new(192, 168, 71, 1)).unwrap();
        assert_eq!(u16::from_be_bytes([out[6], out[7]]), 1);
        assert_eq!(&out[len - 4..len], &[192, 168, 71, 1]);
        assert!(!out[..len].windows(4).any(|bytes| bytes == [192, 168, 4, 1]));
    }

    #[test]
    fn dns_a_record_follows_the_address_it_is_given() {
        let query = query(&["x"], 1);
        let mut out = [0u8; 512];
        let len = dns_reply(&query, &mut out, Ipv4Addr::new(10, 1, 2, 3)).unwrap();
        assert_eq!(&out[len - 4..len], &[10, 1, 2, 3]);
    }

    #[test]
    fn dns_aaaa_has_no_answer() {
        let query = query(&["ursa", "local"], 28);
        let mut out = [0u8; 512];
        let len = dns_reply(&query, &mut out, Ipv4Addr::new(192, 168, 71, 1)).unwrap();
        assert_eq!(u16::from_be_bytes([out[6], out[7]]), 0);
        assert_eq!(len, query.len());
        assert!(!out[..len]
            .windows(4)
            .any(|bytes| bytes == [192, 168, 71, 1]));
    }

    #[test]
    fn redirect_and_caption_use_the_hotspot_address() {
        let portal = Ipv4Addr::new(192, 168, 71, 1);
        assert_eq!(redirect_location(portal), "http://192.168.71.1/");
        assert_eq!(portal_caption(portal), "打开 192.168.71.1");
    }

    #[test]
    fn status_of_a_connecting_link_is_connecting() {
        assert_eq!(status_text(LinkPhase::Connecting), "连接中");
    }

    #[test]
    fn status_of_an_online_link_is_connected() {
        assert_eq!(status_text(LinkPhase::Online), "已连上");
    }

    #[test]
    fn status_of_a_failed_link_is_not_connected() {
        assert_eq!(status_text(LinkPhase::Failed), "没连上");
    }

    #[test]
    fn status_json_carries_the_status_text_and_nothing_else() {
        assert_eq!(status_json(LinkPhase::Connecting), r#"{"status":"连接中"}"#);
        assert_eq!(status_json(LinkPhase::Online), r#"{"status":"已连上"}"#);
        assert_eq!(status_json(LinkPhase::Failed), r#"{"status":"没连上"}"#);
    }

    #[test]
    fn connect_page_polls_status_with_an_inline_script() {
        let page = connect_page();
        assert_eq!(page.content_type, "text/html; charset=utf-8");
        assert!(page.body.contains("<script>"));
        assert!(page.body.contains("fetch(\"/status\""));
        assert!(!page.body.contains("<script src"));
        assert!(!page.body.contains("http://"));
        assert!(!page.body.contains("https://"));
    }

    #[test]
    fn connect_page_stops_on_the_two_settled_states() {
        let page = connect_page();
        assert!(page.body.contains(r#"["已连上","没连上"]"#));
        assert!(page.body.contains("连接中"));
    }

    #[test]
    fn signal_stays_connecting_until_the_station_has_an_ip() {
        let phase = link_phase(false, Duration::from_secs(1));
        assert_eq!(phase, LinkPhase::Connecting);
        assert!(!reads_signal(phase));
        assert_eq!(signal_line(phase, Some(-40)), "连接中");
        assert_eq!(name_line(phase, "Home"), "Home");
        assert_eq!(
            link_phase(false, Duration::from_secs(29)),
            LinkPhase::Connecting
        );
    }

    #[test]
    fn signal_is_rssi_after_the_station_has_an_ip() {
        let phase = link_phase(true, Duration::from_secs(30));
        assert_eq!(phase, LinkPhase::Online);
        assert!(reads_signal(phase));
        assert_eq!(signal_line(phase, Some(-63)), "-63 dBm");
        assert_eq!(signal_line(phase, None), "未接上");
        assert_eq!(name_line(phase, "Home"), "Home");
    }

    #[test]
    fn giving_up_does_not_invent_a_signal() {
        let phase = link_phase(false, Duration::from_secs(30));
        assert_eq!(phase, LinkPhase::Failed);
        assert!(!reads_signal(phase));
        assert_eq!(signal_line(phase, Some(-63)), "未接上");
        assert_eq!(name_line(phase, "Home"), "没连上");
    }
}
