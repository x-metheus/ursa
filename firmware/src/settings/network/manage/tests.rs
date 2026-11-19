use super::super::scan::Security;
use super::*;

fn network(
    ssid: &str,
    password: &str,
    security: Security,
    hidden: bool,
    autojoin: bool,
) -> SavedNetwork {
    SavedNetwork::new(
        &Credentials::with_security(ssid, password, security, hidden),
        autojoin,
        1,
    )
}

// 存放格式要能原样带回密码、隐藏标记、自动加入和最近成功顺序。
#[test]
fn saved_records_round_trip_through_the_store_format() {
    let records = vec![
        network("Home", "old-pass", Security::Wpa2Personal, false, true),
        network("Hidden", "pass", Security::Wpa3Personal, true, false),
        network("Cafe", "", Security::Open, false, true),
    ];
    let mut buf = [0u8; MAX_SAVED_BYTES];
    let len = encode_saved(&records, &mut buf).expect("编码");
    assert_eq!(decode_saved(&buf[..len]), Some(records));
}

#[test]
fn a_truncated_or_corrupt_store_is_not_read_as_records() {
    let records = vec![network("Home", "pass", Security::Wpa2Personal, false, true)];
    let mut buf = [0u8; MAX_SAVED_BYTES];
    let len = encode_saved(&records, &mut buf).expect("编码");
    assert_eq!(decode_saved(&buf[..len - 1]), None);
    let mut corrupt = buf[..len].to_vec();
    corrupt[0] = b'X';
    assert_eq!(decode_saved(&corrupt), None);
    assert_eq!(decode_saved(b""), None);
}

#[test]
fn ten_records_fit_in_the_fixed_buffer() {
    let records: Vec<SavedNetwork> = (0..MAX_SAVED_NETWORKS)
        .map(|index| {
            SavedNetwork::new(
                &Credentials::with_security(
                    &format!("Network-{index}"),
                    &"p".repeat(PASSWORD_MAX_BYTES),
                    Security::Wpa2Wpa3Personal,
                    false,
                ),
                true,
                index as u64,
            )
        })
        .collect();
    let mut buf = [0u8; MAX_SAVED_BYTES];
    let len = encode_saved(&records, &mut buf).expect("十条记录要装得下");
    assert!(len <= MAX_SAVED_BYTES);
    assert_eq!(decode_saved(&buf[..len]).map(|saved| saved.len()), Some(10));
}

#[test]
fn more_than_ten_records_are_refused_by_the_format() {
    let records: Vec<SavedNetwork> = (0..=MAX_SAVED_NETWORKS)
        .map(|index| {
            SavedNetwork::new(
                &Credentials::new(&format!("Network-{index}"), "pass"),
                true,
                1,
            )
        })
        .collect();
    let mut buf = [0u8; MAX_SAVED_BYTES];
    assert_eq!(
        encode_saved(&records, &mut buf),
        Err(SavedEncodeError::TooMany)
    );
}
