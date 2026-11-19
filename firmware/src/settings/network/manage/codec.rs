//! 已保存网络在存放里的字节格式。
//!
//! 格式有版本头、条数和每条的长度前缀；读取时任何截断或坏字段都让整份
//! 记录作废，不会读出一条拼错的凭据。

use super::super::scan::Security;
use super::{Credentials, SavedNetwork, MAX_SAVED_NETWORKS, PASSWORD_MAX_BYTES, SSID_MAX_BYTES};

/// 记录编码失败的原因。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SavedEncodeError {
    /// 超过 [`MAX_SAVED_NETWORKS`]。
    TooMany,
    /// 一条记录的字段不成立。
    Invalid,
    /// 编码结果超过调用方给的缓冲区。
    TooLarge,
}

/// 把记录编码成存放里的字节。格式有版本头、条数和每条的长度前缀；读取时
/// 任何截断或坏字段都让整份记录作废，不会读出一条拼错的凭据。
pub fn encode_saved(networks: &[SavedNetwork], out: &mut [u8]) -> Result<usize, SavedEncodeError> {
    if networks.len() > MAX_SAVED_NETWORKS {
        return Err(SavedEncodeError::TooMany);
    }
    let mut cursor = 0;
    put(out, &mut cursor, b"URSA1")?;
    put(out, &mut cursor, &[networks.len() as u8])?;
    for network in networks {
        let ssid = network.ssid.as_bytes();
        if ssid.is_empty() || ssid.len() > SSID_MAX_BYTES {
            return Err(SavedEncodeError::Invalid);
        }
        let password = network.password.as_bytes();
        if password.len() > PASSWORD_MAX_BYTES {
            return Err(SavedEncodeError::Invalid);
        }
        let security = network.security.as_str().as_bytes();
        if security.len() > u8::MAX as usize {
            return Err(SavedEncodeError::Invalid);
        }
        put(out, &mut cursor, &[ssid.len() as u8])?;
        put(out, &mut cursor, ssid)?;
        put(out, &mut cursor, &[password.len() as u8])?;
        put(out, &mut cursor, password)?;
        put(out, &mut cursor, &[security.len() as u8])?;
        put(out, &mut cursor, security)?;
        let flags = u8::from(network.hidden) | (u8::from(network.autojoin) << 1);
        put(out, &mut cursor, &[flags])?;
        put(out, &mut cursor, &network.last_success.to_be_bytes())?;
    }
    Ok(cursor)
}

/// 读回记录。格式不对、截断或字段不成立都返回 `None`，调用方保留旧凭据。
pub fn decode_saved(bytes: &[u8]) -> Option<Vec<SavedNetwork>> {
    if bytes.len() < 6 || &bytes[..5] != b"URSA1" {
        return None;
    }
    let count = bytes[5] as usize;
    if count > MAX_SAVED_NETWORKS {
        return None;
    }
    let mut cursor = 6;
    let mut networks: Vec<SavedNetwork> = Vec::with_capacity(count);
    for _ in 0..count {
        let ssid_len = take(bytes, &mut cursor, 1)?[0] as usize;
        if ssid_len == 0 || ssid_len > SSID_MAX_BYTES {
            return None;
        }
        let ssid = std::str::from_utf8(take(bytes, &mut cursor, ssid_len)?).ok()?;
        let password_len = take(bytes, &mut cursor, 1)?[0] as usize;
        if password_len > PASSWORD_MAX_BYTES {
            return None;
        }
        let password = std::str::from_utf8(take(bytes, &mut cursor, password_len)?).ok()?;
        let security_len = take(bytes, &mut cursor, 1)?[0] as usize;
        let security = std::str::from_utf8(take(bytes, &mut cursor, security_len)?).ok()?;
        let security = Security::parse(security)?;
        let flags = take(bytes, &mut cursor, 1)?[0];
        let last_success = u64::from_be_bytes(take(bytes, &mut cursor, 8)?.try_into().ok()?);
        let credentials = Credentials::with_security(ssid, password, security, flags & 1 == 1);
        let network = SavedNetwork::new(&credentials, flags & 2 == 2, last_success);
        // 同身份重复只保留最近成功的那条，重复迁移不会多占位置。
        match networks.iter_mut().find(|seen| seen.id() == network.id()) {
            Some(seen) if seen.last_success < network.last_success => *seen = network,
            Some(_) => {}
            None => networks.push(network),
        }
    }
    if cursor != bytes.len() {
        return None;
    }
    Some(networks)
}

fn put(out: &mut [u8], cursor: &mut usize, bytes: &[u8]) -> Result<(), SavedEncodeError> {
    let end = cursor.saturating_add(bytes.len());
    if end > out.len() {
        return Err(SavedEncodeError::TooLarge);
    }
    out[*cursor..end].copy_from_slice(bytes);
    *cursor = end;
    Ok(())
}

fn take<'a>(bytes: &'a [u8], cursor: &mut usize, len: usize) -> Option<&'a [u8]> {
    let end = cursor.checked_add(len)?;
    let slice = bytes.get(*cursor..end)?;
    *cursor = end;
    Some(slice)
}
