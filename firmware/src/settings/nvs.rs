//! 设备已保存网络与服务端地址的 NVS 读写。

use std::sync::{Arc, Mutex};

use esp_idf_svc::handle::RawHandle;
use esp_idf_svc::nvs::{EspDefaultNvsPartition, EspNvs, NvsDefault};

use crate::voice::Device;

use super::network::{
    self, decode_saved, encode_saved, CredentialStore, Provision, SaveServerError, SavedNetwork,
    ServerSettings, ServerStore, MAX_SAVED_BYTES, MAX_SERVER_BYTES,
};

const SETTINGS_NAMESPACE: &str = "ursa";
const SERVER_KEY: &str = "server";

/// NVS 里已保存网络的键。整份列表是一个 blob：一次写入，要么整份换成新的，
/// 要么旧值还在。
const SAVED_KEY: &str = "nets";

/// 已保存网络的 NVS 存放。
///
/// `EspNvs::set_blob` 会先删键再写：写到一半失败旧列表就没了。这里直接调
/// SDK 的 `nvs_set_blob`——它按新值占位、失败时不动旧值——再提交。
pub struct NvsWifiStore(EspNvs<NvsDefault>);

impl CredentialStore for NvsWifiStore {
    fn load(&self) -> Result<Vec<SavedNetwork>, String> {
        // 读失败或内容损坏时停止写入，避免盖掉读不出来的列表。
        let mut buf = [0u8; MAX_SAVED_BYTES];
        match self.0.get_blob(SAVED_KEY, &mut buf) {
            Ok(None) => Ok(Vec::new()),
            Ok(Some(bytes)) => {
                decode_saved(bytes).ok_or_else(|| format!("已保存网络损坏 ({} 字节)", bytes.len()))
            }
            Err(err) => Err(err.to_string()),
        }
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
}

/// 服务端地址的 NVS 键是 `server`，值是 `host:port[/path]`。
///
/// `EspNvs::set_str` 会先删键再写：写到一半失败（比如空间不够）旧值就没了，
/// 和「失败时保留原来的地址」冲突。这里直接调 SDK 的 `nvs_set_str`——它按
/// 新值占位、失败时不动旧值——再提交。
struct NvsServerStore(EspNvs<NvsDefault>);

impl ServerStore for NvsServerStore {
    fn saved(&self) -> Option<String> {
        // 读的上限和保存的上限是同一个：写了读不回来的值不算保存。
        read_str(&self.0, SERVER_KEY, MAX_SERVER_BYTES)
    }

    fn save(&mut self, raw: &str) -> Result<(), String> {
        use esp_idf_svc::sys::EspError;
        use std::ffi::CString;
        let key = CString::new(SERVER_KEY).map_err(|err| err.to_string())?;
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

/// 设备共用的服务端地址，可以独立于 Wi-Fi 操作读写。
static SERVER: Mutex<Option<ServerSettings<NvsServerStore>>> = Mutex::new(None);
static SERVER_URL: Mutex<Option<Arc<str>>> = Mutex::new(None);

pub fn load_network_settings(
    nvs: EspDefaultNvsPartition,
    device: &Device,
) -> Provision<NvsWifiStore> {
    let credentials = EspNvs::new(nvs.clone(), SETTINGS_NAMESPACE, true).expect("nvs 命名空间");
    let server = EspNvs::new(nvs, SETTINGS_NAMESPACE, true).expect("nvs 命名空间");
    let provision = Provision::new(NvsWifiStore(credentials));
    let server = ServerSettings::new(NvsServerStore(server));
    let mut stored = SERVER.lock().expect("server settings");
    publish_server_url(device, server.url());
    *stored = Some(server);
    provision
}

/// 语音链路只读取共享快照，保存时的 NVS 写入不会占用这把锁。
pub fn server_url_snapshot() -> Option<Arc<str>> {
    SERVER_URL.lock().expect("server URL snapshot").clone()
}

/// 读取设备对话连接使用的地址。
#[expect(dead_code, reason = "保留原有的设备设置读取入口")]
pub fn server_url() -> Option<String> {
    server_url_snapshot().as_deref().map(str::to_owned)
}

fn publish_server_url(device: &Device, url: Option<&str>) {
    // 调用方持 SERVER 锁将持久化和快照发布串行化。语音链路只读 SERVER_URL。
    device.publish_network_change(|| {
        let mut snapshot = SERVER_URL.lock().expect("server URL snapshot");
        if snapshot.as_deref() == url {
            return false;
        }
        *snapshot = url.map(Arc::from);
        true
    });
}

/// `GET /api/server` 的响应体。读的是服务端地址那一把锁，不碰 Wi-Fi。
pub fn server_settings_json() -> String {
    SERVER
        .lock()
        .unwrap()
        .as_ref()
        .map(|server| server.json())
        .unwrap_or_else(|| network::server_settings_json(None))
}

/// 保存校验通过的服务端地址，保留旧地址可能带有的路径。
/// [`server_url`] 返回最近一次成功保存的地址。
pub fn save_server(
    host: &str,
    port: &str,
    path: &str,
    device: &Device,
) -> Result<(), SaveServerError> {
    let mut stored = SERVER.lock().expect("server settings");
    let server = stored.as_mut().ok_or(SaveServerError::Store)?;
    server.save(host, port, path)?;
    publish_server_url(device, server.url());
    Ok(())
}

/// 服务端地址的读取：读不出来和没有保存过都不算一个可用地址。
fn read_str(store: &EspNvs<NvsDefault>, key: &str, max: usize) -> Option<String> {
    let mut buf = vec![0u8; max + 1];
    store
        .get_str(key, &mut buf)
        .ok()
        .flatten()
        .map(str::to_string)
}
