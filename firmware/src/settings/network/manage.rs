//! 管理页的无线网络：一次连接什么时候算成功、已保存网络什么时候写存放、
//! 失败和满额时旧记录该怎么办。
//!
//! 这里只放不碰板子的规则：连接尝试、已保存网络的身份、容量、自动加入和
//! 最近成功顺序。固件负责真正的 Wi-Fi 和 NVS，网页服务只把这里的结果转成
//! JSON。
//!
//! 网络身份是「名称 + 安全类型」，不绑定接入点硬件地址。最多保存
//! [`MAX_SAVED_NETWORKS`] 条；满额时不自动淘汰，新增请求直接拒绝。
//!
//! 「最近一次手动尝试」和「当前链路」是两件事：换网失败之后链路可能已经
//! 恢复，网页仍要能看到那次尝试的结果，所以 [`Status`] 里分开报。

mod codec;
mod credentials;
mod state;
mod status;

#[cfg(test)]
pub use codec::SavedEncodeError;
pub use codec::{decode_saved, encode_saved};
pub use credentials::{
    CredentialStore, Credentials, InvalidCredentials, NetworkId, SavedNetwork, SavedNetworkInfo,
    MAX_SAVED_BYTES, MAX_SAVED_NETWORKS, PASSWORD_MAX_BYTES, SSID_MAX_BYTES,
};
#[cfg(test)]
pub use state::ForgottenNetwork;
pub use state::{ForgetError, Provision, RequestError, SavedError};
pub use status::{
    management_status_json, saved_network_json, saved_networks_json, LastAttempt, Link, Outcome,
    Status,
};

#[cfg(test)]
mod tests;
