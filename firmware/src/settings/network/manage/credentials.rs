//! 无线网络凭据、已保存的网络记录，以及固件实现的存放接口。
//!
//! 网络身份是「名称 + 安全类型」，不绑定接入点硬件地址。

use super::super::scan::Security;

/// 驱动缓冲区的字节上限。超出会被静默截断，所以先在管理边界拒绝。
pub const SSID_MAX_BYTES: usize = 32;
pub const PASSWORD_MAX_BYTES: usize = 64;

/// 最多保存这么多条网络。满额后新增要先忘记一条，不自动淘汰。
pub const MAX_SAVED_NETWORKS: usize = 10;

/// 一条记录在 NVS 里的字节上限。10 条最坏约 1.3 KB；固定上限让读回和写入
/// 都不按存放内容在堆上反复增长。
pub const MAX_SAVED_BYTES: usize = 1280;

/// 一份无线网络凭据。开放网络的密码是空串。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Credentials {
    pub ssid: String,
    pub password: String,
    /// 扫描结果，或手动填写时按密码推断出的类型。决定驱动用哪种认证。
    pub security: Security,
    /// 用户手动标记的隐藏网络。显示和持久化都要留着。
    pub hidden: bool,
}

/// 这份凭据为什么不能发起连接。字段就够网页用了，不需要文案。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InvalidCredentials {
    /// 网络名是空的或只有空白。
    BlankName,
    /// 网络名超过 [`SSID_MAX_BYTES`] 字节。
    NameTooLong,
    /// 密码超过 [`PASSWORD_MAX_BYTES`] 字节。
    PasswordTooLong,
    /// 驱动不支持这种安全类型（企业认证、WEP 等）。
    UnsupportedSecurity,
    /// 这种安全类型需要密码，但这次没填。
    PasswordRequired,
}

impl InvalidCredentials {
    /// `POST /api/connect` 的 `error` 字段。
    pub fn as_str(self) -> &'static str {
        match self {
            Self::BlankName => "ssid",
            Self::NameTooLong => "ssid-too-long",
            Self::PasswordTooLong => "password-too-long",
            Self::UnsupportedSecurity => "security-unsupported",
            Self::PasswordRequired => "password",
        }
    }
}

impl Credentials {
    /// 按密码推断类型：空密码是开放网络，否则按最常见的个人网络处理。
    #[cfg(test)]
    pub fn new(ssid: &str, password: &str) -> Self {
        let security = if password.is_empty() {
            Security::Open
        } else {
            Security::Wpa2Personal
        };
        Self::with_security(ssid, password, security, false)
    }

    /// 扫描列表里点了哪一行，或手动添加的隐藏网络。开放网络不保留密码。
    pub fn with_security(ssid: &str, password: &str, security: Security, hidden: bool) -> Self {
        Self {
            ssid: ssid.to_string(),
            password: if security == Security::Open {
                String::new()
            } else {
                password.to_string()
            },
            security,
            hidden,
        }
    }

    /// 网络身份：名称与安全类型。不包含接入点硬件地址，也不包含密码。
    pub fn id(&self) -> NetworkId {
        NetworkId::new(&self.ssid, self.security)
    }

    /// 开放网络不要求密码。
    #[cfg(test)]
    pub fn is_open(&self) -> bool {
        self.security == Security::Open
    }

    /// 能不能拿去配置驱动。长度按字节算，和 `HeapString<32>` / `<64>` 一致；
    /// 名字前后的空格可能是名字本身，只判空白不算填了。
    pub fn validate(&self) -> Result<(), InvalidCredentials> {
        if self.ssid.trim().is_empty() {
            return Err(InvalidCredentials::BlankName);
        }
        if self.ssid.len() > SSID_MAX_BYTES {
            return Err(InvalidCredentials::NameTooLong);
        }
        if self.password.len() > PASSWORD_MAX_BYTES {
            return Err(InvalidCredentials::PasswordTooLong);
        }
        if !self.security.supported() {
            return Err(InvalidCredentials::UnsupportedSecurity);
        }
        if self.security.requires_password() && self.password.is_empty() {
            return Err(InvalidCredentials::PasswordRequired);
        }
        Ok(())
    }
}

/// 一条无线网络的身份。同名同安全类型就是同一条记录。
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub struct NetworkId {
    pub ssid: String,
    pub security: Security,
}

impl NetworkId {
    pub fn new(ssid: &str, security: Security) -> Self {
        Self {
            ssid: ssid.to_string(),
            security,
        }
    }
}

/// 一条已保存网络。密码留在记录里，列表、状态和详情只读
/// [`SavedNetworkInfo`]。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SavedNetwork {
    pub(super) ssid: String,
    pub(super) password: String,
    pub(super) security: Security,
    pub(super) hidden: bool,
    pub(super) autojoin: bool,
    /// 最近成功连接的序号。越大越近，自动选择按它从近到远。
    pub(super) last_success: u64,
}

impl SavedNetwork {
    pub fn new(credentials: &Credentials, autojoin: bool, last_success: u64) -> Self {
        Self {
            ssid: credentials.ssid.clone(),
            password: credentials.password.clone(),
            security: credentials.security,
            hidden: credentials.hidden,
            autojoin,
            last_success,
        }
    }

    pub fn id(&self) -> NetworkId {
        NetworkId::new(&self.ssid, self.security)
    }

    pub fn ssid(&self) -> &str {
        &self.ssid
    }

    pub fn security(&self) -> Security {
        self.security
    }

    pub fn hidden(&self) -> bool {
        self.hidden
    }

    pub fn autojoin(&self) -> bool {
        self.autojoin
    }

    pub fn last_success(&self) -> u64 {
        self.last_success
    }

    /// 不含密码的一份，供列表和详情接口使用。
    pub fn info(&self) -> SavedNetworkInfo {
        SavedNetworkInfo {
            ssid: self.ssid.clone(),
            security: self.security,
            hidden: self.hidden,
            autojoin: self.autojoin,
            last_success: self.last_success,
        }
    }

    /// 已保存的完整凭据。固件只在真正配置驱动时取；网页接口不碰它。
    pub fn credentials(&self) -> Credentials {
        Credentials {
            ssid: self.ssid.clone(),
            password: self.password.clone(),
            security: self.security,
            hidden: self.hidden,
        }
    }
}

/// 已保存网络的元信息。没有密码。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SavedNetworkInfo {
    pub ssid: String,
    pub security: Security,
    pub hidden: bool,
    pub autojoin: bool,
    pub last_success: u64,
}

/// 存放里读回的内容：新格式的记录，以及还没迁移的旧单条凭据。
///
/// 旧版只有一组 `ssid` / `pass`。它继续用于接入，成功之后才作为一条默认
/// 自动加入的记录写进新列表；写失败时它仍留在存放里。
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StoredCredentials {
    pub networks: Vec<SavedNetwork>,
    pub legacy: Option<Credentials>,
}

/// 已保存网络的存放。固件写 NVS，主机测试写内存。
pub trait CredentialStore {
    /// 读回全部记录和可能还没迁移的旧凭据。键不存在是 `Ok` 的空列表；
    /// 读失败或内容损坏是 `Err`——调用方必须保留原来的字节，不能当成空。
    fn load(&self) -> Result<StoredCredentials, String>;

    /// 一次写入整份记录。只在取得可用地址之后调用。
    ///
    /// 实现必须把整份记录当成一次提交：写失败时旧记录仍然可用。固件用单个
    /// NVS blob 做到这一点。
    fn save(&mut self, networks: &[SavedNetwork]) -> Result<(), String>;

    /// 新列表可靠保存之后移除旧版单条凭据。列表已经可用，这一步失败只会留下
    /// 过时的键；下次启动时 `load` 会因身份已在列表里而忽略它们。
    fn clear_legacy(&mut self) -> Result<(), String>;
}
