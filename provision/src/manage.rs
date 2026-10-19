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

use std::net::Ipv4Addr;
use std::time::Duration;

use crate::autojoin::AutoStatus;
use crate::{openable_address, usable_station_address, Hotspot, Security, CONNECT_WAIT};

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
    ssid: String,
    password: String,
    security: Security,
    hidden: bool,
    autojoin: bool,
    /// 最近成功连接的序号。越大越近，自动选择按它从近到远。
    last_success: u64,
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
pub fn encode_saved(
    networks: &[SavedNetwork],
    out: &mut [u8],
) -> Result<usize, SavedEncodeError> {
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
        match networks
            .iter_mut()
            .find(|seen| seen.id() == network.id())
        {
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

/// 这份请求为什么不能排队。字段就够网页用了。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RequestError {
    Invalid(InvalidCredentials),
    /// 已保存满额，新增要先忘记一条。
    Full,
    /// 已保存列表里没有这条记录。
    Missing,
}

impl RequestError {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Invalid(invalid) => invalid.as_str(),
            Self::Full => "full",
            Self::Missing => "missing",
        }
    }
}

impl From<InvalidCredentials> for RequestError {
    fn from(invalid: InvalidCredentials) -> Self {
        Self::Invalid(invalid)
    }
}

/// 修改自动加入为什么没成。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SavedError {
    Missing,
    /// 写存放失败，原设置保留。
    Store,
}

impl SavedError {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Store => "store",
        }
    }
}

/// 忘记一条网络为什么没成。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum ForgetError {
    Missing,
    /// 写存放失败，记录和当前链路都保留。
    Store,
}

impl ForgetError {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Store => "store",
        }
    }
}

/// 刚被忘记的一条网络。固件每拍取走一次：当前网络要立即断开，恢复流程也要
/// 丢掉还没用上的凭据。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ForgottenNetwork {
    pub id: NetworkId,
    /// 忘记时它就是站点在用的网络，固件要立即断开。
    pub current: bool,
}

/// 当前链路。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Link {
    /// 站点没有可用地址，也没有在等连接。
    Offline,
    /// 正在等地址。
    Connecting,
    /// 站点有可用地址。
    Online,
}

impl Link {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Offline => "offline",
            Self::Connecting => "connecting",
            Self::Online => "online",
        }
    }
}

/// 最近一次手动尝试的进度。结构化字段，网页不按文案推断。
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Outcome {
    /// 还在等地址。
    Connecting,
    /// 拿到可用地址，凭据已提交保存。
    Online,
    /// 等满 [`CONNECT_WAIT`] 仍没有可用地址。已保存的凭据没有被改动。
    TimedOut,
    /// 驱动没接受这次配置。已保存的凭据没有被改动。
    Rejected,
}

impl Outcome {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Connecting => "connecting",
            Self::Online => "online",
            Self::TimedOut => "timed-out",
            Self::Rejected => "rejected",
        }
    }

    /// 这次尝试已经有结论了。
    pub fn settled(self) -> bool {
        matches!(self, Self::Online | Self::TimedOut | Self::Rejected)
    }
}

/// 最近一次手动尝试。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct LastAttempt {
    pub ssid: String,
    pub outcome: Outcome,
}

/// 管理页读到的设备状态。前端按字段取值，不按文案推断。
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Status {
    /// 当前链路。
    pub link: Link,
    /// 正在连接或已连上的网络名。
    pub ssid: Option<String>,
    /// 站点可用地址。
    pub address: Option<Ipv4Addr>,
    /// 当前网络的安全类型。还没接入过时是 `None`。
    pub security: Option<Security>,
    /// 当前网络的信号强度（dBm）。没有可用地址时不读。
    pub signal: Option<i16>,
    /// 接受过的手动连接请求序号。网页用它区分「这次提交之后」的状态快照，
    /// 不靠同名网络猜哪条结果属于哪次操作。
    pub attempt_id: u64,
    /// 最近一次手动尝试的结果。与当前链路分开，链路恢复后仍留着。
    pub last_attempt: Option<LastAttempt>,
    /// 当前网络在已保存列表里的名称。密码不回显。
    pub saved_ssid: Option<String>,
    /// 链路已经通了，但这条记录没能写进存放。重启之后不会保留。
    pub save_failed: bool,
    /// 自动选择与恢复现在处在哪一步。热点开着时也继续按轮次重试。
    pub auto: AutoStatus,
}

/// 这次尝试成功之后要怎么改已保存列表。
#[derive(Clone, Debug, Eq, PartialEq)]
enum Intent {
    /// 新连接或点击已保存网络：成功后更新密码和最近成功顺序；新身份会新增。
    Connect,
    /// 更新密码：只改已有记录；验证成功才替换。
    UpdatePassword(NetworkId),
}

struct Attempt {
    credentials: Credentials,
    intent: Intent,
    /// 已经交给驱动。同一个请求不会在每一拍重新配置 Wi-Fi。
    applied: bool,
}

/// 无线网络的管理状态机。
pub struct Provision<S> {
    store: S,
    /// 最近成功连接优先。自动选择取第一条允许自动加入的记录。
    networks: Vec<SavedNetwork>,
    /// 旧版单条凭据的原始键。只要键还在就留着，即使已经被同名记录取代；
    /// 忘记那条记录时要靠它把过时键退掉。
    legacy: Option<Credentials>,
    /// 旧版凭据能不能参与接入。同名记录出现后它就只等清理，不再参与选择。
    legacy_active: bool,
    /// 站点实际在用（已下发或已连上）的身份。与排队中的目标分开：接受
    /// 另一次连接请求不会让正在使用的网络失去「当前」保护。
    active: Option<NetworkId>,
    /// 这条当前链路实际成功用过的完整凭据。独立于存放：密码更新接上但写盘
    /// 失败、或新网络第一次就没写进去时，记录里还是旧密码甚至没有记录，撤回
    /// 仍要拿真正连上的那一份。
    active_credentials: Option<Credentials>,
    /// 下一次成功连接用的顺序号。
    next_success: u64,
    /// 已保存列表或自动加入设置改过一次就加一。固件据此避免每拍重建 JSON。
    saved_revision: u64,
    /// 驱动实际协商出来的安全类型。旧版推断出的 `wpa2` 可能和扫描到的
    /// `wpa-wpa2` 不一致；迁移时以它校正身份，避免同一条网络存成两条。
    observed_security: Option<Security>,
    /// 手动换网前实际在用的凭据。只有这一次手动尝试失败后才交给恢复流程，
    /// 用来撤回切换：它可能是一条关闭了自动加入的记录，恢复仍允许这次例外。
    previous: Option<Credentials>,
    /// 这次手动尝试失败了，还没把 `previous` 交给恢复流程。
    restore_pending: bool,
    /// 刚忘记、固件还没取走的网络。取走时当前网络要立即断开。
    forgotten: Vec<ForgottenNetwork>,
    /// 存放读成功过。读失败或内容损坏时保持 `false`：这期间不写入，
    /// 免得用一条新记录盖掉读不回来的旧列表。
    store_ok: bool,
    /// 管理页排队的连接尝试。固件经 [`Provision::next_request`] 取走一次，
    /// [`Provision::tick`] 负责结算。
    attempt: Option<Attempt>,
    status: Status,
}

impl<S: CredentialStore> Provision<S> {
    pub fn new(store: S) -> Self {
        let (stored, store_ok) = match store.load() {
            Ok(stored) => (stored, true),
            Err(err) => {
                eprintln!("已保存网络读不出来，暂停写入: {err}");
                (StoredCredentials::default(), false)
            }
        };
        let mut networks: Vec<SavedNetwork> = Vec::with_capacity(stored.networks.len());
        // 先按最近成功排序；同身份重复只保留最近的一条。
        let mut loaded = stored.networks;
        loaded.sort_by(|a, b| b.last_success.cmp(&a.last_success));
        for network in loaded {
            if networks.len() >= MAX_SAVED_NETWORKS {
                break;
            }
            if !networks.iter().any(|seen| seen.id() == network.id()) {
                networks.push(network);
            }
        }
        // 旧键还在就记着，哪怕同名记录已经取代它：忘记那条记录时要把
        // 过时键一并退掉。能不能参与接入另算——同名记录存在时它只等清理。
        let legacy_active = stored.legacy.as_ref().is_some_and(|legacy| {
            !networks.iter().any(|network| network.ssid == legacy.ssid)
        });
        let legacy = stored.legacy;
        let next_success = networks
            .iter()
            .map(SavedNetwork::last_success)
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        // 开机时还没有向驱动下发任何候选：当前链路是空的。恢复流程选中哪条
        // 记录由 [`Provision::begin_auto_attempt`] 报告，绝不能在这里先把第一
        // 条自动加入记录标成当前——候选不可见、直接开热点时没有任何一次结算
        // 会把它清掉，管理页就会一直显示「当前连接」并藏起连接按钮。
        Self {
            status: Status {
                link: Link::Offline,
                ssid: None,
                address: None,
                security: None,
                signal: None,
                attempt_id: 0,
                last_attempt: None,
                saved_ssid: None,
                save_failed: false,
                auto: AutoStatus::starting(),
            },
            store,
            networks,
            legacy,
            legacy_active,
            active: None,
            active_credentials: None,
            next_success,
            saved_revision: 0,
            observed_security: None,
            previous: None,
            restore_pending: false,
            forgotten: Vec::new(),
            store_ok,
            attempt: None,
        }
    }

    /// 全部已保存记录，按最近成功连接从近到远。
    pub fn saved_networks(&self) -> &[SavedNetwork] {
        &self.networks
    }

    /// 已保存记录的身份，供附近列表标记。
    pub fn saved_ids(&self) -> impl Iterator<Item = NetworkId> + '_ {
        self.networks.iter().map(SavedNetwork::id)
    }

    /// 允许自动加入的记录，按最近成功连接从近到远。05 的候选选择用它。
    pub fn autojoin_candidates(&self) -> impl Iterator<Item = &SavedNetwork> {
        self.networks.iter().filter(|network| network.autojoin())
    }

    /// 开机或掉线后先试的凭据：最近成功且允许自动加入的记录；没有时用旧版
    /// 单条凭据。05 会在候选之间继续轮换。
    pub fn startup_credentials(&self) -> Option<Credentials> {
        self.autojoin_candidates()
            .next()
            .map(SavedNetwork::credentials)
            .or_else(|| self.legacy.clone().filter(|_| self.legacy_active))
    }

    /// 还没迁移、仍能参与接入的旧版凭据。被同名记录取代后只剩清理，
    /// 不再从这里报出去。
    pub fn legacy_credentials(&self) -> Option<&Credentials> {
        self.legacy.as_ref().filter(|_| self.legacy_active)
    }
    /// 已保存列表或自动加入设置改过一次就加一。
    pub fn saved_revision(&self) -> u64 {
        self.saved_revision
    }

    /// 站点实际在用的网络身份。还没下发过、超时或被驱动拒绝时是 `None`。
    ///
    /// 排队中的目标不算：接受 B 的请求时 A 仍是当前网络。A 也可以被忘记，
    /// 那会按当前网络处理（删除记录并请固件立即断开）。
    pub fn current_id(&self) -> Option<NetworkId> {
        self.active.clone()
    }

    /// 这条链路实际成功用过的完整凭据，可能不在已保存列表里：密码更新接上
    /// 但写盘失败、或新网络第一次就没写进存放时，记录里仍是旧密码甚至没有
    /// 记录。重配驱动要用这一份：按记录重建会把旧密码或空配置下发，让一条
    /// 本来正常的链路掉线。
    pub fn active_credentials(&self) -> Option<&Credentials> {
        self.active_credentials.as_ref()
    }

    /// 列表和详情接口的响应体。没有密码。
    pub fn saved_json(&self) -> String {
        saved_networks_json(&self.saved_infos(), self.current_id().as_ref())
    }

    /// 全部记录的元信息，按最近成功连接从近到远。固件留一份快照给 HTTP。
    pub fn saved_infos(&self) -> Vec<SavedNetworkInfo> {
        self.networks.iter().map(SavedNetwork::info).collect()
    }

    /// 一条记录的详情。没有密码；身份不存在时是 `None`。
    pub fn saved_detail_json(&self, id: &NetworkId) -> Option<String> {
        self.saved_network(id)
            .map(|network| saved_network_json(&network.info(), self.current_id().as_ref()))
    }

    pub fn saved_network(&self, id: &NetworkId) -> Option<&SavedNetwork> {
        self.networks.iter().find(|network| network.id() == *id)
    }

    /// 管理页提交的新连接。只排队，不写存放：凭据要等可用地址。
    ///
    /// 满额且身份是新的时返回 [`RequestError::Full`]，不自动淘汰旧记录。
    pub fn request(&mut self, credentials: Credentials) -> Result<(), RequestError> {
        credentials.validate()?;
        self.check_capacity(&credentials.id())?;
        self.begin_attempt(credentials, Intent::Connect);
        Ok(())
    }

    /// 点击一条已保存网络。用记录里的凭据，不要求网页再提交密码。
    pub fn request_saved(&mut self, id: &NetworkId) -> Result<(), RequestError> {
        let credentials = self
            .saved_network(id)
            .ok_or(RequestError::Missing)?
            .credentials();
        self.begin_attempt(credentials, Intent::Connect);
        Ok(())
    }

    /// 更新一条记录的密码。新密码要等接入并取得可用地址才替换旧值；失败时
    /// 记录原样保留。
    pub fn request_password(
        &mut self,
        id: &NetworkId,
        password: &str,
    ) -> Result<(), RequestError> {
        let network = self.saved_network(id).ok_or(RequestError::Missing)?;
        let credentials = Credentials::with_security(
            network.ssid(),
            password,
            network.security(),
            network.hidden(),
        );
        credentials.validate()?;
        self.begin_attempt(credentials, Intent::UpdatePassword(id.clone()));
        Ok(())
    }

    /// 打开或关闭一条记录的自动加入。关闭当前网络的自动加入不会断开链路。
    pub fn set_autojoin(
        &mut self,
        id: &NetworkId,
        autojoin: bool,
    ) -> Result<(), SavedError> {
        if !self.store_ok {
            return Err(SavedError::Store);
        }
        let Some(index) = self.index(id) else {
            return Err(SavedError::Missing);
        };
        if self.networks[index].autojoin == autojoin {
            return Ok(());
        }
        let mut candidate = self.networks.clone();
        candidate[index].autojoin = autojoin;
        match self.store.save(&candidate) {
            Ok(()) => {
                self.networks = candidate;
                self.saved_revision = self.saved_revision.wrapping_add(1);
                Ok(())
            }
            Err(err) => {
                eprintln!("自动加入设置没能保存: {err}");
                Err(SavedError::Store)
            }
        }
    }

    /// 忘记一条已保存网络。当前网络也可以忘记：记录和同名的旧版键先可靠
    /// 删除，之后才把「立即断开」交给固件，所以删除失败时链路保持原样。
    ///
    /// 忘记非当前网络只删记录，不碰链路。已经排队的、目标正是这条网络的
    /// 连接请求一并取消：否则它连上之后又会把刚忘掉的记录写回来。
    pub fn forget(&mut self, id: &NetworkId) -> Result<(), ForgetError> {
        if !self.store_ok {
            return Err(ForgetError::Store);
        }
        let Some(index) = self.index(id) else {
            return Err(ForgetError::Missing);
        };
        let current = self.active.as_ref() == Some(id);
        // 同名的旧版键要在删记录之前退掉：否则记录没了、旧键还在，重启后
        // 它又会被当成待迁移配置。清不掉就整体失败，记录先留着。
        let retires_legacy = self
            .legacy
            .as_ref()
            .is_some_and(|legacy| legacy.ssid == id.ssid);
        if retires_legacy {
            if let Err(err) = self.store.clear_legacy() {
                eprintln!("旧版凭据没能移除: {err}");
                return Err(ForgetError::Store);
            }
            self.legacy = None;
            self.legacy_active = false;
        }
        let mut candidate = self.networks.clone();
        candidate.remove(index);
        // 换网失败后的撤回目标如果就是这条记录，不能留下：恢复流程会拿它
        // 再连一次，等于复用刚删掉的凭据。迁移后记录的身份可能被驱动协商
        // 出的安全类型校正过，撤回目标里仍是最初请求的那一种；密码更新接上
        // 但写盘失败时撤回目标里的密码又和记录不同。所以按身份、或按名称加
        // 记录里的密码认定是同一条网络。同名不同安全类型是另一条记录，
        // 忘记它不能连带丢掉仍在用的那条网络的撤回机会。
        let forgotten = &self.networks[index];
        let retires_previous = self.previous.as_ref().is_some_and(|previous| {
            previous.id() == *id
                || (previous.ssid == id.ssid && previous.password == forgotten.password)
        });
        match self.store.save(&candidate) {
            Ok(()) => {
                self.networks = candidate;
                self.saved_revision = self.saved_revision.wrapping_add(1);
                self.cancel_attempt_for(id);
                if retires_previous {
                    // 撤回目标已经不存在：不能让这次例外把删除的凭据再交回
                    // 恢复流程。
                    self.previous = None;
                    self.restore_pending = false;
                }
                if current {
                    // 固件下一拍断开；在断开真正发生前，网页已经不能再把这条
                    // 记录当成当前链路。
                    self.active = None;
                    self.active_credentials = None;
                    self.status.link = Link::Offline;
                    self.status.address = None;
                    self.status.ssid = None;
                    self.status.security = None;
                    self.status.signal = None;
                    self.status.saved_ssid = None;
                    // 这条链路的保存失败标记跟着当前网络一起消失；最近一次
                    // 手动尝试的结果不在这里清：它独立于当前链路，由下一次
                    // 手动尝试替换。
                    self.status.save_failed = false;
                }
                self.forgotten.push(ForgottenNetwork {
                    id: id.clone(),
                    current,
                });
                Ok(())
            }
            Err(err) => {
                eprintln!("已保存网络没能删除: {err}");
                Err(ForgetError::Store)
            }
        }
    }

    /// 取走刚忘记的网络。固件每拍取一次：当前网络要立即断开，恢复流程也要
    /// 丢掉还没用上的凭据。
    pub fn take_forgotten(&mut self) -> Vec<ForgottenNetwork> {
        std::mem::take(&mut self.forgotten)
    }

    /// 当前链路的信号强度。固件只在拿到可用地址之后读；读不到就是 `None`。
    pub fn note_signal(&mut self, signal: Option<i16>) {
        self.status.signal = signal;
    }

    /// 自动选择与恢复的状态。固件每拍把 [`crate::Recovery::status`] 放进来，
    /// 状态接口和网页据此显示当前在等扫描、在试哪个网络、离下一轮还有多久。
    pub fn note_auto(&mut self, auto: AutoStatus) {
        self.status.auto = auto;
    }

    /// 迁移时用它校正身份。只接受驱动支持的类型。
    pub fn note_negotiated_security(&mut self, security: Option<Security>) {
        self.observed_security = security.filter(|security| security.supported());
    }

    /// 有没有一次连接还没结算。固件据此在连接期间暂停扫描。
    pub fn connecting(&self) -> bool {
        self.attempt.is_some()
    }

    /// 取走待配置的凭据。同一次请求只会取到一次，固件据此配置 Wi-Fi。
    ///
    /// 取到之后 [`Provision::tick`] 才开始把等待时间算在这次尝试上。
    pub fn next_request(&mut self) -> Option<Credentials> {
        let attempt = self.attempt.as_mut()?;
        if attempt.applied {
            return None;
        }
        attempt.applied = true;
        // 这一刻起驱动按这份凭据重配站点，它才是「当前网络」。排队中的
        // 目标在此之前不算，忘记旧网络仍按非当前网络处理。
        self.active = Some(attempt.credentials.id());
        Some(attempt.credentials.clone())
    }

    /// 驱动没接受这次配置。已保存记录原样保留。
    pub fn rejected(&mut self) {
        if let Some(attempt) = self.attempt.take() {
            self.status.link = Link::Offline;
            self.status.address = None;
            self.status.ssid = None;
            self.status.security = None;
            self.active = None;
            self.active_credentials = None;
            self.status.last_attempt = Some(LastAttempt {
                ssid: attempt.credentials.ssid,
                outcome: Outcome::Rejected,
            });
            // 目标没连上：撤回换网前的网络。结果留在 last_attempt 里，恢复
            // 成功也不会抹掉它。
            self.note_manual_failure();
        }
    }

    /// 主循环每一拍推进一次。
    ///
    /// `address` 是站点现在读到的地址：没有地址和链路本地地址都不算可用。
    /// `waiting` 是固件现在有没有在等地址（管理页发起的连接，或开机接入已保存网络）。
    /// `elapsed` 是管理页那次尝试已经过去的时间，由调用方推进，不依赖墙上时钟。
    pub fn tick(&mut self, address: Option<Ipv4Addr>, waiting: bool, elapsed: Duration) {
        let address = address.filter(|ip| usable_station_address(*ip));
        self.status.address = address;
        let Some(attempt) = self.attempt.as_ref() else {
            self.status.link = match (address, waiting) {
                (Some(_), _) => Link::Online,
                (None, true) => Link::Connecting,
                (None, false) => Link::Offline,
            };
            return;
        };
        if !attempt.applied {
            // 还没交给驱动，时间不算在尝试上。
            self.status.link = Link::Connecting;
            return;
        }
        let credentials = attempt.credentials.clone();
        let intent = attempt.intent.clone();
        match address {
            Some(_) => {
                // 只有取得可用地址才提交保存。失败的那一次不留下痕迹。
                let ssid = credentials.ssid.clone();
                let committed = self.commit_success(&credentials, &intent);
                self.observed_security = None;
                match committed {
                    Some(id) => {
                        self.status.saved_ssid = Some(ssid.clone());
                        self.status.save_failed = false;
                        self.status.security = Some(id.security);
                        self.active = Some(id);
                    }
                    // 链路是通的，只是没能留住这条记录：连接结果照实报，另外
                    // 标出保存失败，网页不能把它当成已保存。
                    None => {
                        self.status.save_failed = true;
                        self.active = Some(credentials.id());
                    }
                }
                // 这条链路实际用过的凭据，独立于是否写进存放：写盘失败时记录
                // 里可能还是旧密码，撤回必须用这一份。
                self.active_credentials = Some(credentials.clone());
                self.status.ssid = Some(ssid.clone());
                self.status.link = Link::Online;
                self.status.last_attempt = Some(LastAttempt {
                    ssid,
                    outcome: Outcome::Online,
                });
                self.attempt = None;
                // 目标连上了，没有要撤回的东西。
                self.previous = None;
                self.restore_pending = false;
            }
            None if elapsed >= CONNECT_WAIT => {
                let ssid = credentials.ssid.clone();
                self.status.link = Link::Offline;
                // 当前链路不再指向这次尝试；结果留在 last_attempt 里。
                self.status.ssid = None;
                self.status.security = None;
                self.active = None;
                self.active_credentials = None;
                self.status.last_attempt = Some(LastAttempt {
                    ssid,
                    outcome: Outcome::TimedOut,
                });
                self.attempt = None;
                // 目标没连上：撤回换网前的网络。结果留在 last_attempt 里。
                self.note_manual_failure();
            }
            None => {
                self.status.link = Link::Connecting;
            }
        }
    }

    /// 自动选择挑中一个候选、即将把它交给驱动时调用。
    ///
    /// 自动尝试不占 [`Provision::attempt_id`]（那是手动请求的序号），但当前
    /// 链路要立刻指向它：网页和圆屏在等地址期间看到的是真正在试的网络，而不是
    /// 上一个候选或启动时的快照。还没拿到地址，所以不动已保存记录。
    pub fn begin_auto_attempt(&mut self, credentials: &Credentials) {
        self.status.link = Link::Connecting;
        self.status.ssid = Some(credentials.ssid.clone());
        self.status.security = Some(credentials.security);
        self.status.signal = None;
        self.status.saved_ssid = self
            .saved_network(&credentials.id())
            .map(|network| network.ssid().to_string());
        self.status.save_failed = false;
        self.observed_security = None;
        self.active = Some(credentials.id());
        // 还没连上，但这就是驱动现在真正在试的凭据；拿到地址后它才成为
        // 当前链路实际用过的凭据（见 [`Provision::note_connected`]）。
    }

    /// 自动候选没拿到地址（超时或被驱动拒绝）。当前链路不再指向它；最近一次
    /// 手动尝试的结果不受影响。
    pub fn auto_failed(&mut self) {
        self.status.link = Link::Offline;
        self.status.ssid = None;
        self.status.security = None;
        self.status.signal = None;
        self.status.saved_ssid = None;
        self.active = None;
        self.active_credentials = None;
    }

    /// 开机或后台自动接入拿到可用地址时调用。`credentials` 来自已保存列表
    /// 或还没迁移的旧版单条凭据；成功之后更新最近成功顺序，旧版凭据纳入列表。
    ///
    /// 返回记录是否可靠写进存放。失败时 `save_failed` 为真，链路照实报在线。
    pub fn note_connected(&mut self, credentials: &Credentials) -> bool {
        let committed = self.commit_success(credentials, &Intent::Connect);
        self.observed_security = None;
        let saved = committed.is_some();
        self.status.save_failed = !saved;
        self.status.saved_ssid = saved.then(|| credentials.ssid.clone());
        self.status.ssid = Some(credentials.ssid.clone());
        // 迁移可能用驱动协商出的类型校正身份；状态跟着记录走。
        self.status.security = committed
            .as_ref()
            .map(|id| id.security)
            .or(Some(credentials.security));
        self.active = Some(committed.unwrap_or_else(|| credentials.id()));
        // 实际连上的那一份；写盘失败时记录里可能没有它或还是旧密码。
        self.active_credentials = Some(credentials.clone());
        // 链路已经通到某个网络，没有要撤回的东西了；失败结果仍在
        // `last_attempt` 里。
        self.previous = None;
        self.restore_pending = false;
        saved
    }

    /// 当前状态。网页服务直接读这一份，不去碰 Wi-Fi。
    pub fn status(&self) -> &Status {
        &self.status
    }

    /// 最近一次手动尝试的结果。链路恢复之后仍然留着：恢复成功不会抹掉目标
    /// 网络失败的那条结果。
    pub fn last_attempt(&self) -> Option<&LastAttempt> {
        self.status.last_attempt.as_ref()
    }

    /// 取走这次手动换网失败后要恢复的凭据。没有失败或已经取过就是 `None`。
    ///
    /// 恢复目标是这条链路实际成功用过的完整凭据，可能并不在已保存列表里：
    /// 密码更新接上但写盘失败、或新网络第一次就没写进存放时，存放里没有这份
    /// 密码（甚至没有这条记录），撤回仍要用真正连上的那一份。
    ///
    /// 它可能是一条关闭了自动加入的记录：这是撤回失败切换的特例，交给
    /// [`crate::Recovery::restore_first`] 在本轮先试它；之后的普通自动选择仍
    /// 只挑允许自动加入的记录。
    ///
    /// 记录在尝试期间被忘记时，[`Provision::forget`] 已经把 `previous` 清掉：
    /// 已删除的凭据不能借这次例外复活。
    pub fn take_restore(&mut self) -> Option<Credentials> {
        if !self.restore_pending {
            return None;
        }
        self.restore_pending = false;
        self.previous.take()
    }

    /// 测试里直接看存放和制造写入失败。生产代码只经状态机改记录。
    #[cfg(test)]
    pub(crate) fn store_mut(&mut self) -> &mut S {
        &mut self.store
    }

    fn index(&self, id: &NetworkId) -> Option<usize> {
        self.networks.iter().position(|network| network.id() == *id)
    }

    /// 新身份在满额时直接拒绝；已有身份更新不占名额。
    fn check_capacity(&self, id: &NetworkId) -> Result<(), RequestError> {
        if self.index(id).is_some() {
            return Ok(());
        }
        if self.networks.len() >= MAX_SAVED_NETWORKS {
            return Err(RequestError::Full);
        }
        Ok(())
    }

    fn begin_attempt(&mut self, credentials: Credentials, intent: Intent) {
        // 换网前真正在用的凭据，用来在目标失败后撤回。只在链路确实在线时
        // 记一次：连续提交第二个目标时，撤回的仍是最早那个在线网络，而不是
        // 上一个还没连上的目标。已经掉线就没有可撤回的原网络，别留着上一次
        // 的旧目标。
        match self.status.link {
            Link::Online if self.previous.is_none() => {
                // 用实际连上的那一份，而不是从记录重建：密码更新接上但没能
                // 写盘时记录里仍是旧密码，新网络第一次没写进去时甚至没有
                // 记录。两处都只有 `active_credentials` 是对的。
                self.previous = self.active_credentials.clone();
            }
            Link::Offline => self.previous = None,
            Link::Online | Link::Connecting => {}
        }
        self.restore_pending = false;
        self.status.attempt_id = self.status.attempt_id.wrapping_add(1);
        self.status.link = Link::Connecting;
        self.status.ssid = Some(credentials.ssid.clone());
        self.status.security = Some(credentials.security);
        self.status.signal = None;
        self.status.saved_ssid = None;
        self.status.save_failed = false;
        self.observed_security = None;
        self.status.last_attempt = Some(LastAttempt {
            ssid: credentials.ssid.clone(),
            outcome: Outcome::Connecting,
        });
        self.attempt = Some(Attempt {
            credentials,
            intent,
            applied: false,
        });
    }

    /// 取消目标正是这条网络的连接请求。还没下发的请求不再交给驱动；已经
    /// 结算的尝试不受影响。`last_attempt` 还停在「连接中」时一并清掉，免得
    /// 网页为一次已经取消的请求一直等结果。
    ///
    /// 取消的是还没交给驱动的排队目标时，链路其实仍是原来那条网络：把状态
    /// 里的名称和安全类型还原成当前网络，否则下一次 `tick` 只按地址报在线，
    /// 网页和圆屏会一直显示这条已经删掉的网络。
    fn cancel_attempt_for(&mut self, id: &NetworkId) {
        let Some(attempt) = self.attempt.as_ref() else {
            return;
        };
        if attempt.credentials.id() != *id {
            return;
        }
        let applied = attempt.applied;
        self.attempt = None;
        if self
            .status
            .last_attempt
            .as_ref()
            .is_some_and(|last| last.outcome == Outcome::Connecting)
        {
            self.status.last_attempt = None;
        }
        if applied {
            // 驱动已经按这份凭据重配过。尝试已经从上面取走，`connecting()` 不再
            // 为真，恢复流程不会一直被手动闸门挡住。页面状态和当前链路由
            // `forget` 处理（能交给驱动的尝试，其身份就是当前网络）；固件在
            // 同一拍里清掉站点配置和在等的地址，这一次不会再结算保存。
            return;
        }
        let Some(active) = self.active.clone() else {
            // 还没有任何网络交给驱动：这条排队的目标就是页面上的全部内容，
            // 记录已经被删掉，不能继续显示成「正在连接」。
            self.status.link = Link::Offline;
            self.status.address = None;
            self.status.ssid = None;
            self.status.security = None;
            self.status.signal = None;
            self.status.saved_ssid = None;
            self.status.save_failed = false;
            return;
        };
        let saved_ssid = self
            .saved_network(&active)
            .map(|network| network.ssid().to_string());
        self.status.ssid = Some(active.ssid);
        self.status.security = Some(active.security);
        self.status.saved_ssid = saved_ssid;
        // 目标还没交给驱动，原来那条链路没被打断：按已知事实恢复，否则在
        // 下一拍 `tick` 之前网页和圆屏会把仍在用的网络报成「正在连接」。
        // 有地址就是在线；没有地址但当前网络身份还在，说明它仍在等地址
        // （被取消的只是排队中的另一个目标）。
        self.status.link = if self.status.address.is_some() {
            Link::Online
        } else {
            Link::Connecting
        };
    }

    /// 这次手动尝试失败了：把换网前的凭据交给恢复流程撤回。
    fn note_manual_failure(&mut self) {
        self.restore_pending = self.previous.is_some();
    }

    /// 一次连接成功之后更新记录。整份列表写成功才替换内存里的版本；写失败
    /// 时旧记录（包括旧密码）继续可用，网页看到 `save_failed`。
    ///
    /// 返回写进存放的身份；失败时是 `None`。
    fn commit_success(&mut self, credentials: &Credentials, intent: &Intent) -> Option<NetworkId> {
        let requested = credentials.id();
        // 旧版只有名称和密码，推断出的 `wpa2` 在 WPA/WPA2 混合网络上和扫描
        // 到的 `wpa-wpa2` 对不上。只有这次成功确实用的是旧版凭据（名称和
        // 密码都相同）时才用驱动实际协商出的类型校正身份。
        let from_legacy = self.legacy.as_ref().is_some_and(|legacy| {
            legacy.ssid == credentials.ssid && legacy.password == credentials.password
        });
        // 同名的记录一旦可靠写入，旧版单条凭据就过时了：密码可能已经换成
        // 新的，安全类型也可能被协商结果校正过。读回时同名记录也会压掉旧
        // 键，所以这里按名称认定，不再要求密码相同。
        let supersedes_legacy = self
            .legacy
            .as_ref()
            .is_some_and(|legacy| legacy.ssid == credentials.ssid);
        let id = match (from_legacy, self.observed_security) {
            (true, Some(security)) => NetworkId::new(&credentials.ssid, security),
            _ => requested,
        };
        let existing = self.index(&id);
        if matches!(intent, Intent::UpdatePassword(_)) && existing.is_none() {
            return None;
        }
        // 存放读不回来时先不写：一条新记录不能盖掉读不出来的旧列表。
        if !self.store_ok {
            return None;
        }
        let mut candidate = self.networks.clone();
        match existing {
            Some(index) => {
                let network = &mut candidate[index];
                network.password = credentials.password.clone();
                network.hidden = credentials.hidden;
                network.last_success = self.next_success;
            }
            None => {
                if candidate.len() >= MAX_SAVED_NETWORKS {
                    return None;
                }
                let record = Credentials::with_security(
                    &credentials.ssid,
                    &credentials.password,
                    id.security,
                    credentials.hidden,
                );
                candidate.push(SavedNetwork::new(&record, true, self.next_success));
            }
        }
        candidate.sort_by(|a, b| b.last_success.cmp(&a.last_success));
        match self.store.save(&candidate) {
            Ok(()) => {
                self.networks = candidate;
                self.next_success = self.next_success.saturating_add(1);
                // 新记录可靠保存之后旧键就不再参与接入；键本身留到清理
                // 成功为止，这样忘记这条记录时还能把过时键一起退掉。
                if supersedes_legacy {
                    self.legacy_active = false;
                    if let Err(err) = self.store.clear_legacy() {
                        eprintln!("旧版凭据没能移除: {err}");
                    } else {
                        self.legacy = None;
                    }
                }
                self.saved_revision = self.saved_revision.wrapping_add(1);
                Some(id)
            }
            Err(err) => {
                eprintln!("已保存网络没能写入: {err}");
                None
            }
        }
    }
}

/// `GET /api/saved` 的响应体。字段名固定；没有密码。
pub fn saved_networks_json(networks: &[SavedNetworkInfo], current: Option<&NetworkId>) -> String {
    let mut out = String::with_capacity(48 + networks.len() * 96);
    out.push_str("{\"networks\":[");
    for (index, network) in networks.iter().enumerate() {
        if index > 0 {
            out.push(',');
        }
        push_saved_info(&mut out, network, current);
    }
    out.push_str("],\"max\":");
    out.push_str(&MAX_SAVED_NETWORKS.to_string());
    out.push_str(",\"full\":");
    out.push_str(if networks.len() >= MAX_SAVED_NETWORKS {
        "true"
    } else {
        "false"
    });
    out.push('}');
    out
}

/// 一条已保存网络的详情。字段和列表里的一项相同；没有密码。
pub fn saved_network_json(network: &SavedNetworkInfo, current: Option<&NetworkId>) -> String {
    let mut out = String::with_capacity(128);
    push_saved_info(&mut out, network, current);
    out
}

fn push_saved_info(out: &mut String, network: &SavedNetworkInfo, current: Option<&NetworkId>) {
    out.push_str("{\"ssid\":");
    push_json_string(out, Some(&network.ssid));
    out.push_str(",\"security\":\"");
    out.push_str(network.security.as_str());
    out.push_str("\",\"hidden\":");
    out.push_str(if network.hidden { "true" } else { "false" });
    out.push_str(",\"autojoin\":");
    out.push_str(if network.autojoin { "true" } else { "false" });
    out.push_str(",\"lastSuccess\":");
    out.push_str(&network.last_success.to_string());
    out.push_str(",\"current\":");
    let is_current = current.is_some_and(|current| {
        current.ssid == network.ssid && current.security == network.security
    });
    out.push_str(if is_current { "true" } else { "false" });
    out.push('}');
}

/// `GET /api/status` 的响应体。字段名固定，前端按字段读，不按文案。
pub fn management_status_json(status: &Status, hotspot: Hotspot) -> String {
    let station = status.address;
    let mut out = String::with_capacity(192);
    out.push_str("{\"link\":\"");
    out.push_str(status.link.as_str());
    out.push_str("\",\"ssid\":");
    push_json_string(&mut out, status.ssid.as_deref());
    out.push_str(",\"address\":");
    push_json_address(&mut out, station);
    out.push_str(",\"security\":");
    push_json_string(&mut out, status.security.map(Security::as_str));
    out.push_str(",\"signal\":");
    match status.signal {
        Some(signal) => out.push_str(&signal.to_string()),
        None => out.push_str("null"),
    }
    out.push_str(",\"attempt\":");
    out.push_str(&status.attempt_id.to_string());
    out.push_str(",\"last\":");
    match &status.last_attempt {
        Some(last) => {
            out.push_str("{\"ssid\":");
            push_json_string(&mut out, Some(&last.ssid));
            out.push_str(",\"outcome\":\"");
            out.push_str(last.outcome.as_str());
            out.push_str("\"}");
        }
        None => out.push_str("null"),
    }
    out.push_str(",\"saved\":");
    push_json_string(&mut out, status.saved_ssid.as_deref());
    out.push_str(",\"saveFailed\":");
    out.push_str(if status.save_failed { "true" } else { "false" });
    out.push_str(",\"hotspot\":");
    push_json_address(&mut out, hotspot.address());
    out.push_str(",\"portal\":");
    push_json_address(&mut out, openable_address(hotspot, station));
    out.push_str(",\"auto\":{\"phase\":\"");
    out.push_str(status.auto.phase.as_str());
    out.push_str("\",\"trying\":");
    push_json_string(&mut out, status.auto.trying.as_deref());
    out.push_str(",\"retryIn\":");
    match status.auto.retry_in {
        Some(seconds) => out.push_str(&seconds.to_string()),
        None => out.push_str("null"),
    }
    out.push_str("}}");
    out
}

fn push_json_address(out: &mut String, address: Option<Ipv4Addr>) {
    match address {
        Some(address) => {
            out.push('"');
            out.push_str(&address.to_string());
            out.push('"');
        }
        None => out.push_str("null"),
    }
}

pub(crate) fn push_json_string(out: &mut String, value: Option<&str>) {
    let Some(value) = value else {
        out.push_str("null");
        return;
    };
    out.push('"');
    for ch in value.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            ch if (ch as u32) < 0x20 => {
                out.push_str(&format!("\\u{:04x}", ch as u32));
            }
            ch => out.push(ch),
        }
    }
    out.push('"');
}

#[cfg(test)]
mod tests {
    use super::*;

    fn network(ssid: &str, password: &str, security: Security, hidden: bool, autojoin: bool) -> SavedNetwork {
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
        assert_eq!(encode_saved(&records, &mut buf), Err(SavedEncodeError::TooMany));
    }
}
