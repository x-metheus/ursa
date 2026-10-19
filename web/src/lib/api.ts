// 管理接口的类型与调用。所有请求都在设备本地，页面不加载任何外部资源。
//
// 新增接口的落点：扫描与网络列表放连接相关的调用旁边，服务端设置放文件末尾。

/** 当前链路。字段名与固件 `ursa_provision::Link` 一致。 */
export type Link = "offline" | "connecting" | "online";

/**
 * 最近一次手动连接尝试的结果。
 * `timed-out` 是 30 秒没取得可用地址；两者都表示已保存凭据没有被改动。
 */
export type Outcome = "connecting" | "online" | "timed-out" | "rejected";

export interface LastAttempt {
  ssid: string;
  outcome: Outcome;
}

/** 自动选择现在处在哪一步。键与固件 `ursa_provision::AutoPhase` 一致。 */
export type AutoPhase = "online" | "scanning" | "connecting" | "waiting";

/** 自动选择的当前状态。`retryIn` 只在 `waiting` 时有值，单位秒。 */
export interface AutoStatus {
  phase: AutoPhase;
  /** 正在自动尝试的网络名；不在连接中时为 null。 */
  trying: string | null;
  /** 距下一轮还有多少秒。 */
  retryIn: number | null;
}

/** `GET /api/status` 的响应。 */
export interface DeviceStatus {
  link: Link;
  ssid: string | null;
  address: string | null;
  /** 当前网络的安全类型；还没接入过时为 null。 */
  security: Security | null;
  /** 当前网络的信号强度（dBm）；没有可用地址时为 null。 */
  signal: number | null;
  /** 设备接受过的手动连接请求序号。每次提交递增，用来区分同名网络的旧结果。 */
  attempt: number;
  last: LastAttempt | null;
  saved: string | null;
  /** 链路已经通了，但这组凭据没能写进 NVS：重启后不会保留。 */
  saveFailed: boolean;
  hotspot: string | null;
  portal: string | null;
  /** 自动选择与恢复的当前状态。 */
  auto: AutoStatus;
}

/** 设备暂时联系不上。与「Wi-Fi 连接失败」是两件事，不能混为一谈。 */
export class Unreachable extends Error {
  constructor(cause?: unknown) {
    super("device unreachable");
    this.name = "Unreachable";
    this.cause = cause;
  }
}

/** 接口返回了 4xx/5xx。 */
export class Refused extends Error {
  constructor(
    readonly status: number,
    readonly code: string | null,
  ) {
    super(`request refused: ${status}`);
    this.name = "Refused";
  }
}

async function request(path: string, init?: RequestInit): Promise<unknown> {
  let response: Response;
  try {
    response = await fetch(path, { cache: "no-store", ...init });
  } catch (cause) {
    // 请求没走到设备：链路或地址变了，不能据此断定 Wi-Fi 失败。
    throw new Unreachable(cause);
  }
  if (!response.ok) {
    let code: string | null = null;
    try {
      const body = (await response.json()) as { error?: string };
      code = body.error ?? null;
    } catch {
      code = null;
    }
    throw new Refused(response.status, code);
  }
  return response.json();
}

export function readStatus(): Promise<DeviceStatus> {
  return request("/api/status") as Promise<DeviceStatus>;
}

/** 设备驱动缓冲区的字节上限。超出会在设备上一律拒绝（`ssid-too-long`）。 */
export const SSID_MAX_BYTES = 32;
export const PASSWORD_MAX_BYTES = 64;

/** 等连接结论时读 `/api/status` 的间隔。 */
export const ATTEMPT_POLL_MS = 1000;

/** 扫描结果里的安全类型。键与固件 `ursa_provision::Security` 一致，不是文案。 */
export type Security =
  | "open"
  | "wep"
  | "wpa"
  | "wpa-wpa2"
  | "wpa2"
  | "wpa3"
  | "wpa2-wpa3"
  | "wpa2-enterprise"
  | "wapi"
  | "unknown";

/** 合并之后的一个附近网络。`signal` 是 dBm，越接近 0 越强。 */
export interface VisibleNetwork {
  ssid: string;
  security: Security;
  signal: number;
  /** 驱动能不能尝试接入。企业认证、WEP 等为 false，列表里标出但不可点。 */
  supported: boolean;
}

/** `GET /api/networks` 的响应。 */
export interface Networks {
  networks: VisibleNetwork[];
  /** 一次扫描正在后台进行。 */
  scanning: boolean;
  /** 上一次扫描没成功。列表可能还是旧的。 */
  failed: boolean;
}

/**
 * 读附近网络。设备只返回后台扫描留下的结果，不在这里等扫描。
 */
export function readNetworks(): Promise<Networks> {
  return request("/api/networks") as Promise<Networks>;
}

/**
 * 请求一次手动刷新。设备只排队，结果仍从 `readNetworks` 读。
 *
 * 页面在后台、或设备正在连接时设备回 409（`paused`），调用方按
 * `Refused` 处理即可。
 */
export function requestScan(): Promise<Networks> {
  return request("/api/scan", { method: "POST" }) as Promise<Networks>;
}

/** 页面在手机上处于什么状态。后台和离开都会让设备暂停周期扫描。 */
export type Presence = "visible" | "background" | "away";

/**
 * 告诉设备页面现在可见、切到后台还是已经离开。
 *
 * 设备在可见状态每 15 秒扫一次，连接期间暂停。
 */
export async function setPresence(presence: Presence): Promise<Networks> {
  return (await request("/api/presence", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: new URLSearchParams({ presence }).toString(),
  })) as Networks;
}

/**
 * 连接扫描结果里的一行。
 *
 * `hidden` 只用于手动添加的名称不在列表里的网络；开放网络的密码留空。
 */
export function connectNetwork(network: {
  ssid: string;
  password?: string;
  security: Security;
  hidden?: boolean;
}): Promise<DeviceStatus> {
  const body = new URLSearchParams({ ssid: network.ssid, security: network.security });
  if (network.password) {
    body.set("password", network.password);
  }
  if (network.hidden) {
    body.set("hidden", "1");
  }
  return request("/api/connect", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: body.toString(),
  }) as Promise<DeviceStatus>;
}

/** 已保存网络的身份：名称与安全类型。不绑定接入点硬件地址。 */
export interface SavedId {
  ssid: string;
  security: Security;
}

/** 一条已保存网络。没有密码；详情和列表都用这些字段。 */
export interface SavedNetwork extends SavedId {
  /** 手动标记的隐藏网络。扫描看不见时仍会被尝试。 */
  hidden: boolean;
  /** 允许设备在没有人手动选择时自行接入。 */
  autojoin: boolean;
  /** 最近一次成功连接的顺序，越大越近。 */
  lastSuccess: number;
  /** 设备现在的链路就是这一条。 */
  current: boolean;
}

/** `GET /api/saved` 的响应。 */
export interface SavedNetworks {
  networks: SavedNetwork[];
  /** 最多能保存多少条。 */
  max: number;
  /** 已满：新增要先忘记一条，设备不会自动淘汰。 */
  full: boolean;
}

/** 读已保存网络，按最近成功连接排序。没有密码。 */
export function readSaved(): Promise<SavedNetworks> {
  return request("/api/saved") as Promise<SavedNetworks>;
}

/** 一条已保存网络的详情。没有密码。 */
export function readSavedDetail(id: SavedId): Promise<SavedNetwork> {
  const query = new URLSearchParams({ ssid: id.ssid, security: id.security });
  return request(`/api/saved/detail?${query.toString()}`) as Promise<SavedNetwork>;
}

/**
 * 用已保存的凭据连接，不需要再输入密码。
 *
 * 结果仍从 `/api/status` 读；设备只排队这次连接。
 */
export function connectSaved(id: SavedId): Promise<DeviceStatus> {
  const body = new URLSearchParams({ ssid: id.ssid, security: id.security });
  return request("/api/saved/connect", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: body.toString(),
  }) as Promise<DeviceStatus>;
}

/**
 * 更新一条记录的密码。设备先用新密码接入，取得可用地址后才替换旧值；
 * 失败时旧密码原样保留。
 */
export function updateSavedPassword(id: SavedId, password: string): Promise<DeviceStatus> {
  const body = new URLSearchParams({ ssid: id.ssid, security: id.security, password });
  return request("/api/saved/password", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: body.toString(),
  }) as Promise<DeviceStatus>;
}

/** 打开或关闭自动加入。关闭当前网络不会立即断开。 */
export function setSavedAutojoin(id: SavedId, autojoin: boolean): Promise<SavedNetworks> {
  const body = new URLSearchParams({
    ssid: id.ssid,
    security: id.security,
    autojoin: autojoin ? "1" : "0",
  });
  return request("/api/saved/autojoin", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: body.toString(),
  }) as Promise<SavedNetworks>;
}

/**
 * 忘记一条已保存网络。当前网络也可以忘记：设备先删记录，再立即断开，
 * 之后不会再拿这组凭据重连。当前网络忘掉后设备改试其他允许自动加入的
 * 网络，没有候选就开配网热点；手机可能因此暂时够不到设备。
 *
 * 返回删除后的列表。设备是否已经断开、热点是否起来，仍从 `/api/status` 读。
 */
export function forgetSaved(id: SavedId): Promise<SavedNetworks> {
  const body = new URLSearchParams({ ssid: id.ssid, security: id.security });
  return request("/api/saved/forget", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: body.toString(),
  }) as Promise<SavedNetworks>;
}


/** `GET /api/server` 的响应。字段名与固件 `server_settings_json` 一致。 */
export interface ServerSettings {
  /** 已保存的主机；没有保存过时是空串。IPv6 带方括号。 */
  host: string;
  /** 已保存的端口；没有保存过时是默认端口。 */
  port: string;
  /** 旧配置可能带的一段路径（以 `/` 开头）；没有时是空串。 */
  path: string;
  /** 设备实际连接使用的 `ws://` 地址；没有可用地址时是 null。 */
  url: string | null;
  /** 端口框留空时使用的端口。 */
  defaultPort: string;
}

export function readServer(): Promise<ServerSettings> {
  return request("/api/server") as Promise<ServerSettings>;
}

/**
 * 保存服务端地址，返回保存后的设置。端口留空时设备用默认端口。
 *
 * `path` 原样传回 `readServer` 读到的值：旧配置带的路径在保存主机和端口时
 * 不会丢。无效地址会抛出 `Refused`，`code` 是 `host`（主机为空）、`address`
 * （拼不成地址）、`address-too-long`（超过设备存放上限）或 `store`（写不进
 * 存放）。失败时设备上原来的地址不变；这个请求不碰无线网络，所以不会开始
 * 配网。
 */
export async function saveServer(
  host: string,
  port: string,
  path: string,
): Promise<ServerSettings> {
  const body = new URLSearchParams({ host });
  if (port.trim()) {
    body.set("port", port.trim());
  }
  if (path) {
    body.set("path", path);
  }
  return (await request("/api/server", {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body: body.toString(),
  })) as ServerSettings;
}
