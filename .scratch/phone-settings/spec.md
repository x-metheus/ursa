Status: ready-for-agent

## Problem Statement

板子上的网页现在只做配网：开热点，手机扫屏幕上的码连上，在网页里选网络、填密码，提交后手机看到一行「正在连接」就没了下文。服务端地址已经能填，但它和密码挤在同一个表单里，端口默认值靠占位符提示，手机提交后既看不到连没连上，也不知道接下来该干什么。人想改服务端地址时，还得先让板子开热点。

同时板上设置页里有一组「服务端地址」的接线，界面上从来没有渲染过；而人打开网页需要的板子地址，反而没有任何地方显示。

## Solution

网页的职责收窄成「手机设置」：只做在圆屏上打字痛苦的那几项，也就是无线网络（点选 + 密码）、服务端主机、服务端端口。提交之后手机留在网页上看到链路状态：连接中 / 已连上 / 没连上。板屏那页的 `portal-line` 兼管两种地址——AP 开着时是热点地址，站点在线时是板子拿到的地址——这样人知道该在浏览器里敲什么。板屏不显示服务端地址。

网页服务随进程常开，绑所有接口，所以站点模式下用板子拿到的地址也能访问。热点只在客户端这次开机还没拿到过站点地址时开。改无线模式会重启 Wi-Fi、断开正在进行的连接，所以开合热点不是免费的。

## User Stories

1. As a person, I want to fill the 服务端 host and port in two separate boxes, so that I do not have to type and remember the `:port` suffix.
2. As a person, I want the port box to already contain `8080`, so that the common case needs no typing.
3. As a person, I want the web page reachable at the board's address while the board is on my Wi-Fi, so that I can change 设置 without making the board host a hotspot again.
4. As a person, I want the board's screen to show the address I should open, so that I know where the web page lives.
5. As a person, I want the 板屏 not to show the 服务端 address, so that the screen stays about this device.
6. As a person, I want the page to keep showing whether the board is connecting, online, or failed, so that I do not have to walk over to the board's screen after I submit.
7. As a person, I want the page to stop polling once the link settles, so that the phone is not left doing work forever.
8. As a board, I want to keep serving the page only on interfaces that exist, so that it works in AP, Mixed, and STA modes without being rebound.
9. As a board, I want to stop the hotspot once the station has been online this boot, so that a second wireless network is not left broadcasting in my home.
10. As a developer, I want the status text to live in `provision`, so that the wording is covered by `cargo test` without a board.
11. As a developer, I want the dead 服务端 address wiring gone, so that nothing pretends the screen shows it.

## Implementation Decisions

- The page's form fields are: the scanned networks as radio choices, `ssid` (free text), `password`, `host`, `port`. `host` and `port` replace the single `server` box.
- The board joins `host` and `port` into `host:port` before storing. NVS keeps one key `server` holding that string. `protocol::session_url` is unchanged.
- The `port` box defaults to `8080`, matching `server/src/config.rs`'s `DEFAULT_BIND_ADDR` (`0.0.0.0:8080`).
- A `GET /status` handler returns JSON describing the link: one of 连接中 / 已连上 / 没连上. It does not include the board's address — reaching the page already means the person knows it.
- The status payload text is produced by `ursa_provision`, beside `link_phase` and `signal_line`. The firmware handler only serializes and writes it.
- After a successful `POST /connect`, the response is a page carrying inline JavaScript that polls `/status` until the link is `Online` or `Failed`, then stops. No framework, no external assets, no templates.
- The board's HTTP server (`EspHttpServer` in `firmware/src/provision.rs`) starts at process start and stays up, binding all interfaces. It is not torn down when the hotspot is stopped.
- The hotspot is started only when the station has not been online this boot (first boot, or a saved network that will not come up). It stays up until the next restart once started. `apply_wifi` restarts Wi-Fi, which drops the WebSocket and interrupts the in-progress 连接, so toggling the hotspot is not free.
- The board screen's `WifiPage.portal-line` is fed from the interface whose address should be opened: the AP address while the hotspot is up, the STA address while the station is online.
- The 服务端 address is written only from the web page. The board's own screen does not display or edit it.

## Testing Decisions

- The seam for the new wording is `ursa_provision`: the status payload function is a pure function from `LinkPhase` (and its inputs) to a string or JSON body, tested the way `signal_line` and `name_line` already are. `cargo test` at the repo root covers it.
- The `host` + `port` → `host:port` join and the port default are also pure and belong in `ursa_provision` if the firmware would otherwise embed the logic; they are tested there.
- Good tests assert the observable contract: a connecting link yields the 连接中 status, an online link yields 已连上, a failed link yields 没连上; the joined address for `("192.168.1.10", "8080")` is `192.168.1.10:8080` and it round-trips through `protocol::session_url`.
- The on-board `EspHttpServer` handlers, the inline JavaScript, and the actual AP/Mixed/STA transitions are not part of the automated seam. A person checks them on the board.
- The repository has no prior tests of the web page's behavior. These provision tests are the first ones.

## Out of Scope

- A richer or prettier web UI, and editing `人格`/`档案` from a browser. Those texts live on the 服务端 and belong to a page served by the 服务端, not the board.
- Showing the 服务端 address on the board's screen.
- mDNS or any name for the board; the address is typed as shown on the screen.
- A password or other authentication on the hotspot.
- Editing 服务器地址 from anywhere but the web page.
- Timezone, language, API keys, and any field for a feature that does not exist yet.

## Further Notes

- Vocabulary is the repo glossary: 客户端, 服务端, 配网, 设置, 连接. The web page as an interface is called 手机设置; 板上的设置 is the board's own screen. Do not call the page 配网 as a whole — 配网 is the one time the network is handed over.
- 人格 and 档案 are content, not 设置. They are out of scope here even though a future 服务端 page may edit them.
- Two write paths to the same NVS `server` key: today only the web page writes it. If a second writer appears, decide who wins before shipping it, so that an edit in progress is not silently overwritten.
- The board's screen never had a rendered 服务端 address row; the `server-address` / `server-detail` properties in `client/ui/app.slint` are dead wiring and are removed as part of this work.
