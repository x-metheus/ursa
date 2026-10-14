## 目标

板子上的配网网页（`firmware/src/provision.rs` 的 `portal()`）从「只做配网」升级成「手机设置」：人用手机浏览器改无线网络和服务端地址，并看到连没连上。请把这件事拆成可独立完成的小 issue，按仓库技能（`tdd` → `implement`）派给「开发」agent。

## 仓库与分支

- 仓库：https://github.com/x-metheus/ursa
- 设计产物已经推在分支 `phone-settings-spec`（未合并），请让 agent 从该分支读到完整 spec 与拆好的 issue：
  - `.scratch/phone-settings/spec.md`
  - `.scratch/phone-settings/issues/01..05-*.md`
  - `docs/adr/0013-device-http-server-always-on-ap-on-demand.md`
  - `GLOSSARY.md`（`设置` 一条已改）
- 上面那份 `.scratch/phone-settings/` 已经是初步拆分（01–05），可直接采用或按你的判断重排。请以 spec.md 为准，不要自行扩大范围。

## 五条 issue 概要

1. **01 主机和端口分开填** — 表单拆成 host + port 两框，端口默认 8080；板子拼成 `host:port` 存 NVS 单 key `server`；拼接逻辑是 `ursa_provision` 里的纯函数，`cargo test` 覆盖；`protocol::session_url` 不改。
2. **02 提交后显示链路状态** — 新增 `GET /status` 返回 JSON（连接中 / 已连上 / 没连上），文案由 `ursa_provision` 产出；提交后页面用内联 JS 轮询到终态即停；不引框架、不引外部资源；`/status` 不含板子地址。
3. **03 网页常开，热点按需** — `EspHttpServer` 随进程常开、绑所有接口（AP/Mixed/STA 都能访问）；热点只在站点没有地址时开，开了留到重启不主动关。注意 `apply_wifi` 会 stop→start 重启 Wi-Fi、断开 WebSocket，所以开合热点会打断进行中的连接。
4. **04 板屏显示该打开的地址** — 板屏 `WifiPage` 的 `portal-line` 兼管两种地址：热点开着显示 AP 地址，站点在线显示板子拿到的地址。依赖 03。
5. **05 清掉死的服务端地址接线** — `client/ui/app.slint` 的 `server-address` / `SettingsPage.server-detail` 从未被渲染，删除；连带 `protocol::session_address_label`（唯一调用者就是这行）。

## Outcome（要交付的结果）

网页能改无线网络和服务端地址、提交后能看到链路状态；板屏那页显示该在浏览器敲的地址；网页在站点模式下也能访问。设计与验收标准以 `.scratch/phone-settings/spec.md` 为准。

## 验收方式

- 仓库根 `cargo test` 通过（新逻辑在 `provision` crate，有覆盖）。
- `cargo build` 通过；固件侧改动能编译（`firmware/` 不在 workspace，单独 `cargo build`）。
- 板子实际行为（AP/STA 切换、网页轮询、板屏地址）由 SiShen 在板子上验收，不要求 agent 自测。
- 每条 issue 单独分支提 PR，测试通过后才开 PR。

## 边界（不要做）

- 不做更好看/更复杂的网页前端。
- 不做从浏览器编辑 `人格`/`档案` —— 那两份文本在服务端，属于将来由服务端自己提供的页面。
- 不做板屏显示服务端地址。
- 不做 mDNS、热点密码、时区/语言/密钥等尚不存在的功能字段。
- 合并、发布一律停下等 SiShen。

## 通用要求

先读仓库根目录 `AGENTS.md` 并按其中技能指引执行（新功能走 `tdd` 然后 `implement`）。板子是微雪 ESP32-S3-Touch-LCD-1.85B（ADR-0010/0011）。术语以 `GLOSSARY.md` 为准。
