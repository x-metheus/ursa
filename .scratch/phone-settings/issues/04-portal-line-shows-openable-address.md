# 04: 板屏显示该打开的地址

**What to build:** 板屏 `WifiPage` 的 `portal-line` 兼管两种地址：热点开着时显示热点地址，站点在线时显示板子拿到的地址。两种情况都是「要打开网页就敲这个」。板屏不显示服务端地址。

**Blocked by:** 03 (站点在线而热点已关的状态要先存在).

**Status:** ready-for-agent

- [ ] 热点开着时，`portal-line` 显示热点地址（`打开 <AP 地址>`）
- [ ] 站点在线时，`portal-line` 显示板子拿到的地址（`打开 <STA 地址>`）
- [ ] 两种地址同时存在时，选用站点地址
- [ ] 地址文案格式仍由 `ursa_provision::portal_caption` 产出
- [ ] 板屏不出现服务端地址
