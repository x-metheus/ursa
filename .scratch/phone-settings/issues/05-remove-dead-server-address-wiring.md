# 05: 清掉板屏上死的服务端地址接线

**What to build:** `client/ui/app.slint` 里 `server-address` 和 `SettingsPage.server-detail` 从来没有被渲染过——`server-address` 只被 `main.rs` 写入，`server-detail` 只被 `server-address` 喂。既然板屏不显示服务端地址，这些接线删掉。

**Blocked by:** None (can start immediately).

**Status:** ready-for-agent

- [ ] `client/ui/app.slint` 里删除 `server-address` property
- [ ] `client/ui/app.slint` 里删除 `SettingsPage.server-detail` 及第 117 行的取值分支
- [ ] `client/ui/app.slint` 里删除第 339 行对 `server-detail` 的接线
- [ ] `firmware/src/main.rs` 里删除向 `server-address` 写值的分支
- [ ] `protocol::session_address_label` 若无其他调用者一并处理（它只服务于这个显示）
- [ ] 板屏设置列表的 `detail` 取值不再依赖 `index == 1` 的特例
