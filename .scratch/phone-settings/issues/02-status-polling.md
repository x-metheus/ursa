# 02: 提交后网页显示链路状态

**What to build:** 新增 `GET /status`，返回链路状态的 JSON：连接中 / 已连上 / 没连上。提交后的网页带内联 JavaScript，轮询 `/status`，直到状态是「已连上」或「没连上」就停止。不引框架、不引外部资源、不写模板引擎。

**Blocked by:** None (can start immediately).

**Status:** ready-for-agent

- [ ] `GET /status` 返回 JSON，取值只有 连接中 / 已连上 / 没连上
- [ ] `/status` 不包含板子地址
- [ ] 状态文案由 `ursa_provision` 产出，`cargo test` 覆盖三种 `LinkPhase`
- [ ] 固件 handler 只做序列化和写出，不自己拼文案
- [ ] 提交成功后的页面用内联 JS 轮询 `/status`
- [ ] 轮询在「已连上」或「没连上」后停止
- [ ] 页面不加载任何外部资源
