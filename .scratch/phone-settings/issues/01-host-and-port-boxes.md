# 01: 网页上主机和端口分开填

**What to build:** 网页表单把现在的单个「服务端地址」框换成「主机」和「端口」两个框。端口框默认 `8080`。板子在存储前把两个值拼成 `host:port`。存储不变：NVS 仍是单个 key `server`。

**Blocked by:** None (can start immediately).

**Status:** ready-for-agent

- [ ] 网页表单有 `host` 和 `port` 两个输入框，端口框初始值为 `8080`
- [ ] 提交后板子把两者拼成 `host:port` 再写入 NVS key `server`
- [ ] 拼接是 `ursa_provision` 里的纯函数，`cargo test` 覆盖
- [ ] `("192.168.1.10", "8080")` 拼出的地址能通过 `protocol::session_url` 得到 `ws://192.168.1.10:8080`
- [ ] 端口的默认值来源与 `server/src/config.rs` 的 `DEFAULT_BIND_ADDR` 一致
- [ ] `protocol::session_url` 不改动
