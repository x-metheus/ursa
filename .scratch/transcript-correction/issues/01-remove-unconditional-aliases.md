# 01: 移除设备名无条件替换

**What to build:** 火山 HTTP 和 WebSocket 听写均保留供应商实际返回的文本，“一抹微笑”等普通表达不再被无条件改成设备名；远程热词仍独立生效。本工单由一个子 agent 负责完成适配行为、回归验证和说明更新，不包含模型纠错功能。

**Blocked by:** None (can start immediately).

**Status:** done

- [x] 删除设备名硬编码替换及全部调用、失效接口和旧测试中维护替换行为的断言，不留兼容别名。
- [x] HTTP 和 WebSocket 直接返回供应商文本，仅沿用首尾空白清理；普通同音词与设备名均不再经过本地无条件改写。
- [x] 保留 WebSocket 的远程热词配置和请求语义；本地接口夹具覆盖未配置及已配置热词表，不依赖模型纠错开关。HTTP 桥接请求仍使用原有 multipart 语义。
- [x] 集成负责人已运行本地供应商接口夹具和错误处理回归，适配器测试 11 项全部通过，并完成恢复旧替换时失败、最终实现通过的验证。
- [x] 行为说明已更新于适配模块说明及本工单；本工单与同组 02 独立，不改其配置、调用或持久化契约。

**Agent contract:** 独占本工单的供应商替换清理与对应行为验证。若与模型纠错工单同时实施，在隔离工作区完成，由集成负责人合并；不改同组 02 的配置、纠错调用或持久化契约。

## 实现与验证交接

`server/src/volcengine/asr.rs` 已删除 `normalize_device_aliases`。新增回归通过生产 `transcribe_volc` 入口发送 PCM：HTTP 本地夹具覆盖 `text`、`result.text`、`data.text` 响应；WebSocket 本地夹具接收配置与实际音频，再返回终帧。预期“一抹微笑，一模一样，一木、依墨、一墨；emo EMO Emo 伊莫。”逐字保留，热词表 ID 按配置进入供应商请求。

新增 HTTP 非 JSON／缺少文本回归；保留已有状态码重试分类、WebSocket 不完整结果、永久载荷错误、连接失败、超时和关闭码处理测试。旧完整结果测试改为供应商返回 `EMO` 就得到 `EMO`，不再维护设备名替换规则。

## Comments

集成负责人已执行 failing-before／passing-after 验证：在保留用户修改的隔离基准快照中恢复旧替换，以下回归在文本断言处失败；最终实现的适配器测试 11 项全部通过，所有目标编译检查通过。执行命令：

```sh
cargo test -p server volcengine::asr::tests::transcription_preserves_supplier_text_over_http_and_websocket -- --exact
cargo test -p server volcengine::asr::tests
cargo check -p server --all-targets
```

验证结果由集成负责人提供；本 agent 未重复运行检查或提交。此夹具证明本地适配路径行为，不证明真实云端识别准确率或延迟。
