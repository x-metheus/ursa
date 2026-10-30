# 06: 听写与合成临时失败自动恢复，Error 自动退出

**What to build:** 临时听写或合成故障时，客户端短暂显示 Error 并在安全范围自动恢复，等待期间保持亮屏；恢复成功继续本次对话，耗尽后能明确失败并再次按键使用，不重复已交付语音。

**Blocked by:** 05: 工具与实际播放驱动表情，对话期间保持亮屏。

**Status:** ready-for-human — 主机恢复验收通过，板上表情／声音／背光待 08。

- [x] 共享 Error 三秒上界与恢复状态优先，保持原有连接自动重连。
- [x] 显式临时听写／合成失败在初次之外最多两次重试，仅恢复失败步骤，永久错误不盲重试。
- [x] 合成恢复只重试未交付片段，已确认前段不重播；听写成功仅形成一次输入，失败不补造来源。
- [x] 重试等待维持活动且可打断，新输入立即推进，旧结果不跨轮次。
- [x] 耗尽后保留输入和已确认片段、标记 Failed、丢弃暂存修改，下一请求仍可使用。
- [x] 听写／模型终止失败可合成简短且可取消的说明，确认后仅追加 Failed 来源；合成不可用则日志保留，无假确认。
- [x] 真实 WebSocket 回归覆盖恢复、耗尽、次数上界、取消、前段不重播、失败说明与下一请求；工具等待中的合成恢复回 Working。
- [ ] 板上实际观察故障表情、声音和等待常亮；串口已探测到 ESP32-S3，尚未将主机结果代替物理观察。

证据：`cargo test -p server --test recovery` 5 项通过；`--test failure_announcement` 4 项通过。实际服务端确定性／真实文本模型 smoke 注入一次 503 听写失败后恢复；本地延迟工具场景观察到 Error、恢复 Thinking、工具期间 Working。物理音频及背光仍待板上验收。

2026-10-28：修复火山听写响应偶发 `key must be a string at line 1 column 2`。旧解包器搜索首个 `{`，会把响应长度字段内的 `0x7b` 当成正文；合法 123 字节响应通过真实 WebSocket 听写适配器稳定复现相同错误。听写现按协议头长度、可选序号与声明正文长度解包，校验版本／序列化／压缩及截断，保留服务端错误码；结束标志支持有／无序号。依据[火山协议文档](https://www.volcengine.com/docs/6561/1354869?lang=zh)，当前请求未压缩，响应也须未压缩。合成仍使用原有独立封装解析。

验证：`cargo test -p server --lib volcengine` 13 项通过；`--test failure_announcement transcription_failure_speaks_without_inventing_a_user_source` 通过，失败后同一连接的下一请求仍可使用；`cargo build -p server`、`cargo clippy -p server` 状态码 0（已有 warning）。隔离实际 server binary + 火山格式 WebSocket 替身返回 123 字节正文，成功取得 `hello`、播放确认两段应答并保存 completed 来源。未取得用户此次原始响应帧，因此相同错误的复现不等于确认该帧的实际长度；未重启用户服务或进行真实云端／板上复测。
