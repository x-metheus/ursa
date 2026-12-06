# 服务端 agent 指南

先读取根目录 [AGENTS.md](../AGENTS.md) 和 [Voice Server 术语](../docs/glossary/voice-server/GLOSSARY.md)。

## 环境与命令

在仓库根目录运行 `cargo run -p server` 启动 Voice Server，或用 `cargo run -p server -- --agent-only` 独立启动 Agent。`--agent-only TEXT` 提交一轮文本请求。配置从进程环境和工作目录的 `.env` 中读取，进程环境优先。参见 [.env.example](../.env.example)。

| 任务 | 命令 |
| --- | --- |
| 测试服务端 | `cargo test -p server` |
| 测试定时任务 | `cargo test -p server --lib scheduled_tasks` |
| 测试模拟设备 | `cargo test -p server --test integration voice_29::` |
| 检查服务端 lint | `cargo clippy -p server --all-targets -- -D warnings` |

## 代码入口

| 路径 | 职责 |
| --- | --- |
| `src/main.rs`、`src/config.rs` | 进程装配、启动模式、配置解析 |
| `src/agent/` | Conversation、Message History、Working Memory、subagent 委派和 Scheduled Task |
| `src/voice_server/` | 设备连接、按键、语音输入输出和播放确认 |
| `src/providers/` | 文本模型、Recall embeddings、MCP 和语音适配 |
| `src/durable.rs` | 持久文件更新和所有权辅助 |
| `../protocol/src/voice.rs` | 按键语音协议 |

通过[结构走读](docs/issue-37-cutover.md)查找事件入口、状态所有者和失败处理。修改语音播放与记忆写入时，读取[播报同步提交 ADR](docs/adr/0004-full-streaming-single-spoken-segment.md)。Barge-in 后，Subagent 继续执行已接纳的委派任务。持久化、恢复和删除测试覆盖写入失败和重启。使用隔离数据和合成输入验证真实模型，用本地测试服务验证 MCP 副作用。

## 测试约定

- 新增服务端集成测试一律作为子模块挂入 [tests/integration/main.rs](tests/integration/main.rs) 并复用 `tests/integration/support/` 夹具，避免在 `server/tests/` 根下新增独立测试 crate 增加重复链接。
- 集成测试优先进程内装配 `Agent` 与 `voice_server::serve`，仅在验证 CLI 启动或环境变量解析时拉起 `CARGO_BIN_EXE_server`。测试聚焦可观察行为与故障恢复，删除纯常量自证和重复的 `#[ignore]` 包装用例。

核对委派、定时执行或取消所用的上游接口时，查阅 [Rig 能力核对](docs/rig-agent-audit.md)。
