# 服务端 agent 指南

先读取根目录 [AGENTS.md](../AGENTS.md) 和 [Voice Server 术语](../docs/glossary/voice-server/GLOSSARY.md)。

## 环境与命令

在仓库根目录运行 `cargo run -p server` 启动 Voice Server，或用 `cargo run -p server -- --agent-only` 独立启动 Agent。`--agent-only TEXT` 提交一轮文本请求。配置从进程环境和工作目录的 `.env` 中读取，进程环境优先。参见 [.env.example](../.env.example)。

| 任务 | 命令 |
| --- | --- |
| 测试服务端 | `cargo test -p server` |
| 测试定时任务 | `cargo test -p server --lib scheduled_tasks` |
| 测试模拟设备 | `cargo test -p server --test voice_29` |
| 检查服务端 lint | `cargo clippy -p server --all-targets -- -D warnings` |

[#29](docs/issue-29-voice-acceptance.md) 和 [#31](docs/issue-31-memory-deletion-acceptance.md) 的正式验收命令由维护者执行。普通测试自动跳过这两项。

## 代码入口

| 路径 | 职责 |
| --- | --- |
| `src/main.rs`、`src/config.rs` | 进程装配、启动模式、配置解析 |
| `src/agent/` | Conversation、Message History、Working Memory、subagent 委派和 Scheduled Task |
| `src/voice_server/` | 设备连接、按键、语音输入输出和播放确认 |
| `src/providers/` | 文本模型、Recall embeddings、MCP 和语音适配 |
| `src/durable.rs` | 持久文件更新和所有权辅助 |
| `../protocol/src/voice.rs` | 按键语音协议 |

[结构走读](docs/issue-37-cutover.md) 标明事件入口、状态所有者和失败处理。生成文本、合成结束和 Playback acknowledgment 是三个独立事件。打断 Voice turn 后，subagent 继续执行已接纳的委派任务。持久化、恢复和删除的变更应覆盖写入失败和重启。真实模型样例使用隔离数据和合成输入，MCP 副作用测试使用本地测试服务。

核对委派、定时执行或取消所用的上游接口时，查阅 [Rig 0.46.0 能力核对](docs/rig-agent-audit.md)。
