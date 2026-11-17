# 开发文档

这里存放 Ursa 的长期规格、架构决策、调研和运行说明。项目说明从根目录 [README.md](../README.md) 开始，规则从 [AGENTS.md](../AGENTS.md) 开始，术语以 [术语表](glossary.md) 为准。

## 入口

| 主题 | 入口 |
| --- | --- |
| 项目说明、命令与架构 | [README.md](../README.md) |
| 项目结构、构建与测试 | [AGENTS.md](../AGENTS.md) |
| 术语与 Avoid 列表 | [术语表](glossary.md) |
| Rust 验证层级、测试目标与构建缓存 | [Rust 开发约定](rust-development.md) |
| 服务端配置与验证 | [服务端 agent 指南](../server/AGENTS.md) |
| 配置变量与默认值 | [.env.example](../.env.example)、[配置解析](../server/src/config.rs) |
| 固件工具链、构建与板级验证 | [固件 agent 指南](../firmware/AGENTS.md) |
| 当前实施计划与任务清单 | [plan.md](../tasks/plan.md)、[todo.md](../tasks/todo.md) |

## 规格

| 主题 | 入口 |
| --- | --- |
| 设备动画与界面（已实现并刷入，交互/性能验收待执行） | 能力地图、[小熊形象与动画](specs/bear-animation.md)、[设置页与导航](specs/device-settings.md) |
| 记忆三层对齐（本地实现已审查，M27 已执行 117/120 次真实请求，整体验收尚未通过） | 能力地图、[Message History](specs/message-history.md)、[消息历史输入契约](specs/message-history-input.md)、[Working Memory](specs/working-memory.md)、[Working Memory 存储与恢复](specs/working-memory-storage.md)、[Observational Memory](specs/observational-memory.md) |

## 调研与评估

| 主题 | 入口 |
| --- | --- |
| Mastra 记忆源码对照 | [mastra-memory.md](research/mastra-memory.md) |
| Mastra 记忆测试夹具 | [mastra-memory-fixtures.md](research/mastra-memory-fixtures.md) |
| 记忆 Agent 指令对照 | [agent-instructions.md](research/agent-instructions.md) |
| 记忆对齐任务耗时与验证成本复盘 | [memory-task-execution-audit.md](research/memory-task-execution-audit.md) |
| 记忆基线采集（T0） | [memory-baseline.md](memory-baseline.md) |
| TTS 首段 PCM 下发 | [tts-streaming.md](tts-streaming.md) |
| 语音应答与工具目录评估 | [voice-response-evaluation.md](voice-response-evaluation.md) |
| ESP32-S3 语音链路采用 WebRTC 的评估 | [webrtc-evaluation.md](webrtc-evaluation.md) |

## 在线模型样本

| 主题 | 入口 |
| --- | --- |
| Job 控制 | [job_control_live.md](../server/tests/job_control_live.md) |
| 会话执行 | [session_execution_live.md](../server/tests/session_execution_live.md) |
| 语音应答隔离评估 | [voice_response_live.md](../server/tests/voice_response_live.md) |
| 记忆隔离评估 | [memory_live.md](../server/tests/memory_live.md) |

## 工具

| 主题 | 入口 |
| --- | --- |
| 本地声纹离线评估 | [工具使用说明](../tools/speaker_eval/README.md) |

## 存放约定

按实际需要创建目录与文档：

- `specs/<feature>.md`：功能目标、范围、接口和验收标准。
- `adr/NNNN-<decision>.md`：长期架构决策，记录背景、选择、取舍和影响；变更已生效的决策时用新记录关联前一项。
- `research/<topic>.md`：调研证据、来源、日期和未验证的问题。
- `<topic>.md`：需要长期维护的运行或排障说明。

当前实施计划与任务清单使用仓库根目录的 `tasks/plan.md`、`tasks/todo.md`。实施完成后，将需要长期保留的约定写进对应文档，计划文件本身不长期保留。

文档应链接到当前有效的代码和配置，区分设计目标、已实现行为与实际验证结果。行为、命令或路径变化时同步更新引用。
