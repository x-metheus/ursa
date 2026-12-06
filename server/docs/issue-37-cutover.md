# Voice Server 结构走读与 #37 验证记录

`cargo run -p server` 从工作目录的 `.env` 和进程环境读取配置，可从空的 `URSA_DATA_DIR` 启动。`--agent-only` 启动同一个 Agent 并运行到收到 Ctrl-C，`--agent-only TEXT` 提交一轮文本。这两种用法只需要文本路由的必填配置。`--conversation ID` 可选，放在 `--agent-only` 之前。 [启动入口](../src/main.rs) · [配置校验](../src/config.rs)

[模型与 MCP 适配器](../src/providers/models.rs)将配置转成 Rig 的文本模型、Recall 模型和可选的 MCP Streamable HTTP 连接。工具描述来自 MCP `tools/list`。配置错误、存储打开失败或 MCP 握手失败都会使启动失败。

## 按键语音与打断

下文的发言权控制、播报同步提交和主动话轮描述已采纳的目标架构，验收以该协议切换后的实现为准。 [共享协议 ADR](../../protocol/docs/adr/0002-parity-turn-epoch-and-floor-control.md) · [全链路验收](../../docs/voice-pipeline-acceptance.md)

- **会话任务**接收设备事件，执行 Turn coordinator 产生的录音、合成、传输和结算决策。`AcquireFloor` 开始同一纪元的流式 ASR，`CommitFloor` 结束音频输入，`CancelFloor` 释放发言权。非空最终转写进入 Agent。空转写立即结束该轮，录音超限或 ASR 失败走失败终态。 [流式 ASR](adr/0002-stream-asr-during-push-to-talk.md)
- **Turn coordinator**负责发言权、播放确认截止时间、当前播报段、单段前瞻预取和截断决策。传输适配器负责写队列、发送节拍、控制帧保留容量及清理旧 PCM。完整验证的新设备连接接管播报出口。 [有界传输与连接接管](adr/0005-bounded-transport-writes-and-ack-timeout.md)
- **流式合成**在段内第一个可朗读增量到达时启动。当前段收到有效播放确认后，下一段才能开始下发。段间仍在执行工具或等待委派接纳时，设备显示 `Working`。火山合成适配器须收到 `SessionFinished(152)` 才能保留物理连接。其他供应商通过同一 PCM 接缝接入，可提供文本对齐事件提高播报截断精度。 [播报同步提交](adr/0004-full-streaming-single-spoken-segment.md) · [火山连接热复用](adr/0003-reuse-volcengine-tts-connections.md)
- **Conversation 与 Message History**由 `Sessions` 管理。`TurnContext` 在阻塞任务中持久化输入、复验预热快照并组装模型请求。设备模式按完整播放确认或 Barge-in 的硬件游标结算助手文本；已执行的工具调用和结果按原有规则配对。准备、结算与删除遵守会话写入所有权及可见性规则。 [记忆流程](memory-flow.md) · [Conversation 存储](../src/agent/conversations.rs) · [历史配对](../src/agent/message_history.rs) · [删除事务](../src/agent/conversations/deletion.rs)
- **Working Memory**管理用户资料的并发写入和原子文件替换，Agent Persona 来自启动配置。自动维护读取已提交的历史。后台 Observation 只发布来源仍属当前历史的结果。 [Working Memory](../src/agent/working_memory.rs) · [Observations](../src/agent/observations.rs)

## 语音链路耗时

通过 `RUST_LOG=warn,ursa::voice=debug cargo run -p server` 查看语音链路事件。以连接 UUID、话轮纪元和段号关联两端记录，分别测量 ASR、模型排队与首个文本、TTS 首块音频、传输、硬件开始播放和播放确认。`SegmentEnd` 写出到收到设备确认是单独的指标。物理松键到出声和按键到实际静音以设备记录和外部音视频为准。 [采集方法与 P50/P95 模板](../../docs/voice-pipeline-acceptance.md)

## 委派与主动话轮

前台 Agent 通过 `task` 提交目标、已核实事实、剩余工作及结果未知的外部操作。`Subagents` 在同一操作中持久接纳 Task request 并启动独立的 Rig run，之后才返回 `subagent_id`。Barge-in 或断线结束前台等待，已接纳的工作继续执行。`task_status` 查询进度和 Report，`task_stop` 停止本地执行。 [任务工具](../src/agent/subagents/rig_run.rs) · [持久接纳与恢复](../src/agent/subagents.rs)

Report 持久提交后发布完成事件。若目录同步失败，重试相同的替换并保留原 ID 和时间。MCP 回执区分确认成功、明确失败、未执行和已分派但结果未知；重启时通过持久标记判定未完成的外部操作。 [持久替换](../src/durable.rs) · [回执判定](../src/agent/mcp_receipt.rs) · [执行回归](../tests/integration/mcp_receipts.rs)

目标架构将已完成的 Report 和 `announce` Scheduled Execution 放入对应 Conversation 的 Proactive turn outbox。空闲发言权允许认领，相关结果也可跟随当前 User turn 播报。零样本或未取得游标的未确认播报释放租约，部分或完整播放按设备进度结算。 [主动话轮 ADR](adr/0006-scope-proactive-turns-to-conversation.md) · [后台交付验证](issue-34-result-delivery.md)

## 定时触发到完成

`manage_scheduled_tasks` 保存触发规则、执行指令和任务类型。`ScheduleRuntime` 使用 `Store::claim` 在同一事务内认领本次触发并推进下次时间，再用配置的模型和 MCP 工具执行。`Store::finish` 提交结果。修改和取消由计划版本约束尚未认领的触发。进程重启跳过停机漏触发，将已认领且没有已保存结果的执行记为未知。设备离线时仍执行并保存结果。 [调度循环](../src/agent/scheduled_tasks/mod.rs) · [认领与恢复](../src/agent/scheduled_tasks/store.rs) · [定时任务与验证](issue-35-scheduled-tasks.md)

## 协议交接给 #38

固件与服务端共用 [`protocol::voice`](../../protocol/src/voice.rs)。目标线缆格式是带话轮纪元的双向 PCM 帧和带类型的 JSON 控制帧；播报段与硬件播放确认通过相同的纪元、段号关联。 [双向 PCM ADR](../../protocol/docs/adr/0001-binary-pcm-downlink.md) · [固件按键语音验收](../../firmware/docs/issue-38-push-to-talk-acceptance.md)

## 验证记录

#37 基线在空数据目录和环回 HTTP/MCP 服务上启动生产二进制，验证 MCP 初始化、WebSocket、SIGINT 退出以及无语音配置的独立模式。`voice_29` 覆盖跨段播放和打断，`voice_30` 与 `voice_32` 覆盖记忆和删除，`voice_33` 至 `voice_36` 覆盖委派、后台结果与定时任务。基线 `cargo test --locked --workspace --offline` 通过 133 项，两项维护者正式验收保持忽略。工作区 check、严格 Clippy 和格式检查均通过。 [集成测试](../tests/integration/) · [#29 服务端验收](issue-29-voice-acceptance.md) · [#31 删除验收](issue-31-memory-deletion-acceptance.md)

### 配置模型的合成输入样例

#37 在隔离的临时数据目录使用配置的文本路由，三次以 `--agent-only TEXT` 启动生产二进制，退出码均为 0。样例环境未传入语音或 MCP 设置。

| 输入 | 模型原文 |
| --- | --- |
| 你叫什么名字？请用一句话回答。 | 我叫皮皮，是陪你聊天、讲故事、解答问题的小伙伴。 |
| 请只在这一轮用正式语气介绍自己，只说一句话。 | 我是皮皮，一款专为儿童设计、用于解答问题、聊天和讲故事的语音陪伴助手。 |
| 用一句话解释为什么天空在晴天看起来是蓝色的。 | 因为阳光穿过空气时，蓝光最容易被空气中的小分子“撞散”到四面八方，所以我们抬头看到满天都是蓝色。 |

第二轮模型自行添入了 Persona 未指定的目标受众。ASR、合成和 MCP 的端到端证据来自本地测试服务。设备麦克风、硬件播放进度和静音时序通过板级验收检查。 [实体设备验收](../../firmware/docs/issue-38-push-to-talk-acceptance.md#实体设备验收待集成人员执行)
