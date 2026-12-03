# #37 服务端切换与结构走读

`cargo run -p server` 从工作目录的 `.env` 和进程环境读取配置，可从空的 `URSA_DATA_DIR` 启动。`--agent-only` 启动同一个 Agent 并运行到收到 Ctrl-C，`--agent-only TEXT` 提交一轮文本。两种用法只需要文本路由的必填配置。`--conversation ID` 可选，放在 `--agent-only` 之前。

[main.rs](../src/main.rs) 解析启动模式、组装依赖、监听退出信号。[config.rs](../src/config.rs) 验证配置，独立模式跳过听写、合成和设备监听配置。[文本模型适配](../src/providers/models.rs) 将配置转成 Rig 的文本和 Recall 模型，并在配置 MCP 时通过 Streamable HTTP 连接服务。工具描述来自服务的 `tools/list`。配置错误、存储打开失败或 MCP 握手失败都会使启动失败。

依赖方向从入口指向适配器、Voice Server 和 Agent。Voice Server 通过 Agent 的文本请求、回复和交付接口交换数据，通过语音接口接收实际听写与合成适配器。[Agent](../src/agent/mod.rs) 使用 Rig、文本模型、持久化和工具接口。设备消息和语音适配由 Agent 外部处理。独立模式、设备模式和集成测试共用 Agent 实现。

## 按键语音与打断

[Voice Server `serve` 与 `session`](../src/voice_server/mod.rs) 接收 WebSocket 连接。`ButtonDown` 开始录音及听写会话，录音中的二进制帧持续提供 PCM，`ButtonUp` 结束该会话的音频输入。支持实时输入的 ASR 可以边录边识别。最终转写、Conversation ID、前一轮播放事实及取消令牌经 `Agent::ask(SpokenTurn::delivering(..))` 进入 `run_turn`。Agent 回复提供文本和可选的后台结果标识。Voice Server 逐段合成、发送音频和 `SegmentEnd`，再等当前段的 `PlaybackAck`。 [ASR 生命周期 ADR](adr/0002-stream-asr-during-push-to-talk.md)

- **设备状态与播放**由 `session` 的 `Phase` 和 `Playback` 持有。需要多步查询时，Agent 可以先流式说一句具体要查什么，再通过同一次模型响应发起工具调用。Voice Server 一收到首个可朗读增量就打开单段流式合成，Agent 继续执行工具。简单查询可以直接回答。上一段播完前，Voice Server 可提前为下一段普通回复准备首块 PCM，等有效播放确认后按顺序发送。后台结果在获得交付权时再合成。新按键丢弃旧播放和预合成的片段，放弃正在交付的结果，并触发取消令牌以停止前台 Rig run。旧确认通过 `PlaybackAckIgnored` 返回。连接关闭丢弃该连接的播放事实。录音超限、听写、合成失败或单段确认超时走 `TurnFailed`，WebSocket 读写或超时错误结束该连接。火山双向 WebSocket 合成在收到显式 `SessionFinished(152)` 前遇到 EOF、截断或错误会报错并立即丢弃物理连接，Voice Server 不发该段的 `SegmentEnd`。[设备会话](../src/voice_server/mod.rs) · [火山流式合成](../src/providers/speech/volcengine/tts.rs) · [热复用 ADR](adr/0003-reuse-volcengine-tts-connections.md) · [单段口播 ADR](adr/0004-full-streaming-single-spoken-segment.md) · [有界写入与超时 ADR](adr/0005-bounded-transport-writes-and-ack-timeout.md)
- **Conversation 与 Message History**由 `Sessions` 持有。Conversation 写入带有写入所有权和可见性保护。未完成的删除用持久标记约束读取和写入，可按同一个消息标识重试。`TurnContext` 在阻塞任务中保存输入并组装模型上下文。打断或失败时同样在阻塞任务中写回已生成文本及工具结果。录音预热只读，提交时在写入锁和可见性保护下重新校验版本。模型回放、Recall 写回过滤和精确删除按同一套规则识别工具交换。后台观察只发布仍属当前历史谱系的结果。[记忆流程与 Mastra 对照](memory-flow.md) · [Conversation 存储](../src/agent/conversations.rs) · [Message History](../src/agent/message_history.rs) · [受保护的前台上下文](../src/agent/turn_context.rs) · [删除事务](../src/agent/conversations/deletion.rs)
- **Working Memory**由 `WorkingMemory` 管理。它持有用户级的文件写锁，根据本轮明确陈述更新 `working-memory.json`。取消令牌在文件替换前再次检查。资料不可读时，本轮上下文明确标记不可用。Agent Persona 来自启动配置，模型通过前台工具访问的可写对象是 Working Memory。[Working Memory 与 Persona](../src/agent/working_memory.rs)

## 语音链路耗时

Voice Server 默认输出 `ursa::voice` 的 `tracing` 调试事件。可以用 `RUST_LOG=warn,ursa::voice=debug cargo run -p server` 单独查看这条链路及警告。按 `connection`、`turn` 和 `segment` 串起事件。事件记录时序、状态和样本数量。

- `button up` 到 `transcription finished` 是松开按键到最终转写的等待。火山 WebSocket 使用 `ASR websocket connected`、`first ASR audio packet sent`、`first ASR text received` 和 `terminal ASR audio packet sent` 分别记录连接、首包音频、首个识别文本和结束发送。`Agent turn started` 的 `queue_ms` 是后续排队时间。`recorded context resolved`、`input saved to history`、`saved observations loaded`、`background results checked` 和 `Rig run started` 可定位模型调用前的时间。`background observations saved` 单独记录回复之后的后台观察更新。
- `Agent effect started` 和 `Agent effect finished` 按 `effect` 配对，区分模型和工具。`first model text received` 与 `spoken segment queued` 分别标记首个文本增量流入和可供合成的回复片段。
- `synthesis started ahead of playback` 和 `next segment synthesis reached first audio` 可用来核对下一段是否提前准备好。`first audio sent` 的 `synthesis_ms` 是启动合成到首块 PCM 可用，`send_ms` 是首块通过服务端 WebSocket 发送的耗时。第一段的 `since_button_up_ms` 是松开按键到服务端发出首块音频。`segment end sent` 后的 `ack_ms` 是结束标记发出到收到设备确认。设备的首个实际出声时刻需要通过设备侧观测测量。

## 委派给 subagent 与结果交付

前台 Agent 通过 `task` 提交目标、已核实事实、剩余工作及结果未知的外部操作。每个数据目录的 `Subagents` 在一项独立操作中持久接纳 Task request 并启动一个 Rig run，之后才返回 `subagent_id`。按键或断线可以结束前台等待，已经持久接纳的任务仍会启动。保存被拒绝时没有 subagent 启动。委派 hook 在同批次只放行 `task`，接纳后结束前台 run。 [任务工具](../src/agent/subagents/rig_run.rs) · [持久接纳](../src/agent/subagents.rs)

- **Report 提交**由同一个存储所有者负责。目录同步失败时，已核实的自然完成 Report 保留原 ID 和时间，继续同步同一替换。同步成功才更新查询并发布完成事件。接纳或停止的候选写入在目录同步重试失败后，先恢复并同步原快照，再返回拒绝。无法确认恢复时，工具报告写入结果未知，存储停止新写入，`--agent-only TEXT` 通过正常错误路径退出。`task_status` 查询进度与 Report，`task_stop` 停止本地执行。 [存储与恢复](../src/agent/subagents.rs) · [持久替换](../src/durable.rs)
- **MCP 回执**区分已确认成功、明确工具失败、未执行和已分派但结果未知。Subagent 在执行外部调用前保存标记，在 Rig 回执或未执行证据明确后清除该标记。重启时未完成任务根据持久标记报告 `failed` 或 `uncertain_external_outcome`。Scheduled Execution 复用回执判定，并使用自己的终态和恢复规则。 [Rig 回执判定](../src/agent/mcp_receipt.rs) · [两类执行回归](../tests/integration/mcp_receipts.rs)
- **后台结果交付**从已提交的完成事件读取稳定结果 ID、来源、目标和内容。Report 持久提交后先进入原连接队列，再从连接的活跃索引移除。快照中没有活跃 Subagent 且没有待播结果时可跳过相关性分类。`ResultDelivery` 确定相关和空闲播报的资格，并负责两条路径的历史准备、待播记录和领取。Message History 按稳定结果 ID 保存生成内容，未播结果可继续待播，即使其历史条目已被删除。定时结果的分类以 #36 的最终待播快照为截止点。 [交付模块](../src/agent/background_results.rs) · [完成事件](../src/agent/subagents.rs)
- **Spoken segment** 在实际开始时从待播队列取走结果 ID，持有该 ID 直到确认或结束本次播放。段按选中并保存文本、取得当前段交付权、首块 PCM 写入传输、收到有效确认四个时点在 `Playback` 中前进，Report 只在取得交付权时出队。每条播放事实带来源：普通回复用产生该段的用户消息（生成的 assistant 消息在流式结束后才保存，此时还没有消息标识），后台结果用稳定结果 ID；下一轮模型输入据此说明该段已确认，或整段未确认、可能听到部分。只有发出 `SegmentEnd` 后收到与当前段匹配的 `PlaybackAck` 才会确认。`synthesis started`、确认和打断事件用结果 ID 与段 ID 串联。按键打断后，尚未开始的合格结果仍待播。非空录音的转写为空或失败时，自动交付等下一次可解释的请求。断线释放连接的待播队列，重连后可主动查询已保存结果。 [设备会话](../src/voice_server/mod.rs) · [#42 按键与播放测试](../tests/integration/voice_34/delivery.rs)

## 定时触发到完成

`manage_scheduled_tasks` 通过 [Management](../src/agent/scheduled_tasks/tools.rs) 写入计划。播报需当前连接上的明确提醒请求，任务包含触发规则、执行指令、任务类型及相应来源。`ScheduleRuntime` 启动的 `run` 等待时钟，调用 `Store::claim` 在同一事务认领本次触发并推进下次时间，再用已配置模型和 MCP 工具执行。`Store::finish` 提交结果，只有已完成的播报类型会进入同一条 `ResultDelivery` 路径。

- **Scheduled Task 与 Scheduled Execution**由每个数据目录的 `ScheduleRuntime` 和 SQLite `Store` 持有。修改和取消通过计划版本校验约束尚未认领的触发。读取或认领失败在调度循环重试，写入结果失败以同一 occurrence ID 重试保存。重启时 `Store::recover` 跳过停机漏触发，将已认领但没有已保存结果的执行记为未知。设备离线时继续执行并保存结果。[调度循环](../src/agent/scheduled_tasks/mod.rs) · [计划和执行存储](../src/agent/scheduled_tasks/store.rs) · [执行结果](../src/agent/scheduled_tasks/execution.rs)

## 协议交接给 #38

[`protocol::voice`](../../protocol/src/voice.rs) 定义双向带类型的控制事件 JSON 消息与下行二进制音频帧。上行录音使用 16 kHz、16 位小端单声道 PCM 二进制帧（单帧上限 3,200 字节 / 100 ms）。下行 PCM 使用二进制 [`DownlinkAudio`](../../protocol/src/voice.rs) 帧（8 字节小端段号 + 非空偶数长度 PCM）；`SegmentEnd` 与 `PlaybackAck` 使用同一个段标识。固件应在音频实际播完后确认，按下或断线时撤销旧待确认段。固件通过 `protocol::voice` 使用相同的消息类型。板级播放确认、打断和重连的验收见 [#38 固件按键语音验收](../../firmware/docs/issue-38-push-to-talk-acceptance.md) 与 [全链路分段计时与端到端验收](../../docs/voice-pipeline-acceptance.md)。

## 验证记录

- 默认 `cargo run -p server` 使用空数据目录及本地 HTTP/MCP 测试服务。进程创建 Scheduled Task 数据库和 subagent 存储锁，完成带测试 Bearer Token 的 MCP `initialize`、`notifications/initialized`、`tools/list`，接受 WebSocket，收到 `button_down` 后返回 `recording`，收到 SIGINT 后以 0 退出。
- `cargo run -p server -- --agent-only` 只配置文本路由，从空目录创建调度库、持有 subagent 存储锁，等待 SIGINT 后以 0 退出。`voice_29` 的普通测试以无参数的生产二进制启动，模拟设备走火山流式 WebSocket 听写、Rig 对话、本地 MCP 的 `station_reading` 工具和火山双向 WebSocket 流式合成。用例确认第一段，打断正在流式发送的第二段，拒绝两个迟到确认，并核验下一轮模型上下文中的生成文本、工具结果和确认状态。`agent_starts_without_voice_configuration` 用同一二进制在无听写和合成配置以及无效设备监听地址的情况下完成文本轮次。[语音集成测试](../tests/integration/voice_29.rs)
- `voice_30`、`voice_32` 验证普通记忆读取、Observation/Recall、删除失败隔离、Working Memory 与 Persona。`voice_33` 验证持久接纳、接纳写失败、打断和离线完成、取消及重启后未知操作保护。`voice_34` 至 `voice_36` 验证相关结果合并、空闲交付、确认去重、离线后查询、三种时间规则、漏触发、独立 Agent 安静执行和播报条件。[集成测试](../tests/)
- `cargo test --locked --workspace --offline` 通过 133 项，两项正式验收按原有 `ignore` 跳过。`cargo check --locked --workspace --all-targets --offline`、`cargo clippy --locked --workspace --all-targets --all-features --offline -- -D warnings` 和 `cargo fmt --all -- --check` 通过。固件独立锁文件以 `cargo tree --locked --offline --manifest-path firmware/Cargo.toml -p protocol --target x86_64-unknown-linux-gnu --depth 1` 验证。

### 配置模型的合成输入样例

使用预检脚本，将项目配置的文本路由以进程环境传入生产二进制。三轮都使用 `--agent-only TEXT`，共用隔离的临时数据目录。三轮退出码均为 0，样例环境未传入项目的语音或 MCP 设置。

| 输入 | 模型原文 |
| --- | --- |
| 你叫什么名字？请用一句话回答。 | 我叫皮皮，是陪你聊天、讲故事、解答问题的小伙伴。 |
| 请只在这一轮用正式语气介绍自己，只说一句话。 | 我是皮皮，一款专为儿童设计、用于解答问题、聊天和讲故事的语音陪伴助手。 |
| 用一句话解释为什么天空在晴天看起来是蓝色的。 | 因为阳光穿过空气时，蓝光最容易被空气里的小分子“撞散”到四面八方，所以我们抬头看到满天都是蓝色。 |

第二轮语气更正式，同时为自己添了未由 Persona 指定的目标受众。实际模型验证范围为这三轮文本回复；听写、合成和 MCP 的端到端证据来自本地服务。实体按键、DMA 播放确认及固件迁移属于 #38。正式命令仍记录于 [#29](issue-29-voice-acceptance.md) 和 [#31](issue-31-memory-deletion-acceptance.md)，留给维护者执行。
