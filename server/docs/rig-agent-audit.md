# Rig 0.46.0 与 Ursa Agent 实现核对

Ursa 已在 #41 升到 Rig `0.47.1` 和 rmcp `3.12.0`。下文记录升级前的核对基线。新版仍由 `AgentRunner::stream()` 驱动前台，`Agent::into_tool()` 仍等待子 run。`ToolExecutionStarted` 发生在分派 hook 前，`ToolResultItem` 在批次结算前提供已接受的输出条目。跨批次的历史和外部操作判断仍使用 Rig 的最终响应、回执和分派证据。 [Rig 0.47.1 流式事件](https://docs.rs/rig/0.47.1/rig/agent/enum.MultiTurnStreamItem.html) · [Rig 0.47.1 `Agent::into_tool()`](https://docs.rs/rig/0.47.1/rig/agent/struct.Agent.html#method.into_tool)

`rig-memory` 仍使用 `rig-session/4`，旧 Conversation 和 Report 已通过实际 Agent 的升级回归。`DirStore` 改用编号 `.rig-part`，删除流程在持有写锁时一起清理崩溃残留。序列化 Rig run 格式从 5 升到 7。Ursa 按自己的持久化记录恢复任务状态，已有的恢复策略继续适用。 [Rig 迁移指南](https://github.com/0xPlaygrounds/rig/blob/v0.47.1/MIGRATING.md?plain=1#L1543) · [旧数据回归](../tests/voice_33/rig_0_46_0/README.md) · [消息删除验收](issue-31-memory-deletion-acceptance.md)

在 Rig 官方 coding agent 中，`task` 发起委派请求，`subagent` 执行委派，`report` 将结果传回发起者。Ursa 使用同一套术语，先保存任务请求，再启动具名的 Rig Agent 执行委派。 [Rig 官方 Subagents 指南](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/docs/agent.md#L225-L248) · [Ursa 委派](../src/agent/subagents/rig_run.rs#L90) · [Voice Server 术语](../../docs/glossary/voice-server/GLOSSARY.md)

## 版本与依赖

核对基准是 Ursa `2d1f1ef` 与锁文件中的 Rig `0.46.0`。`rig`、`rig-agent`、`rig-core`、`rig-harness-protocol` 的发布包校验值与锁文件一致，包内提交 `6e039cd24994bc1e7d963af6f6278df73a81b130` 与上游 `v0.46.0` 标签一致。Ursa 显式启用 `rig` 的 `agent` feature，由 `rig-agent` 提供执行，`rig-memory` 提供会话存储，`rig-rmcp` 提供 MCP 适配器。依赖树中的 `rig-harness-protocol` 提供 Rig 命令行启动器和 coding agent 之间的目录、环境及进程约定。coding agent 的运行和插件另由 `rig-ecs`、`rig-harness`、`rig-basics` 提供。 [Ursa 依赖](../Cargo.toml#L17-L19) · [锁文件](../../Cargo.lock) · [Rig 发布标签](https://github.com/0xPlaygrounds/rig/releases/tag/v0.46.0) · [发布包元数据](https://docs.rs/crate/rig-agent/0.46.0/source/.cargo_vcs_info.json) · [功能选择](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/Cargo.toml#L484-L487) · [启动协议](https://docs.rs/rig-harness-protocol/0.46.0/rig_harness_protocol/)

## `task`、`subagent` 和 `report`

- **Rust 库中的 `Agent::into_tool()`** 将 Agent 包成 `DynamicTool`。工具接收 `prompt` 字符串，继承调用的 `ToolContext`，等待 subagent 的 run，然后将文本作为工具结果还给父 run。它适用于父 run 需要先取得委派结果再继续的情形。 [版本化接口](https://docs.rs/rig/0.46.0/rig/agent/struct.Agent.html#method.into_tool) · [转换实现](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/crates/rig-agent/src/agent/tool.rs#L33-L80)
- **coding agent 的 `SubagentsPlugin`** 是 `rig-basics` 提供的可选 Bevy 插件。`task` 创建有独立会话的 subagent 并立即返回 ID，`message` 发送后续消息，`wait` 等待消息。未结的请求随会话保存。最终 `report` 回到发起者，主 agent 可在此期间继续交互。官方终端的 Esc 会停止所示 agent 的 turn 以及其下属 subagent 的 turn。宿主插件还可通过 `SpawnSubagent::helper(...).once()` 请求一次性执行。 [官方 Subagents 指南](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/docs/agent.md#L225-L254) · [插件实现](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/plugins/rig-basics/src/subagents.rs#L1-L25) · [SpawnSubagent](https://docs.rs/rig-basics/0.46.0/rig_basics/subagents/struct.SpawnSubagent.html)
- **Ursa 的委派** 使用 `task` 保存目标、已核实事实、剩余工作和结果未知的外部操作，返回 `subagent_id`。Tokio 驱动以此 ID 命名的 Rig Agent，它有独立取消令牌，只获得配置的 MCP 工具。前台确认接纳后结束 run。按键打断或断线时，subagent 可继续执行。`task_status` 查询状态或保存的 report，`task_stop` 停止本地执行。 [任务提交](../src/agent/subagents/rig_run.rs#L90) · [subagent run](../src/agent/subagents/rig_run.rs#L367) · [保存与查询](../src/agent/subagents.rs#L257) · [语音交付](issue-34-result-delivery.md)

Ursa 在分派 MCP 工具之前保存操作标记，收到原始 `McpCallToolResult` 后撤销标记。重启时，未完成任务的报告标为 `failed`，含有结果未知的外部操作时标为 `uncertain_external_outcome`。旧存储路径、任务 ID 和报告 ID 兼容读取，新写入记录使用 `request` 和 `report` 字段。 [外部分派 hook](../src/agent/subagents/rig_run.rs#L446) · [存储与恢复](../src/agent/subagents.rs#L183) · [旧记录测试](../src/agent/subagents.rs#L512)

Rig 的 `AgentRun` 可由宿主保存，再通过同版本的 `Agent::resume()` 接续。尚未回填结果的工具调用会重新执行。`rig-cassette` 可记录和重放已保存的效果，应用仍需决定持久化时机，并处理外部操作已发生而结果尚未记录的情况。 [AgentRun 状态机](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/crates/rig-agent/README.md#the-run-protocol) · [恢复语义](https://docs.rs/rig/0.46.0/rig/agent/struct.Agent.html#method.resume) · [Rig 回放](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/crates/rig-cassette/README.md#L57-L95)

同一上游提交中的 `BackgroundJobsPlugin` 使用 `job_start`、`job_output`、`job_kill` 和 `job_list` 管理 shell 进程及日志。它位于 `publish = false` 的 `corpus-base`。 [样例包清单](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/corpus/base/Cargo.toml#L1-L6) · [后台 shell 插件](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/corpus/base/src/background_jobs.rs#L1-L21)

## Rig run、model turn 和 tool call

`Agent::prompt()` 返回 `AgentRunner`。`run()` 和 `stream()` 都驱动 Rig 的模型请求、工具分派与回填以及后续模型调用。发布版的可序列化配置叫 `RunSpec`。`max_turns` 限制单次 Rig run 的模型调用次数，计入首次调用、重试和续答。一次 model turn 可以产生多条 tool call，最后一个允许的 model turn 发出的工具也可以执行。`tool_concurrency` 控制工具批次的本地并发，`0.46.0` 的默认值为 `1`。`DispatchAction::skip()` 跳过一次工具分派，`DispatchAction::stop()` 停止整个 run。 [AgentRunner](https://docs.rs/rig/0.46.0/rig/struct.AgentRunner.html) · [RunSpec](https://docs.rs/rig/0.46.0/rig/run/struct.RunSpec.html) · [工具步](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/crates/rig-agent/src/run/mod.rs#L987-L1020) · [默认并发](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/crates/rig-agent/src/agent/runner.rs#L89-L99) · [DispatchAction](https://docs.rs/rig/0.46.0/rig/agent/enum.DispatchAction.html)

Ursa 前台通过 `.history(...).max_turns(8).stream()` 消费 `MultiTurnStreamItem`。委派给 subagent 后，独立的 run 使用 16 次模型调用预算。每次 Scheduled Execution 使用 8 次。生产入口通过 Rig 的 `ToolServer` 和 `McpClientHandler` 装配工具，subagent 与定时执行各自从配置的 MCP 连接取得工具。委派 hook 在工具批次开始时选定 `task`，跳过该批次其余的调用，并在接纳后阻止下一次模型调用。 [模型和工具装配](../src/providers/models.rs#L51) · [前台执行](../src/agent/mod.rs#L623) · [委派 hook](../src/agent/subagents/rig_run.rs#L252) · [subagent 执行](../src/agent/subagents/rig_run.rs#L367) · [定时执行](../src/agent/scheduled_tasks/execution.rs#L45)

## Scheduled Task 和 Scheduled Execution

上游的 `CronPlugin` 也位于 `corpus-base`。它通过 `/cron` 或 `schedule` 保存一次性、周期或 cron 提示词，使用 `WakeAt` 定时唤醒，到期通过 `SpawnSubagent` 启动一次性 helper。计划随会话保存，可选择在启动时补一次遗漏的触发。最终回答以 note 和 notice 交回发起者。 [上游定时插件](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/corpus/base/src/cron_agent.rs#L1-L104) · [触发与补跑](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/corpus/base/src/cron_agent.rs#L160-L206) · [结果通知](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/corpus/base/src/cron_agent.rs#L444-L478)

Ursa 的 `manage_scheduled_tasks` 管理 Scheduled Task。`ScheduleRuntime` 等待时钟，SQLite 在同一事务里认领一次 Scheduled Execution 并推进下次触发。到期执行有独立的 Rig run 和可查询结果。取消计划约束未来触发，已认领的执行可以完成。重启跳过停机漏触发，并将已认领但尚无结果的执行标为 `unknown`。`announce` 结果通过发起连接的 Spoken segment 交付，以 Playback acknowledgment 确认。 [Ursa 定时任务说明](issue-35-scheduled-tasks.md) · [调度循环](../src/agent/scheduled_tasks/mod.rs#L205) · [认领与恢复](../src/agent/scheduled_tasks/store.rs#L130) · [结果交付](issue-34-result-delivery.md)

## 打断 Voice turn 与停止 Rig run

Rig 的 `AgentRunner::stream()` 在调用方持有的 stream 中驱动 run。丢弃 stream 会停止本地的模型或工具 future。若继续驱动至 hook 的停止出口，例如 `ObservationAction::stop()` 或 `DispatchAction::stop()`，Rig 返回 `PromptError::Cancelled`。`run_channel()` 将驱动 future 与 `RunEvents` 分开。丢弃 feed 后，仍被轮询的 future 可以继续执行。MCP 工具可能在本地停止等待前已被远端接收。 [分派所有权](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/crates/rig-agent/README.md#handlers-and-dispatch) · [AgentHook](https://docs.rs/rig/0.46.0/rig/agent/trait.AgentHook.html) · [run_channel](https://docs.rs/rig/0.46.0/rig/struct.AgentRunner.html#method.run_channel)

回复期间重新按键或断开连接时，Ursa 丢弃 `Playback`，由其 drop guard 取消前台令牌。`run_turn` 检测到取消后丢弃 stream，再保存已观察到的历史。Voice Server 丢弃旧音频和待确认的段，新的播放确认必须匹配当前 `SegmentEnd` 的 ID。已接纳任务的 subagent 使用独立令牌，用户可请求 `task_stop` 停止它。 [Playback 与确认](../src/voice_server/mod.rs#L242) · [按键](../src/voice_server/mod.rs#L362) · [取消与保存](../src/agent/mod.rs#L637) · [停止 subagent](../src/agent/subagents.rs#L410)

Rig 在整批工具成功结算后投影 `MultiTurnStreamItem::ToolResult`。Ursa 用 `AgentHook` 观察单个调用的分派和结果，并以 `PartialHistory` 保留批次中已经返回的结果和仍在途的未知结果。正常完成读取 `FinalResponse.messages`。Ursa 通过 `rig-memory::DirStore` 保存 Conversation，先写入用户输入，再执行模型。`AgentBuilder::memory()` 提供成功结束后的自动追加。打断后的部分历史由 Ursa 的写入路径负责。 [Rig 流式事件](https://docs.rs/rig/0.46.0/rig/agent/enum.MultiTurnStreamItem.html) · [发布版会话记忆](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/crates/rig-agent/README.md#conversation-memory) · [Ursa 会话存储](../src/agent/conversations.rs#L104) · [部分历史](../src/agent/mod.rs#L796) · [工具批次打断测试](../tests/voice_29.rs#L54)

官网 Memory 指南仍展示 `InMemoryConversationMemory`、`CompactingMemory` 和 `memory_append()`。`0.46.0` 迁移指南记录了这些接口的移除。当前版本的自动记忆使用 `rig-memory::AsyncStore`，读写失败通过 `PromptError::Memory` 返回。Ursa 的 Working Memory 使用 Rig `Extractor`，后台观察的来源引用和更新时机由 Ursa 管理。`rig-memory` 通过公开的 `CompactionPolicy` 和 `Summarizer` 提供压缩与摘要原语。 [官网 Memory](https://rig.rs/docs/concepts/memory/) · [0.46.0 迁移说明](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/MIGRATING.md#L1659-L1688) · [Rig 压缩策略](https://docs.rs/rig-memory/0.46.0/rig_memory/struct.CompactionPolicy.html) · [Working Memory](../src/agent/working_memory.rs#L222) · [观察更新](../src/agent/observations.rs#L182)

## 模块取舍

- `Subagents` 通过接纳、查询、停止和报告事件，集中保存委派请求、跟踪外部调用和提交报告。删除这个模块会把这些约束移到工具、执行器和语音交付的多个调用方。`ScheduleRuntime` 和 SQLite 存储集中处理时钟、计划版本与认领事务。Rig 的执行接口支撑前台、subagent 和定时三条运行路径。 [任务接纳](../src/agent/subagents.rs#L326) · [计划认领](../src/agent/scheduled_tasks/store.rs#L182) · [Voice Server](../src/voice_server/mod.rs#L341)
- 可优先评估复用 Rig 的结构化输出。subagent 的报告通过提示词要求 JSON 并自行解析 `Conclusion`，Scheduled Execution 另有提示词和 `Report::parse`。`Agent::prompt_typed<T>()` 已提供从类型生成 schema 和反序列化结果的逻辑。它使用原生结构化输出，兼容性取决于已配置的模型及其与 MCP 工具的组合。评估时保留业务结果、外部操作确认和写入重试的判定。类型化运行的尝试次数保持默认值，防止为修正输出格式而重新执行工具。 [委派报告](../src/agent/subagents/rig_run.rs#L385) · [定时执行报告](../src/agent/scheduled_tasks/execution.rs#L20) · [Rig typed run](https://github.com/0xPlaygrounds/rig/blob/6e039cd24994bc1e7d963af6f6278df73a81b130/crates/rig-agent/src/agent/typed.rs#L111-L169)

## 验证

`cargo test --locked --offline --workspace` 通过 129 项，其中服务端 83 项。两项维护者正式验收按测试配置跳过。集成测试使用模拟设备和本地 HTTP/MCP 服务，覆盖打断与迟到的播放确认、subagent 跨语音轮次、重启后的未知外部操作、定时认领与播报。上游证据来自指定版本的文档、源码和发布元数据。 [语音打断](../tests/voice_29.rs#L41) · [委派](../tests/voice_33.rs#L56) · [时钟与恢复](../tests/voice_35.rs#L139) · [播报](../tests/voice_36.rs#L40)
