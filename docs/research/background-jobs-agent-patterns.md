# 后台任务：Claude Code 与 OpenAI Agents SDK 的执行模式

**设计调研，不是实施方案或运行验证。** 调研日期：2026-11-02。范围为 Claude Code 官方 subagents、Claude Agent SDK 的任务事件／输出／停止，以及开源 OpenAI Agents Python SDK 的普通 `Runner` 与 `Agent.as_tool()`。下述「已证实」指官方文档明确描述；涉及 Ursa 的选择均标为 **[INFERENCE] 设计建议**。本次未安装 SDK、调用模型、复现交互、运行构建或测试；滚动文档与 `main` 链接未固定版本。

## 1. 结论与证据边界

这两个项目支持的共同方向是：**将有边界的执行与面向用户的对话控制分开，通过明确的事件／结果重新汇合**。但提供的产品层次不同：Claude Code 内置后台任务管理与完成通知，OpenAI Agents SDK 普通 Runner 提供异步执行、流事件与取消原语，应用自行组织并发和通知。[C1][C2][C3][O1][O2][O3]

**没有证据支持「所有工具都应成为独立 Job」是社区共识。** Claude Code 的后台任务事件覆盖若干离开主轮次的执行类型；OpenAI 的普通 agent loop 仍直接执行工具、把结果追加到同一次 run，再调用模型。`Agent.as_tool()` 是可选组合方式，也不自动把调用变成脱离父 run 的后台 Job。[C3][O2][O4]

同样，不能把「有 transcript／Session」「可以 resume」「进程重启后自动续跑」「外部动作恰好执行一次」「结果已被用户听到」混为一件事。已读材料只对其中部分给出保证；Ursa 需要自己定义最后几项。[C1][C5][O5][O6][O7]

## 2. Claude Code：foreground/background 是 subagent 的运行与等待方式

| 关注点 | 已证实的官方行为 | 对理解架构的限制 |
| --- | --- | --- |
| 独立执行与上下文 | Subagent 有自己的 context window、system prompt、工具及权限；非 fork 默认不继承父对话历史。中间工具输出留在子上下文，最终报告回父对话。[C1][C2] | 这是 agent 上下文隔离；不证明所有工具或 subagent 都使用独立 OS 进程。 |
| foreground | 阻塞主对话直到完成；权限请求即时呈现。[C1] | 「前台」首先描述父对话在等待。 |
| background | 与主对话并发，用户可继续工作；后续轮次通过 completion notification 返回报告。当前官方文档称从主对话启动的 subagent 默认后台，SDK 可以根据依赖等待。[C1][C2] | 这是调研日滚动文档行为，不应引用旧教程把默认方式写死。 |
| 同一执行能否转后台 | 等待 subagent 时可按 Ctrl+B 或点击 Run in background，使正在运行的 subagent 转后台。[C1] | 文档支持「不必另起一个同任务 subagent」的产品语义；**没有公开内部协程／进程迁移协议**，不能据此设计 Ursa 的执行栈迁移。 |
| 两种方式是否完全相同 | 同属 subagent，前后台工具集合可能不同；后台保留较小的 built-in tool 集合，fork 及 resumed foreground subagent 有例外。[C1] | 不能简化成两者除 UI 外绝无差异。Ursa 是否需要不同工具权限，应按自身需求决定。 |
| 后台权限 | 当前文档说后台 subagent 的权限提示出现在主会话，注明哪个 agent 请求；Esc 拒绝该工具调用，不停止整个 subagent。[C1] | 不应照搬旧版本「后台一律不能请求权限」的说法；也不代表语音助手应该随时插话询问。 |
| 结果对主 agent 可见性 | 父 agent 通常只接收最终报告，后台报告被标为自动事件；SDK 宿主另外可以观察子消息与任务事件。[C1][C2][C3] | 「主 agent 不看每步」与「宿主不可观察」是两件事。 |

当前交互端 fork mode 默认开启，影响能否要求 Claude 等待；SDK／`claude -p` 的规则又有差别。[C1][C2] **[INFERENCE]** 可借鉴的是执行身份与等待策略分离，而非复制整套 fork、工具过滤和终端快捷键制度。

## 3. Claude Agent SDK：任务事件、结果读取与停止

### 3.1 有结构的生命周期，不等于每次工具调用都有 Job

Python 官方参考把后台 task 定义为主轮次之外被跟踪的工作，举例后台 Bash、Monitor、subagent、remote agent，并提供：[C3]

| 消息 | 官方字段／语义 | Ursa 可借鉴处 [INFERENCE] |
| --- | --- | --- |
| `TaskStartedMessage` | `task_id`、`description`、`session_id`、`uuid`，可有 `tool_use_id` 与 `task_type`；后者区分 `local_bash`／`local_agent`／`remote_agent`。[C3] | 使用稳定任务 ID 关联启动与后续事件，而非依赖自然语言识别任务。 |
| `TaskProgressMessage` | 周期性状态；含 `description`、累计 `total_tokens`／`tool_uses`／`duration_ms`，可有 `last_tool_name`。[C3] | 宿主掌握运行事实，但这些字段不是「真实新发现」，不能直接逐条播报。 |
| `TaskNotificationMessage` | 终态 `completed`／`failed`／`stopped`，`summary`、`output_file`、关联 ID，可有最终 usage。[C3] | 终态及最终结果应明确，长正文可与通知摘要分开保存。 |

SDK 的任务事件是宿主可观察的数据；子报告抵达父模型又是另一层交付。官方还记录多个后台完成通知可能由 Claude 在一轮中统一回答，`ResultMessage.origin.kind` 为 `task-notification`；其中前面的结果消息可为空，最后一条携带合并答复。[C3] 这支持「通知抵达」与「对用户回答」分开，但**没有证明其采用 Ursa 所需的每任务最新进展覆盖、空闲播报或 played 确认机制**。

### 3.2 输出读取存在明确版本变化

- 调研日官方工具参考明确：**`TaskOutput` 已在 Claude Code v2.1.277 移除**；以前它读取后台输出，当前 Claude 用 `Read` 读取任务输出文件。不能继续把 `TaskOutput` 当作当前稳定 API。[C3][C4]
- `TaskNotificationMessage` 提供 `summary` 与 `output_file`；这是通知和完整输出分开的直接证据。[C3]
- Python `receive_response()` 遇到首个 `ResultMessage` 就结束；`receive_messages()` 是读取所有消息的接口。持续宿主不能把「当前轮答完」当作「所有后台事件都结束」。[C3]

### 3.3 精确停止与用户取消的优先级

- 模型工具 `TaskStop` 按 `task_id` 停止后台任务；SDK 宿主 `ClaudeSDKClient.stop_task(task_id)` 停止指定后台任务，随后消息流出现状态为 `stopped` 的通知。[C3][C4]
- **一个容易遗漏的差别：** 当前文档允许 Claude 对自己用 `TaskStop` 停下的 subagent 发消息，使其在退出后恢复；但用户在 `/tasks` 取消，或 SDK 调用 `stop_task` 停止的 subagent，不允许 Claude 通过消息自动恢复，消息会被拒绝并告知已取消。用户可以自行恢复。[C1]
- SDK `interrupt()` 的公开语义是发出中断信号；已经生成的消息仍留在缓冲区，必须继续读取。它与指定任务的 `stop_task` 是不同接口。[C3]

**[INFERENCE]** Ursa 应定义「用户显式取消是权威终止」，阻止主 agent 因迟到报告、闲聊或普通消息又启动同一工作。不要照搬模型停止后自动恢复的可达性，也不要把停止 TTS 实现成 SDK 执行中断。上述材料不提供语音 barge-in 的语义证明。

## 4. 主 agent 控制与递归：不是固定的一层 supervisor

Claude Code 当前文档明确允许 subagent 再生成 subagent，默认最大为主对话以下三层；可以把 `CLAUDE_CODE_MAX_SUBAGENT_SPAWN_DEPTH` 设为 `1` 禁止嵌套，也可通过工具白名单不授予 `Agent`。默认并发上限另有控制，属于独立维度。[C1][C2]

嵌套结果路由也有差异：交互终端中，父 subagent 等待其子任务，再向主对话交一份报告；SDK／`-p` 在 fork mode 关闭时，嵌套后台任务可比启动它的父 subagent 活得更久，随后直接向主对话报告。[C1] 因而不能把 Claude Code 说成「始终只有主 agent 可以创建／停止所有工作」，也不能宣称「社区保证任意递归都自动收束」。

OpenAI 官方同时给出两种组合：**agents as tools** 由 manager 保持对话控制、调用有边界的 specialist；**handoff** 则把当前轮的 active agent 切换给 specialist，由它继续回应用户。specialist 又可调用其他 agents as tools。[O1] **[INFERENCE]** Ursa 的需求更接近 manager 持续负责面向用户的对话；不需要为了后台工作顺便引入对话所有权转移或可递归的任务树。

## 5. 开源对照：OpenAI Agents Python SDK

选择此 SDK 是因为官方开源仓库与文档完整覆盖普通执行、组合、流事件、取消和保存状态；这是一个框架对照，不是声称它与 Claude Code 是相同产品。[O8]

| 维度 | 已证实的行为 | 与 Claude Code 的明显差别 |
| --- | --- | --- |
| run 与消费端解耦 | `Runner.run()` 可异步等待结果；`run_streamed()` 返回流结果对象，消费 `stream_events()`。官方明确后台 run 与事件 consumer 生命周期分开：consumer 在处理事件时退出，run 仍可能继续发模型／工具请求。[O2][O3] | SDK 暴露异步执行原语；文档没有在普通 Runner 上定义 Claude Code 那样的 foreground/background 任务面板及任务完成注入协议。 |
| manager 调子 agent | `Agent.as_tool()` 包装嵌套 run，返回其结果；默认不自动继承父 run 的 conversation state。`on_stream` 可观察子事件，但会 drain 子 stream 后才返回最终输出。[O4] | **这不是 fire-and-forget**：父 run 等工具结果。要同时让用户继续对话，应用需要另行组织独立执行与结果回送。 |
| 进度与结果 | 有 raw response events、run item events、agent updated events；语义事件包括 `tool_called`、`tool_output`、`message_output_created` 等。最终输出在 run 完整处理完成后可读。[O3][O5] | 是可供应用展示／转述的执行数据，不是内置「重要发现才通知」策略。 |
| 停止 | `RunResultStreaming.cancel()` 默认立即请求停止，也有 `mode="after_turn"`；请求后需继续消费流完成清理。文档明确取消不能撤销已经发生的工具效果，也不保证工具所有异步 finalizer 都已完成。[O3][O5] | 有取消句柄与收尾协议；普通 Runner 文档没有提供跨 run 的全局 `task_id → stop` 管理器。Ursa 若需要持久任务 ID，需自己管理。 |
| foreground/background 迁移 | 普通 Runner 官方接口是 run／run_sync／run_streamed，没有 Claude Code 的 Ctrl+B 产品动作。[O2] | **[INFERENCE]** 同一个 run 可以被应用等待或由独立执行方持有；这不是 SDK 官方定义的「五秒迁移」机制。 |
| 历史与续接 | `Session` 保存跨 run 对话历史，`RunState` 可序列化暂停执行，再由应用重新加载、明确调用 Runner 恢复。[O6][O7] | 没有把「用 SQLiteSession」等同于「任意运行中协程自动恢复」。 |

## 6. 持久化与重启保证：记录、恢复、继续执行分层

**Claude Code 已证实：** subagent transcripts 独立存储，不受主对话 compaction 影响；重启后恢复同一 session，可再 resume subagent；默认按 30 天保留策略清理。[C1][C2] 这是有记录可继续工作的保证，不能扩大成断电后不中断执行。官方 `-p` 说明 SIGTERM 会停止 Bash 进程树、留下未完成轮次；恢复 session 后默认由下一个 prompt 驱动，另有配置允许恢复被打断轮次。[C5]

**Claude Code 进程退出也不是「后台无限存活」：** `-p` 在首轮结果后可以继续等待后台 subagents 等工作，但有默认连续空闲等待上限等退出规则；MCP 的远端任务和自动转后台的普通调用又有不同退出语义。[C5] 这不能直接承诺给 Ursa 独立 worker 的寿命。

**OpenAI 已证实：** Session 管历史；`RunState` 可保存暂停点并跨进程读取。官方特别指出：工具外部动作已完成、但新 state 未保存时，重放旧的批准快照可能重复执行；保存状态不提供 exactly-once。[O6][O7] 普通 Runner 的官方指南把跨长等待／故障／进程重启的 durable orchestration 另外交给 Dapr、Temporal、Restate、DBOS 等集成。[O2] 这说明持久执行需要额外机制，不能从 `async` 或 Session 自动推得。

**证据未覆盖：** 两者上述材料均未承诺用户听到语音的确认、进展播报覆盖规则、Ursa 的任务单槽与三项队列，也未证明其结果通知具备跨崩溃 exactly-once delivery。这里不能断言项目所有模块都没有这些能力，只能说不能用本次来源为 Ursa 作此保证。

## 7. 给 Ursa 的选择建议

以下全为 **[INFERENCE] 设计建议**，依据用户已表达的语音体验及原始 Job 约束；不是将其他项目功能自动升级为需求。

1. **保留一个对话负责人，把明确的长工作交给独立执行方。** 当前轮内的短查询／短工具链直接完成；长工作先用一句话说明行动再进入 Job。可借鉴 subagent 的上下文隔离、ID 和结果回送；不必复制每个工具调用都是 Job。采用显式长任务边界会少一些自动识别灵活性，换来可解释的执行寿命。
2. **等待／说话与执行身份分开。** 如果宿主正在等一个已经创建的 Job，停止等待或开始闲聊不应重新启动它。若保留「等几秒再告诉用户后台继续」体验，它应只是对已独立运行工作的等待期限；**不建议先在前台普通调用栈跑任意工具，再于五秒处迁移半截 agent loop**。Claude 的 Ctrl+B 证明其产品支持切换等待方式，不能证明 Ursa 需要实现同样内部机制。
3. **主 agent 只收到需要决策的摘要。** 运行事件负责准确状态，worker 提供真实发现／最终产物，主 agent 决定怎么说。token 数、工具名、心跳只是可观察性，不应成为语音进展。每任务未播的进展只留最新，终态替代进展；这是 Ursa 的产品政策，而非两 SDK 现成功能。
4. **插话只中止播音，显式取消才终止 Job。** 分别维护播放状态与任务状态；取消通过任务 ID 指向执行控制，迟到结果不能触发继续执行。闲聊照常进行。已发生的外部动作不因取消自动回滚；结果未知时如实记录，不能将「本地 stopped」解释为外部动作从未发生。
5. **先维持非递归的 worker。** Ursa 后台任务若只需调用工具，worker 不再生成 Job；主对话保有任务创建／修改／取消入口。Claude 的递归是编码产品的可选能力，OpenAI 的 handoff 是对话路由能力，都不是本需求的前提。
6. **继续沿用原稿的一个执行槽，与定时任务共享；队列上限三项。** 社区的并发子 agent 不足以推翻此产品约束。不建议再建立额外「前台工作并发池」绕过单槽；这样会牺牲部分吞吐，保留设备行为与资源竞争的可预测性。是否放宽由实际需求决定。
7. **持久化任务账本与交付状态，重启默认不续跑。** 对已开始而未确认终态的工作记录中断／结果待确认，保留查询与明确重新发起的依据；不能从 transcript／Session 恢复能力推导自动 replay。该选择牺牲自动接续，却避免在没有外部幂等／核对机制时重复副作用。
8. **played 只由播放事实推进。** worker 完成、父模型已读、TTS 已生成、音频已入队，都不等于用户已听到。将未播最终结果持久保存、在空闲时呈现，并用播放确认更新记忆；本次社区资料不能替代 Ursa 自己定义这条交付链路。

## 8. 官方一手来源

每条外部行为的引用均指向拥有该行为的官方文档；本次没有采用博客、论坛或其他项目用户报告作保证。

- [C1：Claude Code — Create custom subagents](https://code.claude.com/docs/en/sub-agents)，重点为 foreground/background、工具过滤、嵌套、resume 与 transcript persistence。
- [C2：Claude Agent SDK — Subagents](https://code.claude.com/docs/en/agent-sdk/subagents)，重点为默认后台／等待、上下文继承、AgentDefinition、结果与嵌套限制。
- [C3：Claude Agent SDK — Python reference](https://code.claude.com/docs/en/agent-sdk/python)，重点为 `ClaudeSDKClient`、`ResultMessage`、`TaskStartedMessage`／`TaskProgressMessage`／`TaskNotificationMessage`、`TaskOutput`、`TaskStop`。
- [C4：Claude Code — Tools reference](https://code.claude.com/docs/en/tools-reference)，重点为 Agent、TaskOutput 移除、TaskStop 与 background commands。
- [C5：Claude Code — Run programmatically](https://code.claude.com/docs/en/headless)，重点为 Background tasks at exit、SIGTERM 与 resume 行为。
- [O1：OpenAI Agents Python SDK — Agent orchestration](https://openai.github.io/openai-agents-python/multi_agent/)，manager／agents as tools／handoffs 与代码并发。
- [O2：OpenAI Agents Python SDK — Running agents](https://openai.github.io/openai-agents-python/running_agents/)，Runner loop、异步／同步／streamed 与 Durable execution integrations。
- [O3：OpenAI Agents Python SDK — Streaming](https://openai.github.io/openai-agents-python/streaming/)，语义事件、consumer 独立寿命、cancel 与清理边界。
- [O4：OpenAI Agents Python SDK — Tools](https://openai.github.io/openai-agents-python/tools/#agents-as-tools)，nested run state 与 Streaming nested agent runs。
- [O5：OpenAI Agents Python SDK — Results](https://openai.github.io/openai-agents-python/results/)，final_output、RunState 与 streaming completion。
- [O6：OpenAI Agents Python SDK — Sessions](https://openai.github.io/openai-agents-python/sessions/)，对话历史的保存／加载与 storage backend。
- [O7：OpenAI Agents Python SDK — Human-in-the-loop](https://openai.github.io/openai-agents-python/human_in_the_loop/)，RunState serialization、跨进程恢复与 Recovering after a crash。
- [O8：OpenAI 官方开源仓库 README](https://github.com/openai/openai-agents-python/blob/main/README.md)，项目定位与官方文档入口。
