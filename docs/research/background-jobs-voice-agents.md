# 语音 agent 的后台工具：LiveKit 与 OpenAI Realtime

研究与访问日期：**2026-11-02**。这是外部机制调研与 Ursa 设计建议，不是实施决定；没有修改应用代码、创建分支或提交 PR，也没有运行外部项目或本地 build/lint/tests。采用 `research` 的一手来源要求；本文区分**已证实事实**与 **[INFERENCE] 设计判断**。

## 1. 结论与版本边界

最值得借鉴的是：**把发声生命周期和工作生命周期分开；一次工具调用可以先等待、再释放对话，原执行继续；进展和最终结果另在空闲时进入对话。** 这并不要求所有工具先进入持久 Job，也不等于 SDK 已提供 Ursa 所需的持久队列、played 记忆与离线结果交付。[L1][P1][P2][P4]

本次来源是官方滚动文档与当次官方仓库快照，不能据此保证已发布 SDK 的行为完全一致：

- Python 仓库 `livekit/agents` 的 tree API 返回 SHA `fc4e01aa8a11073eb5bc4b603b52e843c3e5fa1b`，下文 Python 源码链接固定到该提交。[V1]
- Node.js 仓库 `livekit/agents-js` 的 tree API 返回 SHA `95edcd7dc75efaaf3ec6d7ac59894e0db9cf5da1`，下文 Node.js 源码链接固定到该提交。[V2]
- 文档与源码有差异：async 文档称重复仅按工具名识别；当前 Python 源码另提供 `duplicate_scope="name_and_args"`，默认仍是 `name`。本文不把 Python 新选项推定为 Node.js 或发布包能力。[L1][P5]

## 2. 同一次调用能否由阻塞变非阻塞？

**可以，转换点是第一次 `ctx.update()`。** 官方示例仍定义普通 function tool，执行函数先开始，第一次 `await ctx.update(message)` 将一个进展作为合成工具输出交给模型，原执行函数继续等待外部工作。Python executor 创建独立 `asyncio.Task`，前台等待 `first_update_fut`；它由第一次 update 或工具直接返回二者之一完成。没有 update 的短工具直接返回最终结果，维持当前轮的普通工具流程。[L1][P1][P2]

因此这是**同一次工作继续执行**，不是取消后重跑，也不是在阈值处自动迁移到另一执行器。文档把“超过几秒”作为使用建议；已读的 `execute()` / `update()` 路径没有通用“五秒到点自动迁移”机制。`with_filler(delay=5)` 的五秒是连续空闲后填充发声的门槛，不是工作迁移门槛。[L1][P1][P2]

**[INFERENCE] 对 Ursa 的意义：** “先做；快速完成就当前轮交付；确认长执行时释放对话，继续同一执行”具有社区实现依据。但若 Ursa 选择固定五秒判定，仍需自己定义一次性转交、完成与阈值同时发生的裁决及迟到结果归属；不能声称 LiveKit 已替 Ursa 证明这些产品规则。已知长工作直接进入独立执行，比把所有工具都变成带自动迁移的 Job 更简单。[L1][P1][P2]

## 3. 用户插话会不会取消工作？

### 3.1 后台工具与普通阻塞工具须分别看

**已进入非阻塞状态的 async 工具，默认继续工作。** 官方 async 文档明确“regardless of what the user does”；Python 的执行 task 与 speech 分离，Node.js executor 在第一次 update 标记 non-blocking 后移除来自 speech 的 abort 转发监听。因此不能把 Node 文档中的“给工具传 abortSignal”概括为“用户每次插话都取消后台任务”。显式 cancel、drain 和 session close 仍可能中止它。[L1][P2][N1]

**普通阻塞工具有 SDK 差异。** Function tools 文档说明 Python 默认让工作继续，若要随插话停掉，需自己用 `speech_handle.wait_if_not_interrupted()` 检查并取消子任务；Node.js 在主语音执行路径把插话传到 `abortSignal`，底层工作是否真正停止，取决于它是否遵守 signal。其他执行路径的 signal 不应推定有同样触发行为。工具在插话前已经完成时，call 与 result 留在历史中，单纯记入结果不另触发发声。[L2]

Python 当前源码还有防止丢结果的兜底：插话后的工具等待超时时，`_release_running_tools()` 对尚未 update 的运行工具补一次 update，将其交给 executor，完成后走 deferred reply。它是中断等待的兜底，不是 Ursa 应依赖的标准长任务启动协议。[P4][P6]

### 3.2 取消须显式、安全，并有实际执行边界

LiveKit 让工具以 `ToolFlag.CANCELLABLE` 选择加入模型可取消集合，并暴露查询运行任务、按 `call_id` 取消的伴随工具。Python 取消执行 task、向内部抛 `CancelledError`；Node.js 发 abort 信号。`disallow_interruptions()` / `disallowInterruptions()` 会让该取消入口返回 ToolError。Python 默认取消提示模板要求用户显式请求才取消；这只是模型提示，不是应用层意图校验。[L1][P2][N1]

Node.js 源码尤其说明：取消会 abort 并解绑等待，但忽略 signal 的原始 promise 仍可能继续执行，源码对此设置超时日志。**“框架已取消”不能保证外部 API 未提交，也不能回滚订单或写入。** Python task cancellation 同样不是外部事务回滚保证；后半句是基于取消机制的 [INFERENCE]，不是文档提供的事务承诺。[N1][P2]

**[INFERENCE] 对 Ursa 的建议：** 插话只停止当前发声／应答交付，工作继续；闲聊不改变工作。取消与修改需求走显式任务控制，按稳定 job_id 定位。不要用新一轮对话自动 replace 老任务；有副作用的执行在不可撤销阶段应如实报告不能取消，不能把“已发取消请求”说成“事情一定没发生”。[L1][P2][N1]

## 4. 进展与最终结果怎样回到对话？

`ctx.update()` 是**给模型的事实通道**：添加聊天上下文，模型据此组织自然语言。第一次 update 释放当前工具等待；后续 update 与最终 return 合成新的 tool call/output 对，带 update 序号或 `_final` 后缀。Python 还将这些内容插入 agent chat context 与 session history，然后等待 session/activity idle 再 `generate_reply()`。因此工作结果可在原用户轮之后被处理，用户不必一直等待同一个应答。[L1][P1][P2]

`with_filler()` / `filler()` 是**直接发声通道**：通过 `session.say()` 绕过模型，按连续空闲时间触发；它不会让模型获得新的工作事实。填充话适合“稍等”，不能代替真正进展。Ursa 用户希望仅在有真实新发现时报告，所以不必照搬周期 filler。[L1][P1]

**LiveKit 的 coalescing 不是“每任务只保留最新进展”。** Python executor 将待播更新追加到列表，空闲时合并成一次模型应答；所有内容仍已进入上下文。最终结果也追加进列表，并未看到删除同任务旧进展的逻辑。避免重复发声主要靠“可能已经提过，若都说过则返回空”的提示词。它不保证用户听到了，也不保证最终结果替换未播进展。[P2]

源码的 deferred reply 有 scheduled/completed/interrupted/skipped 事件，但 completed 的判定是 SpeechHandle 未标记 interrupted 且有 chat items；不是 Ursa 客户端逐应答片段的 played ACK。源码还明确留有 interrupted reply 是否重调度的未决注释。**不可把 SDK 已排队／已生成／reply completed 等同于 Ursa 的已确认播完。**[P2][P1]

`ctx.foreground()` 提供中途交互：先排空该工具已排的 reply，再等空闲、持有发声调度权，执行问用户信息或 AgentTask 的步骤。它说明后台工作偶尔能借用前台，但并不证明 Ursa 首版必须支持嵌套问答与 foreground 抢占。[L1][P1]

## 5. 重复调用、生命周期与上下文限制

| 范围 | 已证实机制 | Ursa 不应误推的保证 |
| --- | --- | --- |
| 重复调用 | 默认 `allow`；可 reject/replace/confirm。文档默认按工具名；Python 当前源码另有按验证后参数比较的选项。[L1][P5] | 不是按用户意图去重；同名不同工作可能被挡住；运行结束后也不是永久幂等。Python 注释明确 exactly-once 应在工具内部实现。[P5] |
| replace | 取消已运行调用再开新调用，要求运行者可取消。[L1][P2] | 不能把每次聊天、更正语句或模型重复调用都当成用户同意取消。[P2] |
| agent 切换 | 普通 agent 工具所属 activity 结束时会 drain；Python 取消可取消者并等其余完成。`AsyncToolset` 放到 AgentSession 才将工作与待交付结果保持到切换后的活跃 agent。[L1][P2][P3] | 跨 agent 切换不等于跨 session、断线或进程重启持久化。 |
| 会话关闭 | executor `aclose()` 取消运行任务、清待回复；reply 等待时发现 session/activity 已关也可能丢弃。[P2][P3][N1] | 不是离线信箱，也没有在这些路径中实现持久 Job 表或重启恢复。 |
| 模型可见内容 | 进展、最终结果与“仍在运行”的临时占位进入模型输入；占位从 live running set 重建，不作为业务持久记录。[P1][P2][P4] | 模型上下文不是权威任务状态；长对话、handoff 后的上下文选择仍须另管。 |

**[INFERENCE] 最小借鉴：** 把“模型不要重复执行”的指令与服务端 job_id 状态检查配合；不要把 `on_duplicate="confirm"` 的模型布尔参数当人类授权证明，也不必为 Ursa 引入所有重复模式。既定单执行槽与队列容量是 Ursa 自己的资源政策，不应照搬 LiveKit 默认并发。[L1][P2][P5]

## 6. OpenAI Realtime 补充：取消应答不是取消业务工作

Realtime function calling 的标准流程是：模型产出函数名、参数、`call_id`；应用执行代码；应用以相同 `call_id` 写入 `function_call_output`；需要模型发声时再 `response.create`。函数执行和结果交付由应用掌握。[O1][O3]

`response.cancel` 的契约是取消**正在生成的 response**，回传 cancelled 的 `response.done`；VAD 的 `interrupt_response` 同样针对默认 conversation 的 response。文档未赋予它终止应用代码、撤销 HTTP 写入、清空 Ursa Job 的语义。**[INFERENCE]** Ursa 应让 response cancellation 只沿发声／应答路径传播，工作取消走独立的显式入口。[O2][O1]

WebSocket 应用需自己停播放、丢未播音频、按实际已播毫秒发送 `conversation.item.truncate`；WebRTC/SIP 由服务端管理音频缓冲并自动截断。官方指出模型不能精确对齐音频与文本，truncate 不提供精确的已播文本片段。这不能替代 Ursa 自己的片段 played 协议与持久记忆。[O1][O2]

协议允许并行 out-of-band responses，但**同一时刻只有一个 response 可写默认 conversation**；`conversation: "none"` 可使用自定义 input 独立计算。它提供隔离模型计算的手段，不提供后台业务任务的持久调度。[O2]

模型上下文也有上限：Realtime `truncation` 默认 auto，超输入 token 限制时从旧消息开始移出；关闭截断则超限报错。不能靠完整 conversation 永久记住 job_id、任务原始指令、已播进展或最终结果；这些应由应用保存并按需注入。具体窗口随模型变化，不把文档的 32k 举例当所有模型固定值。[O2]

## 7. 对 Ursa 的最小可行建议

以下都是 **[INFERENCE] 设计建议**，依据用户既有意图与上述机制；不是把其他项目的行为新增为 Ursa 需求。

1. **保留直接工具与后台 Job 两种工作路径。** 短查询在当前轮直接交付；已知长工作先简短说明行动、交给独立执行，再释放对话。不把所有工具持久任务化，不引入多个前台执行槽。一次工具执行中途释放前台在技术上可行，但先不把统一五秒自动迁移设为必要架构。[L1][P1][P2]
2. **沿用原稿的一个执行槽、待执行队列 3 条，和定时任务共享。** 后台执行器的所有权归服务端，不归某一 response 或连接；对话可继续闲聊。这是 Ursa 自己的容量与公平性选择，LiveKit 没有证明“1/3”最优，也没有要求增加并发。[P2][P3]
3. **只保留每任务最新一条未播实质进展；完成结果原位取代它。** 等用户与 agent 都空闲才请求播报；发声被打断时工作不受影响。任务事实先保存，播报只是可中断的消费；片段确认为 played 才进入 Ursa 的记忆。不要照搬 LiveKit 追加全部 update 再交给模型去重的策略。[P1][P2][O1]
4. **取消、替换与重复开始都必须有显式意图和确定目标。** 服务端以 job_id 管状态；模型传达意图，运行时检查状态及可取消边界。默认不开 replace，不因用户新一轮讲话取消正在执行的工作。对已经发生的外部副作用如实报告。[L1][P2][N1]
5. **持久化留在 Ursa 自己的边界内。** 保存任务原始指令、状态、结果、最新未播进展及结果交付状态；服务端重启不续跑，遗留运行项结束为“中断”，不要因为恢复了记录就重放有副作用的执行。断开连接本身不代表工作取消；没有可播放连接时保留待交付结果，重连空闲后按本地 played 事实决定播报。这些是对既有 Ursa 边界的建议，LiveKit 示例不提供这些保证。[P2][P3][O1][O2]

可以撤回讨论中额外引入的“所有工具都进入 Job”“前台工具另有并发池”“统一五秒自动迁移”三项，把首版集中在用户能感知的契约：短事当轮交付，长事独立继续，插话停发声，明确取消才停工作，结果不会因聊天／断线而丢失。代价是未知时长的普通工具若没有明确释放点，仍可能占住当前轮；需要时只给那类工具增加同次执行的释放机制，而不是先造全局迁移框架。[L1][P1][P2]

## 8. 社区机制没有替 Ursa 解决的边界

- **持久化与重启：** 已读 LiveKit executor 用进程内 task / map / list，关闭清理；没有查到本机制承诺任务持久化或崩溃后恢复。会话报告／日志即使可留存，也不等于执行状态或可恢复 continuation。[P2][P3][N1]
- **played 与恰好一次播报：** 上下文插入、LLM 判断已说过、SpeechHandle reply 完成都不能代替客户端片段播完确认。最终结果说到一半时如何保留已听内容、避免遗漏或重复，须由 Ursa 协议确定。[P2][O1]
- **离线：** 跨 handoff 的 AsyncToolset 仍在 session 生命周期内；没有实现“断线后持久保留、重连再交付”的信箱契约。断线与 session close 也不能混为同一事件。[L1][P3][P2]
- **外部副作用与取消：** abort/cancel 不是事务回滚。任务是否真的停下、外部写入是否已经提交，需要具体工具提供证据。[N1][P2]
- **上下文与隐私边界：** SDK 将 update 放进 chat context，不限制业务结果本身的长度与长期留存；模型窗口截断也不删除 Ursa 的持久记录。任务结果、已播记忆和临时模型输入须各守本地定义。[P1][P2][O2]

## 来源

以下各 URL 均于 **2026-11-02** 访问，全部是官方文档或官方源码；没有使用第三方教程或把文档示例当持久化证明。

- [L1] LiveKit Async tools（update、filler、foreground、取消、重复与 handoff）：https://docs.livekit.io/agents/logic/tools/async/
- [L2] LiveKit Function tools，RunContext 与 Interruptions：https://docs.livekit.io/agents/logic/tools/definition/
- [V1] Python 官方仓库 tree 与提交 SHA：https://api.github.com/repos/livekit/agents/git/trees/main?recursive=1
- [V2] Node.js 官方仓库 tree 与提交 SHA：https://api.github.com/repos/livekit/agents-js/git/trees/main?recursive=1
- [P1] Python `RunContext`（`update`、`with_filler`、`foreground`）：https://github.com/livekit/agents/blob/fc4e01aa8a11073eb5bc4b603b52e843c3e5fa1b/livekit-agents/livekit/agents/voice/events.py
- [P2] Python `_ToolExecutor`（first-update future、最终结果、pending list、idle reply、取消与关闭）：https://github.com/livekit/agents/blob/fc4e01aa8a11073eb5bc4b603b52e843c3e5fa1b/livekit-agents/livekit/agents/voice/tool_executor.py
- [P3] Python `AsyncToolset`（session scope 与 drain/close）：https://github.com/livekit/agents/blob/fc4e01aa8a11073eb5bc4b603b52e843c3e5fa1b/livekit-agents/livekit/agents/llm/async_toolset.py
- [P4] Python generation（运行占位、`_release_running_tools`）：https://github.com/livekit/agents/blob/fc4e01aa8a11073eb5bc4b603b52e843c3e5fa1b/livekit-agents/livekit/agents/voice/generation.py
- [P5] Python 工具定义（`DuplicateScope` 与 exactly-once 边界注释）：https://github.com/livekit/agents/blob/fc4e01aa8a11073eb5bc4b603b52e843c3e5fa1b/livekit-agents/livekit/agents/llm/tool_context.py
- [P6] Python activity（插话等待超时调用 release 的实际路径）：https://github.com/livekit/agents/blob/fc4e01aa8a11073eb5bc4b603b52e843c3e5fa1b/livekit-agents/livekit/agents/voice/agent_activity.py
- [N1] Node.js `ToolExecutor`（首次 update 后解除 speech abort、合作式取消、pending reply）：https://github.com/livekit/agents-js/blob/95edcd7dc75efaaf3ec6d7ac59894e0db9cf5da1/agents/src/voice/tool_executor.ts
- [O1] OpenAI Realtime conversations（function calling、interruptions、truncate）：https://developers.openai.com/api/docs/guides/realtime-conversations
- [O2] OpenAI Realtime client events（`response.cancel`、单默认 conversation writer、truncation）：https://developers.openai.com/api/reference/resources/realtime/client-events
- [O3] OpenAI Realtime tools（应用负责 function 执行）：https://developers.openai.com/api/docs/guides/realtime-mcp

未做运行时、中文语音或设备 played 验证；源码快照与发布包可能不同。本文支持机制选择与边界审查，不构成依赖迁移或上线验收证据。
