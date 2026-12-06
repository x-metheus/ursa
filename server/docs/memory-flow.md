# Voice Server 记忆流程

本页记录 Ursa 在 #48–#50 后的请求组装基线、发言权控制切换后的历史写入决策，并对照 Mastra `@mastra/memory` **1.41.3**（`05cad114ab838c3248e21dd8673203c636611cb1`）。Ursa 的“会话轮次”在本页指从一条请求到下一条请求之前的历史消息组，按 Rig 的 `EntryRef::is_request()` 分组。一个会话轮次可包含多条消息和多个模型步骤。[Ursa 分组代码](../src/agent/observations.rs) · [Voice server glossary](../../docs/glossary/voice-server/GLOSSARY.md) · [Mastra 版本与来源](mastra-observational-memory-research.md)

## Ursa 的数据从哪里来

| 对象 | 保存的内容 | 前台模型怎么读 |
| --- | --- | --- |
| Message History | 每个 Conversation 的原始用户消息、已记录的助手回复和工具交换，存于 Rig 日志。 | `.history(context)` 读取当前 Conversation 中被选中的原文。 |
| Observational Memory | 每个 Conversation 的 observations 和反思。每条记录附原始消息引用和来源摘要校验值。 | 已保存、来源校验通过且本轮入选的观察文本进入 system preamble。 |
| Working Memory | 当前用户的称呼、长期兴趣和资料备注，跨 Conversation 使用。 | 每轮独立加入 preamble，作为当前用户资料的来源。 |
| Recall | 对存活原文建立的内存向量索引，命中后用消息 ID 取回原文。 | Agent 调用 `recall` 才将命中作为工具结果带入后续模型步骤。 |

[Conversation 存储](../src/agent/conversations.rs) · [Observations](../src/agent/observations.rs#L114) · [Working Memory](../src/agent/working_memory.rs#L62) · [Recall](../src/agent/recall.rs#L45)

## #48–#50 请求组装基线

1. **先保存本轮输入。** `run_turn` 通过 `TurnContext` 在阻塞任务中取得 Conversation 的写入所有权和可见性保护，记下写入前的 `previous_len`，保存本轮用户输入。保存失败时，本轮止于模型调用之前。该轮用户输入由 `.prompt(input)` 提供，`.history(context)` 只从前 `previous_len` 条历史记录选取消息。历史本身来自受容量上限约束的内存版本缓存：只有（存储根，Conversation）命中且 Rig 日志版本戳未变时复用已解析的 `Conversation`，因此连续轮次不再重复读盘解析，其他 Agent 实例或进程的写入仍会使缓存失效。设备按下按键时无锁、无写入地读取 Message History、Observational Memory 和 Working Memory 作为候选快照，提交后在该保护下重新校验版本，不再匹配的快照会被丢弃。[保存输入](../src/agent/turn_context.rs) · [历史版本校验](../src/agent/turn_cache.rs) · [Rig 调用](../src/agent/mod.rs)
2. **组装第一步模型请求。** OM 按持久列表顺序选择已保存且来源有效的 observations。遇到来源重叠时优先保留靠前且符合工具配对约束的摘要。每个未被最终入选摘要覆盖的消息按历史顺序保留原文。若选择拆开了工具调用和结果，两条消息均保留原文，重新选择摘要直到配对完整。Message History 按调用位置配对，同一规则用于删除与 Recall 写回过滤。读取发现无归属的工具结果时会结束请求。入选摘要和 Working Memory、Persona、播放确认及适用的后台结果进入 preamble。后台结果相关性判断从同一快照读取此前最多四段用户文本，按从新到旧排列。[配对与校验](../src/agent/message_history.rs) · [筛选条件](../src/agent/observations.rs)
3. **保持可缓存的前缀。** preamble 固定按「静态系统指令与工具说明 → Persona/Working Memory/Observational Memory → 本轮后台事实与播放确认」排列，易变内容只出现在末尾。同一 Conversation 在慢变内容未变时，模型请求因此逐字节共享同一前缀。OM 与用户级 Working Memory 各自持有独立内容版本，后台异步写入 Observation 或自动更新 Working Memory（不改 `explicit_revision`）都会分别使其缓存条目失效，并按轮统计存储读次数、来源哈希次数与逐出次数。[OM 版本校验](../src/agent/turn_cache.rs) · [Working Memory 版本](../src/agent/turn_cache.rs) · [计数与阶段耗时](../src/agent/turn_cache.rs)
4. **在同一轮继续运行工具。** Rig 把本轮的调用和结果交给下一模型步骤。若调用 Recall，工具在数据目录下各可见 Conversation 中搜索，排除当前用户输入的 `SourceRef`，最多返回五个来源的摘录。现在 Recall 没有用请求已经携带的原文或摘要覆盖范围过滤结果，因此按需回查也能带回本轮上下文已有的来源。[Recall 检索](../src/agent/recall.rs#L51) · [工具输出](../src/agent/recall.rs#L216)
5. **写回本轮产生的记录。** 正常完成写回 Rig transcript 中的新助手消息及工具交换，跳过第 1 步已保存的输入。打断或模型失败时，写回已收集的部分文本和工具事实。Recall 调用及其结果在写回前移除，助手据此生成的回复文本照常保存。生成与播放确认分别处理。[写回](../src/agent/conversations.rs) · [Recall 写回过滤](../src/agent/message_history.rs) · [播放流程](issue-37-cutover.md#按键语音与打断)
6. **后台更新观察。** 前台轮次返回成功后按 Conversation 提交维护请求。Observer 从最近四轮以外的待观察轮次取材，至少四轮或约 6,000 估算 token 时触发，每批至多四轮。记录达到四条时尝试反思最旧三条。下次前台请求只使用已经保存且与当前历史一致的结果，后台工作未完成或失败时仍可读取未覆盖的原文。删除改变历史谱系后，旧快照生成的结果会被丢弃。Working Memory 的自动维护走自己的队列。[调度](../src/agent/mod.rs) · [后台保存检查](../src/agent/observations.rs#L84) · [触发条件](../src/agent/observations.rs#L182) · [删除重建](../src/agent/conversations/deletion.rs#L87)

## 发言权控制切换后的历史写入

已采纳的目标架构将设备模式的助手文本提交推迟至播报结算。完整播放确认提交全文；Barge-in 根据硬件游标提交已播前缀；零样本或无游标的未确认段省略文本。已发生的工具交换先后顺序和配对继续保留。抢占时开始结算上一轮，在下一轮模型读取历史前复验预热快照；后台记忆与 Recall 依据最终提交的历史处理助手文本。模型 preamble 使用已提交的历史，无须补充播放状态说明。独立文本模式沿用完整提交。 [播报同步提交 ADR](adr/0004-full-streaming-single-spoken-segment.md)

## Mastra 1.41.3 的对应流程

1. **由 OM 管理读取和保存。** 启用本地 OM 后，Mastra 跳过默认的 `MessageHistory` 输入和输出处理器。OM 从存储读取观察边界之后的消息，没有观察边界时读取已保存的完整历史。客户端每轮发送新输入。`lastMessages` 属于独立 MessageHistory 的选取规则。[输入处理器](https://github.com/mastra-ai/mastra/blob/05cad114ab838c3248e21dd8673203c636611cb1/packages/core/src/memory/memory.ts#L949-L977) · [输出处理器](https://github.com/mastra-ai/mastra/blob/05cad114ab838c3248e21dd8673203c636611cb1/packages/core/src/memory/memory.ts#L1178-L1215) · [历史读取](https://github.com/mastra-ai/mastra/blob/05cad114ab838c3248e21dd8673203c636611cb1/packages/memory/src/index.ts#L2155-L2215)
2. **在模型步骤之间检查预算。** 默认约每 6,000 待观察 token 在后台准备，原文到 30,000 时激活缓冲，目标保留约 6,000 token 原文。后台跟不上且到 36,000 时有同步观察路径。已激活的观察进入 system context。原文与工具结果依照观察标记、已观察消息 ID 或保存的游标裁剪，标记所在的消息也能按消息内容片段裁剪。[默认阈值](https://github.com/mastra-ai/mastra/blob/05cad114ab838c3248e21dd8673203c636611cb1/packages/memory/src/processors/observational-memory/constants.ts#L4-L35) · [每步组装](https://github.com/mastra-ai/mastra/blob/05cad114ab838c3248e21dd8673203c636611cb1/packages/memory/src/processors/observational-memory/observation-turn/step.ts#L419-L449) · [裁剪](https://github.com/mastra-ai/mastra/blob/05cad114ab838c3248e21dd8673203c636611cb1/packages/memory/src/processors/observational-memory/message-utils.ts#L273-L363)
4. **同一模型 run 中有明确的原文保留规则。** 同步观察刚记录的本轮请求和模型尚未读取的结果会按 ID 留在该步上下文，未读结果所需的调用也受配对规则保护。使用显式 ID 的清理路径还会在触及原文保留预算时停止删除或恢复已选中的消息。因此 Mastra 的运行中请求也允许已观察内容与原文同时出现，普通的已完成旧历史则按已提交观察边界裁剪。[执行中输入保护](https://github.com/mastra-ai/mastra/blob/05cad114ab838c3248e21dd8673203c636611cb1/packages/memory/src/processors/observational-memory/observation-turn/step.ts#L325-L395) · [保留预算](https://github.com/mastra-ai/mastra/blob/05cad114ab838c3248e21dd8673203c636611cb1/packages/memory/src/processors/observational-memory/observational-memory.ts#L2852-L2932)
4. **原始消息仍在存储。** Reflector 按观察日志的 token 预算压缩 observations。默认在约 20,000 提前准备，到 40,000 激活。可选的 `recall` 用已存原文与观察中的来源范围提供按需查询。[消息保存](https://github.com/mastra-ai/mastra/blob/05cad114ab838c3248e21dd8673203c636611cb1/packages/memory/src/processors/observational-memory/processor.ts#L576-L646) · [反思、内容筛选及 Recall 上游核对](mastra-observational-memory-research.md)

## 修复前的重复路径

| 场景 | 实际发送给本地模拟 provider 的内容 |
| --- | --- |
| 正常连续对话。旧轮次已完全观察，且在最近四轮以外。 | 发送对应摘要和近期原文。已覆盖的目标旧原文从请求移出，读取 Message History 仍能取得原文。 |
| 删除较新的未回答请求。 | 被观察的旧轮次进入最近四轮。下一请求的 system 消息含目标摘要，user 消息含同一来源的旧原文。 |
| 删除一个已观察旧轮次中的工具结果。 | 删除操作写入有新 ID 的错误占位结果，保持工具配对。重建后的摘要覆盖存活旧消息。新占位结果未被覆盖，整轮被保留，下一请求同时含目标摘要、对应的旧原文和新占位结果。 |

第一项由现有 `voice_30` 测试验证。后两项用临时请求级探针复现，检查的是发送到本地 HTTP 模拟 provider 的 JSON。探针准备八轮并等待写入目标 observation，随后分别删掉第八轮未回答的用户请求，或删掉第一轮中已观察的 `manage_scheduled_tasks` 查询结果。两次后续请求也都验证了新输入仅出现一次。临时探针已从测试文件移除。[连续对话断言](../tests/integration/voice_30.rs#L101) · [观察失败后保留原文断言](../tests/integration/voice_30.rs#L172) · [工具结果删除占位](../src/agent/conversations/deletion.rs#L235)

当前按来源 ID 对已完成的历史去重。上表的删除路径在选择摘要时应用相同的原文回退和工具配对规则，后台再次观察生成的重叠摘要也按同一规则筛选。观察调度阈值，以及前台模型和 Observer 对工具载荷的过滤，留待预算阶段验证。[预算与内容筛选](observational-memory-design-audit.md#阈值如何定)
