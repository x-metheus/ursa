# 002 — Agent 的记忆、档案与系统提示词：外部模式调研

**这是外部模式调研，不是已确认实施方案。** 研究日期：**2026-10-28**。目的：为 Ursa 设计访谈提供可核实的机制和取舍；本文不认定答非所问、理解错误的根因。第 7.1 节为记忆重做前的本地快照，现行已确认方案另见[长期记忆规格](../../.scratch/durable-memory/spec.md)。外部项目事实和当时的调查结果保留各自版本边界。

全文沿用 [GLOSSARY.md](../../GLOSSARY.md)：Ursa 的「记忆」按 2026-10-28 后续确认的决策，保留最终听写、已确认播完的应答片段及完成／中断状态，打断不抹去已保存内容；实现与设备验收证据见[分段对话规格](../../.scratch/face-and-segmented-dialogue/spec.md)和 [ADR-0019](../adr/0019-voice-turn-cancellation-and-playback-ack.md)。「档案」是有篇幅上限的个人长期信息；「人格」是有篇幅上限的态度、说话方式和界限。外部项目的 memory 范围更宽，引用其文件名/API 时保留原名，不能据此改写 Ursa 的词义。

证据只取官方仓库、源码和官方文档。下文「事实」指直接读到的实现或说明；「借鉴判断」「[INFERENCE]」指对 Ursa 的推导。没有运行这些项目、测量语音延迟或复现宣传 benchmark，不以 stars 数量代替机制证据。

## 1. 来源身份与版本边界

本次比较 OpenClaw、Letta、Mem0、LangGraph/LangMem，并按用户指定把 **Mastra Observational Memory（OM）列为核心比较对象**。它们分别提供个人助理的文件分层、持续 agent 的状态管理、事实抽取与检索、最小滚动摘要，以及分阶段观察/反思和异步激活。这是用途选择，不是性能排名。

| 项目 | 官方身份确认 | 本次可确认的来源版本 |
| --- | --- | --- |
| OpenClaw | [官网](https://openclaw.ai/) 的源码安装命令指向 [openclaw/openclaw](https://github.com/openclaw/openclaw)，仓库 README 反向指向同一官网和 docs.openclaw.ai；排除同名插件仓库 | GitHub [main 引用](https://api.github.com/repos/openclaw/openclaw/git/ref/heads/main) 当次返回 `b61ab6deb40cc640aec077b6e6a7b93a44b5422c`；已读取该提交的 memory 与 system-prompt 文档。线上文档为滚动版，不能直接声称等同某个 release |
| Letta | [letta-ai/letta 的 README](https://github.com/letta-ai/letta/blob/main/README.md) 明确当前源码迁至 [letta-ai/letta-code](https://github.com/letta-ai/letta-code)，退休 V1 server 放在 `archive`；[官方文档索引](https://docs.letta.com/llms.txt) 同样指向 letta-code | letta-code 的 [main 引用](https://api.github.com/repos/letta-ai/letta-code/git/ref/heads/main) 当次返回 `5dea67021b99810707ff753db35e4534f70ff1fd`；源码引用锁到此提交。当前 MemFS 文档与标为 legacy 的 V1 memory blocks 文档分开看 |
| Mem0 | [mem0ai/mem0 README](https://github.com/mem0ai/mem0) 指向 docs.mem0.ai，并区分开源 library/self-hosted 与托管 Platform | [main 引用](https://api.github.com/repos/mem0ai/mem0/git/ref/heads/main) 当次返回 `26cdefb46600c0fa5953c4b5ee5003c125539fc4`；下文源码锁到此提交，按官方迁移文档称「新算法/V3」，不推定发布包版本 |
| LangGraph / LangMem | [LangGraph 官方文档](https://docs.langchain.com/oss/python/langgraph/add-memory) 与 [LangMem 官方概念页](https://langchain-ai.github.io/langmem/concepts/conceptual_guide/) 均链接到 langchain-ai 组织源码 | LangMem 的 [main 引用](https://api.github.com/repos/langchain-ai/langmem/git/ref/heads/main) 当次返回 `48e3c11f5bb527282c7d5339c6a87a0b35abccfc`；摘要源码锁到此提交。LangGraph 采用当日官方滚动文档；GitHub main 引用请求遇 HTTP 403，未确认 SHA，不把示例当某版本默认策略 |
| Mastra OM | [mastra-ai/mastra](https://github.com/mastra-ai/mastra) README 反向链接 [官方 OM 文档](https://mastra.ai/docs/memory/observational-memory)，即用户指定页面 | 当日 `main` 的 [memory/package.json](https://github.com/mastra-ai/mastra/blob/main/packages/memory/package.json) 写 `1.39.1-alpha.3`；文档标 OM 始于 `@mastra/memory@1.1.0`，不代表本文读的是 1.1.0 实现。GitHub ref 请求 HTTP 403，未确认 SHA；源码与线上文档都是滚动来源，不能保证同一发布版本 |

**版本差异有实际影响：** Letta 现在的 MemFS 不能用退休 V1 server 的 core/archival 说明概括；Mem0 现在的抽取也不能沿用「每次 ADD/UPDATE/DELETE」的旧教程。下文优先引用实际调用路径，发现注释与路径不同会注明。[Letta 迁移身份来源](https://github.com/letta-ai/letta/blob/main/README.md)、[Mem0 新算法迁移](https://docs.mem0.ai/migration/oss-v2-to-v3)。

## 2. OpenClaw：近期原文、压缩摘要、精选长期文件、按需检索

### 2.1 保留与摘要

- **事实：** compaction 把较旧轮次压成摘要，摘要写入会话 transcript，近期消息保留原文；完整历史仍在磁盘。划分边界时保持 assistant tool call 与对应 tool result 配对。它改变下一次模型看见什么，不代表删除原始记录。[O2]
- **事实：** 自动压缩发生在接近窗口上限或收到 overflow 后。准备好前台请求时，会把系统提示词、工具 schema、待处理输入和输出预留计入保留尾部的预算；摘要模型窗口再大，也不增大应答模型的窗口。[O2]
- **事实：** 默认启用压缩前的 memory flush，让 agent 用一次静默处理尝试保存重要信息；flush 失败或被跳过不阻止压缩。官方特意说明它只是保存事实的机会，需要查保存结果才能确认事实被保留。[O1]
- **事实：** 目前官方文档还说明，自动摘要超时且无旧摘要可复用时，可以保留近期消息、沿用先前摘要而丢弃更早未摘要内容，以让当前应答继续；原始 transcript 仍在。因而「有 compaction」本身不是无损保证。[O2]

### 2.2 持久事实、检索与更正

| 层 | 已核实机制 | 来源 |
| --- | --- | --- |
| 人的长期信息 | 可选 `USER.md` 放稳定偏好、沟通方式、关系、活跃项目；带 observed-date、active/superseded 信息，偏好改变时原位取代旧有效条目，避免两个相反指令同时有效 | [O1] |
| 精选非个人事实 | `MEMORY.md` 放长期事实、决定、简短摘要，明确不作为原始 transcript 或完整日志 | [O1] |
| 详细工作材料 | `memory/YYYY-MM-DD.md` 及带 slug 的日期文件记录日常细节；普通轮次按需检索，裸 `/new`、`/reset` 首轮是自动带入最近日期材料的例外 | [O1]、[O3] |
| 检索 | `memory_search` 找候选，`memory_get` 读具体文件/行；向量和关键词并行、合并后考虑新近程度/重要性，再用 MMR 减少重复片段。关键词保留名称、ID 等精确项的价值 | [O4] |
| 额外模型调用 | 官方当前检索流程说明重要性在已有模型参与的写入流程评分；新近衰减与 MMR 不增加查询时的模型调用 | [O4] |
| 遗忘边界 | `openclaw memory reset` 清派生数据但保留文件和会话，可重建索引。因此清索引不是忘掉事实；文档中的 PostgreSQL forgetting 会同时移除源行、索引文字与向量，但不能据此推断所有后端/备份都物理清除 | [O1] |

### 2.3 提示词文件化与信任

**事实：** OpenClaw 拥有运行时系统提示词的组装逻辑，另从配置的 agent workspace 读取 `AGENTS.md`、`SOUL.md`、`IDENTITY.md`、`USER.md`、存在时的 `MEMORY.md` 等文件。执行目录变化不让任意目录的同名人格/个人文件自动进入提示词。默认 bootstrap 单文件 20,000 字符、总量 60,000 字符；这是字符截断上限，不是模型 token 窗口。[O3]

**事实：** harness 有差异：原生 Codex 有工具时通过 memory tools 按需读 `MEMORY.md`，其他路径可能采用有上限的注入。超限通常只截断注入副本、保留磁盘原件，并提示发生截断，不能把「文件存在」当成「模型全部看到了」。[O3]

**事实：** 来源信息与消息文字分开携带，输入中出现内部标签文字不会自动获得运行时身份；文档明确这属于 prompt hardening，不构成授权边界或注入防御保证。工具策略、sandbox、审批等由代码执行。`USER.md`/`MEMORY.md` 另有 provenance 检查，标记不可信或无法验证远端读来源的文件会被排除。[O3]、[O1]

**借鉴判断：[INFERENCE]** 最贴近 Ursa 的是「近期原文 + 有界摘要 + 有界档案 + 有出处的按需片段」，以及知道实际注入了多少。不要照搬它的 workspace 文件全集、插件体系、后台 dreaming 或多种 harness 的例外规则。

## 3. Letta：当前 MemFS 的常驻文件与按需目录

### 3.1 当前机制，区别于旧 MemGPT 印象

- **事实：** 当前 Letta 将长期材料作为 agent 自己的 Git 仓库，通过 MemFS 投影到运行机器；修改先在本地，commit 后成为保存的 memory，云端场景再 push 同步。本地 agent 的备份由部署者负责。[L1]
- **事实：** 根 Markdown 文件进入每轮系统提示词；细节放在带独立 `MEMORY.md` 索引的子目录，直到需要才读，根索引提供发现路径。旧 agent 可能使用 `system/` 布局。[L1]
- **事实：** MemFS 默认没有向量/语义索引，先用普通文件搜索和读取；另装搜索 mod 才能获得其他检索模式。会话历史检索另走一套：官方文档称 Cloud 支持全文、向量、混合，本地目前仅全文。因此「先进 memory 系统必需向量库」不符合这个项目当前默认机制。[L1]
- **事实：** 对话接近窗口限制时自动摘要旧消息、保留近期消息；摘要可能丢失原话和 provenance，历史仍可检索恢复。所谓无限长度 conversation 是持续存储和压缩，不是模型一次容纳无限输入。[L2]

### 3.2 更正、文件化、容量与遗忘

**事实：** `prompt-assets.ts` 从独立 `.md`、`.mdx`、`.txt` 导入默认系统提示词、人格和个人文本；`buildSystemPrompt` 按 preset 和 memory mode 确定内容，未知 preset 抛错。文件化在此是明确存在的源码组织方式。[L4]

**事实：** 当前根 MemFS 提示词要求发现错误假设、用户偏好、犯错模式时更新 core 文件；同时要求 core 保持精简、细节移到索引子目录。更改只会在后续重编译时影响提示词，不会即时重写当前正在执行的提示词。[L5]

**事实：** constraints 源码可限制单文件字符数、core 总字符数、深度，并通过可信的已接受文件树检查 `readOnlyFiles`，对匹配文件的创建、修改、删除报错。token 估算器另用 UTF-8 字节数除以 4 的启发式统计 core 文件；这不是真实模型 tokenizer，也不是整个请求的 token 计数。[L6]、[L7]

**事实：** dreaming 让后台子 agent 审阅近期对话、整理长期材料，可按已完成步骤数或 compaction 事件触发。可选择另一后台对话先审阅提议修改；文档说明这消耗更多模型 token，而不是用户逐条审批。[L3]

**遗忘的证据边界：** 官方明确 Git 提供版本历史，本文没有查到「删除当前文件就清除 Git 历史、会话历史、云副本」的保证。**[INFERENCE]** 若 Ursa 将来采用有历史的档案存储，应区分「不再用于应答」与「抹除所有留存副本」；Git 回滚能力与彻底遗忘是不同目标。[L1]

**信任取舍：[INFERENCE]** 让 agent 编辑常驻 system 内容，能持续修正行为，也把事实抽取错误送进高优先级提示词。只读约束能保护选定文件，但不能证明所有可写文件内容可信。可以借鉴可审查、可回滚、有上限的文本，不能直接把「自主重写人格/规则」当成 Ursa 已授权需求。[L5]、[L6]

## 4. Mem0：事实层与应答上下文分离，必须看新算法

### 4.1 抽取、近期材料与检索

**事实：** 当前开源 `_add_to_vector_store` 的推断路径先读同作用域最近 10 条消息，以新输入检索 top 10 既有材料，再调用一次 LLM 做 ADD-only 抽取，之后批量 embedding、哈希去重、保存记录。这里的 10 条是抽取上下文，不是应答模型近期历史窗口。[M1]

**事实：** 官方新算法迁移说明从自动 ADD/UPDATE/DELETE 转为单次 ADD-only；旧值可与新值并存，通过关联连接。源码文件中 `add()` 的一处 docstring 仍提及「决定 add/update/delete」，但实际推断路径和迁移说明为 ADD-only。不能只凭那句 docstring 或仍留在 prompts.py 的旧 UPDATE prompt 判断运行机制。[M1]、[M2]

**事实：** 当前抽取 prompt 同时接受 user 与 assistant 信息，要求 `attributed_to` 标记来源；不抽取未经用户确认的模糊 assistant 人物评价，assistant 推荐应表述为「用户被推荐了……」。相对时间要求锚定 observation date，不能用若干月后的 current date 倒推原话。这是提示词要求，不能等同百分之百执行保证。[M3]

**事实：** 检索提供 semantic + BM25 + entity 等信号，实际能力依赖后端和安装组件；迁移文档指出 Python 不装 NLP extras 会退回 semantic-only，Qdrant 的 BM25 还需要 fastembed。源码 `search()` 默认 `top_k=20`、`threshold=0.1`、`rerank=False`，要求 filters 至少有 `user_id`/`agent_id`/`run_id` 之一。这是检索条数/阈值，不是 prompt token 总预算。[M1]、[M2]

### 4.2 更正与遗忘

- **事实：** ADD-only 只描述自动抽取路径，不代表删除了显式 API：当前仍有 `update(memory_id, text/metadata/expiration_date)`、`delete(memory_id)`、带作用域条件的 `delete_all()`、`history()`。[M1]
- **事实：** `expiration_date` 过期条目默认从 search/get_all 隐藏，`show_expired=True` 可查看；这是读取过滤，不能称为删除。[M1]
- **事实：** `_delete_memory` 删除向量记录并清理 entity 关联，同时向 SQLite history 写入旧文本和 DELETE 事件。因此该 API 成功不等于文本在所有持久层被抹除。[M1]
- **借鉴判断：[INFERENCE]** 可以借鉴来源归属、时间锚点、检索作用域、显式更正/删除入口。对「用户改正名字后下一句就该用新名字」的语音体验，单纯追加相反事实并依赖排序不够；必须另外定义当前有效值规则，不能假定一次检索自然解决冲突。

### 4.3 提示词边界与适用范围

**事实：** 抽取规则在 `mem0/configs/prompts.py` 中独立于存储主流程，以 Python 字符串组织；抽取调用用 system message 放规则、user message 放既有材料/新消息/custom instructions。这是一条事实抽取模型请求，不是应答系统提示词文件方案。[M1]、[M3]

**证据边界：** 已读资料不能证明 Mem0 为应答端自动维护滚动摘要、裁剪聊天历史、扣除工具和输出 token，亦不能证明 role 分开就消除了 prompt injection。**[INFERENCE]** 宿主仍需决定检索内容怎么进入应答请求、哪些数据能形成档案、如何避免把 assistant 的猜测变成人的事实。

**不宜照搬：** README 明确托管 Platform 有开源 SDK 没有的专有优化。本文不把托管 benchmark、时序能力、图能力或宣传延迟转写为 Ursa 自托管可获得的收益，也不建议为几项偏好直接引入完整 Mem0/向量/NLP 服务链。[M2]、[M4]

## 5. LangGraph / LangMem：保存状态与模型实际输入是两件事

### 5.1 近期原文和滚动摘要

**事实：** LangGraph 用 thread 作用域的 checkpointer 持久化状态；节点自己决定哪些状态发送给模型，保存全部 state 不意味着模型每轮收到全部 state。官方示例用 `trim_messages(strategy="last", max_tokens=...)` 只改变模型输入，并不删除原始 state；删除 state 中消息是另一种操作。[G1]

**事实：** 文档的手写滚动摘要示例把旧 `summary` 和新消息交给摘要模型，再保存新 summary，示例仅保留最近两条消息。这是教学示例，不是框架强制的默认保留量，更不是 Ursa 应照用的轮数。[G1]

**事实：** LangMem `SummarizationNode` 有 `max_tokens_before_summary`、最终消息预算 `max_tokens`、摘要预算 `max_summary_tokens`。system message 不参与摘要，并从最终剩余预算扣除；`RunningSummary` 记录摘要和已摘要消息 ID，避免重复摘要。工具调用边界会包含对应 tool messages。[G2]、[G3]

**事实：** `max_summary_tokens` 仅用于预算估算，不会自动限制摘要生成长度；需对摘要模型另设输出限制。默认 `output_messages_key="summarized_messages"` 与原始 `messages` 分开，只有明确同名才覆盖主列表。默认 final prompt 将摘要置于 system role，这也是可以更换的模板行为。[G2]、[G3]

**借鉴判断：[INFERENCE]** 最值得抄的是原始记忆与「给模型的投影」分开、摘要进度有边界、预算与生成输出限制分开。默认把对话派生摘要放 system role 不能直接当 Ursa 的信任设计；摘要仍来自可能包含错误、引述和外部内容的对话。

### 5.2 档案、检索、更正与时机

**事实：** LangMem 把 profile 与 collection 分开：前者是当前状态的一份有范围的文档，适合直接读取/人工编辑；后者是可检索的多条记录，需要处理更新、失效、合并和过度抽取。Store 提供 namespace/key 直取、语义查询和 metadata filtering；核心抽取函数不绑定某个数据库。[G4]

**事实：** LangGraph/LangMem 都明确指出主路径写入能让新信息立即可用，但影响延迟并让 agent 分心；后台写入减少前台工作，但会延迟新材料可见，必须选择触发时机。LangMem memory managers 可以插入、更新、删除/合并，prompt optimizer 又是单独能力，不能把两者等同于无需治理的自动学习。[G4]、[G5]

**事实：** LangGraph 的删除当前 state 消息与删除 thread 的所有 checkpoints 是分开说明的操作；长期 Store 又是独立存储。**[INFERENCE]** 产品里的「忘记」必须明确涉及哪一层，否则旧 checkpoint 或提取的档案仍可能携带同一事实。[G1]

## 6. Mastra OM：分阶段观察与反思，异步生成后再激活

这是用户指定的核心比较项。**事实：** OM 用 Observer 将逐渐增长的原始消息转成 observation log，再用 Reflector 重组和压缩 log。当前默认 observation 作用域是 thread；跨线程长期个人信息可以另放 resource-scoped working memory，或启用 recall 检索。官方已弃用将所有线程 observations 混在一起的 resource scope，理由包括缓存失效、混淆任务和处理开销。[A1]、[A2]

### 6.1 与普通滚动摘要的区别

| 维度 | 普通滚动摘要的具体对照 | Mastra OM 已核实机制 |
| --- | --- | --- |
| 第一次压缩 | LangGraph 教学示例把旧 summary 与新消息再概括一次 | Observer 产出多条具体观察，区分用户断言、提问、意图、状态变化和 assistant 内容；不是只写一段「讨论了什么」的 prose。[G1]、[A3] |
| 第二层压缩 | 示例没有独立的第二角色/第二阈值 | Reflector 接收累计 observations，合并、重组并重新输出整份 log；之后新 observations 继续追加。reflection 不作为第三份无限累计的额外文本。[A1]、[A4] |
| 激活时机 | 简单实现通常在当前请求里同步调用摘要模型 | 后台先生成 buffered chunks，尚未激活时 actor 仍看原文；激活才替换被覆盖原文。reflection 也可后台生成，在激活时保留它覆盖范围之后新增的 observations。[A1]、[A2] |
| 原话恢复 | 单靠 summary 无法恢复已经压掉的细节 | `retrieval` 默认关闭；开启后 observation group 保存原始 message ID range，`recall` 可按来源恢复原话/工具结果；`retrieval: true` 不要求向量库，向量检索另开。[A1]、[A2] |

**借鉴判断：[INFERENCE]** OM 仍然属于有损的 LLM 压缩；它的差异在保存内容的规则、第二层重整、覆盖范围和激活协议，不能理解为用了 Observer/Reflector 两个名字就自动可靠。也不宜把所有普通摘要都说成没有这些能力：对照的是已读 LangGraph 最小示例，增强摘要也能设计相同边界。

### 6.2 两套阈值与异步 buffering

| 设置 | 文档默认 | 含义及语音延迟边界 |
| --- | --- | --- |
| `observation.messageTokens` | 30,000 | 未观察消息触发 observation 的阈值；使用本地 token 估算，非全请求窗口硬上限 |
| `reflection.observationTokens` | 40,000 | observations 触发 reflection 的阈值；反思输出可能仍超阈值，不能当绝对容量保证 |
| `observation.bufferTokens` | `0.2` | 默认约每 6,000 token 后台预生成；`false` 会关闭 observation 和 reflection 的异步 buffering |
| `observation.bufferActivation` | `0.8` | 默认按比例清掉约 80% 消息窗口、保留约 20% 原文；完整 chunk 等边界可令实际值偏离目标 |
| `observation.blockAfter` | `1.2` | 默认约 36,000 pending token 的同步兜底线；后台没跟上时可能等待，再同步观察未覆盖尾部，因而会阻塞 |
| `reflection.bufferActivation` | `0.5` | 默认 observation log 到反思阈值一半时预生成 reflection；其 `blockAfter` 默认也是 `1.2` |
| `shareTokenBudget` | `false` | 允许消息和 observations 借用两者预算；**当前与 async buffering 不兼容，必须 `observation.bufferTokens: false`** |
| `observation.bufferOnIdle` | `false` | 轮次结束空闲时预生成，独立于按 token 的 buffering；不是默认每句话之后都会整理 |

以上默认值直接来自官方指南/参考，不是 Ursa 推荐值。[A1]、[A2] **事实：** background 失败不终止当前轮次，但输入仍待处理；到 `blockAfter` 后可能走同步路径。同步阶段默认在重试耗尽后 abort，也可配置 continue；长期 continue 会让未压缩消息继续增长直到模型窗口限制。所谓后台「不等待」有明确条件，不是任何情况下都零延迟。[A1]、[A2]

**事实：** OM 的缓存友好机制是活跃 observation log 追加、稳定前缀复用，必要时再整体 reflection。缓存减少重复计算/费用，不减少那些 token 占用的窗口；reference 对共享预算的定义只涉及 messages + observations，没有声称覆盖 system/tools/output 全请求。[A1]、[A2]、[C1]

### 6.3 来源时间、事实更正与遗忘

**事实：** Observer prompt 要求「User stated」与「User asked」分开；提问不否定用户此前断言。状态变化要明确标注替代了什么。时间分为消息发出时间与其所指事件时间：前者始终记录，相对日期能确定才转换；`recently` 等模糊词不能虚构具体日期。还要求保留用户不寻常的原话表达。[A3]

**事实：** Reflector prompt 要求留住具体人名、数值、日期、谁说了什么；变化时保留旧/新值及日期，并说明哪个当前有效。但较强压缩级别又允许丢弃被替代或不再相关的 observations。因此这些是优先级和提示词策略，不能声称永远保留全部历史事实。[A4]

**事实：** 可选 temporal gap markers 默认关闭，开启后至少十分钟间隔会记一条间隔标记；这补充对话何时恢复，不能代替每条来源的时间戳。可选 extraction 可将用户资料等值单独保存为结构化 metadata；schema-backed extractor 会增加一次结构化输出模型请求，而非免费伴随主 observation。部分 extractor 值可在后台完成时已持久化，buffered text 尚未激活，两者的可见性边界要区分。[A1]、[A2]

**遗忘的证据边界：** OM architecture 说明 reflection 创建新 generation，旧 record 退役但作为历史保留；指南也展示历史 observations。**[INFERENCE]** 从当前 log 删掉一条，不能据此宣称原始消息、旧 generation、extractor metadata、索引和后台未激活 chunk 都被遗忘。本文没有找到覆盖这些层的整体擦除保证。[A1]、[A5]

### 6.4 提示词与维护成本

**事实：** Observer/Reflector prompt 分在独立 `observer-agent.ts` 与 `reflector-agent.ts` 模块，以字符串和 builder 组织；配置的 `observation.instruction`/`reflection.instruction` 是追加指导，不等于将整个应答系统提示词移到用户 Markdown 文件。Observer 代码为运行时 signals/system reminders 使用独立来源标签，避免记成用户原话；recall 指导放在工具相关说明里。[A2]–[A4]

**事实：** 官方当前 architecture 文档专门讨论 coverage、cursor、buffer 连续性、reflection generation、跨进程写入与各 storage adapter 差异，并同时列「main 已知问题」和「拟修复/修复栈」。它是维护证据，不能把其中计划描述当当前所有后端已实现保证，也不能凭本文源码阅读就宣称复现了这些竞态。[A5]

**借鉴判断：[INFERENCE]** Observer prompt 允许在上下文确认时优先用 assistant 更精确的术语描述用户模糊原话。若错误正来自 assistant 的理解，这可能把原先误解重新写成确定事实。因此对 Ursa 的个人事实，更适合保留用户原话/来源和明确更正，不能把「assistant 解释得更具体」作为已经被用户确认的替代证据。[A3]

**借鉴判断：[INFERENCE]** 对 Ursa，最有价值的是具体事件观察、断言/提问分离、消息时间/事件时间分离、当前值更正、近期原文保留及可回查来源。异步预生成有望降低停说到开播等待，但随之带来的 generation、覆盖范围、激活提交、取消和删除失效协议是真实维护成本。没有证据支持为语音场景直接搬来整套框架、两阶段 agent、默认 30k/40k 阈值或长重试链。

**不采纳宣传结论：** 官方页面的 “Zero context rot”、压缩倍数和性能示意没有在 Ursa 复现；本文不将它们作为无损保证、理解正确率或延迟 benchmark。[A1]

## 7. 上下文窗口、token 预算和有效记忆

**模型窗口不是有效记忆保证。** LangGraph 官方文档明确说，即使历史能放进窗口，长上下文仍可能被陈旧或离题内容干扰，同时增加响应时间和成本。这些项目的机制还显示：保存了不等于检索到了，检索到了不等于注入了，注入了不等于正确理解了；摘要和事实抽取都可能丢细节。[G5]、[O2]、[L2]、[A1]

**借鉴判断：[INFERENCE]** Ursa 的预算应针对最终发出的完整请求，并至少满足：

```text
系统规则 + 人格 + 档案
+ 工具定义/schema
+ 滚动摘要 + 近期记忆原文 + 检索片段
+ 当前输入 + 已纳入本轮的工具结果/其他内容
+ 输出预留（含供应商要求计入输出的 reasoning 额度）
+ 计数误差余量
<= 该模型、该端点实际可用的上下文窗口
```

工具结果若已经计入历史就不要重复计数。供应商若另有最大输入/最大输出限制，还须分别满足；上式不是对所有 API 的计费公式。模型标称窗口、部署给出的限制、应用主动设置的较小输入预算是不同值。OpenClaw 对完整请求逐项预算、LangMem 分开设置摘要触发/摘要长度/模型输出限制，都说明只给历史设 N 条或给摘要设一个 token 数并不足够。[O2]、[G2]

供应商例证：[Anthropic 官方窗口说明](https://platform.claude.com/docs/en/build-with-claude/context-windows) 明确 system、messages（含工具结果/图片/文档）、工具定义、当前输出及 extended thinking 都占窗口；缓存 token 仍占空间。这支持按完整请求计数的原则，但 DeepSeek 的具体 reasoning/多轮计数规则与端点可用额度需要另行核实。[C1]

**模型能力与实际部署分开：** 本次协作调查确认 Ursa 当前配置模型名为 `deepseek-v4.1-flash`；厂商的 [DeepSeek-V4.1-Flash 模型卡](https://huggingface.co/deepseek-ai/DeepSeek-V4.1-Flash/raw/main/README.md) 声明支持 **up to one million tokens**。这不证明当前托管端点/套餐实际开放 1M：服务配额、端点限制与应用预算尚未核实，不能写成「Ursa 可用 1M」。外部项目的 20,000 字符、top 20、最近 10 条、摘要 256 token 或 OM 30k/40k 阈值都不能直接当 Ursa 应有预算。中文与英文的 token/字符比例也不能用固定比例当精确值；源码中的估算只是相应项目的启发式。[O3]、[M1]、[G2]、[L7]、[A2]

### 7.1 Ursa 重做前快照及其限制

以下本地事实来自 2026-10-28 **本次记忆重做之前**主 agent 的源码调查和实际 binary smoke，仅保留为外部模式比较的历史证据，不描述重做后的运行行为，也不能证明语义故障根因。下列源码行号属于当时快照，重做后会变化。现行确认设计见[长期记忆规格](../../.scratch/durable-memory/spec.md)和 [ADR-0003](../adr/0003-memory-survives-process-exit.md)。

- **近期记忆按条数：** [`RECENT_MESSAGES = 20`](../../server/src/memory.rs#L26)，每个完成轮次两条消息，即十轮听写/应答；这与 token 总预算不同。
- **旧听写的保存边界：** [`drain_fallen`](../../server/src/memory.rs#L518) 将挤出的轮次交给摘要，但 `evicted` 仅追加 `reply`；[摘要成功后清 pending](../../server/src/memory.rs#L251)。旧听写原文在此压缩路径之后不继续作为完整原文保留。旧应答检索缺少对应听写和原始时间，无法只凭检索片段完整恢复「谁在何时说了什么」。
- **摘要的目标较窄：** [`summary_prompt`](../../server/src/cloud.rs#L359) 要求「只留还没说完的话题」，并写「长短不受限制」。这不等于明确保存长期个人事实，也不等于有 token 上限。
- **本轮输入混合：** [`complete`](../../server/src/cloud.rs#L300) 将近期记忆转成 user/assistant history；把检索到的更早应答与摘要加在当前听写前，共同拼为最后一条 user 内容。来源有文字标签，但不独立成带时间/范围的消息结构。
- **默认提示词组织：** [`system_prompt`](../../server/src/cloud.rs#L697) 按默认 identity 或人格、channel、档案组装；非空人格替换默认 identity，其余 channel 指导与档案仍加入。[相关默认内容](../../server/src/cloud.rs#L725) 分布于多个代码常量。独立文件化需求应明确是统一默认模板，还是也改变运行时人格/档案的权限和生命周期。

**实际协议 smoke：** 主 agent 执行 `cargo build -p server` 成功；在临时目录使用合成十轮近期记忆、摘要和 evicted 内容，接本地四类 HTTP 云端协议替身，并经 WebSocket `played` acknowledgement 走真实 server binary。捕获应答请求为 **1 条 system + 20 条 user/assistant 历史 + 1 条最后 user**；最后 user 依次包含摘要、更早应答片段、当前听写。请求未出现 `max_tokens`/`max_completion_tokens` 字段。这确认了实际组装形状，不证明供应商没有默认输出额度，也没有用真实模型复现答非所问、语义误解或测量语音端到端延迟。

## 8. 对语音链路可借鉴的判断

以下都是 **[INFERENCE]，供设计访谈取舍**，不是已经批准的实施项；没有端到端语音 benchmark。

| 模式 | 推荐借鉴 | 不宜照搬 / 需要先决定的边界 |
| --- | --- | --- |
| 近期原文 + 摘要 | 近期听写/应答保留原文，较旧材料做有界摘要；摘要能追溯到原始记忆范围，明确当前问题与尚未解决的事 | 不按大项目常量硬套轮数；摘要不充当原始记忆，不用摘要替代用户刚作的更正。依据 [O2]、[G1]–[G3] |
| 有界档案 | 保存稳定、明确属于这个人的长期信息；更正取代旧有效值，保留来源/时间以解释变化 | 不每轮重写整份档案；不把模型建议、推测或临时愿望直接变成当前事实。依据 [O1]、[M3]、[G4] |
| 分级检索 | 小档案可直接读取；确实缺过去细节时先找相关候选，再取有限原文；名称/日期等精确项不全交给相似度 | 不先引入图数据库、向量库、多轮 agent 检索。Letta 默认文件查找说明简单路径是现实选择；需按 Ursa 数据规模验证。依据 [L1]、[O4] |
| 后台整理 | 普通提炼和摘要尽量避开「停说到开播」的前台关键路径 | 后台更新有可见性延迟；用户本轮说「改成……」「忘掉……」不能仅承诺后台最终一致。新旧任务并发写入、取消后旧结果复活等是待设计的一致性问题，外部资料不证明 Ursa 已解决。依据 [G4]、[G5]、[L3] |
| 语音延迟 | 优先减少前台串行 LLM 次数和不必要输入；查询时尽量用确定性的作用域过滤/排序；确需历史时为检索留预算 | 每轮先做档案 LLM、再摘要 LLM、再重排 LLM、最后应答，会增加串行等待；不能用大型项目异步框架替代实际测量。依据 [M1]、[O4]、[G5] |
| OM 的异步预生成 | 在前台用旧原文时后台生成；激活时有明确覆盖范围，必要时可回查原话；观察明确记录断言、提问、更正与日期 | 不是始终无阻塞；`blockAfter` 会同步处理，阈值非硬上限，共享预算当前要求关闭异步。两角色与 generation 并发管理需按实际需求决定。依据 [A1]–[A5] |
| 默认提示词独立文件 | 借鉴 Letta 的独立文本资产与确定性装配；把人可审阅的稳定规则和本轮数据的来源分清 | 文件化本身不会解决答非所问，也不意味着每个用户文件都拥有 system 权限；不照搬数千行 agent 执行/自我演化话术。依据 [L4]、[L5]、[O3] |
| 更正与遗忘 | 定义「当前不再使用」「删除记录」「清除派生摘要/档案/索引」「处理历史留存」的区别；明确用户可见结果 | 清索引、隐藏过期条目、删当前 Git 文件、删当前 state 都各自不等于所有层彻底忘掉。依据 [O1]、[L1]、[M1]、[G1] |
| 可信边界 | 系统规则由应用控制；档案和检索片段保留数据属性与来源；引述的指令不自动升级 | 来源标签有助于模型区分，但不是安全执行边界；不能仅靠 XML 标记、system role 或「请勿注入」文字。依据 [O3]、[G3]、[M3] |

访谈最值得先确定的是：更正何时生效、哪些话能写入档案、近期原文至少要覆盖什么交流、何时需要恢复原话、遗忘究竟清到哪一层、可接受多少停说到开播等待。窗口长度和存储技术随后服务这些行为要求，不能反过来替它们作决定。

## 9. 逐项来源

所有链接均为本次实际访问到的官方页面或其原文对应源码路径；源码 SHA 固定处可复查具体实现，线上文档仍可能变化。

- **[O1]** OpenClaw，Memory overview：[固定提交文档](https://github.com/openclaw/openclaw/blob/b61ab6deb40cc640aec077b6e6a7b93a44b5422c/docs/concepts/memory.md)，[线上文档](https://docs.openclaw.ai/concepts/memory)。覆盖文件分层、provenance、flush、清派生数据与保留文件。
- **[O2]** OpenClaw，[Compaction](https://docs.openclaw.ai/concepts/compaction)。覆盖近期尾部、磁盘历史、工具配对、请求各预算项与摘要失败/超时取舍。
- **[O3]** OpenClaw，[固定提交 system-prompt 文档](https://github.com/openclaw/openclaw/blob/b61ab6deb40cc640aec077b6e6a7b93a44b5422c/docs/concepts/system-prompt.md)，[线上文档](https://docs.openclaw.ai/concepts/system-prompt)。覆盖 prompt 装配、文件作用域、字符截断、harness 差异、信任声明。
- **[O4]** OpenClaw，[Memory search](https://docs.openclaw.ai/concepts/memory-search)。覆盖关键词/向量合并、新近/重要性、MMR、查询时调用取舍。
- **[L1]** Letta，[MemFS](https://docs.letta.com/concepts/memfs/)。覆盖根文件与索引子目录、默认文件检索、历史检索差异、Git 保存与同步。
- **[L2]** Letta，[Conversations](https://docs.letta.com/concepts/conversations/)。覆盖 compaction、近期消息、摘要丢失原话/provenance 与历史可检索。
- **[L3]** Letta，[Memory & dreaming](https://docs.letta.com/configuration/memory/)。覆盖后台整理、触发、额外后台审阅成本。
- **[L4]** Letta，[prompt-assets.ts](https://github.com/letta-ai/letta-code/blob/5dea67021b99810707ff753db35e4534f70ff1fd/src/agent/prompt-assets.ts#L1)。覆盖独立文本资产、preset、memory mode 与确定性装配。
- **[L5]** Letta，[letta_root_memfs.md](https://github.com/letta-ai/letta-code/blob/5dea67021b99810707ff753db35e4534f70ff1fd/src/agent/prompts/letta_root_memfs.md#L9)。覆盖近期/摘要、core 自修改、后续重编译、精简要求；这是给 agent 的指导，不是每条都由代码强制。
- **[L6]** Letta，[memory-constraints.ts](https://github.com/letta-ai/letta-code/blob/5dea67021b99810707ff753db35e4534f70ff1fd/src/memory-constraints.ts#L6)。覆盖字符限制、只读文件和可信已接受树比较。
- **[L7]** Letta，[system-prompt-size.ts](https://github.com/letta-ai/letta-code/blob/5dea67021b99810707ff753db35e4534f70ff1fd/src/agent/system-prompt-size.ts#L1)。覆盖 core 文件预算估算的启发式及其范围。
- **[M1]** Mem0，[main.py](https://github.com/mem0ai/mem0/blob/26cdefb46600c0fa5953c4b5ee5003c125539fc4/mem0/memory/main.py)：[抽取路径](https://github.com/mem0ai/mem0/blob/26cdefb46600c0fa5953c4b5ee5003c125539fc4/mem0/memory/main.py#L902)、[search](https://github.com/mem0ai/mem0/blob/26cdefb46600c0fa5953c4b5ee5003c125539fc4/mem0/memory/main.py#L1371)、[显式 update/delete/history](https://github.com/mem0ai/mem0/blob/26cdefb46600c0fa5953c4b5ee5003c125539fc4/mem0/memory/main.py#L1807)、[删除仍写旧值到 history](https://github.com/mem0ai/mem0/blob/26cdefb46600c0fa5953c4b5ee5003c125539fc4/mem0/memory/main.py#L2092)。
- **[M2]** Mem0，[Open Source: Migrating to the New Memory Algorithm](https://docs.mem0.ai/migration/oss-v2-to-v3)。覆盖 ADD-only、检索依赖/默认值、Platform 与 OSS 差异。
- **[M3]** Mem0，[prompts.py 的 ADDITIVE_EXTRACTION_PROMPT](https://github.com/mem0ai/mem0/blob/26cdefb46600c0fa5953c4b5ee5003c125539fc4/mem0/configs/prompts.py#L464)，[请求材料生成](https://github.com/mem0ai/mem0/blob/26cdefb46600c0fa5953c4b5ee5003c125539fc4/mem0/configs/prompts.py#L979)。覆盖来源归属、时间锚点、关联相反/新事实与新旧 prompt 并存。
- **[M4]** Mem0，[README](https://github.com/mem0ai/mem0/blob/26cdefb46600c0fa5953c4b5ee5003c125539fc4/README.md)。本文仅采用其产品/开源边界说明，不采用性能数字。
- **[G1]** LangGraph，[Memory / Add and manage memory](https://docs.langchain.com/oss/python/langgraph/add-memory)。重点看 Manage short-term memory、Summarize messages、Delete all checkpoints for a thread；示例与默认策略区分。
- **[G2]** LangMem，[Short Term Memory API Reference](https://langchain-ai.github.io/langmem/reference/short_term/)。覆盖触发/最终/摘要三种预算、模型输出限制、输入输出状态分离。
- **[G3]** LangMem，[summarization.py](https://github.com/langchain-ai/langmem/blob/48e3c11f5bb527282c7d5339c6a87a0b35abccfc/src/langmem/short_term/summarization.py#L22)。覆盖默认摘要模板、RunningSummary、system 扣预算与摘要边界。
- **[G4]** LangMem，[Core Concepts](https://langchain-ai.github.io/langmem/concepts/conceptual_guide/)。覆盖 profile/collection、更新/删除/合并、前台/后台、无存储绑定的核心函数与 Store 检索。
- **[G5]** LangChain/LangGraph，[Memory overview](https://docs.langchain.com/oss/python/concepts/memory)。覆盖长窗口仍有理解退化与成本、profile/collection、前台/后台延迟权衡。
- **[A1]** Mastra，[Observational Memory 指南](https://mastra.ai/docs/memory/observational-memory)。用户指定的主来源，覆盖 Observer/Reflector、阈值与 buffering、retrieval、作用域、extractors、故障与缓存取舍。
- **[A2]** Mastra，[Observational Memory API reference](https://mastra.ai/reference/memory/observational-memory)。覆盖参数默认值、共享预算与异步互斥、阻塞边界、retrieval 默认关闭、instruction 追加与结构化提取额外调用。
- **[A3]** Mastra，[observer-agent.ts](https://github.com/mastra-ai/mastra/blob/main/packages/memory/src/processors/observational-memory/observer-agent.ts)。已读 `OBSERVER_EXTRACTION_INSTRUCTIONS`、builder 与来源标签函数；覆盖断言/提问、状态变化、时间锚点、保留原话和 system-reminder 标签。
- **[A4]** Mastra，[reflector-agent.ts](https://github.com/mastra-ai/mastra/blob/main/packages/memory/src/processors/observational-memory/reflector-agent.ts)。已读 `buildReflectorSystemPrompt`、`COMPRESSION_GUIDANCE`；覆盖新旧有效值与日期、事实细节和较强压缩下的舍弃。
- **[A5]** Mastra，[OM ARCHITECTURE.md](https://github.com/mastra-ai/mastra/blob/main/packages/memory/src/processors/observational-memory/ARCHITECTURE.md)。覆盖 active/buffer/generation/cursor、不变式和并发维护；该 living 文档混合现状与计划，本文不将计划当已交付事实。
- **[C1]** Anthropic，[Context windows](https://platform.claude.com/docs/en/build-with-claude/context-windows)。供应商对 system、messages、tool definitions/results、output/thinking 与缓存占窗口的明确说明；只用作全请求预算的官方例证，不将 Claude 的额度/计数细则移植到 DeepSeek。

## 10. 本次未确认的事项

未运行外部项目，未确认其特定 release 在 Ursa 硬件/模型上的延迟、中文检索质量、错误档案抽取率、摘要长期累积误差或遗忘完成率。外部资料研究未读取个人 data 或凭据，未修改应用行为；本地协议 smoke 的证据及局限见 7.1。研究结论是可借鉴的机制和需要追问的边界，不构成任何依赖引入或架构迁移建议。
