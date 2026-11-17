# Mastra 三层记忆与 Ursa 对齐审计

状态：固定版本研究与实施前差异审计。M00–M25 已实现并有自动检查证据；M23 已切换生产默认，M26 隔离评估入口已合入，M27 尚无显式隔离项目 provider 配置（在线语义项 pending），M28 退役不兼容旧 OM/document/JSON 路径。以下差异表保留为实施前依据，各项当前进度以实施清单为准，未列为完成的目标尚未实施。

研究日期：2026-11-12。用户已明确：Working Memory、Observational Memory 和 Message History 按 Mastra 的做法设计；已有 OM 不一致的地方也要修改。范围与规格入口见能力地图。此前“优先升级 recall”及“Working Memory 只承接稳定档案”的建议撤回。

## 采用的 Mastra 配置基准

固定版本：[`22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc`](https://github.com/mastra-ai/mastra/tree/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc)。官方七份关联文档下载内容均与该提交一致，关键行为另核对固定版本源码。该 pin 是外部 Mastra 仓库目标，不是 Ursa git 对象；本地缓存没有独立 git metadata，未取得 persistence-filter/thresholds 的完整上游来源，相关差异按已读源码和 SPEC 记录，不声称逐点一致。

目标是显式启用三层后的**默认组合**，不是将 Mastra 所有可选模式同时开启：

```typescript
new Memory({
  storage,
  options: {
    lastMessages: 10,
    semanticRecall: false,
    workingMemory: { enabled: true, scope: 'resource' },
    observationalMemory: { scope: 'thread' },
  },
})
```

这是 Mastra 参考配置，不是本仓库待引入的 TypeScript 代码。默认 Working Memory 是 Markdown，由主 Agent 更新；不额外开启 `manageWorkingMemory`、schema、state signals、idle activation 或向量检索。OM 接管启用后的历史装载，因此不能再叠加独立的最近 10 条窗口。

## 官方资料

| 资料 | 核实的行为 |
| --- | --- |
| [Memory overview](https://mastra.ai/docs/memory/overview) | 三层在模型请求中的位置及协作 |
| [Message history](https://mastra.ai/docs/memory/message-history) | 默认最近 10 条消息、消息持久化与分页、token 窗口、工具调用配对 |
| [Working memory](https://mastra.ai/docs/memory/working-memory) | 默认 Markdown、resource scope、主 Agent 工具更新、可选 schema/state signals |
| [Observational Memory](https://mastra.ai/docs/memory/observational-memory) | 完整消息观察、buffer chunks、激活、反思覆盖、失败策略 |
| [Memory processors](https://mastra.ai/docs/memory/memory-processors) | 输入去重、持久化投影、取消和 processor abort 区别 |
| [Semantic recall](https://mastra.ai/docs/memory/semantic-recall) | 本轮不升级的可选向量检索 |
| [Multi-user threads](https://mastra.ai/docs/memory/multi-user-threads) | 本轮不增加的多人功能 |

固定源码入口：

- [核心默认配置与处理器组合](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/core/src/memory/memory.ts)。
- [Memory：默认模板、OM 历史装载、Working Memory 注入](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/memory/src/index.ts)。
- [MessageHistory 处理器](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/core/src/processors/memory/message-history.ts)。
- [WorkingMemory 处理器](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/core/src/processors/memory/working-memory.ts)、[更新工具](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/memory/src/tools/working-memory.ts)。
- [OM 默认常量及输入说明](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/memory/src/processors/observational-memory/constants.ts)。
- [Observer 格式与提示词](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/memory/src/processors/observational-memory/observer-agent.ts)。
- [Reflector 输出与压缩级别](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/memory/src/processors/observational-memory/reflector-agent.ts)、[实际执行与压缩校验](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/memory/src/processors/observational-memory/reflector-runner.ts)。
- [OM 引擎](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/memory/src/processors/observational-memory/observational-memory.ts)、[缓冲协调器](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/memory/src/processors/observational-memory/buffering-coordinator.ts)、[模型调用重试](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/memory/src/processors/observational-memory/retry.ts)。

原研究方式为文档与源码静态核对，没有运行 Mastra、读取生产记忆或执行真实模型评估。阶段 A 已有实际代码/协议验证，证据单独记录在实施清单；不能把它当作官方效果数字或真实语言质量的验证。

## 三层如何协作

### Message History

保存有稳定 ID、时间、角色及内容 parts 的非 system 消息，包括用户输入、assistant 消息和工具交互。保存时应用正式投影：过滤未完成调用、内部标签及需要排除的内容，工具调用/结果保留关联。不能简单等同于把网络协议和敏感配置全部落盘。

客户端只发新消息；历史从服务端加载，同 ID 不重复。无 OM 时默认装载最近 10 条，工具消息也计数；可选 token 窗口保护当前输入及本轮消息，并成对裁剪工具调用/结果。裁剪模型输入不删除持久化历史。

OM 开启后从自己的已观察边界装载未观察消息，替代普通 MessageHistory 的输入装载，不是先取 10 条再让 OM 摘要。原始消息仍保存。

### Working Memory

默认模板包含 First Name、Last Name、Location、Occupation、Interests、Goals、Events、Facts、Projects。它是持续相关资料的 active scratchpad，不限于稳定个人事实，也不是完整事件日志。

默认通过系统消息中的受控说明和数据块提供模板及当前值；主 Agent 收到 `updateWorkingMemory({ memory: "完整 Markdown" })` 工具。工具成功即持久化，不依赖随后应答的文字是否提到这次更新。未触及内容与空栏目需保留。既有 Ursa 的 1000 字符档案限制不是 Mastra 默认 Working Memory 规则。

schema 模式是另一种可选形式，采用深合并、数组替换等语义；不能把它与默认 Markdown 全量替换混为一谈。

### Observational Memory

Observer 读取消息流，包含工具调用与结果；按日期分组并保留时间，以 🔴、🟡、🟢 和 ✅ 表达重要性与明确完成。输出 `<observations>` 日志及适用的续接提取项，不是固定五类 JSON 观察协议。

默认约每 6k 新消息 tokens 生成一个缓冲 chunk。已经有准备结果仍可继续准备后续 chunk；30k 左右按覆盖范围选择连续 chunks 激活，以约 6k 近期消息为保留目标。覆盖边界须避免重叠和缺口，工具配对不能破坏。

观察日志到约 20k 时后台准备反思，约 40k 时激活。反思重写已有观察日志，结果成为下一代日志；生成期间新增尾部保留。它不继续累计第二份独立反思正文。

同步观察可产生 current-task/suggested-response；异步缓冲不生成易过期的续接建议，激活时清除旧建议。建议不是新授权或已经执行的事实。

## 已核实差异与处理（对齐前基线）

下表记录的是 **对齐前** Ursa 的实现，作为本轮 Mastra 对齐的调查基线，**不是当前行为**。对齐已在 M06–M29 落地：当前实现以 [消息历史输入契约](../specs/message-history-input.md)、[Working Memory 存储与恢复](../specs/working-memory-storage.md)、[Message History 规格](../specs/message-history.md)、[Working Memory 规格](../specs/working-memory.md) 和 [Observational Memory 规格](../specs/observational-memory.md) 为准；代码入口是 [working_memory.rs](../../server/src/memory/store/working_memory.rs)、[text_log.rs](../../server/src/memory/store/text_log.rs)、[history/range.rs](../../server/src/memory/history/range.rs) 与 [log.rs](../../server/src/memory/log.rs)。表里点名的 `select_recent`、`PreparedBatch` 等符号已随退役删除，左列只作历史记录，不能再当作当前代码索引。

| 项目 | 对齐前的 Ursa 实现（历史基线） | Mastra 基准与本轮要求 |
| --- | --- | --- |
| 原始内容模型 | [`MemorySource`](../../server/src/memory.rs) 以听写、已确认片段及终态为核心；工具调用由其他执行模块保留 | 增加统一 Message History 消息层，收纳可持久化工具交互；保留语音原话来源映射，不把工具数据冒充用户听过的话 |
| 历史选择 | [`view_for`](../../server/src/memory.rs) 与 [`select_recent`](../../server/src/memory/chunk.rs) 自行选择原话并自动词面召回 | OM 模式由连续观察边界决定原始消息窗口；非 OM 模式采用最近 10 条基线，避免双重加载 |
| Working Memory 内容 | 稳定档案，完整文本替换，1000 字符边界 | 引入 Mastra 默认模板，允许 Goals/Events/Projects；不再以稳定档案定义代替整个 Working Memory |
| Working Memory 所有权 | `PreparedBatch`（原 `memory/batch.rs`，已退役）附带档案更新，到观察激活才提交 | 默认由 Agent 使用独立工具即时更新；OM 默认不修改 Working Memory。Observer 托管是显式可选模式 |
| 模型输入布局 | [`cloud/text.rs`](../../server/src/cloud/text.rs) 将档案放入 user 数据消息，观察及反思包装进当前 user 输入 | 按 Mastra 布局分别提供 Working Memory 数据、稳定 OM 日志、续接提示和原始消息；资料依然没有指令权限 |
| 观察输入与 token 口径 | 只计最终听写与确认应答，排除原始工具历史 | 计量投影后的对话消息流，纳入工具交互；不包含无关配置、开发者模板和内部原始网络封装 |
| 观察格式 | 五类 JSON、单次最多 80 条、supersedes 协议 | 使用日期/时间、优先级、完成标记的文本日志与块结构；来源关联作为存储元数据保留 |
| 缓冲 | `Document.prepared: Option<PreparedBatch>`；有候选时 `observation_due` 不准备下一批 | 改为连续多 chunk 缓冲与独立生成/激活游标；只有数字相同不构成调度等价 |
| 激活保留 | 单候选激活及自定义近期原话选择 | 以 `bufferActivation: 0.8` 的目标选择 chunks；原话窗口约在 6k–30k 间变化，不要求边界精确等于 6k |
| 反思 | [`reflect.rs`](../../server/src/memory/reflect.rs) 同时要求条数与 tokens 减少，另有 2048-token 正文及 20k 目标 | 移除自定义的条数必减/独立正文限制；反思产物即新日志，按上游目标及有限压缩阶梯判断 |
| 压缩阶梯 | 同快照最多三次自定义尝试 | 上游级别 0–4，每次从起始级别到 `min(4, start+3)`；默认起始 0。有效非空结果到本次最高级别时允许返回，不能谎称必低于目标；退化/空结果不能清空日志 |
| 失速与失败 | 前台预算压力可提前单次维护；自定义失败后缩小预览 | 对齐 1.2 倍 blockAfter（约 36k/48k）；后台失败不终止本轮，同步维护默认重试后 abort，不能无提示丢弃仍需的历史 |
| 真实模型验证 | [本地基线](../memory-baseline.md) 明确仍无真实模型质量结论 | 三层共同验收，报告与本地正确性测试分开；不设独立 recall 升级前置工程 |

### 默认数值

| 配置 | Mastra 基准 |
| --- | ---: |
| 无 OM 的最近消息数 | 10 |
| observation.messageTokens | 30000 |
| observation.maxTokensPerBatch | 10000 |
| observation.bufferTokens | 0.2（约每 6000 新消息 tokens） |
| observation.bufferActivation | 0.8 |
| observation.blockAfter | 1.2（约 36000） |
| reflection.observationTokens | 40000 |
| reflection.bufferActivation | 0.5（约 20000 开始准备） |
| reflection.blockAfter | 1.2（约 48000） |
| observation/reflection.maxRetries | 8 次重试，不含首次调用；与压缩阶梯不同 |
| 同步维护 failurePolicy | abort |
| bufferOnIdle / provider-change activation | 默认关闭 |
| idle activation / previousObserverTokens | 默认不设置；旧观察默认全部提供 |

上游常量的 Observer/Reflector 模型设置分别包括温度 0.3/0、100000 输出上限和 Google 专用思考设置；当前引擎还支持 `model: 'auto'`。这些模型参数必须映射到 Ursa 实际配置与 provider 能力，规格不得假称继续使用 32768 预留就已完全相同，也不能静默改用户的模型或预算覆盖。

## 必要适配与明确差异

- **语音交付。** Mastra 的调用方取消保存用户已见的部分文字；Ursa 对应保存已确认播完片段。工具事实独立保留，状态区分“工具已执行”和“已向用户说过”。未播完文本不能因新增消息层就成为用户已经听过的话。
- **单会话。** 一个稳定 thread/resource 对应现有服务端，不增加多会话/多人管理。不同 scope 的逻辑职责仍分开。
- **追溯与遗忘。** 文本日志不取消来源边；新增历史、Working Memory、缓冲与代次均纳入既有遗忘恢复协议。删除原话与退出模型窗口不是一件事。
- **事实与权限。** 系统位置上的记忆数据不是开发者规则。上游 OM 提示词有“过去的计划默认已完成”的推断，Ursa 保留事实准确性约束，不以日期经过代替真实完成证据。
- **运行时和 provider。** 保留 Rust/Rig/SQLite，并记录 tokenizer 与模型参数差异。没有引入 Mastra npm 运行时或新云服务。

## Agent Instructions 与人格

进一步审查确认：当前人格与档案一起通过 `Message::user` 提供，且测试明确保护该结构；Mastra 的人格则属于 Agent instructions。人格文件可以保留，但其配置用途必须修正，不能把独立存储误解为继续作为用户资料加载。固定规则、受授权人格配置和执行通道共同构成主 Agent instructions；Working Memory 与历史仍是资料。完整发现、依据与验证要求见 [Agent Instructions 审查](agent-instructions.md)。

## recall 结论

现有 `memory recall` 是 [Ursa 自定义工具](../../server/src/cloud/tools.rs)，内部 [memory.rs](../../server/src/memory.rs) 提供原话查询，Rig 负责工具执行与历史承载；不是 Rig 自动实现整个长期记忆。本轮继续使用，不建立向量索引或另一个召回模块。Message History 需要的内部读取与分页不等于升级 recall 的搜索算法。

## 后续依据

三份规格：[Message History](../specs/message-history.md)、[Working Memory](../specs/working-memory.md)、[Observational Memory](../specs/observational-memory.md)。阶段 A 已修正人格注入并加入原话消息投影，其他差异的实际状态见实施清单，不能把局部通过写成三层全部完成。

旧 OM 改进方案 和 [T10 记录](../../tasks/todo.md) 保留作为实施历史；其中工具排除、单候选、独立反思正文等行为是本次待替换设计，不篡改过去的验证结论。通用 JSON 导入仍属于原先暂缓的 T9。
