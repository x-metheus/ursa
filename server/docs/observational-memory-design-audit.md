# Ursa Observational Memory 设计复核

复核基准为 Ursa `b2818b3` 和 Mastra `@mastra/memory` 1.41.3。本页记录优化前的对照与后续预算建议。#48–#50 落地后的流程见记忆流程。[记忆流程与请求证据](memory-flow.md) · [Mastra 上游核对](mastra-observational-memory-research.md)

## 优化方向

由 Observational Memory 统一决定历史如何进入前台模型。模型每轮接收当前输入、仍需原样保留的历史和已激活的 observations。Message History 持久保存原文，供 OM、Recall、恢复和删除使用。Working Memory 继续提供当前用户资料。这里沿用 Mastra 的职责划分，Ursa 的验收规则落实到实际发出的请求。[当前记忆流程](memory-flow.md)

1. **先修正请求组装。** 以消息 ID 和工具调用／结果配对为边界，统一选择原文和摘要。当前输入和本轮待使用的工具结果保留原样。对已完成的历史，成功保存且来源有效的 observation 替换它覆盖的原文。已覆盖的旧消息因删除重新进入最近四轮时，继续用摘要表示。工具配对或原文依赖与摘要冲突时，保留受影响的原文并暂缓注入对应摘要，同时补齐该摘要覆盖的其他原文。用正常连续对话、两条已复现的删除路径和观察失败作为请求级验收。每项同时检查来源仅出现一次、需要的内容仍然可用和工具配对完整。[已验证场景](memory-flow.md#修复前的重复路径)
2. **再给工具内容和上下文设预算。** 先为大工具结果保留结论、必要参数、状态与来源，按工具类型限制送进模型和 Observer 的载荷。然后用实际请求的 token 数据校准后台观察、原文保留及反思预算，逐步替换固定四轮。优先保证中文语音追问、打断恢复和工具链继续执行，再比较成本与首段音频延迟。[阈值回放方案](#阈值如何定)

## 模型上下文与 Message History

Mastra 启用 Observational Memory（OM）时，默认跳过独立的 `MessageHistory` 输入和输出处理器，由 OM 加载原文并维持持久化。客户端每轮传新消息。模型读取已激活的 observations、未被覆盖的原始消息以及当前输入。OM 生成的 observations 替换已覆盖的旧原文在 prompt 中的位置。`lastMessages` 的独立自动注入在此路径上不负责组装原文窗口。[Mastra core 源码](https://github.com/mastra-ai/mastra/blob/05cad114ab838c3248e21dd8673203c636611cb1/packages/core/src/memory/memory.ts#L949-L977) · [OM 消息持久化](https://github.com/mastra-ai/mastra/blob/05cad114ab838c3248e21dd8673203c636611cb1/packages/memory/src/processors/observational-memory/processor.ts#L576-L646) · [Mastra OM scope](https://mastra.ai/docs/memory/observational-memory#thread-scope-default)

优化前，Ursa 已用摘要替换一部分历史原文。`Observations::apply` 将保存且来源校验通过的 observations 放入 preamble，`.history(context)` 传入最近四轮以及其他尚未完整覆盖的轮次。当前用户输入由 `.prompt(input)` 单独提供。Message History 保存 Conversation 的原文，支持 Recall、重启恢复和精确删除。后台结果的相关性判断当时从 `context` 读取最近四个用户文本片段。#48 将这一读取移到同一份 Message History 快照，以便“继续刚才那个”仍能匹配。[基线前台路径](https://github.com/x-metheus/ursa/blob/b2818b39ebd61cdde06ca06b85491d99d8196047/server/src/agent/mod.rs#L525-L546) · [基线原文选择](https://github.com/x-metheus/ursa/blob/b2818b39ebd61cdde06ca06b85491d99d8196047/server/src/agent/observations.rs#L253-L278) · [当前记忆流程](memory-flow.md) · [删除契约](issue-31-memory-deletion-acceptance.md)

去重应按原始消息 ID 判断。每次请求先确定本轮实际注入的 observations，再用它们的覆盖范围选择原文。同一条消息应由一种表示进入默认会话上下文，工具调用和结果一起保留或一起被替换。优化前的 `apply` 无条件注入有效 observations，再按轮次决定保留原文。本地请求探针确认了两个重复场景。删除较新的未回答请求使已观察的旧轮次进入最近四轮。删除已观察的工具结果让该轮含有尚未观察的新占位消息。两次请求都同时含对应摘要和旧原文。普通连续对话的测试则确认了完整覆盖的较早轮次从请求移出。#49 与 #50 用请求级测试覆盖这两条删除路径以及再次观察后的来源重叠。[基线选择规则](https://github.com/x-metheus/ursa/blob/b2818b39ebd61cdde06ca06b85491d99d8196047/server/src/agent/observations.rs#L253-L278) · [删除规则](../src/agent/conversations/deletion.rs) · [请求级回归](../tests/voice_30/projection.rs)

同一仓库的旧路径曾配置 OM 的准备、激活和反思预算。`99fa88d` 切换到当前 Rig Agent 路径时替换了旧记忆模块。旧 `.env.example` 的 `URSA_MEMORY_*` 数值只可作为历史设计参考。[切换提交](https://github.com/x-metheus/ursa/commit/99fa88dd57977930764c612ca04e3a5eb15c67b5) · [切换前配置](https://github.com/x-metheus/ursa/blob/b036bcccf62d9d74970319d9448a97ab8be0a97d/.env.example#L57-L105)

## 机制差异与优先顺序

| 机制 | Mastra 默认行为 | Ursa 调整前的行为和后续方向 |
| --- | --- | --- |
| 观察与激活 | 约每 6k token 后台准备，原文到 30k 时激活，默认留下约 6k 原文。 | 后台维护跳过最近四轮。更早的待观察内容达四轮或 6k 估算 token 才触发，每批至多四轮，成功保存后可用于后续请求。预算阶段分别衡量待覆盖原文、后台批次和保留原文，再用 token 预算替换固定四轮。 |
| 工具链与超限 | 可在同一 Agent run 的步骤间检测；缓冲落后达 36k 时可同步观察，provider 报上下文超限有一次恢复重试。 | 主 Agent 结束本轮后才排后台观察，同一轮后续模型调用可反复接收越来越大的工具输出。优先限制单个工具结果进入模型的体积，并给下一次模型调用预留空间。先压缩已完成的工具交换，保持 call/result 配对；恢复动作应重试受影响的模型步骤，沿用已取得的结果，避免再次执行已发生的副作用。 |
| 反思 | 观察日志按 token 预算反思，默认阈值 40k，可提前准备。 | 四条到达后尝试合并最早三条，以 UTF-8 字节数校验缩短；三条的 JSON 超 24,000 字节时直接失败，之后重试仍选相同三条。改用活跃 observations 的 token 预算，按能放入单次反思请求的范围压缩，并保留来源引用。 |
| 内容 | Observer 可读工具参数、结果和可用附件。默认笔记带日期、优先级，合并重复动作，支持输入转换和脱敏。 | `searchable_text` 为 Recall 和 Observer 共用，工具名、参数、结果文本或 JSON 被抽成字符串。Observer 只有通用的事实提取指令，无按工具筛选、时间或时效字段；每批新观察也看不到旧笔记。给 Observer 独立的结构化输入，先按用途过滤，再做摘要和反思。 |

[Mastra 原理及默认值](https://mastra.ai/docs/memory/observational-memory#how-it-works) · [Mastra 配置参考](https://mastra.ai/reference/memory/observational-memory) · [Ursa 触发和批次](../src/agent/observations.rs#L182) · [Ursa Observer 与 Reflector 基线](https://github.com/x-metheus/ursa/blob/b2818b39ebd61cdde06ca06b85491d99d8196047/server/src/agent/observations.rs#L297-L370) · [工具内容抽取](../src/agent/conversations.rs#L274)

## 进入 observations 的内容

| 内容 | 建议处理 |
| --- | --- |
| 用户目标、决定、约束、明确更正、未解决问题 | 保留后续请求可能引用的事实，记清谁说的、旧事实被哪条新陈述更正、哪些还待确认。短期请求只有在对话仍可能继续时才值得保留。 |
| 助手回复、打断和后台结果 | 保留有后续价值的解释或结论，用「生成」「已保存」「播放已确认」各自的证据描述。用户是否听到受播放状态约束。后台结果尽量保留对应 Report 或 Scheduled Execution 的 ID，确切结果可回查。 |
| 工具结果 | 留会影响后续对话的结论、来源或对象 ID、查询时间、确认过的副作用及影响后续的错误或未知状态。例如天气可记为某时某地查到的结果，追问当前天气时重新查询。定时任务创建只记录工具确认的状态，之后读当前状态以任务存储为准。 |
| 原始载荷和临时数据 | 整页内容、长 JSON、重复列表、调试日志、推理、噪声错误体、工具定义和引导语留在各自用途的路径。凭据和无关敏感字段在发送给 Observer 前就过滤。对需回查的正文保留可访问的来源引用。`recall` 调用及结果在 Ursa 已从持久消息剔除，继续避免将 Recall 副本写回 observations。 |
| 持久用户资料与 Persona | 当前称呼、兴趣等以 Working Memory 为准，身份和默认风格以 Persona 为准。OM 可记发生过一次更正或讨论，历史内容无法修改或补齐当前资料。 |

建议同时定义两项状态：某段原文是否已经处理，以及哪些原文支持一条 observation。已判断为噪声的消息可以在持久提交后退出上下文并留在原文记录。带事实的 observation 继续引用支撑它的来源。观察失败时保留原文，删除后的重建使用同样的筛选规则。[Mastra `beforeObservation`](https://mastra.ai/reference/memory/observational-memory#hooks) · [Ursa Recall 过滤](../src/agent/mod.rs#L745) · [Working Memory 规则](../src/agent/working_memory.rs#L62)

## 阈值如何定

先用普通中文语音、短 MCP 查询和大结果工具链回放，分别记录原文、工具参数与返回、observations 和完整 provider 请求 token，同时采集首段音频延迟、缓存命中和必要事实保留率。当前的 6k 由 Rig 按四个 UTF-16 code units 折算一个 token，只检查最近四轮之外的待观察内容，统计范围也和 Observer 的文本输入不同。应用现用 provider 的真实 usage 校准本地估算，尤其核对中文、序列化 JSON、附件和工具定义。[Rig `estimate_tokens`](https://docs.rs/rig-memory/0.47.1/rig_memory/fn.estimate_tokens.html) · [Ursa 阈值](../src/agent/observations.rs#L188)

以 2k / 4k token 作为语音回放的两组**最近原文保留量**候选，沿最近的完整消息和工具交换划界。单个工具结果超过候选预算时，先按工具类型投影成带来源的简明结果，再评估压缩频率。软触发取到下一个安全边界前足够启动 Observer 的位置，硬上限按实际模型窗口扣除 system、工具定义、当前输入、活跃 observations、输出预留及下一批工具结果的高分位体积。缓存受益显著的长工具链可提高激活阈值，条件是完整请求仍装得下。用活跃 observations 的实际增长和反思压缩率确定独立的反思阈值与回落目标。上面两个数是实验候选，部署阈值需由回放和实际工具返回分布决定。[Mastra 长工具链建议](https://mastra.ai/docs/memory/observational-memory#long-runs-of-tool-calls)

验收场景包括短轮的立即追问、最近一轮的超大 MCP 返回、观察失败/重启、反思后来源删除、旧工具结果可经 Recall 回查、工具副作用在恢复时只发生一次，以及语音打断后仍正确识别哪些内容已确认播放。本次 `voice_30` 为 12 通过、1 个维护者正式验收跳过，`voice_29` 的中断后重启与重连用例通过。两者验证当前实现和本地 fixture，阈值候选及筛选策略仍待回放验证。[记忆测试](../tests/voice_30.rs) · [语音测试](../tests/voice_29.rs)
