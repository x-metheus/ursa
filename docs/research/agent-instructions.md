# Agent Instructions 与人格边界审查

状态：M01 实施前的静态设计审查及后续修正记录。日期：2026-11-12。原审查没有运行真实模型实验；M01–M14 已实现并验证，M23 已把当前组合设为生产默认，当前进度见文末和阶段 A 记录。以下发现对应实施前接线，不表示代码仍保留这些问题。

## 结论

人格独立保存在文件中没有结构性问题；当前把人格和档案一起注入为 user 资料，与“人格配置定义 Agent 行为”的目标不一致，也不符合 Mastra 的 instructions 设计。应保留可持久化的配置，改变其加载用途：经授权的 Agent 人格配置参与 instructions 组装，个人事实和历史仍属于记忆。

这修正了此前“人格继续独立保留”的不完整描述：可以保留独立存储，但不能因此默认保留当前注入方式。该修正属于三层记忆改造中的共同请求组装边界，不新增独立记忆模块。

## 依据

Mastra 官方 [Agents overview](https://mastra.ai/docs/agents/overview) 明确：instructions 定义行为、人格和能力，是建立核心身份与专长的 system-level prompts。[Agent reference](https://mastra.ai/reference/agents/agent) 示例支持字符串、system 消息及多段 system instructions，包括可定制语气。

已核对固定提交 `22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc` 中的 [overview](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/docs/src/content/en/docs/agents/overview.mdx) 和 [reference](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/docs/src/content/en/reference/agents/agent.mdx)。

Ursa 在 M01 改造前的接线为：

- [`Defaults::completion`](../../server/src/prompts.rs) 将 rules、当前执行通道和 scheduling 拼成 preamble。
- [`prepare_completion` 与 `persona_profile_message`](../../server/src/cloud/text.rs) 将人格和档案包装成 user 消息，明确描述为资料。
- [`default.md`](../../server/prompts/default.md) 的 rules 又固定声明默认身份、名字和部分语气，通过说明允许人格局部覆盖。
- [Rig 适配测试](../../server/src/cloud/tests/real_rig.rs) 的 `persona_keeps_developer_rules_and_defaults_reload_next_turn` 明确断言人格不出现在 system、而出现在 user 资料。这是请求结构测试，不是模型实际理解能力的证明。

## 审查发现

### P2：人格配置被作为用户资料，指令职责不清

“你叫什么、以什么身份交流、使用什么语气”属于 Agent 配置；“这个人叫什么、喜欢什么、此前说过什么”属于资料。当前把二者交给同一个 `Message::user`，要求模型通过另一段说明自行解释人格应怎样影响行为。

这不证明人格完全无效：开发者提示词确实允许使用自定义名字和风格。但它使人格生效依赖资料解释，与 Mastra 的 instructions 契约不同，也不适合作为未来 Message History 中的一条用户消息继续加载。

修正：拆开 Agent 配置与记忆注入，取消 `persona_profile_message` 中的人格资料通道。人格只通过受控 instructions 组装进入请求，不作为历史消息重复保存或触发 OM。

### P2：默认身份、定制人格与运行通道混在一组规则里

现有 rules 同时包含默认名字/身份、事实与执行约束，以及部分话术；spoken 段又规定风格。人格在 user 数据里，规则内再写覆盖例外，导致职责重复、优先关系依赖自然语言推断。

修正：明确三类输入：开发者拥有的固定约束、Agent 身份/人格配置、当前执行通道说明。默认身份只在无定制配置时提供，不重复声称两个名字；语音通道约束负责可播报格式，不代替 Agent 身份。权限和外部效果边界仍由执行代码约束，不能只靠文本先后顺序。

### P2：现有测试固定了旧注入边界，尚不能验收新设计

有适配测试明确保护“人格只能在 user 数据里”；协议测试则用 double 根据 `view.persona` 直接决定结果。前者证明当前代码按旧设计组装，后者证明文件读取/交付路径，均不证明主模型按预期采用新 instructions。

修正：重写相关请求结构断言，验证生效身份进入 instructions、开发者约束保留、Working Memory/OM 不被当成 Agent 配置。保留已有热加载、写入失败、取消与重启断言，另用隔离模型验证名字/语气等表现，不能删掉旧断言就宣布行为正确。

## 对齐后的分层

| 输入 | 职责 | 注入/管理方式 |
| --- | --- | --- |
| 开发者固定规则 | 事实、工具权限、交付及运行边界 | 由应用控制的 instructions；关键权限也在执行代码校验 |
| Agent 身份与人格 | Agent 是谁、名字、角色、态度、说话方式 | 作为受授权配置编入 instructions，按可靠配置版本读取 |
| 运行通道 | spoken、Job、定时任务等当前执行要求 | 应用按本轮通道选择 instructions |
| Working Memory | 对用户/任务的当前持续相关资料 | 按 Mastra 默认系统数据块及其受控维护说明提供；数据不成为更高权限指令 |
| OM 与 Message History | 观察、过去交互及原始消息 | 各自的记忆输入，不修改 Agent 身份或授权 |

即使 Working Memory 与人格配置最终都位于 provider 的 system messages，也不能混为同一份内容：前者是被说明如何使用的资料，后者是应用选择生效的 Agent 配置。

## 存储与授权

- 人格文件可以继续存在；文件与 instructions 并不冲突。Mastra 的 instructions 也可以由应用根据配置生成，不要求把所有文本硬编码在 Agent 构造函数。
- 经应用接受的人格配置参与 instructions；历史、工具返回值和 OM 观察不能自动变成配置。
- 用户通过现有明确人格编辑操作变更名字/风格的入口可以保留。写入权限、可靠提交和现有播放确认规则继续校验；不能因注入层改变而让任意用户消息改写开发者规则。
- 用户可定制人格的有效范围应在配置入口和受控组装说明中明确，必要时使用明确字段；不得将“编入 instructions”理解为把任意输入完整提升到开发者权限。
- 同一次模型请求使用同一配置快照进行预算计量和 dispatch，避免热加载导致测量内容与实际发送不一致。

## Agent 实例与角色

使用一个 Rig 应答 Agent、按本轮动态传入 preamble，本身不是缺陷；现有注册工具和恢复机制可以继续复用，不要求为每段人格创建新实例。

Observer/Reflector 已通过独立维护提示词且无工具的模型调用运行，这个角色分离应保留。对外人格和 spoken 话术不能复制进观察/反思，导致维护模型扮演角色或输出给用户的应答。通道权限不依赖人格文本。

## 实施验收增量

- 人格身份只通过 instructions 生效，不再作为 user 资料消息或 OM 原始经历出现；默认与自定义名字无重复冲突。
- instructions、Working Memory 和消息历史有独立输入来源；用户姓名与 Agent 名字分别验证。
- 主 Agent 使用可靠生效配置；预算检查与实际 dispatch 使用同一快照，更新后的下一适用请求可见。
- 保留人格编辑的授权、播放提交与恢复测试；Working Memory 的即时工具提交仍与其不同。
- Observer/Reflector 不接收主 Agent 人格或 spoken 约束；角色与工具边界分别验证。
- 以真实序列化请求检查 system/user 位置，再用隔离模型检查身份/语气；原审查没有声称已观察到线上人格失效。

## M01 实施记录

有效人格已通过 `Defaults::completion(background, persona)` 参与 instructions 组装，`profile_message` 只提供用户资料。默认模板的身份拆入可选 `## persona`：自定义配置生效时不再重复默认身份；没有该节的旧开发者模板仍可加载。预算测量与 dispatch 使用同一 preamble，维护模型继续独立指令。

请求边界测试先 RED 后 GREEN；人格相关测试 4 passed、companion 协议 11 passed。阶段 A 最终 workspace 784 passed、0 failed、5 个既有 ignored，构建/格式/Clippy 通过。全部是适配与协议验证，没有真实模型身份/语气质量结论。Working Memory 的系统数据块仍由后续任务接入，不把本次人格修正写成三层全部完成。
