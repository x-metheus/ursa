# Spec: Working Memory 按 Mastra 对齐

最新范围：用户无需旧数据迁移。旧档案导入、文件移动/清理及其迁移状态机退出实现要求；空目录直接初始化唯一 WM。旧参数兼容仅在当前数据有可验证映射时成立，不为迁移构建第二权威。完整替换、即时可靠提交、来源/版本/遗忘与人格边界保持。

状态：规格已批准，M10–M11 的九栏目模板、独立版本和完整 Markdown 存储保留；旧档案迁移撤销，历史 Checkpoint D 证据保留。[存储与恢复协议](working-memory-storage.md) 记录当前路径。跨栏目遗忘采用显式完整 Markdown 替换；主 Agent 更新工具由 M13 接入，M14 将可靠快照、模板和维护说明放入系统数据块。M23 已把当前组合设为生产默认；M24/M25 的跨层遗忘与本地基线通过。旧 Profile/Facts 兼容路径的退役须先有 source-reachability 证明，属于 M28。Module id：`working-memory`。依赖：[Message History](message-history.md)。范围依据：能力地图、[设计审计](../research/mastra-memory.md)。

## Objective

为主 Agent 提供持续可用的 active scratchpad，并让它通过工具主动维护。采用 Mastra 默认 Markdown 模式，不再将 Working Memory 限定为 Ursa 旧档案中的稳定个人事实，也不要求用户选择栏目。

Working Memory 保存当前持续相关的身份、兴趣、目标、事件、事实和项目；完整事件经过留在消息历史与 OM。Agent 人格是 instructions 配置，真实 Job/直接调用状态仍由原模块负责。Working Memory 中的目标或完成说明不能代替实时工具状态和执行授权。人格注入的审查与修正见 [Agent Instructions](../research/agent-instructions.md)。

## Tech Stack

Rust edition 2024，现有 Rig 0.44 工具机制、Serde、Tokio、rusqlite 0.32；沿用模型路由与完整请求计数。版本以 Cargo.lock 为准。本规格不加入 schema 引擎、向量存储或 TypeScript 运行时。

## Mastra Baseline

参考 [Working Memory 文档](https://mastra.ai/docs/memory/working-memory)、[固定默认模板与注入](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/memory/src/index.ts)、[工具实现](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/memory/src/tools/working-memory.ts)。

本轮配置为 `workingMemory.enabled = true`、默认 resource scope、Markdown 默认模板、主 Agent 管理。没有设置 schema、`version: 'vnext'`、state signals 或 `observation.manageWorkingMemory`。这些可选模式不能混入默认行为。

模板按上游保留：

```markdown
# User Information
- **First Name**:
- **Last Name**:
- **Location**:
- **Occupation**:
- **Interests**:
- **Goals**:
- **Events**:
- **Facts**:
- **Projects**:
```

空栏目保留，未知内容保持空白；不能从提问、故事角色或旧 assistant 猜测填个人事实。Goals、Events、Projects 可以保存持续有用的任务/对话资料，不收无限增长的事件日志。

## Model Input and Tool Contract

1. 主 Agent 每轮获得当前 Working Memory、模板及受控更新说明，按 Mastra 默认通过系统消息的数据块提供；记忆内容始终是数据，不获得执行开发者指令的权限。
2. 提供模型工具 `updateWorkingMemory`，参数形状为 `{"memory":"完整 Markdown 字符串"}`；不能把默认模式误实现成 JSON 深合并，也不要求模型增加来源、版本等非上游参数。
3. 更新是完整文档替换，主 Agent 应保留未改变内容、格式和空栏目。有相关新信息或更正时主动更新，无需用户明确说“请记住”。
4. 工具持久化成功才返回成功；本次后续模型步骤能读取新值。不因工具返回成功就重复将原文作为用户新发言。
5. 更新不依赖后续应答播完，也不要求应答对用户宣布更新。依据来自已取得的最终听写和真实资料；工具保存与语音交付是不同事件。
6. 不以旧档案的 1000 字符限制拒绝合法 Working Memory。仍受完整模型输入、工具参数及存储的实际资源边界约束，错误必须明确，不能无声截断文档。
7. 在同一份会话中使用稳定 resource；断线和进程退出不重置内容。

## Agent Instructions Boundary

Agent 的身份、名字、态度与风格属于 Mastra `instructions` 的职责；经应用接受的人格配置应与开发者固定规则、当前运行通道一起形成有效指令。取消现有把人格与档案打包进 user 数据消息的注入方式；人格存储可以继续独立存在，不意味着要保留旧加载路径。

开发者规则、Agent 配置和记忆数据有不同来源与权限。默认名字/身份只在没有定制配置时生效；Working Memory 保存对用户/任务的资料，不保存 Agent 自我定义。即使默认 Working Memory 也通过系统消息提供，其正文仍是数据，不成为应用配置。指令组装不能将任意历史、工具结果或用户文字提升为人格配置。

同一请求的预算测量与 dispatch 使用同一人格/指令快照；现有按 run 提供 Rig preamble 的方式可以保留。Observer/Reflector 继续使用独立维护指令，不继承 spoken 人格。

## Update Ownership and Persistence

默认唯一自动更新者是主 Agent 的 Working Memory 工具；OM 观察和反思默认都不写 Working Memory。当前 `PreparedBatch` 已移除档案附带写入，既有当前格式候选中的档案提议被忽略，仍验证并激活有效观察；激活不会覆盖较新的 Working Memory。

沿用现有可靠提交与恢复机制。Working Memory 有独立版本和遗忘代次，完整替换按实际读到的快照提交；过期写入明确失败并保留当前值，不能暗中变成深合并。模型工具的额外并发信息由运行上下文维护，不改变上游参数形状。

工具写入失败、取消或提交状态未确认时不能返回可靠成功。进程重启恢复最后一次可靠提交；与观察激活无关。正在遗忘的旧快照不能绕过现有关闭写入/派发的恢复边界。

## Existing Profile Compatibility

Working Memory 成为这组当前资料的唯一权威。不导入旧档案文件；不支持的文件明确拒绝并保留。当前格式中已保存的稳定事实继续由 Working Memory 管理，不凭空拆分姓名或补填未知栏目。

“档案”术语仍表示对人的稳定了解，是 Working Memory 中稳定个人事实的兼容视图，不代表 Goals/Events/Projects 的全部内容。旧档案读取/写入入口如仍保留，必须读写同一权威的稳定事实部分，保留其他栏目；不能继续维护第二份会被 Observer 独立覆盖的正文。兼容映射只针对当前格式，发现旧档案文件时拒绝启动，不创建冲突权威。

人格仍使用现有 `write_text` 和语音交付提交规则，可靠生效后作为 Agent 配置参与 instructions；本规格将 Working Memory 更新从这些规则中独立。既有档案/人格共用限制需要拆开，不能顺带扩大人格编辑权限。

遗忘接口对旧档案快照的兼容必须映射到当前 Working Memory 的稳定事实视图。目标事实的其他副本、Goals/Events/Projects 中相关内容及后台快照同样删除；不能只删除兼容视图。保留无关内容，不将更正误当成清空全部历史。

## Provider Contract

对 OM 和请求组装提供：当前 Markdown、模板、版本、遗忘代次及可靠快照读取。默认 OM 只能读取该资料作为适用背景，不能提交更新。

Mastra 的 Observer 托管是后续可选模式：它会改变管理者、工具可见性及 state signals 默认值。若将来启用，应作为明确配置完整对齐；本次默认组合不实现一个名义上默认、实际上 Observer 接管的混合模式。

## Project Structure

| 路径 | 职责 |
| --- | --- |
| `server/src/memory.rs`、`server/src/memory/` | Working Memory 权威、版本、来源关联、提交及恢复 |
| `server/src/cloud/tools.rs`、`server/src/cloud/session.rs` | `updateWorkingMemory` 工具注册与运行上下文 |
| `server/src/cloud/text.rs`、`server/src/prompts.rs`、`server/prompts/default.md` | Agent 指令组装、人格与记忆分离、模板及资料注入 |
| `server/src/memory/working_memory.rs`、`server/src/memory/forget.rs`、`server/src/memory/log.rs` | Working Memory 更新/遗忘事务与观察日志边界 |
| `server/tests/companion.rs`、`server/tests/retrieve.rs` | 档案兼容、即时更新、竞争、遗忘与重启测试 |
| `docs/glossary.md`、`docs/` | 工作记忆、档案及人格边界说明 |

新增文件应放在聚焦模块，不继续扩大现有 `memory.rs`；具体文件拆分由计划确定。

## Code Style

遵循 Rust 默认格式与现有 Rig 工具风格。现有工具向所属模块转发并将错误向上返回的写法可复用：

```rust
let memory = context
    .scope::<MemoryTools>()
    .ok_or_else(|| std::io::Error::other("memory unavailable for this run"))?;
```

工具适配器保持薄层，提交、恢复、版本与遗忘校验由记忆模块负责；不要在工具和播放确认两处各自保存 Working Memory。

## Testing Strategy

确定性测试验证工具 schema、完整替换、未改内容保留、空栏目、来源、即时提交与遗忘代次。协议测试覆盖“更新成功但未播完/被打断/断线”和进程重启，证明它独立于播放确认。

更新 `server/src/cloud/tests/real_rig.rs` 中当前保护“人格不得进入 system”的旧边界断言：验证经授权的有效人格进入 instructions，而 Working Memory 数据与 Agent 配置职责分开；固定开发者约束、默认身份回退、热加载快照、人格编辑授权和取消/恢复断言继续保留。检查实际序列化请求，不能仅以 double 读取 `view.persona` 证明模型身份配置正确。

使用隔离模型样本验证主动更新姓名/兴趣/目标、更正旧偏好、不把故事角色当用户、不制造计划完成，以及完成无相关新信息的一轮。记录实际工具调用与保存值，不能只看 spoken 输出是否说“记住了”。无可用 provider 时如实保留该项未完成，不能用 double 冒充。

## Commands

全部在仓库根目录执行：

```sh
cargo test -p server --test companion
cargo test -p server --test retrieve
cargo test -p server --lib memory::
cargo test -p server
cargo test
cargo fmt --all -- --check
cargo clippy
```

构建：`cargo build -p server`。开发运行：`cargo run -p server`。仅写规格阶段未执行上述代码验证。

## Boundaries

- Always：上游默认模板与工具参数、即时可靠提交、完整文档语义、无关内容保留、来源/版本/遗忘校验，验证真实保存结果。
- Ask first：扩展到多人/多会话，增加外部记忆服务，或改用 schema/Observer 托管/state signals 等另一套产品配置；不为本规格已经明确的默认行为反复询问栏目。
- Never：将 Working Memory 当开发者规则、编造身份、把计划自动记成完成、用旧观察覆盖新文档、为通过检查删掉竞争/恢复断言、在日志中输出私人正文或密钥。

## Success Criteria

1. 新数据目录提供上游九栏目模板；未知字段为空，当前格式的事实视图没有第二份权威；旧档案不导入并保留原文件。
2. 工具名与参数符合默认 Markdown 模式；保存完整文档，未改栏目仍在，类型错误返回明确错误。
3. 主 Agent 可主动保存 Goals、Events、Projects，不再被稳定档案范围或 1000 字符限制错误拦截。
4. 工具成功后的下一模型步骤可见新值；无需播报或播放确认，打断和重启不丢可靠更新。
5. 默认 Observer/Reflector 不写 Working Memory；激活早先准备的观察不会回滚新值。
6. 过期提交、持久化失败、遗忘竞争有明确错误及恢复测试，原值或新可靠值符合事务结果。
7. 人格编辑权限保持原有语义，有效人格作为 Agent instructions 而非 user 资料注入；默认名字与自定义名字不冲突，用户姓名与 Agent 名字不混淆。工具工作状态不从 Working Memory 反推，故事和提问不变个人事实。
8. 隔离真实模型样本与代码测试分别报告，适用服务端/workspace 检查通过。

## Open Questions

没有待用户选择的内容范围：按 Mastra 默认模板执行。结构化 schema、Observer 托管及 state signals 是后续可选配置，不阻塞本轮默认组合。
