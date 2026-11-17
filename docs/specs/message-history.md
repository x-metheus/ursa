# Spec: Message History 按 Mastra 对齐

最新范围：无需旧数据迁移。移除旧 SQLite 序号回填与自动升级要求；新库直接初始化，不支持的旧格式明确拒绝并保留原文件。当前格式可靠恢复、来源追溯与下述消息输入契约保持。

状态：规格已批准；M02–M08 已分段实现并通过 Checkpoint C 全量检查和独立审阅，[输入契约](message-history-input.md) 已获用户确认并冻结。M09 旧 SQLite 升级证据保留为历史记录；R0 以直接初始化及明确拒绝旧格式取代升级。M23 已把生产默认切到当前 MessageHistory + Working Memory + thread OM 组合；M24/M25 的跨层遗忘与本地基线通过，M26 隔离评估入口已合入主线。旧 document/JSON 路径退役属于 M28。Module id：`message-history`。依赖：无。范围依据：能力地图、[设计审计](../research/mastra-memory.md)。

## Objective

建立服务端权威的消息历史，承担 Mastra Message History 的持久化、装载、去重与工具配对职责，为 Working Memory 和 OM 提供统一来源。原话 recall 继续使用现有实现，不增加语义检索。

用户明确要求三层按 Mastra 设计。本规格以固定提交 `22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc` 为行为参照；既有“只把原话送入观察、原始工具结果排除在外”的设计由本规格及 OM 规格替代。

## Tech Stack

Rust edition 2024；现有 Rig 0.44、Tokio、Serde、rusqlite 0.32；继续使用现有模型路由、tokenizer 和 SQLite。具体解析版本以 Cargo.lock 为准。不开启新 npm 运行时、embedding 或向量存储。

## Reference Behavior

参考 [Mastra Message History](https://mastra.ai/docs/memory/message-history) 和[固定源码](https://github.com/mastra-ai/mastra/blob/22b24cc40ad2923b22e11cfa2b5264b4ae0f1ffc/packages/core/src/processors/memory/message-history.ts)。

1. 保存非 system 的正式消息投影，包含用户、assistant、工具调用/结果等 parts；过滤不完整调用及仅供内部处理的标签。不会将完整开发者提示词或网络封装当成对话记忆。
2. 每项有稳定消息 ID、持久化顺序、创建时间、角色、内容及来源/执行关联。重试或客户端重复输入按 ID 幂等，不能仅按文本去重。
3. 客户端发新输入，服务端加载历史；当前输入只出现一次。后续新增内容不能改变既有消息的创建顺序。
4. OM 关闭时默认最近 10 条消息，工具消息同样计数。保护调用/结果关联，不将 10 条解释为 10 轮。
5. OM 开启时由 OM 的已激活边界装载未观察消息；不再额外叠加普通最近 10 条装载器。历史存储职责继续生效。
6. 从模型窗口退出不删除存储记录。回读和分页不得因当前窗口边界失去原文。

## Ursa 的语音与执行映射

- 一台服务端使用一个稳定 thread 和一个稳定 resource；断线、重连、重启沿用同一身份，不增加产品侧会话列表。
- 最终听写即用户消息依据，即使之后应答失败或断线仍保存。
- 已确认播完的片段构成“用户已听到的 assistant 文字”。未确认生成文字若为内部执行留存，必须有明确交付状态，并从已听原话投影中排除；不能无标记进入后续对话，冒充用户已经听到。
- 工具请求、已取得结果与真实终态进入消息历史，不等待语音播完。这些记录不是用户听写，也不等于结果已经播报。
- 分段应答、播放确认、工具 ID 和 Job/直接调用 ID 保持关联；多个内容相同的真实片段不能被误去重。
- 加载旧消息只构建模型资料，不重发工具、恢复旧语音或自动续跑旧执行计划。
- 人格是主 Agent 的配置，可靠生效后进入 instructions，不作为消息历史中的 user 发言或 OM 原始来源；具体边界见 [Agent Instructions 审查](../research/agent-instructions.md)。人格编辑与工具执行授权继续由各所属模块判断，Working Memory 则作为资料独立提供。

## Provider Contract

本模块向下游提供以下逻辑契约，Rust 类型与聚焦模块路径在计划阶段确定：

- **消息快照**：给定稳定会话及边界，按确定顺序读取消息；返回消息 ID、版本、时间、parts、交付/执行状态和来源关联。
- **增量追加/更新**：同 ID 的新确认或真实结果可以推进版本，但不能用过期内容覆盖较新状态；持久化失败不能先声称成功。
- **分页与范围读取**：支持按稳定顺序或消息 ID 范围回读；不能依靠易受追加影响的裸数组下标表达覆盖范围。
- **已观察范围**：OM 记录的是模型实际处理且已经激活的消息版本/parts 范围；生成结果不提前推进可见边界。
- **Working Memory 来源**：接受真实存在的最终听写或其他适用消息 ID，供更新事务记录依据；不向主 Agent 强制暴露额外非 Mastra 更新参数。
- **遗忘代次**：读取、追加与派生提交必须验证当前代次；删除后的旧快照不能重新写入。

消息 parts 保留工具配对。单个超长文本/结果可在模型输入中分页或分块，但存储保留经正式投影的原文，返回明确范围。未完成调用不伪装成成功结果，也不因历史配对要求重新执行。

## Persistence and Compatibility

沿用现有存储适配，在 SQLite 事务中保存消息与必要索引。继续兼容已有原话来源 ID、片段、状态、Job 关联、覆盖和遗忘记录，不生成虚假的旧工具交互。

新库直接创建当前格式与稳定身份；不支持的旧 SQLite 和 JSON 文件明确拒绝并保留原字节，不进行序号回填、导入或转换，不在读取失败时用空库遮蔽旧数据。当前格式的事务、遗忘与故障恢复继续生效。

新消息历史与现有原话 recall 共用来源关系。首次接入不会改变 recall 的搜索算法、分页参数和精确 ID 删除语义。

## Project Structure

| 路径 | 职责 |
| --- | --- |
| `server/src/memory.rs`、`server/src/memory/` | 消息/原话关联、持久化、历史装载与恢复；新增聚焦模块在此目录 |
| `server/src/cloud/text.rs`、`server/src/cloud/budget.rs` | Rig 消息适配、完整请求测量和执行消息采集 |
| `server/src/playback/`、`server/src/execution.rs` | 已确认片段与真实执行状态接入 |
| `server/tests/session_memory.rs`、`server/tests/retrieve.rs` | 协议、重启、recall 与遗忘回归 |
| `docs/glossary.md`、`docs/` | 增加“消息历史”等必要术语与最终行为说明，不混淆原话记忆和内部工具交互 |

## Code Style

遵循现有 Rust 格式与错误路径。持久化更新沿用先构造候选、成功后提交的写法；现有 `batch.rs` 示例：

```rust
let mut next = doc.clone();
next.prepared = Some(candidate);
commit(&memory.store, &mut doc, next).map_err(|error| {
    format!(
        "memory persistence failed: {error}; the 观察 batch was not prepared and no 原话 was marked covered"
    )
})?;
```

新增命名用 `MessageHistory`、消息 ID、来源 ID、交付状态等明确概念。注释解释边界与恢复原因，不重复流程。

## Testing Strategy

使用现有 Rust 单元测试与协议集成测试；新增固定消息序列作为 Mastra 对照样本，覆盖用户、assistant、工具配对及稳定顺序。断言实际序列、角色、ID 与保存内容，不能只断言条数。

本模块的确定性行为不依赖真实模型；三层集成阶段另使用隔离 provider，验证模型实际收到的消息。测试不读取生产数据、`.env` 或真实工具凭据。

## Commands

全部在仓库根目录执行：

```sh
cargo test -p server --test session_memory
cargo test -p server --test retrieve
cargo test -p server --lib memory::
cargo test -p server
cargo test
cargo fmt --all -- --check
cargo clippy
```

开发运行：`cargo run -p server`。构建：`cargo build -p server`。已执行的阶段性验证与实际通过数量见 实施清单；尚未执行的后续验收不由这些结果代替。

## 阶段 B 的实现接点

- [MessageHistory](../../server/src/memory/history.rs) 通过 [MemoryTools/PromptView](../../server/src/memory.rs) 进入现有 host 上下文；`for_run` 绑定运行身份，`page` 有界读取，`request`/`finish` 记录事实。模型参数不包含来源、运行或遗忘代次；默认缺失句柄明确失败。
- [SQLite 投影与工具记录](../../server/src/memory/store/history.rs) 和 [存储事务](../../server/src/memory/store.rs) 共用原话 authority。正式页只包含完整工具对，未完成请求继续保存在原始表；页游标是快照，不是增量变更订阅。事务内核验持久化代次及来源，删除时同源工具记录一起移除。
- [DirectCalls](../../server/src/direct_calls.rs) 接入现有直接外部工具持有者；新格式下请求可靠保存之后才启动 body，本地未发出拒绝不会进入返回事实队列。执行结果保存失败保留真实终态与原始输出，标记 `history_status=unconfirmed`，不会据此重试。长成功/错误输出通过既有 `direct_calls get` 页读取。
- 重启只读取记录，不恢复直接调用、旧模型或语音。`not_spoken` 工具交互不成为已确认 assistant 原话；语音回归、消息句柄回归及真实请求用例见 任务清单 Checkpoint B。

## 阶段 C 的实现接点

- Job 和定时目标在原持久化接受/staged 提交中记录宿主来源。`response::background` 在模型运行前创建独立执行来源及 origin，不把保存目标变成新听写。父来源与执行来源的遗忘扩展、工具行和 origin 清理使用同库事务；意图快照冲突在删除前失败，原始选择指纹使重开后重试仍可恢复。
- `BudgetHook` 对正式新格式的 Job/定时执行记录请求与原始终态。宿主 effect 身份区分同运行重复 Call ID；skip 不记录为执行，取消没有结果就保留 raw pending。请求未可靠保存不 poll body，终态保存失败不改写实际结果。
- [窗口与覆盖](../../server/src/memory/history/window.rs) 提供 Recent 和 After 两种显式宿主选择。Recent 先排当前 User，再取 10 条正式投影候选并过滤孤立工具半边；After 不叠加 10 条，按 ID/版本/parts 覆盖返回新内容。默认路径未切换。
- [范围读取](../../server/src/memory/history/range.rs) 与 [SQLite 读取](../../server/src/memory/store/history.rs) 支持按 ID 回读及连续覆盖后的有界字符页；单消息游标不代表全局观察。跳过已完整覆盖的同版本正文，页只推进实际返回范围，EOF 后追加仍可继续。
- [模型适配](../../server/src/cloud/text.rs) 保留 native 工具角色与真实终态。部分 JSON 明确作为文本片段，参数则使用准确完整 call 作为协议依赖；完整依赖计入实际请求预算，不计作 OM 新范围。元数据不复制正文或旧生成前缀。

已冻结的数值、配对、范围与预算规则见 [输入契约](message-history-input.md)。当前格式初始化与恢复见 [存储与恢复协议](working-memory-storage.md)；M09 旧格式升级要求已撤销。M16 等后续阶段负责新 OM 消费，M23 负责组合启动接入，M24 负责完整跨投影遗忘；这些仍未完成。

## Boundaries

- Always：服务端权威、稳定 ID/顺序、工具配对、语音交付区分、写入与恢复测试、完整模型请求预算检查。
- Ask first：新增外部存储/服务、扩大到多会话或多人身份、删除现有真实用户数据；当前格式初始化及恢复属于任务范围，不另重复请求设计许可。
- Never：把生成完成当播完、把工具结果当用户发言、重放已执行工具来补历史、丢弃失败证据、记录密钥或在日志输出原始私人消息。

## Success Criteria

1. 最终听写、确认片段、工具请求/结果各自按真实角色与状态保存；同 ID 重试幂等，同文本不同 ID 均保留。
2. 断线、重连、重启不创建新的消息权威，不丢原话或重放外部效果。
3. 无 OM 的固定样本按消息计数装载最近 10 条；工具边界的结果与参考行为一致。
4. OM 模式按自己的覆盖边界装载，每条新消息仅出现一次；关闭普通 10 条二次装载。
5. 超长工具结果可分块处理，原文与配对关系不丢；不存在调用没有依据的成功结果。
6. 打断后只将已确认文字视为用户听过；工具已完成与已播报状态独立。
7. 遗忘删除消息及派生引用，旧后台/播放写入不能复活；失败与重启恢复均有回归。
8. 现有 recall 的原话查询、分页、来源 ID 与删除接口兼容；适用服务端与 workspace 检查通过。

## Open Questions

没有需要用户选择的功能分支。Mastra 默认与必要语音适配已明确；具体 Rust 类型、表布局和初始化步骤在本规格获批后的计划中确定。
