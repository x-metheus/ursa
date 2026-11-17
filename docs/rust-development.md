# Rust 开发、验证与构建缓存

本文约定如何在保留验收要求的同时，控制 Rust 开发中的编译、链接、测试运行和磁盘成本。根目录的[项目指南](../AGENTS.md)和[服务端指南](../server/AGENTS.md)是执行入口。

## 先选择目标，再过滤测试

`cargo test` 包含编译和运行两个阶段。测试名过滤器传给测试程序，只减少运行的测试；它不能代替 Cargo 的包和目标选择，也不能保证免除该目标的编译、代码生成和链接。

本仓库的 `server` 同时包含库、二进制及多个 `server/tests/*.rs` 集成目标。每个顶层集成测试文件会成为独立测试 crate 和可执行文件；集成测试还会触发包内二进制构建。新增文件和通用测试辅助模块的成本，应与新增断言的数量分开考虑。

根 workspace 使用主机工具链，不包含独立 `esp` 工具链的固件，也不构建管理页；界面变更用 `cargo test -p ursa-ui` 验证。不要因服务端局部改动扩大为全部平台或全部 feature 的构建。

| 修改位置或目的 | 开发中优先执行 | 扩大验证的条件 |
| --- | --- | --- |
| 服务端库内记忆/持久化逻辑 | `cargo test -p server --lib memory::`，必要时继续收窄到具体测试 | 涉及调用方、共享状态或跨模块行为时运行包测试 |
| 服务端云适配/模型请求 | `cargo test -p server --bin server cloud::tests::real_rig`，继续收窄到实际模块/测试 | 涉及协议与持久状态时补相应集成目标 |
| 单个协议集成场景 | `cargo test -p server --test session_memory`，选择目标后附加实际测试名 | 变更影响多个场景时选择对应目标，阶段结束再运行包测试 |
| `protocol`、`ui`、`provision`、`loopback` | 如 `cargo test -p protocol`，按实际包与测试替换 | 共享接口变化时检查调用方并运行根 workspace 测试 |
| 仅需类型/编译检查 | `cargo check -p server --lib` 或 `--bin server` | 不能替代行为测试或交付二进制构建 |
| 只修改文档、注释排版或运行记录 | 检查差异、链接、路径和命令；Rust 文档代码样例有变化时按需选择 `cargo test -p server --doc` | 不默认重跑包或 workspace 测试 |

`provision`、`loopback` 的实际包名分别是 `ursa-provision`、`ursa-loopback`，界面包名是 `ursa-ui`。命令中的模块过滤器要以目标内实际测试名为准；过滤到 0 个测试不算验证通过。`--all-features`、`--all-targets` 和 `--release` 均不作为日常默认扩大项。

## 按变更递进验证

1. **开发切片：** 用相关目标中的行为测试完成 RED/GREEN。编译失败不算行为 RED。能够复用既有场景时扩展原测试，避免为同一个不变量反复新增近似案例。
2. **阶段收口：** 行为与调用方基本稳定后运行受影响包。共享协议、持久化/遗忘/恢复、播放确认、授权和外部效果不重放等变更，补足对应跨层验证。
3. **最终冻结：** 在待交付源码与 feature/profile 固定后运行适用的根 `cargo test`、格式和 lint；需要生成可运行或交付二进制时执行构建。提交/合并前的根测试要求保持不变。

阶段测试与最终测试可以在同一份冻结源码上合并安排。没有源码、依赖、feature、profile 或验证结论变化时，沿用已记录的通过结果，不因为文档补字、报告改名、审查回复或换 agent，再执行同一套全量检查。

直接运行相关行为测试已经包含该测试目标的编译。不要默认串联相同目标的 `cargo check`、`cargo test --no-run`、包全测、根全测和 `cargo build`；每条命令都应对应独立的验收目的。`cargo check` 不执行最终代码生成，可能漏掉只在代码生成阶段出现的错误；它适合快速编译检查，不是测试通过的替代证据。

记录时分开写：

- Cargo `Finished ... in ...` 所报告的构建阶段时间；
- 各测试程序 `finished in ...` 的运行时间；
- 外层实际命令总耗时，以及锁等待、在线请求和退避等待。

不能把测试运行、等待子任务或未记录的会话空档都归入“Rust 编译”。多任务的重叠时间不能简单相加成总历时。

## 测试按覆盖价值保留

优先保留能防止实际错误的行为测试：消息序列与真实序列化、执行授权、播放确认、写入失败、遗忘、重启、版本竞争和不重放。这些边界不同，名称相近不代表重复。

以下情况需要审查，而不是自动增加测试：

- 同一个输入/状态/断言仅换名称或包装函数，未覆盖新的失败边界；
- 只断言私有实现细节、源码片段或固定字面量，不能说明对外行为；
- 可以在已有集成场景加断言，却新增独立集成目标及重复启动/重启/长等待；
- 用真实时长等待验证可由受控时钟、通知或确定性调度表达的逻辑；
- 只需核对时间戳、参数或错误字段，却启动整段失败会话，并且没有断言其中的长等待/取消结果。

测试搭建范围应与要证明的行为匹配。少量完整管线测试负责接线和跨层行为，纯参数/回调验证使用对应层的最小场景。UI 测试等专用开发依赖也会进入 Cargo 构建图；生产 dependency 有 feature 开关，不代表默认测试没有引入其测试后端。调整这些边界前，应检查实际 feature 和测试目标，不能用跳过有价值场景换取更少产物。

删除或合并前必须明确替代覆盖，不能靠跳过测试、删除安全断言或放宽阈值缩短时间。测试数量和代码覆盖率都不能证明评估器入口已经接通；在线评估器应先离线验证初始化、错误/取消计数、准备到消费的生命周期，再在同一总预算内做最小在线烟测与正式样本。在线失败和重跑都计入原预算。

## 固定构建条件，复用缓存

- 保持工具链、feature、profile、`RUSTFLAGS`、目标架构和链接设置稳定。这些条件变化可能产生新的编译单元、链接产物和增量缓存；同一个 `target/` 不代表所有命令都共享同一份产物。
- 开发配置保留调试信息，增量缓存用于换取后续编译速度；本仓库 release 的 `debug = 0`、`incremental = false` 和符号裁剪见[根 Cargo.toml](../Cargo.toml)。不要为缩小一次验证的磁盘占用而静默改变开发调试能力。
- 附加 worktree 按项目指南使用主工作区绝对 `CARGO_TARGET_DIR`，共享缓存的 Cargo 构建顺序执行。一个任务负责构建，其他只读任务复用结果，避免每个 agent 自行全量构建。
- 不通过反复调整 `codegen-units`、添加无关 feature、修改时间戳或 `cargo clean` 来强制刷新。特殊构建隔离如确有必要，应记录理由、配置、实际产物身份和空间代价；不能变成每个切片的默认操作。
- 共享 target 切换源码时核对构建来源及实际测试目标；出现可疑的 `Fresh` 或测试列表不符时，先查明产物身份，不用反复重建碰运气。

## 测量空间后再处理

只读检查：

```sh
du -h --max-depth=2 target
df -h .
```

重点区分 `debug/deps` 的库和可执行产物、`debug/incremental` 的增量缓存、`debug/build` 的构建脚本产物以及 `release/`。目录总量包含历史构建，单次快照不能证明全部由当前任务新增；按文件相加的逻辑大小也不等于去重后的实际磁盘占用。

常规验证不清缓存。清理属于单独的空间维护操作：先说明范围、可释放量和后续重编译代价，只在任务明确包含清理或已有授权时执行。优先考虑 Cargo 提供的包级清理；全量 `cargo clean` 会丢失大量可复用产物，不应作为测试失败或疑似缓存问题的默认修复。不要手工删除或修改 Cargo 内部文件。

需要定位下一次**本来就要执行**的构建成本时，可在原命令上加 `--timings`，保留 Cargo timing 报告；不要为了获得性能数据额外制造一次冷构建。

## 依据

- Cargo [`test`：过滤器与目标选择](https://doc.rust-lang.org/cargo/commands/cargo-test.html)。
- Cargo [集成测试目标与独立可执行文件](https://doc.rust-lang.org/cargo/reference/cargo-targets.html#integration-tests)。
- Cargo [`check` 与代码生成的区别](https://doc.rust-lang.org/cargo/commands/cargo-check.html#description)。
- Cargo [构建缓存布局](https://doc.rust-lang.org/cargo/reference/build-cache.html)。
- Cargo [profiles、调试信息、incremental 与 codegen-units](https://doc.rust-lang.org/cargo/reference/profiles.html)。
- Cargo [`clean` 的清理范围](https://doc.rust-lang.org/cargo/commands/cargo-clean.html)。
- 本仓库[记忆任务执行复盘](research/memory-task-execution-audit.md)：一次实测及其统计限制，不作为所有构建的固定耗时承诺。
