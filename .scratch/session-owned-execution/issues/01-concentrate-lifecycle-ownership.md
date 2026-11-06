# 01: 收拢执行与交付的状态所有权

**What to build:** 在不改变现有可观察行为的前提下，为当前应答、执行结束和连接交付建立清楚的状态所有者，让后续“停止说话但保留调用”能够通过修改真正拥有生命周期的 module 实现，而不是继续散落条件判断。

**Blocked by:** None (can start immediately).

**Status:** done

- [x] 先记录并运行既有生命周期与 Job 行为测试作为基线；本票是行为保持的前置重构，不宣称新的执行存续规则已实现。
- [x] 现有状态和结束路径由实际使用的 module 持有；调用者不再重复维护相同的生命周期清理规则。
- [x] 区分已发出的工具调用、模型后续动作和应答交付的责任；本票可以保留旧取消行为，但不能新建无人持有的任务或丢弃结果的通路。
- [x] 缩小调用者必须理解的 interface；不能仅搬函数、增加纯转发 module，或预建假设中的通用框架。
- [x] 保留现有请求预算、工具权限、来源与轮次有效性、暂存提交和遗忘保护。
- [x] 既有打断响应速度、旧音频隔离、Job 独立执行、正常完成及服务端关闭行为不退化。
- [x] 保留已取得的最终听写和已确认片段；不改变确认协议、持久格式、来源标识或 Job 结果。
- [x] 通过既有真实连接 seam 验证重构，没有为新内部形状新增私有字段断言。
- [x] 删除被替代的重复实现、失效注释和无用字段；新旧状态不能同时成为权威。
- [x] 验证相关测试通过，记录改动、验证命令、结果及残余风险；不能把结构搬迁当作 depth 的证明。

## Comments

### 实现与验证（ticket 01，仅行为保持）

- 基线：`7f61bbe1a4dac7d862cefdf69a21ad2d39126954`，当前 `main`。未改父会话的词汇表、ADR、spec 或其他票；未暂存、提交、换分支或创建 worktree，未读取或修改生产数据。
- 环境起初没有 Cargo：首次 `cargo test -p server --test turn_lifecycle` 返回 127。执行 `mise install rust@stable` 后使用 Rust 1.99.1；下述所有 Cargo 命令均以 `mise exec rust@stable --` 为前缀，串行使用主工作区 `target/`，未设置其他构建目录。
- 改动文件：`server/src/response.rs`（新增）、`server/src/{cloud,jobs,lib,processors,tasks}.rs` 及本票。
- `response::Answers::start` / `AnswerRun::next` 真正持有当前 completion stream、累积应答、工具展示 ID 和正常生成结束时的 staging；处理器只消费 `Text` / `Boundary` 并转换帧，不再协调记忆 view、writer 安装、Job 归属、工具展示事件与最终文本暂存。执行事实不再成为处理器的输出协议知识。
- `TurnSlot::prepare` 在既有暂存状态所有者内集中 snapshot、generation/epoch 限定的工具句柄、档案刷新及字数保护；删除 `processors::install_writer`，收窄 `task_call` / `refresh_profile_origin` 可见性。来源、Job 归属与播完提交仍由原有 TurnSlot/确认实现持有，没有第二份权威。
- `response::background` 同时供 Job 与定时执行使用，持有 completion stream、结果累积与暂存 lease；两个调度调用者不再重复创建 TurnSlot、收集文本、取暂存或在 Drop 时撤销 late writer。Job 的真实终态/版本校验与定时成功提交仍分别留在原调用者，未抹平两者。
- `response::ConnectionRun` 持有 pipeline task/cancel token 和正常断线的清理顺序：gate 作废、暂存撤销、确认归属结束、停止并等待管线、记忆来源断线收尾。异常释放仍 abort 管线。连接调用者只建立 owner 并调用 `disconnect`，不再知道这串阶段顺序。`cloud::CompletionExecution::start` 同处持有 provider task 的创建、准备、事件接收与 Drop abort；保留 eager start 和原取消规则，没有放任旧模型在后台继续运行。
- Depth 删除测试：若删去这些 owner，处理器必须重新维护工具 ID/应答累积/正常结束暂存，两个后台调用者必须重新实现暂存失效规则，连接尾部必须重新协调管线与来源清理；这不是只删除一层转发礼仪。未引入新 trait、持久格式、布尔状态或 speculative adapter。既有纯文本清理测试随 implementation 移动，没有新添私有形状断言；既有连接测试及断言未修改。

实际命令与结果：

1. **源代码改动前** `cargo test -p server --test turn_lifecycle`：12 passed，0 failed；`cargo test`：549 passed，0 failed，1 ignored（现有显式真实模型 Job 控制验收）。基线覆盖真实 WebSocket 生命周期与完整 Job 回归。
2. 重构中 `cargo check -p server` 通过；清理移除实现后的 unused import，最终同命令通过且无 warning。`cargo test -p server --test turn_lifecycle` 再次 12 passed；`cargo test -p server cloud::tests::background`：87 passed，0 failed；`cargo test -p server real_rig_retry_wait_is_cancelled_before_next_input`：1 passed。
3. 最终 `cargo test`：549 passed，0 failed，1 ignored；`cargo build`：exit 0；`cargo clippy`：exit 0，保留既有 warning，未加 `-D warnings`。
4. 最终分别运行 `cargo test -p server --test turn_lifecycle <name> -- --exact`，其中 `<name>` 为 `hung_first_chunk_is_dropped_and_the_next_turn_answers`、`hung_later_chunk_is_dropped_after_its_first_sentence_played`、`dropping_server_cancels_a_blocked_provider_wait`：各 1 passed，0 failed。
5. `cargo fmt --all -- --check` 报告未修改的 client/provision/correction/voice_samples 等文件已有格式差异；未扩大本票去重排它们。这些文件相对源基线的 `git diff --name-only` 为空，且 `git show 7f61bbe:provision/src/autojoin.rs | rustfmt --edition 2024 --check` 对原始内容同样输出格式差异。执行 `mise exec rust@stable -- rustfmt --edition 2024 --config skip_children=true server/src/{cloud,jobs,lib,processors,response,tasks}.rs`，随后对同六文件加 `--check` 通过；`git diff --check` 通过。
6. 自行按 Standards / Spec 两轴检查实际 diff 与新增文件；遵从本次禁止子代理的要求，未发起独立审查，最终接受仍由父会话负责。

限制与 ticket 02 最小交接：本票**没有**实现跨打断/断线保留直接调用；`AnswerRun` 的旧 gate 失效及 `CompletionExecution` 的 Drop 仍取消整次本地模型/工具 run，强制 Job 和多连接策略亦未改。02 应在真正派发工具的 cloud/Rig 执行位置拆出已发调用的会话归属和后续派发许可，再改变 `AnswerRun` / `ConnectionRun` 对交付结束的处理；不能只删 Drop abort 或让整个旧模型脱离 owner 继续跑。未运行被忽略的真实模型控制样本或板上声学/播放验收；本票仅以已有主机/真实套接字 seam 证明行为回归。

### 父会话复核

- 已读取新增 response module 全文及五个既有实现的实际 diff，核对前台文本暂存、后台暂存撤销和连接清理的行为顺序；接受本票作为行为保持的前置重构，不把它视为执行存续已实现。
- 独立重新运行 `mise exec rust@stable -- cargo test`：549 passed，0 failed，1 ignored，日志为 `/tmp/ursa-ticket01-parent-test.log`。
- 对六个变更 Rust 文件运行默认格式的 scoped rustfmt 检查，并运行 `git diff --check`，均通过。未重排已证明存在基线差异的无关文件。
- 后续工单 02 必须拆开已发工具调用与旧模型后续派发的生命周期；不能仅删除 Drop 取消或放任旧模型完整后台运行。
