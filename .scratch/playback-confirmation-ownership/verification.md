# 打断结束应答：实施验收

四张工单已完成。批准规格提交为 `aca1c40`，代码基线为 `b17c080`，集成实施提交为 `735af96`。收尾提交删除纯转发方法、澄清阶段说明被打断后不补说的提示词，并记录本次验收。

## 行为与覆盖

| 工单 | 已验证的行为 | 主要回归位置 |
| --- | --- | --- |
| 01 | 内联和独立结果说明被打断即结束，零确认也不重新排队；完整查询、有效迟到确认、多连接优先及最终结果首次说明保留 | `server/src/playback/tests.rs` 的 dedicated/inline interruption、late confirmation、interrupting_progress；`server/src/cloud.rs` 的后台与跨连接场景 |
| 02 | 重连、另一连接和服务端重新打开都不恢复已结束说明；旧来源、观察、完整结果保留；真正未说明结果仍首次说明 | `ended_result_does_not_restart_on_any_connection_or_server_open`、两个 legacy 兼容场景、`ambiguous_or_corrupt_legacy_data_is_rejected_before_any_startup_recovery_write`、首次说明写入故障场景 |
| 03 | 累积确认完整接纳再保存；首句和中段故障、重复确认、相同正文的不同片段、断线重试、遗忘、关闭与最终提交正确 | `live_cumulative_ack_retries_its_entire_range_before_final_commit`、`final_commit_retries_after_memory_or_text_failure_without_repeating_speech`、其余 recording/identity/forget/shutdown 场景；真实文件持久化回归 |
| 04 | 明确取消和改目标实际生效；只停说和换话题不误取消；指代不明先澄清；完成竞争和保存失败照实答复 | `server/src/cloud.rs` 的取消/替换/澄清连接回归；显式运行的 `live_conversational_job_control` |

确认 module 拥有宣布片段、累积确认、待保存事实和最终完成条件。已听记忆与完整 Job 结果不再共同扣除余文。运行时余文正文、逐句 Job 游标、前缀匹配、回滚、暂缓交付和跨文件余文对账已删除。保留的当前应答片段信息只用于确认；旧余文字段只供一次兼容校验，不参与运行时续说。

## 旧数据兼容

新记录明确保存首次说明生命周期，不从原话推导进度。旧记录在任何启动恢复写入之前执行只读校验：

- 有可靠来源归属证明已经开始的说明，不再主动恢复。独立说明零确认也可用原来源识别。
- 明确早于最终结果的阶段进展来源不吞掉最终结果；普通已完成对话历史不妨碍真正未说明的完整结果首次说明。
- 旧版零确认内联说明可能只有普通来源，没有 Job 归属。无法可靠区分“已经开始”与“从未开始”时，返回包含 Job/source 身份的明确错误；相同时间关系、无法匹配的旧正文及损坏记录也明确失败。测试覆盖普通来源早于 Job 创建的情况。
- 拒绝场景包括 InProgress 来源和另一个仍运行的 Job，断言两份原始 JSON 的字节完全不变。没有重置数据、迁移数据库或生成运行时恢复文档。

因此部分归属不明的旧数据需要人工判断后才能使用；实现不会猜测着补说或丢掉结果。本次未读取或改写生产运行数据。

## 最终检查

所有 Cargo 命令串行使用主工作区缓存及 `/tmp/ursa-playback-ticket-cargo.lock`。集成前对 server 包做过一次清理重编译，避免隔离 worktree 共用缓存时的旧产物影响。

| 命令 | 结果 |
| --- | --- |
| `cargo test -p server --lib interrupting_progress_keeps_job_running_and_offers_its_final_result_once` | 1 passed |
| `cargo test -p server --bin server interrupting_a_progress_never_resumes_its_tail_before_the_final_answer` | 1 passed |
| `cargo build` | 状态码 0 |
| `cargo test` | 541 passed，0 failed，1 ignored |
| `cargo clippy` | 状态码 0，保留现有 warning，未使用 `-D warnings` |

最后一项 ignored 是需要显式联网运行的真实模型验收，已另行执行。集成及收尾的检查日志在 `/tmp/ursa-playback-integration-*.log`、`/tmp/ursa-playback-review-*.log`，汇总在 `/tmp/ursa-playback-review-checks.json`；这些是临时产物，本文件及仓库中的测试保留可审阅依据。

早前独立控制 worktree 曾出现 16 个播放测试失败；不能据此宣称是基线缺陷。干净基线通过，在主工作区锁定缓存并重编译后的完整集成和收尾检查均通过。具体历史记录保留在[真实模型验收记录](../../server/tests/job_control_live.md)。

## 独立审查

- **Standards**：没有确认的文档规则违规。发现一个纯转发的 Middle Man 建议，已删除 `settle_claimed_delivery`，调用方直接使用现有完成方法。Depth 以调用者需要协调的状态减少衡量。
- **Spec**：初次报告称阶段进展会自动重播。复核实际调用后撤回：该场景只上报一次 progress，后来到达的是最终结果；TTS 合成计数包含打断前已经排队的句子，不能当成打断后的客户端播放。两个真实连接回归再次通过，审查最终结论为 No issues / OK。

独立审查者能读取当前源码，但无法通过其 shell 重新获取完整提交差异；提交范围和差异由主代理核对。两条审查轴分别保留，最终均无未解决的已证实问题。

## 实际模型与限制

使用生产对话 agent、默认提示词、真实 WebSocket 和隔离 Job 文件，显式执行无业务副作用的模型矩阵。语音、后台执行及观察使用本地替身，不连接业务 MCP。最终集成样本 10/10 状态检查通过，并逐条审阅了澄清、失败及外部完成效果的答复；可复现入口和早前失败记录见[真实模型验收记录](../../server/tests/job_control_live.md)。

模型早前出现过重复派发、猜测多任务指代和未查询就声称已查状态；修订提示词后最终样本通过，不能推导所有表达或后续模型版本都稳定。确定性工具接线测试与这组理解能力样本分开记录。

尚未实测语音板上的实际播放与声学打断体验。主机协议回归不替代板上验收。断线后的记录重试仅保存已接纳事实，不播放音频、不提交前台变更；关闭会取消未完成重试，也不承诺尚未持久的确认可跨进程崩溃恢复。
