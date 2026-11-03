# 09: 遗忘使旧任务失效

**What to build:** 用户明确要求遗忘后，旧独立任务和待说内容不能把已删除的信息带回对话；即使旧工具迟到完成、客户端重连或服务端重启也一样。agent 说明此次保守清理会影响无关旧任务。

**Blocked by:** 02 — 取消或更改独立任务；08 — 断线和重启后保留结果。

**Status:** done

- [x] 遗忘目标明确后立即使旧 Job 的结果保存、进展、待说内容和记忆来源失效，再清除旧正文；含糊目标先澄清，不先删。
- [x] 按已确认的保守规则取消并清理所有旧 Job，包含无关任务；agent 自然说明哪些工作可能需要重新提出，不承诺撤销既有外部效果。
- [x] 旧执行迟到完成、已准备的合成片段、旧连接的 played 回执及重启恢复都不能恢复已遗忘内容；查询也不泄露旧任务正文。
- [x] 忘记后新提出的任务不受旧版本无效化影响；若持久化失败，不能虚报遗忘已经成功。Job 失效已持久化但配对记忆事务失败时，fail-closed 闭锁跨重启保留，直到该遗忘的持久删除／档案恢复完成或用户重新明确完成遗忘；不以 Job 的 `forgotten` 状态单独授权重派，也不暂存目标明文或可逆副本。
- [x] 用运行中服务端、阻塞外部工具、语音遗忘、打断和重启时序验证用户后来听到与查到的内容，包含一项无关旧任务的清理影响。

验收实证（2026-08-14，分支 `bg-tasks-09-implementation`）：

- jobs 失效落盘后、正文删除前崩溃：`memory::tests::restart_after_persisted_job_invalidation_does_not_recall_undeleted_text` 在意图已 fsync、来源尚未删除时停住并重新 `open`。重启后 recall、下一轮上下文和 jobs 查询都不含旧听写「帮我查明天上海到北京的航班」、旧应答「记下了，明天上午十点有一班 CA1234。」或旧目标「查询明天上海到北京的航班」；待说结果也不会再被领取。工具结果本身是失败，不称已忘记。
- jobs 写失败：`memory::tests::a_failed_job_write_leaves_memory_unchanged_and_reports_failure` 占住 `jobs.json.tmp`。forget 返回失败，memory 仍可 recall 旧听写，job 目标仍在。
- 无关 Job 已有待说结果：`cloud::tests::background::forgetting_drops_an_unrelated_result_that_was_already_waiting_to_be_said` 先让广州到成都的火车写出「下周五下午两点有一班 G1842。」并进入 deliveries，再遗忘上海到北京。随后 quiet 不说 G1842，jobs get 不含该结果和目标，旧连接的 played 没有把它写入 memory.json，重启后仍不说。
- 已完成 Job 的失败原因：`jobs::tests::forget_clears_a_finished_jobs_error_and_a_later_job_keeps_its_own` 遗忘后 list 不含「航班接口超时」；遗忘后新 Job 的「目的地不存在」仍可查询，重启后也一样。
- 失败说明：jobs 写失败时正文不动。意图写失败时正文仍在，但旧 Job 已失效且不撤回；pending deletion 或 profile recovery 失败时不释放派发闭锁。正文删除写失败时意图还在，本次工具仍报失败，已发生的外部效果不撤回；下一次 open 在对外可读前完成同一删除。
- 跨 completion fail-closed 与重启：`memory::tests::failed_memory_intent_keeps_dispatch_closed_after_restart_until_retry` 真实调用 `MemoryStore::forget` 并在意图写入前阻断 rename；Job invalidation 已落盘、旧来源仍在。按生产顺序重新打开 MemoryStore 与 JobStore 后，旧目标和其他目标都不能派发；不同 source/profile 选择的遗忘重试不能清闭锁。`unrelated_profile_recovery_cannot_release_a_failed_forget_hold` 还验证 source-only 遗忘在无关档案 P 提交后，可用 `expected_profile=P, profile=P` 按 no-op 方式完成同一来源删除、保留 P 并恢复派发；实际档案变更仍需匹配其原授权。`failed_pending_deletion_keeps_cross_completion_dispatch_closed` 和 `failed_profile_recovery_keeps_cross_completion_dispatch_closed_without_goal_staging` 也验证重启时先恢复记忆、Job 闭锁仍在，恢复同一删除后才放行。`failed_job_release_marker_clear_remains_closed_after_restart` 阻塞最终 Job marker 清写，验证文件重启后仍拒绝 start，并可由已完成的记忆删除恢复闭锁。`unrelated_profile_recovery_cannot_release_a_failed_forget_hold` 覆盖意图失败后普通前台 profile_commit 恢复及参数校验失败，旧来源仍在、闭锁不释放。Job 与 Memory 文件均不暂存旧 goal 明文。`forget_and_finish_serialize_without_memory_jobs_lock_inversion` 用 barrier 验证并发完成与遗忘的唯一授权顺序。完整遗忘成功仍由原测试验证同轮重派。
