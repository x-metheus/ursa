# 04: 快结果接在当前应答

**What to build:** 用户交给 agent 的独立任务很快有了真实结果，agent 能顺着当前话题直接说出；同一个结果不会随后再作为另一段主动应答重复出现。

**Blocked by:** 03 — 晚到结果自然接上。

**Status:** done

- [x] 本轮应答尚可接续时，实际进展或完成结果可接在当前应答里；对话 agent 可先给真实确认语，不为等结果无界占住这一轮。
- [x] 当前轮结束、用户开口与 Job 完成的先后顺序均正确：本轮不能再说时，结果留待后续自然应答；用户打断只停止说话，Job 不迁移、不重启。
- [x] 同轮与后续交付领取同一结果，一项外部目标只实际执行一次；音频片段的 played、记忆来源和结果查询互相对应，不双播。
- [x] 用受控的快完成、晚完成和同时打断时序，从运行中服务端 WebSocket 边界验证用户听到的完整结果、外部效果次数及后续不重复。

## 验证

`server/src/cloud.rs` 的 `jobs` 模块（运行中服务端 + 真实 Rig 工具调用 + WebSocket 客户端 + 可控模型/合成/外部工具替身）：

- `a_fast_result_is_said_in_the_same_reply_and_never_twice`：确认语先说出，同一应答接上真实结果；played 后没有第二段应答；记忆来源带 job 且不是听写；之后再查询仍能答出，外部调用 1 次。
- `a_result_that_has_not_arrived_when_the_reply_ends_is_said_later`：`jobs get` 的有界等待到期时返回真实 `running`，本轮结束后结果作为普通应答自然说出，且只说一次。
- `interrupting_the_fast_result_keeps_the_job_and_says_it_later`：打断只停止这一句；未确认的结果不被记成已听到，也不挂到被打断的应答；Job 不迁移、不重启，结果随后自然说出，外部调用仍 1 次。
- `a_confirmed_result_sentence_is_not_said_again_after_an_interrupt`：同轮结果的第一句已收到 played 后打断，已听到的那句不再重说，只有未确认的尾段留待后续自然应答；被打断的应答记忆里只有确认过的句子并带着它报出的 Job。
- `reading_a_result_without_saying_it_leaves_it_owed`：下一轮只读到结果却没说出时，结果仍待说并随后自然说出一次；只读过结果的那轮记忆不挂这个 Job，外部调用仍 1 次。
- `a_confirmation_after_the_interrupt_clear_keeps_the_result_sentence`：played 与按键/上行打断竞争、确认落在 clear 之后时，用户听到的结果句仍记入对应已中断记忆来源并带上它报出的 Job，同一 Job 只留未确认尾段待说；已听句不重说，外部调用 1 次。
- `an_old_claim_is_not_settled_by_a_later_turn`：上一轮 `jobs get` 领取的结果不会被下一轮与结果无关的 played 结清或归属，结果仍作为普通应答说出一次。
- `a_reply_that_only_echoes_the_answer_sentence_still_owes_it`：把结果句嵌在别的句子里说（分句边界不成立）不算说过，结果仍待说；已播证据只认整句在分句边界上出现。

多 Job 同一次确认的部分进度回滚，在本 worktree 用 JobStore 与 `record_heard_result_segment` 验证，尚未并入集成分支：

- `a_partial_rollback_keeps_the_heard_sentence_for_every_withheld_job`：job-1 的进度已落盘、job-2 与回滚都因 `jobs.json.tmp` 失败时，两个 Job 都被 withhold，已听句留在记忆里。200 ms 重试只把 job-2 收到尾段，不停写、不撤回句子。重启后 `reconcile_deliveries` 把 job-1 缩到未听尾段，不重说已听句。两边尾段都已与来源一致后，再重试才解除 withhold 与停写。
- `a_withheld_jobs_own_write_does_not_release_another_withheld_answer`：一个 withheld Job 自己写入成功不会解除另一个 withheld Job 的停写；只有磁盘仍欠文本已经等于这次要保留的文本，且它是最后一个 withhold 时才放行。失败写入不改仍欠文本，也不清停写。无关 Job 在 `state.error` 且未被 withhold 时写不进去，不作为解除停写的证据。
- `a_heard_sentence_names_every_job_it_accounted_for_after_restart`：同一次确认先给 job-1、job-2 记上来源，再把「查到了。」写入记忆；进程在任何进度写入之前退出。重启后两个 Job 的来源都还在，`reconcile_deliveries` 只留下各自未听尾段，不重说已确认句。
- `an_old_memory_file_with_one_job_still_narrows_that_answer`：只有旧 `job` 字段、没有 `jobs` 的 memory.json 仍能打开，并按该字段把对应 delivery 缩到尾段。
