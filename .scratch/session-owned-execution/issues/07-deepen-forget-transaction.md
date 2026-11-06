# 07: 集中遗忘事务与恢复

**What to build:** 用户明确遗忘后，正常删除和失败恢复执行同一份已授权操作；Job、保留的直接调用和迟到结果都不能恢复被遗忘内容。删除、档案恢复和安全重新允许派发的顺序由一个真正拥有事务责任的 module 管理。

**Blocked by:** 03 — 根据新话更正、继续或取消工作。

**Status:** done

- [x] 在真实对话中确认范围与授权后立即遗忘，不等待应答播完；含糊范围仍先澄清。
- [x] 集中旧工作失效、删除意图、来源与派生内容删除、档案恢复、版本推进和派发重新放行的顺序与恢复资格。
- [x] 正常删除与恢复使用同一套删除规则；不能继续在多个调用者维护重复转换或阶段判断。
- [x] 用户授权与来源选择保持清晰，不建立通用事务框架或又一套单文件持久化实现。
- [x] 保留直接调用返回结果、旧模型后续动作、Job 完成、旧确认和旧暂存均不能恢复被遗忘正文或档案信息。
- [x] 用确定性竞争验证遗忘与工作完成具有一致授权顺序，不产生记忆与 Job 锁互相等待的循环。
- [x] 遗忘部分落盘后失败时如实报告；事务未完成前不能错误允许旧工作或新 Job 派发，重启不能解除闭锁。
- [x] 已持久的删除意图恢复同一操作，不静默扩大范围或改成新请求；档案人工编辑冲突保留较新内容并明确报错。
- [x] 覆盖内存可见但目录同步失败、幂等重试仍需核对、无法核对停写及恢复后安全放行；单文件职责仍由既有持久化 module 负责。
- [x] 保留现有 JSON 格式、来源标识、观察关联、完整 Job 结果中未被授权删除的内容，以及无关的有效档案信息。
- [x] 取消与遗忘不假称撤回已发生的外部效果，也不能因为远端不可撤回就让本机旧正文重新可用。
- [x] 最高连接 seam 验证删除后查询与后续对话；仅在无法确定性覆盖提交窗口时使用必要的真实文件内部故障注入。
- [x] 相关回归和结构检查通过；调用者不再持有事务的阶段编排，不能只把多个旧方法包装为一个转发入口。

## Comments

- UTC start: `2026-11-06T11:17:17Z`; clean baseline `6f5fd096825ef7438a2254ea04d74bc8979a36cd`. Single shared-checkout writer; no staging/commits, worktrees, live providers or production data. Read complete parent spec, ticket, repository rules, required ADRs and design/TDD/implement skills. Approved verification seams: existing real-WebSocket integration and existing necessary real-file fault hooks; behaviour-preserving deepening uses existing passing regressions, with RED only for a newly demonstrated observable defect.
- Baseline UTC `2026-11-06T11:19:58Z`: `mise exec rust@stable -- cargo test -p server forget` passed 18 tests; `mise exec rust@stable -- cargo test -p server --lib memory::tests` passed 13 tests. Parent's full baseline was 584 passed / 1 ignored.
- Real RED: `mise exec rust@stable -- cargo test -p server --lib uncertain_forget_deletion_keeps_dispatch_closed_until_profile_recovery` failed: `start` accepted `job-2` after visible deletion rename with directory sync still failing and old profile still present. Existing `DurableFile::set_before_sync` hook only; observable assertion uses production Job dispatch interface. Root cause: failed normal deletion called `apply_pending_forget`, which returned immediately when the visible document no longer had an intent, skipping durability retry and profile recovery, then published Job releases.
- Implementation-ready UTC `2026-11-06T11:21:49Z`: use a private `memory::forget` module composed with real `MemoryStore`, `JobStore`, `DirectCalls` and `DurableFile`. It owns lock/authority ordering, validated immutable deletion intent, invalidation/intent/deletion/profile/completion sequence and release qualification. Startup/read recovery applies that same persisted deletion without publishing releases (which require the Job commit gate). No generic transaction or new adapter.
- Second real RED at the highest seam: `mise exec rust@stable -- cargo test -p server --bin server failed_forget_keeps_direct_dispatch_closed_across_restart_until_paired_retry` observed a real second external-tool invocation/result (`calls=2`) after reopening an unfinished forget. A fresh empty DirectCalls registry was initially Open although the persisted Job latch was incomplete. The forget owner now restores fail-closed availability from the memory marker and the existing Job latch on bind; there is still only one injected DirectCalls owner. GREEN covers both failure before memory intent and failure clearing paired Job completion, then same-operation recovery and legitimate fresh direct work.
- Focused implementation checks: `mise exec rust@stable -- cargo check -p server` passed after each implementation slice; `mise exec rust@stable -- cargo test -p server --lib memory::tests` passed 14 tests; `mise exec rust@stable -- cargo test -p server forget` passed 20 tests before the additional restart regression. `mise exec rust@stable -- cargo test -p server --bin server forgetting_a_claimed_direct_prompt_fences_late_text_writers_and_followups` passed all three late-action cases (text, write_text, external follow-up) through real WebSockets/model/tool dispatch. Initial fixture iteration failures were corrected for actual no-input admission/retired-permit/recall-search contracts; no existing test or assertion was removed or weakened.
- Final validation UTC start `2026-11-06T11:37:40Z`, build/test/clippy completed `2026-11-06T11:39:20Z`, scoped formatting/diff checks completed `2026-11-06T11:39:32Z`:
  - `mise exec rust@stable -- cargo build`: passed.
  - `mise exec rust@stable -- cargo test`: **587 passed, 0 failed, 1 ignored**, including existing lock-order, invalidation-before-intent, intent-before-delete, profile conflict, same-fingerprint/unrelated-recovery, late confirmation/staging/observation/reflection, compatibility and DurableFile verification/frozen-write regressions. Parent's permanent 401/no-automatic-loop and transient 503 explanation-only retry regressions both passed; their implementation is untouched.
  - `mise exec rust@stable -- cargo clippy`: passed (existing warnings allowed; no `-D warnings`, no warning in the new forget module).
  - `mise exec rust@stable -- rustfmt --edition 2024 --config skip_children=true --check server/src/memory.rs server/src/memory/forget.rs server/src/jobs.rs server/src/cloud.rs`: passed. `git diff --check`: passed. No workspace-wide formatting.
  - Full output retained locally in `/tmp/ursa-ticket07-cargo-test.log` and `/tmp/ursa-ticket07-cargo-clippy.log`.
- Owner/structure review (self-check only; parent independently reviews): `memory::forget::Transaction` is the sole cross-store sequencer. `PendingForget::authorize` validates explicit selected IDs and exact expected/replacement profile; `PendingForget::apply` is the only deletion/coverage/reflection/generation transformation and is used by foreground, immediate retry, reads and startup. `MemoryStore::forget` no longer knows hold/invalidate/intent/profile/marker/reopen phases; duplicated normal/recovery transformation and missing-marker direct reopening path are deleted. JobStore still exclusively owns its persisted invalidation/completion and dispatch state; its added read-only latch query reconstructs DirectCalls availability, not a second state authority. DurableFile is unchanged and alone owns verified replacement/directory-sync retry/frozen writes.
- Release qualification: memory intent must be consumed, deletion and profile recovery durable, and the same deletion's memory recovery marker present. Under the shared Job commit gate, paired Job completion must persist before clearing the memory marker; only durable memory-marker clearing reopens DirectCalls. Unrelated profile recovery, absence of a marker and an empty registry never qualify release. Reads/open can recover text but deliberately do not clear the paired Job latch. The existing lock order (Job commit gate before memory/text), synchronous terminal `commit_if_live` after awaits, direct revision/availability and memory epoch fences, profile edit conflict protection, failure reporting, and remote-effect caveat are preserved. JSON/schema/source/observation attribution formats are unchanged.
- Integration08 handoff/limits: review these five files only: ticket07, `server/src/memory/forget.rs` (new), `server/src/memory.rs`, `server/src/jobs.rs`, `server/src/cloud.rs` (test additions only). Re-run the three new regressions plus existing memory recovery/forget/direct-result regressions against the integrated branch; review qualification across memory-visible uncertainty and both restart latch cases. No blocker remains. Recovery is fail-closed and may require explicit same-operation retry/reopen; there is no two-file atomicity claim. No live-model understanding, board/acoustic, production-data or whole-feature acceptance was performed or claimed. No independent child review, staging, commit or branch operation was performed; parent owns acceptance and commit.

### 父会话复核（2026-11-06T11:45:23Z）

- 已读取 forget transaction module 全文、MemoryStore 的启动/读取/显式遗忘接线、Job 配对闭锁查询及新增真实连接回归。正常删除和恢复确实共用 PendingForget::apply；读取恢复不会直接发布派发权限。
- 核对 release qualification 要求已持久的删除与档案恢复、同一删除的 memory marker、配对 Job completion；DirectCalls 只在 marker 可靠清除后重新开放，重启依据持久状态恢复闭锁，而非依据空的内存 registry 猜测完成。
- 独立重跑完整 `mise exec rust@stable -- cargo test`：587 passed，0 failed，1 ignored，日志 `/tmp/ursa-ticket07-parent-test.log`。变更 Rust 文件 scoped rustfmt 和 `git diff --check` 通过。
- 接受 07 并进入 08；整体的真实模型样本、独立 Standards/Spec 审查及最终文档状态仍未验收。
