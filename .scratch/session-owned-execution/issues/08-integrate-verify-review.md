# 08: 全链路验收与独立审查

**What to build:** 将直接执行、自然语言控制、单连接替换、结果接纳和遗忘的完整交互验证为一套行为，并给出可复核的代码结构与需求符合性结论；不把逐张工单的局部通过当作全功能完成。

**Blocked by:** 06 — 断线重连后承接直接调用结果；07 — 集中遗忘事务与恢复。

**Status:** ready-for-agent

- [x] 核对所有前置工单的实际实现与证据，不仅汇总子 agent 的完成描述；前置测试失败或实现部分完成时不得继续宣称整体验收。
- [ ] 在真实 WebSocket 主 seam 上验证直接调用和 Job 两种选择，以及插话、未听完暂停新动作、理解后的控制、含糊澄清和普通聊天。
- [x] 覆盖结果与连接替换、断线、确认保存失败、遗忘和取消交错，证明没有自动重发、旧音频续读或旧暂存越权提交。
- [x] 回归最终听写、累积确认、重复与过期确认、无声完成、后台成功提交、定时任务静默和前台业务态优先。
- [ ] 用现有真实模型与无业务副作用工具执行理解能力样本；与确定性模型协议 adapter 的接线测试分开记录。凭据、网络或设备条件不足时明确记录未验收项，不伪造通过或无风险结论。
- [x] 分别开展独立 Standards 与 Spec 审查：前者检查仓库规则和代码结构，后者核对完整父规格的遗漏、错误实现及越界行为；两条结论分别保留。
- [x] 结构审查确认有明确所有权和较小 interface，删除重复规则、纯转发 module、分散阶段编排、失效字段与旧路径；不是到本票才清理前置工单的补丁。
- [x] 保留现有数据格式、原文、来源标识与观察关联；不重置或修改生产运行数据，不扩大已约定授权范围。
- [x] 运行格式检查、workspace 构建、完整测试与 clippy；使用主构建缓存并串行，不额外将已有 warning 视为错误。
- [x] 修复已确认审查问题后再次验证，留下实际命令、结果、审查结论和残余限制；失败或未完成要求保持未完成状态。
- [x] 更新本功能验收记录与适用文档的实施状态，但不关闭或修改父 issue 的 triage 状态。
- [x] 只有完整测试通过后才提交到当前分支；不自动合并，不把提交或文档发布冒充板上实际播放验收。

## Comments

### 两轴审查归档（父会话接收：2026-11-06T13:19:55Z）

- 两个独立原生审查都针对固定 `7f61bbe1…3b01f1c`，完整原文分别保留在 [reviews.md](../reviews.md)。Standards 实际完成于 12:59:22Z，父会话本次接收：0 HARD 规范违反、0 可行动结构 smell。此前“待返回”指父会话尚未收到结果，不把它误记成审查一直运行。
- Spec：0 越界扩展，1 已确认关闭监督缺陷已在 `48ed4ea` 复现/修复并通过完整 592/0/2 测试；另有未复现时序疑点与明确缺失的真实模型验收。两轴结论不合并或相互抵消。
- 已勾选独立审查、结构审查、确认问题修复/重测，以及仅在全测通过后提交的实际完成项；仍未勾选真实理解样本与完整语义链路，不把这些检查点提交当作全功能验收。
- 当前代码检查点 `48ed4ea`，工作区干净，父规格/triage 未改。仍需应用文本 provider/base_url/model、对应安全密钥和适用 tokenizer 配置，才能用隔离工具执行既有 `--suite all` 并逐条核对真实回复与效果。安全密钥输入曾超时，未获得凭据，实际样本仍为零。08 保持未完成。

### 独立 Spec 审查及父会话处理（2026-11-06T13:15:04Z）

- Spec 独立报告原文和逐项处理单列在 [reviews.md](../reviews.md)，不与尚未返回的 Standards 结论混排。审查基准为 `3b01f1c`。
- 真正确认的缺陷是遗忘后丢失关闭监督。最高现有 socket/Rig/真实外部 body seam 的 held-cleanup 回归先 RED 后 GREEN：遗忘/close 请求停止并失效事实，但 join 留在 DirectCalls，只有实际结束才能回收，shutdown 等待仍未退出的 body。没有增加另一份状态 registry 或恢复已遗忘记录。
- 延迟 cancellation wake 的竞态仅为疑点；补充真实语音插话、旧暂存丢弃与新整轮确认回归，176 个场景没有复现该特定时序，不冒充已反证，也没有未证实就修补运行时。保留精确窗口待进一步验证。
- 独立完整测试 **592 passed / 0 failed / 2 ignored**，build/clippy/scoped formatting/diff 检查通过；日志与时间见验收记录。Standards 仍待返回，应用文本 route/key 仍缺，08 保持未完成。

### 父会话检查点（2026-11-06T12:38:38Z；仍未完成 08）

- 独立读取实际新增 fixture、launcher、运行时差异和证据后，补齐了 DirectCalls 的 16 个实际 outstanding body 接纳名额：跨轮与连接替换共享，满额发出前明确拒绝，取消和正常完成只在 body 退出时释放；不驱逐旧事实，不强迫 Job，也不新增客户端设置。真实 socket/Rig 回归先 RED 后 GREEN，并保留取消、正常完成释放与拒绝不产生幽灵记录的断言。
- 新歧义样本的协议 smoke 先 RED，证明原 fixture 不必要地依赖单轮并行调用；改为普通两轮建立两个候选再澄清后 GREEN。仍不是实际模型理解证据。
- 独立全测发现真实晚到 ACK 竞争：片段已宣告，但 ACK 先于 cancellation wake 到达时仍在旧活动队列。探针和强化有序 socket 复现均 RED；Confirmations 统一归一化并使重复清理不抹除剩余确认，原累积文本、归属和暂存保护断言全部保留。修复后同一回归 32/32 通过，临时探针已移除。
- 随后串行独立完整测试 **590 passed / 0 failed / 2 ignored**，构建与 clippy 状态码 0，变更 scoped rustfmt/diff 检查通过。精确命令、失败/成功日志与时间在 [verification.md](../verification.md)。资源缺口已补，不再是未解决项。
- 尚缺应用文本 route/key，真实样本仍为零；独立 Standards/Spec 审查与最终验收仍待完成，不勾选或宣称完整完成。

### Integration/validation writer checkpoint — blocked, not done

- Actual UTC start **2026-11-06T11:47:36Z**, clean `main` at `7511e81a824a2eaccd33d1b90c81e4639443b538`; full spec/all tickets and Comments, required rules/ADRs/skills read. No delegation, staging/commits, worktrees, branch changes or production-data/business operations. Original independent-review base remains `7f61bbe1a4dac7d862cefdf69a21ad2d39126954`.
- Read the actual owners/call sites and original-base runtime diff, inspected obsolete-path removal, then reran full baseline **587 passed / 0 failed / 1 ignored**. Focused direct-result **11**, direct-call **15**, forget **21**, memory **14** and playback **22** checks passed; includes permanent 401, transient 503, claimed prompt/late writer/follow-up invalidation, visible deletion uncertainty, restart latches, finish lock order, fingerprint/profile conflicts and failed paired release.
- Final serial `mise exec rust@stable -- cargo build`, `cargo test`, `cargo clippy` all exited 0 (**12:04:32Z–12:05:44Z**). Complete tests: **588 passed / 0 failed / 2 ignored**. Scoped default rustfmt on 20 feature-changed Rust files with `--edition 2024 --config skip_children=true --check`, Python syntax and `git diff --check` passed at **12:05:56Z**; no broad formatting, no `-D warnings`.
- The new passing test is a real WebSocket/Rig protocol smoke of the reusable live acceptance fixture, **not model understanding**. It first failed because its inspection reused a closed DirectRun; the test-only fixture now observes via real tools before completion closes the capability. Same smoke and full suite passed after correction. No runtime behavior or prompt was changed to force success.
- Actual-model trial 1 (**11:50:07Z**) could not find `.env` (exit 1); trial 2 (**11:55:23Z**) safely reports missing `URSA_TEXT_PROVIDER`, `URSA_TEXT_BASE_URL`, `URSA_TEXT_MODEL` (exit 2). No `URSA_*` application environment was present, so **zero actual-model samples ran**. The launcher no longer needs unavailable external `flock`, strips business MCP/production/speech settings, retains the configured text route/thinking setting and has no provider/model fallback. New seven-case direct/Job matrix and existing ten Job cases remain live-unverified; earlier historical Job runs do not satisfy this feature.
- Structural self-check found real state/order depth and removed old arbitration/forced-Job/duplicate cleanup paths. **Resource acceptance remains open:** `DirectCalls::issue` has no session-wide running-call admission cap; distinct blocked calls can accumulate across turns, and completed records stay until forget/shutdown. Bounded watch notification and per-request budgets do not prove bounded session pending work. No arbitrary eviction or speculative redesign was introduced; parent/reviewers must resolve this gap.
- Durable reproducible evidence, all UTC milestones, commands/log locations, complete-spec coverage map, live sample inventory and the two-reviewer packet are in [verification.md](../verification.md). ADR-0004/0022 now accurately distinguish implemented host behavior from pending semantic/resource/independent acceptance.
- **Pending for parent:** application-configured live matrix + manual reply/effect audit; resource disposition; two fresh independent T3Code-native Standards and Spec reviews after parent checkpoint; confirmed-finding fixes/rechecks; final acceptance/commit. The partially exercised WebSocket semantic criterion and structural independent-review criterion remain unchecked. Self-inspection is not independent review, no board/acoustic guarantee, and ticket 08 is not marked done.
