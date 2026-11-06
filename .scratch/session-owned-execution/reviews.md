# Independent reviews

Original base: `7f61bbe1a4dac7d862cefdf69a21ad2d39126954`.
Both fresh native reviewers were assigned the fixed tested checkpoint
`3b01f1cf064f4615bbe806b27651cbdd31421ce9` (590 passed, 0 failed, 2 ignored).
Later parent corrections are identified separately; they do not retroactively
change what the independent reviewers inspected.

## Standards — pending

Native review remains in progress. No result is inferred from the Spec review.

## Spec — returned 2026-11-06T12:58:51Z

Source: <t3-thread://v2/05d7c3f7-81b4-4783-ac4c-5c7c483a1046/thread:delegated-task:command%3Amcp%3Ac0f076db-bc67-4c48-9cc3-c36beb7ea768%3Adelegate-task%3Ac1fabc01-6d8d-4dd0-b242-f2cffda55685>

The following report is preserved separately from parent disposition. Line
references name the review checkpoint, not later edits.

### (a) Missing/partial requirements

**Outstanding external blocker: live understanding acceptance.** Spec §Testing requires “确定性模型协议 adapter 只证明接线；不能证明自然语言理解.” `server/src/session_execution_live.rs:454–455` remains ignored; `verification.md:166–196` records zero actual-model samples. Direct/Job choice and natural-language corrections, cancellation, priority and clarification remain **unverified**, not failed or completed. Ticket 08 must remain open. Hardware/acoustic limitations are appropriately disclosed separately.

### (b) Scope creep

None identified.

### (c) Apparently implemented-but-wrong behaviour

**Confirmed ownership defect: forgetting discards shutdown supervision.** Spec §Implementation requires retained calls to have “明确所有者、结束路径和服务端关闭处理，不能靠遗弃任务”. `server/src/direct_calls.rs:232–234` removes every running entry, calls `JoinHandle::abort`, then drops its handle. Abort requests cancellation; it does not await body destruction. Subsequent `shutdown()` (`254–266`, called from `server/src/lib.rs:961`) can join only entries still present.

**Observable failure:** hold a forgotten tool’s cancellation destructor at the existing external-tool seam, then shut down: shutdown can return while that local body remains in cleanup. The shutdown test at `server/src/cloud.rs:7867` covers interruption followed by shutdown, **not forget followed by shutdown**. Keep teardown supervision within the owning module; invalidating result records need not discard task ownership.

**Unverified race concern—not reproduced here: delayed cancellation wake can clear the new answer.** Spec story 41 requires old-turn confirmations not to affect new answers. `server/src/lib.rs:1479–1486` processes a pending cancellation wake using the gate’s **current** generation, without checking whether that cancellation was already normalized. Meanwhile outgoing handling can advance `cleared` and announce new markers (`1593–1655`). `Confirmations::cleared` (`server/src/playback.rs:230–242`) drains whichever announcements currently exist.

If the wake loses selection until new markers arrive, it can discard the new answer’s pending completion and send another `clear`, losing playback/staged-commit authority. The strengthened socket regression covers ACK-before-wake, but does not deterministically establish wake-after-new-announcement ordering.

## Parent disposition after Spec review

- **Live blocker remains:** no application route/key was supplied. The secure key
  card timed out without delivering a credential. No actual-model sample is
  claimed, no provider substituted, and 08 stays open.
- **Supervision defect independently reproduced and fixed:**
  `forgotten_direct_body_remains_owned_until_shutdown_joins_its_cleanup` drives
  actual Rig/WS lookup and memory forget, holds the external adapter's real Drop
  cleanup, then checks shutdown cannot finish until cleanup is released. Initial
  fixture mistakenly expected a `true` field instead of the existing `forgotten`
  array; corrected before accepting the RED. At **13:05:03Z**, the genuine RED was
  “shutdown returned while forgotten tool cleanup was still held”. At
  **13:06:14Z**, the same test passed after forget/close retained join supervision.
  Only actually finished invalidated supervisors are reaped on subsequent
  admission; the existing shutdown drains/awaits the remainder. No second registry,
  public status authority or restored forgotten record was introduced.
  Logs: `/tmp/ursa-ticket08-parent-forgotten-shutdown-{red,red2,green}.log`.
- **Delayed-wake concern remains unverified, not refuted:** added a real-socket
  voice barge-in scenario that preserves new audio, whole-confirmation persona
  commit, and discard of old unconfirmed staging. Sixteen cases plus ten further
  sixteen-case repetitions passed (**176 total**) without reproducing the proposed
  interleaving. The durable test is named
  `voice_interruption_preserves_the_new_answer_and_whole_confirmation`; it does
  **not** claim to force a delayed wake. No speculative cancellation-state change
  was made. Logs: `/tmp/ursa-ticket08-parent-delayed-wake-probe.log` and
  `/tmp/ursa-ticket08-parent-delayed-wake-probe-{1..10}.log`. These passing samples
  do not prove the precise proposed window safe; retain it for further ordering
  verification rather than silently closing it.
- At **2026-11-06T13:15:04Z**, parent independently reran complete tests:
  **592 passed, 0 failed, 2 ignored**; build/clippy exit 0; scoped formatting and
  `git diff --check` passed. Logs:
  `/tmp/ursa-ticket08-parent-post-spec-{test,build,clippy}.log`.
- Standards still pending. No combined/re-ranked cross-axis verdict or complete
  feature acceptance is claimed.
