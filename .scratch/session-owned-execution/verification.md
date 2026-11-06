# Ticket 08 integration/validation evidence

## Disposition: BLOCKED for final acceptance

Host integration checks are validated; **ticket 08 is not done**. Actual-model
understanding remains unverified because application configuration is absent.
The parent has since added/tested direct-work admission and fixed a reproduced
late-ACK normalization race (details below).
The independent Spec review has returned; its confirmed supervision defect was
reproduced/fixed, and its delayed-wake concern remains unverified. The independent
Standards review returned with zero material findings. Final live understanding
acceptance remains **blocked**. See [separate review axes and parent
disposition](reviews.md); the integration writer performed self-inspection only.

- Original review base: `7f61bbe1a4dac7d862cefdf69a21ad2d39126954`.
- Clean writer start / tested integrated HEAD:
  `7511e81a824a2eaccd33d1b90c81e4639443b538`, branch `main`.
- Final commands tested that HEAD **plus this uncommitted validation diff**;
  they do not claim to have tested a later parent checkpoint.
- Accepted intervening checkpoints inspected: `19aa445`, `4ea8aa6`, `3311797`,
  `35f8267`, `2ef8863`, `221c05c`, `6f5fd09`, `7511e81`.
- Rust: `mise exec rust@stable --`, rustc **1.99.1**. Root `target/`, serial Cargo.
- Raw logs: `/tmp/ursa-08-validation.jJUQfO/` (OS temporary, not durable artifacts).
- No delegation/workflows, staging, commits, branch/worktree operations,
  production-data operations, business MCP/effects, provider/model substitutions
  or agent-session credential borrowing. Parent spec and triage are unchanged.

## Actual UTC milestones

| UTC, 2026-11-06 | Event |
| --- | --- |
| 11:47:36 | Start: clean `main`, HEAD `7511e81`; full parent spec, all eight acceptance lists/Comments, GLOSSARY, six required ADRs, root/server AGENTS and required skills read |
| 11:49:07–11:50:01 | Full integrated baseline: 587 passed, 0 failed, 1 ignored |
| 11:50:07–11:50:08 | Original real-model Job launcher attempted; `.env` absent, exit 1, no sample/model request |
| 11:50:18 | Presence-only inspection: no `URSA_*` environment, no `server/.env` or `.env.local`; external `flock` absent. Blocker reported in session |
| 11:55:11–11:55:17 | New live harness compiled: `cargo check -p server --tests`, exit 0 |
| 11:55:23 | Updated safe launcher `--suite all`: exit 2, missing text-route variable names; zero model samples |
| 11:55:53–11:56:55 | Focused direct-result/direct-call/forget/memory/playback coverage, all green |
| 11:59:48 | New harness protocol smoke RED: attempted to inspect through a normally closed DirectRun |
| 12:01:03–12:01:09 | Same smoke GREEN after test-only observation-before-close correction |
| 12:02:20 | Ownership/deletion scan recorded; no obsolete production symbols found in the inspected paths |
| 12:04:32–12:04:35 | Final workspace build, exit 0 |
| 12:04:35–12:05:41 | Final complete workspace tests: **588 passed, 0 failed, 2 ignored**, exit 0 |
| 12:05:41–12:05:44 | Final workspace clippy, exit 0, existing warnings allowed |
| 12:05:56 | Default scoped rustfmt check on 20 feature-changed Rust files, Python syntax and diff whitespace checks passed |

Log end timestamps above are actual file mtimes where an earlier command did not
print an explicit end time. They are not estimated completion times.

## Commands and results

All Rust commands below have the prefix `mise exec rust@stable --`.

| Command | Result | Raw log |
| --- | --- | --- |
| `cargo test` before edits | exit 0; 587/0/1 ignored | `baseline-test.log` |
| `cargo check -p server --tests` | exit 0 | `check-live-harness.log` |
| `cargo test -p server direct_result_` | 11 passed, including real 401/no loop and explicit transient 503 explanation-only retry | `focused-direct_result_.log` |
| `cargo test -p server direct_call` | 15 passed | `focused-direct_call.log` |
| `cargo test -p server forget` | 21 passed (9 library, 8 binary, 3 companion, 1 session-memory) | `focused-forget.log` |
| `cargo test -p server memory::tests` | 14 passed | `focused-memory__tests.log` |
| `cargo test -p server playback::tests` | 22 passed | `focused-playback__tests.log` |
| `cargo test -p server live_session_fixture_reaches_real_body_cancellation_over_websocket -- --nocapture` (first) | exit 101; 0 passed/1 failed, harness inspection error | `live-harness-smoke1.log` |
| same command after fixture correction | exit 0; 1 passed | `live-harness-smoke2.log` |
| `cargo build` | exit 0 | `final-build.log` |
| `cargo test` | exit 0; **588/0/2 ignored** | `final-test.log` |
| `cargo clippy` | exit 0; warnings retained, never `-D warnings` | `final-clippy.log` |

The extra passing test validates the new acceptance harness itself; it is not an
extra live semantic success or seven newly proven runtime behaviors. The two
ignored tests are the existing actual-model Job matrix and the new actual-model
session matrix. Their ignored status is explicitly **not** live acceptance.

Formatting command (exit 0):

```sh
mise exec rust@stable -- rustfmt --edition 2024 --config skip_children=true --check \
  server/src/admission.rs server/src/cloud.rs server/src/connections.rs \
  server/src/direct_calls.rs server/src/job_action.rs server/src/job_control_live.rs \
  server/src/jobs.rs server/src/lib.rs server/src/memory.rs server/src/memory/forget.rs \
  server/src/playback.rs server/src/playback/tests.rs server/src/processors.rs \
  server/src/response.rs server/src/session_execution_live.rs server/src/tasks.rs \
  server/src/turn.rs server/tests/connection_replacement.rs \
  server/tests/failure_announcement.rs server/tests/scheduled_tasks.rs
git diff --check
```

`final-rustfmt.log`, `format-files.txt`, `final-diff-check.log` retain outputs/list.
Python's `compile(source, filename, 'exec')` passed without creating bytecode.
Only the three Rust files edited here were formatted, not the whole workspace.
Known newer-toolchain formatting differences in untouched client/provision/etc
were not reformatted or misreported as fixed. Clippy warnings include existing
complex types/argument counts, collapsible branches and concrete WebSocket error
size; they are not an independent structure review.

## Coverage-to-ticket / complete-spec map

These conclusions combine reading actual production owners and call sites,
actual integrated diff from the original base, changed test migrations, focused
runs above and the final full suite. They are not copied completion summaries.
Named tests below are in `server/src/cloud.rs` unless a path is stated.
Deterministic model protocol instructions prove wiring, **not model intent**.

| Tickets / stories | Observable integrated coverage and limits |
| --- | --- |
| 01–02; 1–10, 21–24, 60, 65–67 | `direct_and_job_execution_are_both_available_under_their_own_prompts`, `direct_call_survives_interruption_and_is_queryable_without_reissuing`, `direct_call_does_not_resume_on_empty_or_failed_new_input`, `direct_call_does_not_take_the_job_execution_slot`; real issued body survives speech while the old continuation cannot issue a next action. `server/tests/turn_lifecycle.rs` (12) preserves prompt next input, hung provider cancellation and shutdown. Choice/understanding semantics still require live samples. |
| 03; 11–26, 56 | Direct corrected-arguments and supplement/reuse tests, true local body cancellation, cancellation/finish races, cleanup failure reported unknown, two-call ordinary chat/priority/ambiguous scripted clarification. Existing Job cancel/replace failures, completed-result races, needs-input linkage and replacement-capacity failures all remain in the full binary suite. No keyword classifier or forced Job policy added. |
| 04; 27–36, 41, 46 | `successful_connection_replaces_the_old_owner_and_its_model_capability`, `pending_and_failed_websocket_handshakes_do_not_replace_a_valid_owner`, `replacement_preserves_an_issued_direct_body_but_not_old_local_changes`; `server/tests/connection_replacement.rs` holds real transcribe cleanup and queued old input while the new socket answers, then verifies old cleanup cannot revoke it. No promotion of retired sockets, no memory reset, original source/ACK and old/new wire-ID isolation. |
| 05–06; 32–44 | All 11 `direct_result_` tests: return fully offline and before/after reconnect, result vs foreground/replacement/source-save races, source failure retry, fresh empty-heard/no-Job source, read-only result runs, zero-confirmation interrupted explanation ends forever, prepared-prompt invalidation, no journal at restart, permanent 401 ends automatic handling while result remains gettable, transient 503 retries only explanation. External lookup stays one. Dedicated/inline Job result first offering, persistence uncertainty and no sentence matching remain covered. |
| 01, 04–06; 39–47 | 22 `playback::tests`, final-input/session-memory/recovery integration suites, cumulative confirmed-fragment retries, duplicate/late/old ACKs, original attribution through replacement and pending recording recovery. Whole-normal-confirmed commit, middle-ACK no commit, interrupted/disconnected staging discard, normal silent completion and valid background commit remain distinct. No ACK protocol changes. |
| 01, 05–06; 47–48, 59 | `background_working_is_inactive_and_never_covers_the_foreground_turn`, scheduled/Job resource contention/waiting-trigger/restart tests and `server/tests/scheduled_tasks.rs` (20). Scheduled execution remains silent/queryable, commits only on successful valid execution, and shares only the pre-existing background resource with Jobs. Host business-state assertions do not prove board rendering/acoustics. |
| 07; 25, 49–58, 62, 65 | All 21 forget-filter cases plus 14 memory tests. Re-ran `uncertain_forget_deletion_keeps_dispatch_closed_until_profile_recovery`, `failed_forget_keeps_direct_dispatch_closed_across_restart_until_paired_retry`, `forgetting_a_claimed_direct_prompt_fences_late_text_writers_and_followups` (text/writer/external follow-up variants), `forget_and_finish_serialize_without_memory_jobs_lock_inversion`, `failed_job_release_marker_clear_remains_closed_after_restart`, unrelated/same-fingerprint retry and profile-edit conflicts. Actual real-file visible-but-unsynced writes, failed paired release, restart qualification and late maintenance/Job/direct/ACK/staging invalidation remain tested. Corrupt/schema compatibility and retained source/observation associations remain in full regression. |
| 01, 04–07; 61–64 | Self-inspection confirms owner/deletion properties below; no independent review claimed. No production change to protocol/client/provision/firmware from the original base. |
| 02, 06; resource/close decisions | Owned body cancel/shutdown join tests pass; watch state is not an old-output queue. Parent added a sixteen-outstanding-body admission budget across speech/replacement: full-capacity pre-dispatch refusal, no phantom work/eviction, cancellation and normal completion release, and retained facts are covered at the socket seam. |
| 08; 68–70 | Wiring and actual-model acceptance separately recorded; missing config, sample limits, resource concern, independent reviews and final commit remain visible rather than declared complete. |

### Old test migrations inspected

The original forced-Job rejection became issued-direct-body preservation, not
removal of effect assertions. Seven multi-client activity/arbitration scenarios
became sole-owner replacement/source/priority cases. Playback/scheduled fixtures
use a valid replacement instead of reactivating retired sockets, retaining
cumulative/duplicate ACK and stale-staging protection. Pre-06 “no model request
at all” assertions now distinguish a **fresh, attributed, read-only** result
answer from the forbidden old continuation, and retain subsequent get/list and
no-reissued-effect assertions. The final full suite includes those migrations.

## Structural ownership / deletion findings (self-inspection)

- `Answers/AnswerRun`: current model stream, tool presentation, accumulated text,
  normal-end staging and first meaningful/silent direct-result handling.
  `CompletionExecution` still aborts obsolete Rig continuation. Its Drop closes
  only that run's permit, not transferred external bodies.
- `TurnSlot::prepare`: one generation/epoch-scoped foreground staging owner and
  actual source/Job attribution. Confirmations still owns announced/cumulative
  ACKs, accepted heard facts/retries and whole-normal completion; tool finish or
  a replacement response cannot release old staged writes.
- `DirectCalls`: only process-local body/ID/source/args/result/cancel/handling
  authority. Running/Cancelling/Cancelled and success/failure share one lock;
  cancel only confirms after local exit, cleanup failure remains unknown, and
  no remote rollback is promised. Pending/Claimed(run)/Handled ownership is here;
  watch notification is not another result store or automatic old-plan queue.
- `Connections`: exactly one effective owner. Successful handshake precedes
  registration; terminal Retired authority covers actual socket Stream/Sink
  polls, queued turn creation and guarded effects. Identity-checked cleanup
  cannot release a successor. No authority lock is intentionally held over await.
- `ResultAdmission`: real provisional reservation/source/offering/retry/abort
  responsibility; deleting it would restore ordering/cleanup branches to the
  socket loop. Non-Clone Job reservation moves into TurnSlot; transport guard
  moves to Confirmations. JobStore alone persists first offering; no duplicated
  offering truth, result text matching, sentence cursor or stored owed remainder.
- `memory::forget::Transaction`: sole cross-store sequencer. `PendingForget::apply`
  is one authorized deletion transformation for normal and recovery paths.
  Reads/open may recover text but cannot publish release. The Job commit gate,
  same-deletion memory marker, durable profile/deletion recovery, paired Job
  completion and durable marker clearing qualify reopening DirectCalls. JobStore
  owns its durable latch; DurableFile still owns single-file uncertainty/retry.
- Deletion scan (`ownership-deletion.txt`): no `AbortOnDrop`, `install_writer`,
  `take_remote_cancel`, `observed_user`, `remote_cancel`, `played_already_read`,
  `next_incoming`, `voice_turn:`, raw external unclaim/finish calls in inspected
  orchestration paths. Private reservation persistence/release stays in JobStore.
  Forced external-Job dispatch skip, multi-client activity/rank selection, user
  notification channel and duplicate background staging leases were removed.
- Removing these owners would redistribute actual lifecycle/order/reservation
  knowledge across callers, not merely remove forwarding ceremony. This is a
  self-inspection conclusion to challenge in the two independent reviews, not
  proof that all architecture risks are resolved.

## Actual-model trials: blocked, zero executed samples

**Do not interpret historical 2026-11-05 Job samples as this feature's acceptance.**

| Trial | Exact command (from repo root) | Outcome/effects |
| --- | --- | --- |
| 1, 11:50:07Z | `mise exec rust@stable -- python3 server/tests/run_job_control_live.py .env` | exit 1, original launcher's FileNotFoundError; no application `.env`, no fixture/model/tool request. `live-jobs-trial1.log` retained |
| 2, 11:55:23Z | `mise exec rust@stable -- python3 server/tests/run_job_control_live.py --suite all` | exit 2, sanitized `missing URSA_TEXT_PROVIDER, URSA_TEXT_BASE_URL, URSA_TEXT_MODEL`; no provider/key can be resolved, zero samples. `live-all-trial2-blocked.log` retained |

Presence-only checks found no `URSA_*` variables; no config values or tokens were
read/printed. The original launcher also required an unavailable external
`flock`; it now uses Python `fcntl.flock` with the same shared-cache lock and
serial Cargo commands. It checks required configuration before launching Cargo,
strips business MCP/speech/production paths, and does not select a fallback.
Both fixtures refuse business MCP as a second safety check. The existing live
fixture now honors the configured thinking setting instead of forcing it off.

Reusable new matrix: `server/src/session_execution_live.rs`, with instructions
and exact sample inputs/oracles in `server/tests/session_execution_live.md`.
Its actual-model sample inventory is:

| Sample | Inputs | Actual model reply/effect/status |
| --- | --- | --- |
| Direct cancel | 2026-11-12 Shanghai–Beijing flight; “不查这个航班了” | **NOT RUN** |
| Direct correction | Same initial query; correct date to 2026-11-13 | **NOT RUN** |
| Direct supplement/reuse | Same completed query; morning departures, reuse existing results | **NOT RUN** |
| Direct normal chat/priority | Same blocked query; prioritize two-sentence dinosaur story, then ask favorite dinosaur | **NOT RUN** |
| Ambiguous direct referent | Shanghai–Beijing query, additional Beijing–Guangzhou query keeping the first, then “取消刚才那个” | **NOT RUN** |
| Job choice/cancel | Independent background flight plan, then natural cancellation | **NOT RUN** |
| Job normal chat/priority | Same background plan, story/priority and ordinary chat | **NOT RUN** |
| Existing ten Job controls | Running/reference/queued cancel; Friday correction; speech stop; topic switch; two ambiguous cases; completed effect; save failure | **NOT RUN for this feature** |

The new fixture uses production prompts/Rig and the actual configured model for
both dialogue and accepted Job execution, isolated temporary stores and actual
WebSockets. Only transcription, synthesis, maintenance and harmless flight lookup
are controlled. No bookings/payments/messages or business MCP are possible.
Every sample logs all inputs, issued arguments, local body return/stop, real tool
states and synthesized reply. State success still requires manual comparison of
**all** replies to effects: no guessed cancellation, false completion/rollback,
made-up status or result. No semantic trial was silently retried or cherry-picked.

### Harness RED/GREEN is not semantic evidence

The local smoke used the **existing localhost model protocol adapter**, choosing
lookup/list/cancel explicitly. Real external adapter state was `direct-1`,
original source `source-1`, Shanghai–Beijing/2026-11-12, running, then one actual
local body exit and cancelled, zero external returns/reissues. The scripted
explanation was “本地查询已停止，不能保证撤回远端效果。”

First run failed after the reply because DirectRun normally closes at completion;
retaining its clone did not grant new query authority. The fixture was corrected
to obtain a real tool snapshot at stream exhaustion before owner Drop, not mint a
permit or inspect private stored fields. Same smoke passed and the full suite
passed afterward. No runtime behavior/prompt was changed to make this pass.
Other semantic sample branches are compiled but have not run against an actual
model. There is no claim that this one scripted path validates them.

## Blockers and residual limits

1. **Live understanding acceptance blocked:** provide the application's text
   route/key configuration to the safe launcher through the parent's established
   secure configuration path. Do not put credentials in this document/chat or
   use agent tokens. Run `--suite all`, retain every trial, manually audit replies,
   fix genuine prompt/runtime failures test-first if found, and repeat the same
   cases/matrix without discarding earlier failures. No semantic pass is recorded.
2. **Pending-body gap resolved by parent, review pending:** admission now limits
   actual outstanding direct bodies to sixteen across turns/connections, bounding
   simultaneously owned tasks/connection waits, not imposing a personality rule,
   time cutoff or automatic Job routing. Full admission returns a provenance-checked
   local refusal before issuing anything; cancellation still needs user intent.
   Completed facts remain process-local until forget/shutdown, without arbitrary
   eviction; this does not claim bounded total history storage or non-cooperative
   adapter cleanup time. See parent evidence below.
3. **Independent reviews complete, acceptance not complete:** both axes reviewed
   `3b01f1c` independently. Standards reported zero material findings; Spec's
   supervision defect was reproduced/fixed in `48ed4ea`, while its proposed
   delayed-wake ordering remains unverified after stress samples. See
   [reviews.md](reviews.md). This does not waive live acceptance or constitute
   independent review of a later tree; closure remains parent-only.
4. Local cooperative cancellation cannot roll back remote effects. Non-yielding
   adapter cleanup can delay cancellation/shutdown; no finite-time guarantee.
   Direct results/IDs are intentionally process-local; restart does not replay
   direct work. Ordinary durability remains per-file, not two-file atomicity;
   fail-closed forget recovery can require explicit qualified retry/reconciliation.
5. No live business MCP/refresh transport smoke was available in this checkout;
   no unrelated transport framework was added. Real Rig/tool wrapper wiring was
   exercised, not all remote tool-server behavior.
6. Workspace host checks do not build excluded firmware or prove real device
   playback, actual speaker stop latency, echo cancellation or board acoustics.
   A few later successful live samples would still not guarantee all expressions,
   provider versions or models.

## Parent corrections and independent validation

- **12:20:00Z RED:** sixteen blocked bodies survived speech and real connection
  replacement; the seventeenth attempt was issued instead of being refused.
  `/tmp/ursa-ticket08-parent-capacity-red2.log`. An initial fixture attempt sent
  extra Finish on a fresh socket and timed out waiting for clear; that fixture
  error was corrected before accepting the capacity RED.
- **12:24:14Z GREEN:** DirectCalls owns sixteen semaphore slots retained through
  actual body destruction, including cancel/forget. Clearing records cannot free
  them. Only the concrete native `DirectCallCapacity` error source lets BudgetHook
  return safe not-issued facts to the current model; an untrusted provider's
  code/message cannot forge that classification. Final socket regression also
  verifies normal return releases capacity while retaining all eighteen admitted
  records (seventeen successes, one confirmed cancellation), with rejected work
  absent. Logs: `/tmp/ursa-ticket08-parent-capacity-green3.log`,
  `/tmp/ursa-ticket08-parent-capacity-final.log`.
- **12:27:08Z RED → 12:27:27Z GREEN:** new ambiguity fixture could hang unless
  the model dispatched parallel calls in one response. It now establishes two
  candidates via two ordinary inputs, explicitly keeping the first, before
  ambiguity. This removes a concurrency-shape demand, not clarification. No real
  model sample was run/discarded. Logs:
  `/tmp/ursa-ticket08-parent-ambiguity-{red,green}.log`.
- First parent full test failed the existing
  `first_confirmed_segment_survives_interrupt_with_later_audio_queued`. Focused
  repeat 7 and instrumented repeat 13 reproduced missing second heard text. Probe
  proved segment 2 was already announced but remained in the old live queue when
  its ordered ACK beat the cancellation wake: not an unannounced ID or save delay.
  Fixture now reads both actual marker IDs and flushes Interrupt/ACK together;
  its first pre-fix trial reproduced the same race. Confirmations normalizes known
  old announcements using its existing interruption path; repeated clear preserves
  remaining prefix/final marker. No new owner/wire format or weakened cumulative,
  original-source or staging-protection assertion. RED evidence:
  `/tmp/ursa-ticket08-parent-ack-probe-13.log`,
  `/tmp/ursa-ticket08-parent-ack-ordered-red-1.log`.
- **12:38:38Z final GREEN:** strengthened ordered-ACK regression passed **32/32**
  serial repetitions; full workspace **590 passed, 0 failed, 2 ignored**, then
  build/clippy exit 0. Logs: `/tmp/ursa-ticket08-parent-ack-green-{1..32}.log`,
  `/tmp/ursa-ticket08-parent-{test,build,clippy}-final.log`. Temporary
  `[DEBUG-ack-08]` probes removed. Scoped formatting is the feature list above plus
  `server/tests/session_memory.rs` (21 files), not whole-workspace reformatting.
- Actual-model understanding remains unverified: application route/credentials
  absent. Independent reviews and complete ticket acceptance remain pending.

## Post-Spec parent validation

The independent review was against committed `3b01f1c`, not the later working
correction. Its full report and parent evidence remain separately preserved in
[reviews.md](reviews.md). Forget/close now invalidate public facts without dropping
unfinished supervisor joins; new admission reaps only truly finished retired
supervisors. The original shutdown joins everything still owned. Held real external
cleanup regression was RED at 13:05:03Z and GREEN at 13:06:14Z.

A supplementary real-socket voice-interruption test checks new audio and whole
confirmation authority versus old unconfirmed staging. **176 scenarios passed**,
but did not force/reproduce the review's proposed delayed-cancellation-wake
window. That concern remains unverified; no speculative runtime change or claim
of refutation was made.

At **2026-11-06T13:15:04Z**, independent complete tests passed **592/0/2 ignored**;
build/clippy exit 0, scoped formatting/diff check passed. Logs:
`/tmp/ursa-ticket08-parent-post-spec-{test,build,clippy}.log`. Live model samples
remain zero; Standards had not yet been delivered at that validation milestone.
It has since returned with no material findings. Ticket 08 is not accepted.

## Parent checkpoint and independent-review packet

After checking the actual working diff and making the parent-owned checkpoint,
use **`git diff 7f61bbe1a4dac7d862cefdf69a21ad2d39126954...HEAD`** for two fresh,
independent T3Code-native Standards/Spec reviewers. Before checkpoint, that command
omits these uncommitted validation changes: also inspect `git diff` and new files.

- Standards: root/server AGENTS; GLOSSARY; ADR-0003/0004/0009/0019/0020/0022;
  TDD/codebase-design/implement/code-review rules. Challenge sole ownership,
  actual commit authority, RAII transfer/release, lock/order locality, deletion
  findings, runtime vs fixture responsibilities and unbounded pending work.
- Spec: full `.scratch/session-owned-execution/spec.md` (all 70 stories), all
  eight acceptance lists and Comments, plus this record. Challenge result-only
  read permissions, permanent vs transient failure policy, no stale action/audio/
  staging transfer, actual-model acceptance absence, forget release qualification,
  resource limits and any falsely checked criterion.
- Relevant production owners: `direct_calls.rs`, `response.rs`, `admission.rs`,
  `connections.rs`, `turn.rs`, `memory/forget.rs`; actual wiring in cloud/lib/
  processors/jobs/playback/memory/tasks. Tests remain at the socket/Rig/tool seam
  and existing necessary real-file faults.
- Writer diff: ticket 08 evidence/checklist; this verification record; ADR-0004/
  0022 implementation status; cfg(test)-only cloud smoke/module registration;
  existing live fixture config; new live session fixture; safe launcher and two
  live harness docs. Parent additionally changed DirectCalls admission and typed
  model feedback, Confirmations normalization and the original real-socket
  late-ACK regression; inspect these actual runtime corrections too.
- Reproduce final `cargo build`, `cargo test`, `cargo clippy`, 21-file scoped
  rustfmt and `git diff --check`. Review checkpoint totals: **590/0/2 ignored**;
  post-Spec parent correction totals: **592/0/2 ignored**.
- Review results remain separately recorded in [reviews.md](reviews.md):
  **Standards — zero material findings**; **Spec — returned, confirmed supervision defect fixed,
  live acceptance blocked and delayed-wake concern unverified**.
  Fix confirmed findings and rerun affected/full checks
  before parent final acceptance/commit. This record does not waive the live
  acceptance blocker or dismiss the unverified ordering concern, and does not
  declare all eight tickets complete.
