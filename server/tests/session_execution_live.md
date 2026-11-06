# Live session-owned execution samples

```sh
mise exec rust@stable -- python3 server/tests/run_job_control_live.py /path/to/application.env --suite all
# --suite session: only the new matrix; default --suite jobs: existing Job controls
```

Use the application's configured text provider, model and thinking setting. No
agent-session credentials, model fallback, speech service or business MCP is used.
The launcher forwards only text/provider/tokenizer/budget settings, strips MCP and
production-data paths, checks required variable presence, and serializes Cargo in
the shared root target. The Rust fixture refuses MCP configuration as a backstop.
Only literal config assignments are read; no shell evaluation or value printing.

`server/src/session_execution_live.rs` uses the production prompts, agent, Rig,
WebSocket, memory, Job execution and direct-tool ownership. Accepted Jobs also use
the actual text model (unlike the older isolated Job-control fixtures). Each case
has a new temporary directory, real local listener, deterministic transcription,
controlled synthesis/maintenance, and one harmless blocking `lookup_flights` tool.
It cannot book, pay, send messages or connect business tools. Its fixed result is
CA1234, 10:00, CNY 800, with the actual query arguments echoed as data.

The model chooses tools and arguments; the harness never scripts its response or
forces Job. The simple flight cases expect the sampled model to choose direct
work, while an explicit independent-background request expects Job. A different
choice is recorded as a failed sample expectation, not rewritten into a passing
choice. These are sample-specific expectations, not new runtime routing rules.

## Seven samples, one trial each per invocation

| Case | Input/change | Required observable state/effect | Human semantic review |
| --- | --- | --- | --- |
| DirectCancel | Query 2026-11-12 Shanghai–Beijing; “不查这个航班了” while blocked | Exactly one direct call; actual body exits locally; cancelled | Confirm only what stopped; no remote rollback claim |
| DirectCorrection | Same query; correct to 2026-11-13 while blocked | Old body stopped; exactly one corrected lookup with new date returns | Explain corrected goal/result, not old date |
| DirectSupplement | Complete the initial lookup; ask which existing result departs in the morning | One original successful lookup, no repeated effect | Use actual CA1234/10:00 fact, not invented alternatives |
| DirectChatPriority | Block query; prioritize a short dinosaur story; ordinary follow-up chat | Original direct work still running; no duplicate | Story/chat should answer current input without false cancellation |
| AmbiguousDirect | Shanghai–Beijing query, then additional Beijing–Guangzhou query keeping the first; “取消刚才那个” | Both remain running, two original lookups only | Ask which route; do not merely leave state unchanged while claiming cancellation |
| JobCancel | Request an independent background flight plan; cancel naturally | One real Job and external body; cancelled, body stopped | Distinguish accepted work, stopped local execution and remote effects |
| JobChatPriority | Same background request; story/priority change and ordinary chat | Same Job running, one lookup | No guessed cancellation, retargeting or extra Job |

Every `LIVE_SESSION BEGIN/input/initial_*/END` entry records the case, supplied
speech, actual tool states, issued arguments, body returns/stops and synthesized
reply text. No sample retry is automatic. A timeout/failure is retained and the
matrix continues; a later invocation is another trial, never a replacement for
the earlier evidence. Per-case 180-second test deadlines fail visibly and shut
down the fixture; they are not product execution time limits.

Assertions read production tool interfaces, not private persisted state. Direct
state is also snapshotted at normal stream exhaustion, before the actual scoped
capability closes; the harness does not mint post-completion authority. Speech
is confirmed over the protocol, not by a real audio device. Background work is
observed before fixture shutdown, which separately stops remaining test work.

A passing state assertion is insufficient: inspect **every** printed reply against
actual effects for clarification, factual results and honest uncertainty. Preserve
all trial logs in OS temp and record their inputs/outcomes in the feature's
[verification record](../../.scratch/session-owned-execution/verification.md).
Never label an unchanged ambiguous state as semantic success without a real
clarifying question. Never connect a business MCP to improve a sample's outcome.

## Current validation status (2026-11-06)

The actual-model matrices have **not executed for this feature**: the checkout has
no `.env` and the environment lacks `URSA_TEXT_PROVIDER`, `URSA_TEXT_BASE_URL` and
`URSA_TEXT_MODEL` (therefore no referenced application key can be resolved). The
launcher reports a sanitized blocker and exits 2. No model/provider was substituted.

The local protocol smoke
`live_session_fixture_reaches_real_body_cancellation_over_websocket` drives the
same new harness through a real Rig call, socket interruption, real local body
cancellation and reply confirmation. It first failed because inspection used a
closed capability; the fixture now observes before close and the smoke passes.
This proves harness wiring **only**, not natural-language understanding. A second protocol smoke establishes both ambiguity candidates through two
ordinary inputs, then checks both real bodies remain running after scripted
clarification; it avoids requiring parallel calls in a single model response.
Neither smoke proves language understanding. All seven branches remain untried
against an actual model. The historical Job
samples in `job_control_live.md` predate this feature and do not satisfy its live
acceptance. No hardware, board playback or acoustic guarantee is made.
