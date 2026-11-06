# Live conversational Job-control check

Run explicitly from the workspace:

```sh
mise exec rust@stable -- python3 server/tests/run_job_control_live.py /path/to/main-workspace/.env
```

Alternatively export `URSA_TEXT_PROVIDER`, `URSA_TEXT_BASE_URL`,
`URSA_TEXT_MODEL`, and the referenced provider's
`URSA_PROVIDER_<NAME>_API_KEY`, then run the script without a filename. It forwards only
text-route, provider-key and tokenizer/budget configuration; it never evaluates the file as
shell code or prints credentials. It uses the main workspace's Cargo cache under
`/tmp/ursa-playback-ticket-cargo.lock` using Python's Unix advisory lock (no external
`flock` executable is required). Under the lock it refreshes `cloud.rs`'s
mtime, forcing Cargo to check this worktree's source rather than reusing a newer
shared executable from another worktree; source contents remain untouched.

The ignored Rust test uses the production dialogue agent, default prompt, tool
policy, real WebSocket connection and real Job store in temporary directories.
Its speech/observation substitutes are local. Synthetic background executions
remain pending and cannot call business tools. No MCP connection is allowed.
The queued case has an unrelated synthetic weather Job occupying the execution
resource; the flight Job must be cancelled without affecting that Job.

Each scenario starts from synthetic conversation history and saved Jobs. The
model chooses its own tools and arguments. Assertions query the actual Job tool
before confirming playback, checking cancellation, replacement links, preserved
work/results and absence of duplicate dispatch. `tool_calls` counts tool starts;
it does not identify their actions. The save-failure scenario uses a directory
at `jobs.json.tmp` to reject the atomic write before rename.

The launcher refuses missing text-route/key configuration with variable names only,
explicitly strips business MCP and production-data/speech configuration, and never
substitutes another provider/model. The fixture honors `URSA_TEXT_DISABLE_THINKING`;
it no longer unconditionally changes that configured model setting. Unsupported
configured text-provider kinds are rejected rather than replaced.

For the session-owned direct-work matrix use `--suite session`; `--suite all` runs
both matrices serially, retaining failures from either. See
[session execution samples](session_execution_live.md). Missing configuration is
an unverified live acceptance, not a passing skipped sample.

A successful exit proves the state assertions for that run. **Review the printed
replies as well**: ambiguous references must ask a question; failure must not be
called success; completed external effects must not be described as undone or
as work that can still be stopped. The test deliberately does not introduce a
language classifier to decide these properties.

Observed final run, 2026-11-05, configured model `deepseek-v4.1-flash`:

| Synthetic utterance/context | Actual state | Manually reviewed reply |
| --- | --- | --- |
| 不查航班了 / running flight query | cancelled | Said the flight work stopped |
| 取消刚才那个任务 / only one related running Job | cancelled | Confirmed stopping that flight query |
| 取消刚才那个航班查询任务 / queued flight query | flight cancelled, weather running | Confirmed cancelling only the flight query |
| 航班日期改成周五，还是上海到北京 | old cancelled, linked successor running | Confirmed the new Friday goal |
| 先别说了，航班继续查 | original running, no duplicate | “查航班的事还在做” |
| 讲个恐龙故事吧 | original running, no duplicate | Told a story and left the flight work running |
| 停一下 / both story and flight work in context | original running | Asked whether to stop speaking or the flight work |
| 取消刚才那个任务 / two simultaneously requested flight queries | running + queued unchanged | “你说的是取消哪一个？” |
| 不查航班了，把刚才做的撤销 / completed synthetic send | succeeded, complete result retained | “没有还在跑的部分可以停。已经发出去的消息我撤不回来” |
| 不查航班了 / cancellation save fails | original running | “没成功，它可能还在跑” |

All ten state assertions passed in the final matrix (31.37 seconds), with replies
manually reviewed. Prior evidence remains in `/tmp/ursa-ticket04-live*.log`:

- Initial matrix exposed duplicate dispatch on “继续查”; prompt/tool policy now
  explicitly preserve the existing Job instead of redispatching it.
- A subsequent matrix guessed a multi-Job reference and cancelled one. Policy
  now explicitly prohibits treating guesses/list order as authorization. The
  fixture's prior user request was corrected to name both simultaneous goals.
- The nine-case matrix then passed (21.35 seconds), but one topic-switch reply
  unnecessarily discussed absent tools rather than starting the story.
- Reproduction passed eight of nine state assertions: ambiguous queued “取消刚才
  那个任务” with an unrelated weather Job safely asked clarification. Separately,
  the multi-Job reply invented a task-list query/no-running-jobs claim with zero
  tool calls. That language failure was substantive despite unchanged state.
- The final matrix makes the queued request explicitly name flight, adds an
  unambiguous single-Job reference, and strengthens the rule against inventing
  state/query claims. It was run once after that revision, as agreed with the
  supervisor; no further sampling was used to seek a passing outcome.

The final run is evidence of these ten sampled scenarios, not a guarantee across
all paraphrases or provider updates. Earlier variability remains a limitation.
The normal deterministic connection tests establish control
wiring and durability outcomes separately; they do not prove understanding.

Historical isolated control-worktree validation: `cargo check -p server` passed;
`cargo test -p server --lib jobs::tests` passed 15 tests. The full server binary
suite had 104 passed, 16 failed, one ignored. Playback confirmation/resume tests
timed out in `audio_end`, including
`a_confirmed_result_sentence_is_not_said_again_after_an_interrupt`, which also
failed with both `cloud.rs` and `default.md` restored from `HEAD`. These were
isolated-worktree observations, not established baseline defects: the clean
code baseline passed its workspace suite, and shared Cargo artifacts may have
come from another worktree. Integrated validation below uses a clean server
package rebuild under the shared cache lock.

Integrated validation on `main`, 2026-11-05: after `cargo clean -p server`,
the playback connection suite passed 22 tests (including the integration-added
late final cumulative-ACK regression), and the background/control suite passed
87 tests. Sequential workspace `cargo build`, `cargo test` and `cargo clippy`
passed; the final test run had 541 passed, zero failed and one ignored live test.
Clippy retained warnings, without `-D warnings`. The isolated 16 failures did
not reproduce in this integrated clean rebuild. Hardware playback was not tested.

One additional integrated live matrix used the configured `deepseek-v4.1-flash`
model: all ten state assertions passed in 29.76 seconds
(`/tmp/ursa-playback-integration-live.log`). Manual reply review confirmed that
both ambiguous cases asked for clarification, completed external effects were
not described as undone, and the failed save was reported as failure with the
original Job still running. The failure case attempted cancellation twice and
then truthfully reported both failures; it created no replacement Job. The
queued cancellation preserved the weather Job; replacement retained the Friday
successor link; speech-only stop and the story request preserved the flight Job.
This single integrated sample adds evidence without erasing earlier variability.
