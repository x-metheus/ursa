# #34 Background result delivery

The subagent store saves a Report at completion and sends an event with its stable ID, the originating turn and Conversation, the connection ID, the goal, and the saved outcome. The live connection consumes that event to enqueue the speech. The Agent snapshots active goals and drains the connection’s Report inbox before classifying the current request. Reports completed without their originating connection remain available through `task_status`.

When the user submits speech, the Agent uses the existing Rig observation model to assess outstanding goals against the current request. This includes delegated tasks still in progress, so changing a target can retire a result before it arrives. A related result already available contributes its own `Reply::Background` Spoken segment, and the current Rig reply receives the same facts for follow-up work. A related result that arrives while the reply is still playing can follow it as another segment in the same reply, including when a subagent reports while the handoff acknowledgment is playing. An unrelated result waits for the connection to become idle. An obsolete result is queryable without automatic delivery.

The Voice Server polls device input before background and playback work. A result leaves the pending queue when its Spoken segment starts. Only a matching `playback_ack` after that segment’s `segment_end` confirms delivery. ButtonDown ends the active attempt and starts recording. Eligible results that have yet to start stay queued. The server ignores early, stale and duplicate acknowledgments. The Conversation saves generated speech once per stable result ID independently of playback. A nonempty recording with empty or failed transcription keeps automatic delivery paused until the next interpretable request. Reconnecting starts a new pending queue.

The same feed carries committed `announce` occurrences as `BackgroundResultId::ScheduledExecution(occurrence_id)`. Their saved origin determines eligibility, and their Spoken segments use the same acknowledgment path. The [Scheduled Tasks documentation](issue-35-scheduled-tasks.md) describes the classification cutoff for these results.

## Reproduce the local checks

```bash
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
cargo tree --locked -p server --depth 1
cargo test --locked -p server --test voice_34 -- --test-threads=1 --nocapture
cargo test --locked --workspace
cargo clippy --locked -p server --all-targets
cargo fmt --all -- --check
```

The dependency tree should show `rig` and `rig-memory` `0.47.1` and `rmcp` `3.12.0`. The simulated device exercises the real Voice Server over WebSocket and the real Agent and Rig against loopback HTTP fixtures for transcription, OpenAI Chat Completions and SSE, streaming synthesis, and MCP. Barriers use the `recording` and `segment_end` frames, gated HTTP responses, the post-persistence completion event, and the WebSocket close handshake. The overall test timeout is a failure limit. The test log records Spoken segment IDs, accepted and ignored ACKs, and confirmation or abandonment of the corresponding result ID.

The scenarios cover results arriving during a reply or recording, related facts in follow-up requests, retiring old goals, waiting until idle for unrelated results, interrupting the first of two selected Reports, empty and failed transcription, and querying completed results after reconnect. The history test also verifies stable identity across reopening and deletion. The ordinary workspace test run leaves the formal #29 and #31 maintainer tests ignored.

Local evidence is under `target/issue-34/`. `red.log` is the first runnable regression suite on the integrated base before result delivery, and `green.log` is the expanded suite after implementation. `workspace.log`, `clippy.log`, `fmt.log`, and `dependencies.log` capture the ordinary checks and dependency versions. `repeat.log` records ten default-parallel invocations of `cargo test --locked -p server --test voice_34 -- --skip config::`.

The fixtures exercise relatedness and delivery with scripted provider responses. Live-model interpretation and physical playback require separate verification. If relatedness is unresolved, automatic delivery waits for a subsequent interpretable request. A lagged Scheduled Execution feed leaves skipped results queryable.
