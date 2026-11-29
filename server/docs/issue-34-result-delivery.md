# #34 Background result delivery

Ursa saves a report when a delegated task reaches a terminal state. The Voice Server opens an Agent result-delivery scope for each WebSocket connection. The Agent adapts `Agent::subagent_reports()` after the report is saved. Each `BackgroundResult` carries a typed result ID, the originating turn and Conversation, the connection UUID, the goal, and the saved outcome’s speech text. A missing or different connection leaves the report available through `task_status`.

When the user submits speech, the Agent uses the existing Rig observation model to assess outstanding goals against the current request. This includes delegated tasks still in progress, so changing a target can retire a result before it arrives. A related result already available contributes its own `Reply::Background` Spoken segment, and the current Rig reply receives the same facts for follow-up work. A related result that arrives while the reply is still playing can follow it as another segment in the same reply, including when a subagent reports while the handoff acknowledgment is playing. An unrelated result waits for the connection to become idle. An obsolete result is queryable without automatic delivery.

The Voice Server polls device input before background and playback work. Each result’s stable ID is bound to its active Spoken segment. Only a matching `playback_ack` after its `segment_end` confirms delivery. ButtonDown abandons the active result segment and starts recording. A duplicate ACK, an old ACK during another segment, and an ACK from a new connection cannot change that result’s delivery state. Generated speech is saved in Message History independently of confirmation. Outcomes and their identities remain available from their respective stores. Automatic eligibility and delivery state live for the originating connection.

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

The dependency tree should show `rig` and `rig-memory` `0.46.0` and `rmcp` `3.5.1`. The simulated device exercises the real Voice Server over WebSocket and the real Agent and Rig against loopback HTTP fixtures for transcription, OpenAI Chat Completions and SSE, streaming synthesis, and MCP. Barriers use the `recording` and `segment_end` frames, gated HTTP responses, the post-persistence completion event, and the WebSocket close handshake. The overall test timeout is a failure limit. The test log records Spoken segment IDs, accepted and ignored ACKs, and confirmation or abandonment of the corresponding result ID.

The five scenarios cover a result arriving while the user waits, reusing a result with a supplemental query, changing a target before and after the old result commits, withholding an unrelated result until idle, ButtonDown with a result already waiting for playback, interruption and late ACKs, and querying offline or disconnected results after reconnect. The ordinary workspace test run leaves the formal #29 and #31 maintainer tests ignored.

Local evidence is under `target/issue-34/`. `red.log` is the first runnable regression suite on the integrated base before result delivery, and `green.log` is the expanded suite after implementation. `workspace.log`, `clippy.log`, `fmt.log`, and `dependencies.log` capture the ordinary checks and dependency versions. `repeat.log` records ten default-parallel invocations of `cargo test --locked -p server --test voice_34 -- --skip config::`.

The fixtures exercise the relatedness and delivery contract with scripted provider responses. Live-model interpretation and physical playback remain unverified. If transcription or relatedness is unresolved, automatic delivery waits for a subsequent interpretable request. A lagged live completion feed leaves skipped results queryable, and reconnect starts a fresh delivery scope without replay.
