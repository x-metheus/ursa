# Scheduled Tasks

The Rig Agent owns scheduling in both Voice Server mode (`cargo run -p server --bin voice`) and headless mode (`cargo run -p server --bin voice -- --agent-only`). Headless mode uses the text and optional MCP configuration and runs until interrupted. `--agent-only TEXT` runs a single foreground turn and exits.

`manage_scheduled_tasks` accepts one-off delays and fixed intervals in seconds, and daily local times with an optional IANA timezone. An omitted timezone uses the server's local zone. A daily schedule skips nonexistent times at a DST transition and uses the earlier instant for a repeated wall time. A timing edit starts a new schedule. An instruction-only edit preserves the next due time. Cancel fences future occurrences. An occurrence already claimed can finish. The results action returns up to 20 recent completed executions for a task, including after cancellation.

The scheduler stores tasks and executions in `scheduled-tasks.sqlite3` under `URSA_DATA_DIR`. Claiming requires the saved task ID, revision, and due time to match. One transaction records the occurrence and advances the scheduling cursor. On restart, the scheduler skips missed dates, retains future dates, and marks unfinished claims `unknown`. Device connection and playback do not control execution. Each occurrence gets its own Rig run with only the tools obtained from the configured MCP connection.

The default task type is `record_only`. `Agent::subscribe_scheduled_executions` supplies typed `CompletedOccurrence` events after the result commits. Consumers can use the occurrence ID for correlation and look up stored results separately. Playback policy belongs to #36.

## Fixture checks

```sh
cargo test -p server --lib scheduled_tasks
cargo test -p server --test voice_35
```

The fixture checks use a controlled clock and exercise real Rig 0.46 calls, a loopback MCP effect, and the production Voice Server adapter with simulated button, audio and playback acknowledgement events. The Agent-only fixture also restarts after a dispatched MCP effect, verifies the unknown result and skipped due dates, and drives a subsequent occurrence without a device.
