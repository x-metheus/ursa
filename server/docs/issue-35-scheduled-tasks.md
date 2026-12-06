# Scheduled Tasks

Ursa’s Agent starts `ScheduleRuntime` in both Voice Server mode (`cargo run -p server`) and headless mode (`cargo run -p server -- --agent-only`). Headless mode uses the text and optional MCP configuration and runs until it receives Ctrl-C. `--agent-only TEXT` runs a single foreground turn and exits.

`manage_scheduled_tasks` accepts one-off delays and fixed intervals in seconds, and daily local times with an optional IANA timezone. An omitted timezone uses the server's local zone. A daily schedule skips nonexistent times at a DST transition and uses the earlier instant for a repeated wall time. A timing edit starts a new schedule. An instruction-only edit preserves the next due time. Cancel fences future occurrences. An occurrence already claimed can finish. The results action returns up to 20 recent completed executions for a task, including after cancellation.

The scheduler stores Scheduled Tasks and Scheduled Executions in `scheduled-tasks.sqlite3` under `URSA_DATA_DIR`. Claiming requires the saved task ID, revision, and due time to match. One transaction records the Scheduled Execution and advances the scheduling cursor. On restart, the scheduler skips missed dates, retains future dates, and marks unfinished claims `unknown`. Execution proceeds independently of the device connection and playback. Each Scheduled Execution gets its own Rig run with the tools obtained from the configured MCP connection.

The default task type is `record_only`. A device user can explicitly request a reminder or announcement to create an `announce` task. The schedule tool verifies the request against the current utterance before accepting `announce`. In the accepted floor control design, the Conversation in the saved `SourceRef` is the destination across timing and instruction edits, recurrences, and device reconnects. The same decoder reads existing records and ignores the old connection field. The schedule, next due time and saved results remain available after cutover. Each claimed execution saves the origin and the goal it actually ran. A headless Agent can manage schedules and run due work with text and optional MCP configuration. Creating an `announce` task requires a connected device turn.

`Agent::subscribe_scheduled_executions` emits `CompletedOccurrence` after the result commits. In the accepted design, a committed `announce` result enters the Conversation’s outbox under its occurrence ID, including when the device is offline. The Agent may attach a related result to a User turn during reply preparation. Later arrivals can wait for the idle floor. A result classified as obsolete stays queryable. The active device connection uses the common playout lease, acknowledgment, and truncation rules. Startup recovery skips missed occurrences, and the in-memory outbox starts empty. [Shared delivery policy](issue-34-result-delivery.md)

## Fixture checks

```sh
cargo test -p server --lib scheduled_tasks
cargo test -p server --test integration voice_35::
cargo test --locked -p server --test integration voice_36:: -- --nocapture
```

The fixture checks use a controlled clock and exercise real Rig 0.47.1 calls, a loopback MCP effect, and the production Voice Server adapter with simulated button, audio and playback acknowledgment events. The Agent-only fixture also restarts after a dispatched MCP effect, verifies the unknown result and skipped due dates, and drives a subsequent occurrence without a device. The #36 tests use loopback transcription and synthesis and gate model responses to exercise completions on both sides of the classification cutoff. The model responses are scripted. Physical playback and live-model interpretation require separate verification.
