# #34 Background result delivery

## Accepted design for the floor control cutover

A committed Report or `announce` Scheduled Execution enters the Proactive turn outbox for its Conversation under a stable result ID. The Voice Server can speak an eligible result on the active device connection when the floor is idle. An available result related to the current request can also contribute a Spoken segment and facts for that User turn. The Agent can retire results for obsolete goals while retaining the complete records for tool queries. [Conversation outbox ADR](adr/0006-scope-proactive-turns-to-conversation.md) · [Scheduled Tasks](issue-35-scheduled-tasks.md)

A result has one active playout lease. A matching Playback acknowledgment or a positive playout cursor transfers the settlement to the Conversation. It writes the full segment or supported prefix once under the stable result ID. A write failure leaves the result awaiting writeback across reconnect, so the new connection cannot claim it for playout. A zero cursor or unknown playout progress releases the lease for a delayed retry. When progress is unknown after PCM was sent, retry can replay audio that had already started. [Playout-synchronized history](adr/0004-full-streaming-single-spoken-segment.md)

## Fixture checks

```bash
cargo test --locked -p server --test integration voice_34:: -- --nocapture
cargo test --locked --workspace
cargo clippy --locked -p server --all-targets
cargo fmt --all -- --check
```

The original #34 fixture exercised the production Voice Server over WebSocket with a simulated device and local transcription, model, synthesis, and MCP fixtures. Its evidence is under `target/issue-34/`. The original runs covered relatedness, obsolete goals, results arriving while a reply or recording was active, and completed-result queries after reconnect.

Re-run those scenarios for the floor control cutover. Empty or failed transcription must release the floor. Test zero-cursor retry, positive-cursor consumption, TTS failure before and after PCM, and missing or late acknowledgment. Inject a writeback failure after a valid acknowledgment and reconnect before retrying. Verify one durable history commit per result and stable queries after reconnect and process restart. The hardware and software acceptance checklist covers the new wire contract. [Voice pipeline acceptance](../../docs/voice-pipeline-acceptance.md)
