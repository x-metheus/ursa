# Rig 0.46.0 Conversation and Report fixture

The `durable_handoff_fences_the_foreground_batch_and_runs_in_isolation` integration test at Ursa commit `2d1f1efc0450a9e399af07917453511e6a7fec7f` produced these files with Rig and rig-memory 0.46.0 and the loopback MCP fixture. The capture copied `conversation-default.jsonl` and `voice-jobs.json` from the test's data directory after the Report was saved. It recorded the complete history from `Agent::history` after reopening the data. `expected-report.json` is the `result` field of the saved task returned by the old Agent's lookup.

The Voice Server test compares the full Message History and its stable IDs to the capture. The Subagent recovery test reads the saved records to verify that startup rejects incompatible fields and preserves the file.

```bash
cargo +1.97.1 test --locked -p server --test voice_33 agent_reads_rig_0_46_conversation_with_stable_ids -- --exact
cargo +1.97.1 test --locked -p server --lib incompatible_task_request_and_report_fields_leave_saved_records_untouched
```
