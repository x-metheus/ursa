# Issue #30 memory acceptance

Run these commands from the repository root at the implementation commit. The tests use isolated temporary data directories and local HTTP fixtures for chat, embeddings, speech and MCP.

```bash
set -o pipefail
cargo tree --locked -p server -i rig
cargo test --locked -p server --test voice_30 -- --nocapture
cargo test --locked -p server --test voice_29 interrupted_history_survives_voice_server_restart_and_device_reconnect -- --exact --nocapture
```

The first command should show `rig v0.47.1`. The `voice_30` report identifies the target and independent control by conversation and Rig message ID. Its assertions cover observation and reflection requests to the provider, complete provenance for the asserted sources, observation persistence on reopen, recent originals and earlier observations in the next provider request, and the original target and control still present in the active Rig log. Semantic queries are paraphrases. The fixture verifies index readiness, resolves a returned reference through the Agent, and exercises the Rig Recall tool from another conversation. The other two `voice_30` tests cover failed observation followed by retry and failed input persistence before the provider is called.

The reconnect test restarts the actual `voice` process with the same data directory, then connects two simulated devices in succession. Each follow-up model request must carry the original input, both generated segments and the paired MCP call and result. The previous provider's gated tail must be absent. The report ends with a JSON record of the restart and reconnect evidence.

## Runtime and storage

`cargo run --locked -p server` serves the `default` conversation. To select a different conversation, pass `-- --conversation field-notes`. `--agent-only TEXT` can follow the conversation option. A Voice Server process binds its device connections to the conversation selected at startup. Reconnecting or restarting with the same `URSA_DATA_DIR` and conversation ID resumes its history. The Agent interface accepts a conversation ID per turn. Recall covers all conversations under that user's data directory.

Recall uses an OpenAI-compatible embeddings endpoint. It defaults to the text provider and URL with model `text-embedding-3-small`. Set `URSA_VOICE_RECALL_MODEL` for a different embedding model. Use `URSA_VOICE_RECALL_PROVIDER` and `URSA_VOICE_RECALL_BASE_URL` to route to another registered provider. The first Recall sends searchable text from the original entries to the configured embedding provider in batches. Vectors are rebuilt on demand after restart and refreshed from live originals after changes. `Agent::recall` reports the indexed source count and returns full originals. The model tool receives up to five source references with excerpts capped at 4,096 UTF-8 bytes per source. The fixture validates retrieval mechanics with deterministic provider outputs. Production chat and embedding quality require a separate live-model run.

Message History is the active Rig log under `URSA_DATA_DIR/voice-sessions/logs/`, named `conversation-<id>.jsonl`. `rig_memory::load`, `rig_memory::history` and `Store::read_log` expose the folded conversation, change history and log bytes. The Agent holds a per-conversation writer lock while it saves accepted input before calling the model and commits generated output and tool facts on completion or observed interruption. Playback acknowledgment remains part of the connected Voice Server's delivery state. A process killed mid-turn can lose generated output that has yet to be committed.

Observation and reflection use a tool-free Rig Agent on the configured text model. The foreground memory pass selects source-disjoint observations and keeps the remaining originals, preserving complete tool exchanges. Background maintenance leaves the latest four turns out of its observation candidates and observes older batches when four eligible turns or 6,000 estimated tokens accumulate. At four observations it attempts to compress the oldest three. Only successfully persisted observations can replace originals in the prompt. An observation or reflection carries the union of its original message IDs and a digest of the source entries. Losing or changing any source invalidates the record on read. Provider errors can leave more original history in the prompt while observation is retried. [Prompt selection and deletion cases](memory-flow.md)

The Recall tool exchange is transient, which keeps copies of tool results out of Message History. Generated assistant text remains an original message in its own right. Recall resolves hits from the same live-entry snapshot used to refresh the vector index. A future removal needs to coordinate with in-flight Recall reads and verify raw-log recoverability. Rig `Conversation::splice` records a change, retaining older log records. Rig's `rewrite` API changes payloads in the active log of a stopped session while preserving record structure. Raw-log rewrite, deletion and deletion verification are tracked in #31.

## API references

- Rig session persistence and inspection. [DirStore](https://docs.rs/rig-memory/0.46.0/rig_memory/struct.DirStore.html) · [save](https://docs.rs/rig-memory/0.46.0/rig_memory/fn.save.html) · [history](https://docs.rs/rig-memory/0.46.0/rig_memory/fn.history.html) · [rewrite](https://docs.rs/rig-memory/0.46.0/rig_memory/fn.rewrite.html)
- Rig’s stable message identity and Agent extension points. [Conversation](https://docs.rs/rig/0.46.0/rig/conversation/struct.Conversation.html) · [AgentBuilder::memory](https://docs.rs/rig/0.46.0/rig/agent/struct.AgentBuilder.html#method.memory) · [AgentHook](https://docs.rs/rig/0.46.0/rig/agent/trait.AgentHook.html) · [Tool](https://docs.rs/rig/0.46.0/rig/tool/trait.Tool.html)
- Rig embedding and vector search. [OpenAI::embedding](https://docs.rs/rig/0.46.0/rig/providers/openai/struct.OpenAI.html#method.embedding) · [InMemoryVectorIndex](https://docs.rs/rig/0.46.0/rig/vector_store/in_memory_store/struct.InMemoryVectorIndex.html)
