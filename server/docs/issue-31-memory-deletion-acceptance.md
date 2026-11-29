# Issue #31 Message History deletion

Run the formal acceptance from the repository root at the implementation commit. The test uses an isolated temporary directory and local HTTP fixtures for the completion, observation and embedding providers. It needs no provider credentials or running Voice Server.

```bash
mkdir -p target/issue-31
report=target/issue-31/maintainer-acceptance.log
(
  set -e
  git rev-parse HEAD
  cargo tree --locked -p server --depth 1 | grep -E '\b(rig|rig-memory|rmcp) v'
  cargo test --locked -p server --test voice_30 deletion::maintainer_acceptance_31 -- --ignored --exact --nocapture
) > "$report" 2>&1
status=$?
printf '\nacceptance_exit=%s\n' "$status" >> "$report"
cat "$report"
test "$status" -eq 0
```

Return `target/issue-31/maintainer-acceptance.log` for verification. A passing report has `acceptance_exit=0`, one passed test, `rig v0.47.1`, `rig-memory v0.47.1`, `rmcp v3.12.0`, and two #31 JSON records with `run` set to `formal_maintainer_acceptance`. The `before` record shows both stable sources from one Conversation and their hits for two paraphrased Recall queries. The same reflected note cites both sources, and the old text is present in the raw log, Rig's audit and as-of replay, and a real torn-tail sidecar. The `after_restart` record shows the same control in all three Agent read paths, an empty target Recall result, a single sanitized reset, and no target in the scoped raw or replay checks. It also records removal of numbered and destination-named temporary files, preserved tool pairing, and a successful append on the new lineage.

## Ordinary regression

```bash
cargo test --locked -p server --test voice_29 --test voice_30 -- --nocapture
cargo test --locked --workspace
```

The ordinary deletion scenario shares the acceptance assertions and labels its evidence `ordinary_regression`. Additional tests exercise equal text at separate IDs, deleting one side of a tool exchange, an unchanged legacy pairing issue, a failed log replacement, a failed observer request after replacement, a canceled deletion, and overlapping reads and writers through independent Agent handles. Both formal tests are ignored in these runs.

## Agent management and storage scope

- Call `Agent::delete_message(&source)` with the `SourceRef` returned by History or Recall. `Ok(true)` means the purge finished, and `Ok(false)` means the source was absent with no pending purge. A concurrent reader or Voice turn can cause `WouldBlock` before the purge starts. After a partial failure, retry the same `SourceRef`. The durable marker keeps that Conversation unavailable to History, original lookup, Observations and new turns across restarts until the retry succeeds. Recall skips the pending Conversation and can still search others.
- The Agent stages one reset through Rig's public `save` and installs it with `DirStore::replace_log` against the previous byte length. The reset preserves surviving message IDs and their allocation high-water mark. Replacing the old lineage discards its previous audit records and its current torn tail. Cleanup removes the affected log's recovery sidecars and Rig 0.46 destination-named temporary files. While holding DirStore's `.rig-memory.lock`, cleanup also removes uncommitted Rig 0.47 numbered `.rig-part` files from `logs`, `files/observations`, and `files/recovered`. Numbered files carry no Conversation ID. Committed recovery sidecars for other Conversations remain readable.
- Dependent observation notes are rebuilt from surviving cited originals. An interrupted rebuild keeps the Conversation fenced. Recall vectors are in memory and every query reconciles the cache against the visible originals before returning hits. The visibility fence covers in-flight Recall and turns that may consume Recall across Conversations.
- Deleting a tool-call message removes its paired result content. Deleting a result can leave a synthetic error result under a new ID so the surviving call stays paired. A neutral system boundary can preserve neighboring assistant IDs after deleting a separating message.
- The verified raw scope covers the active Conversation log and audit/replay, the observation file, and the recovery sidecars and temporary files described above. Other history entries can carry identical text or earlier generated paraphrases and keep their own identity. External copies, backups, storage-media remnants, provider-side retention and unreferenced Rig image blobs are outside this scope. The fixture verifies application and storage behavior with deterministic provider responses.
