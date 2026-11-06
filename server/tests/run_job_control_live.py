#!/usr/bin/env python3
"""Run only the harmless opt-in dialogue-model Job-control check.

Usage: python3 server/tests/run_job_control_live.py [path/to/.env]
Reads literal KEY=value text, never evaluates shell expressions or prints secrets.
Only text-model routes, their provider keys, and tokenizer/budget settings are
forwarded from the optional file.
"""

import os
from pathlib import Path
import subprocess
import sys

ALLOWED = {
    "URSA_TEXT_PROVIDER", "URSA_TEXT_BASE_URL", "URSA_TEXT_MODEL",
    "URSA_TEXT_DISABLE_THINKING",
    "URSA_TOKENIZER_FILE", "URSA_MODEL_CONTEXT_TOKENS", "URSA_APP_INPUT_TOKENS",
    "URSA_OUTPUT_TOKENS", "URSA_CONTEXT_MARGIN_TOKENS",
}


def allowed(key):
    return key in ALLOWED or key.startswith("URSA_PROVIDER_")


def main():
    if len(sys.argv) > 2:
        raise SystemExit(__doc__)
    configured = {}
    if len(sys.argv) == 2:
        for line in Path(sys.argv[1]).read_text().splitlines():
            key, separator, value = line.strip().partition("=")
            if separator and allowed(key.strip()):
                configured[key.strip()] = value.strip().strip("\"'")
    # In particular, do not forward MCP credentials, production paths or speech
    # endpoint settings. The Rust check refuses MCP configuration as a backstop.
    environment = {key: value for key, value in os.environ.items() if not key.startswith("URSA_")}
    environment.update(configured)
    environment.update({key: value for key, value in os.environ.items() if allowed(key)})
    root = Path(__file__).resolve().parents[2]
    # A worktree shares the main workspace Cargo cache, as required by AGENTS.md.
    common = subprocess.check_output(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=root, text=True).strip()
    environment["CARGO_TARGET_DIR"] = str(Path(common).parent / "target")
    command = [
        "flock", "-x", "/tmp/ursa-playback-ticket-cargo.lock",
        # Shared worktree caches can otherwise reuse a newer executable built
        # from another worktree. Refresh this source's mtime under the lock.
        "sh", "-c", 'touch server/src/cloud.rs && exec cargo "$@"', "ursa-job-control-live",
        "test",
        "-p", "server", "--bin", "server", "live_conversational_job_control",
        "--", "--ignored", "--nocapture", "--test-threads=1",
    ]
    return subprocess.call(command, cwd=root, env=environment)


if __name__ == "__main__":
    raise SystemExit(main())
