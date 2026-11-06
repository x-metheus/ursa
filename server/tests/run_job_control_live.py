#!/usr/bin/env python3
"""Run harmless opt-in dialogue-model Job/session acceptance checks.

Usage: python3 server/tests/run_job_control_live.py [path/to/.env] [--suite jobs|session|all]
Reads literal KEY=value text, never evaluates shell expressions or prints secrets.
Only text-model routes, their provider keys, and tokenizer/budget settings are
forwarded from the optional file.
"""

import argparse
import fcntl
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
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", nargs="?", type=Path)
    parser.add_argument("--suite", choices=("jobs", "session", "all"), default="jobs")
    args = parser.parse_args()
    configured = {}
    if args.config:
        if not args.config.is_file():
            print("Live validation blocked: configuration file is absent", file=sys.stderr)
            return 2
        for line in args.config.read_text().splitlines():
            key, separator, value = line.strip().partition("=")
            if separator and allowed(key.strip()):
                configured[key.strip()] = value.strip().strip("\"'")
    # In particular, do not forward MCP credentials, production paths or speech
    # endpoint settings. The Rust check refuses MCP configuration as a backstop.
    environment = {key: value for key, value in os.environ.items() if not key.startswith("URSA_")}
    environment.update(configured)
    environment.update({key: value for key, value in os.environ.items() if allowed(key)})
    required = ["URSA_TEXT_PROVIDER", "URSA_TEXT_BASE_URL", "URSA_TEXT_MODEL"]
    provider = environment.get("URSA_TEXT_PROVIDER", "")
    if provider:
        required.append(f"URSA_PROVIDER_{provider.upper()}_API_KEY")
    missing = [key for key in required if not environment.get(key)]
    if missing:
        print("Live validation blocked: missing " + ", ".join(missing), file=sys.stderr)
        return 2
    root = Path(__file__).resolve().parents[2]
    # A worktree shares the main workspace Cargo cache, as required by AGENTS.md.
    common = subprocess.check_output(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=root, text=True).strip()
    environment["CARGO_TARGET_DIR"] = str(Path(common).parent / "target")
    tests = {
        "jobs": "live_conversational_job_control",
        "session": "live_session_owned_execution",
    }
    suites = tests if args.suite == "all" else [args.suite]
    # Python's advisory lock works on macOS too; no external `flock` binary.
    # Match the existing shared-cache lock, and run Cargo commands serially.
    with open("/tmp/ursa-playback-ticket-cargo.lock", "a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        # Shared caches may contain newer artifacts from another worktree.
        os.utime(root / "server/src/cloud.rs", None)
        failed = False
        for suite in suites:
            command = [
                "cargo", "test", "-p", "server", "--bin", "server", tests[suite],
                "--", "--ignored", "--nocapture", "--test-threads=1",
            ]
            failed |= subprocess.call(command, cwd=root, env=environment) != 0
        return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
