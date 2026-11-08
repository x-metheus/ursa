#!/usr/bin/env python3
"""Compare real configured voice routes with synthetic tools and temporary data.

Example: python3 tools/voice-eval.py /path/to/.env --count 20
The configured TTS route is used unless --tts mock is explicitly selected.
No production MCP URL, data directory, prompt override, or correction route is forwarded.
"""
import argparse
import datetime
import fcntl
import json
import os
from pathlib import Path
import subprocess
import sys


def allowed(name):
    return name.startswith(("URSA_PROVIDER_", "URSA_TRANSCRIBE_", "URSA_SYNTHESIZE_")) or name in {
        "URSA_TEXT_PROVIDER", "URSA_TEXT_BASE_URL", "URSA_TEXT_MODEL", "URSA_TEXT_DISABLE_THINKING",
        "URSA_TOKENIZER_FILE", "URSA_MODEL_CONTEXT_TOKENS", "URSA_APP_INPUT_TOKENS",
        "URSA_OUTPUT_TOKENS", "URSA_MAINTENANCE_OUTPUT_TOKENS", "URSA_HTTP_TIMEOUT_SECS", "URSA_MAX_RETRIES",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("--count", type=int, default=20, help="samples per group; acceptance needs >=20")
    parser.add_argument("--groups", default="default,low,none,selected,final")
    parser.add_argument("--tts", choices=("configured", "mock"), default="configured")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    groups = args.groups.split(",")
    if args.count < 20 or len(set(groups)) != len(groups) or not set(groups) <= {"default", "low", "none", "selected", "final"}:
        parser.error("acceptance needs count >=20 and groups must uniquely name supported comparisons")
    environment = {key: value for key, value in os.environ.items() if not key.startswith("URSA_")}
    for line in args.config.read_text().splitlines():
        key, separator, value = line.strip().partition("=")
        if separator and allowed(key.strip()):
            environment[key.strip()] = value.strip().strip("\"'")
    environment.update({key: value for key, value in os.environ.items() if allowed(key)})
    root = Path(__file__).resolve().parents[1]
    common = Path(subprocess.check_output(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=root, text=True).strip())
    target = common.parent / "target"
    environment["CARGO_TARGET_DIR"] = str(target)
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output = (args.output or Path.home() / ".cache/ursa/voice-baseline" / (stamp + ".jsonl")).resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    environment.update(URSA_VOICE_EVAL_COUNT=str(args.count), URSA_VOICE_EVAL_GROUPS=args.groups,
                       URSA_VOICE_EVAL_TTS=args.tts, URSA_VOICE_EVAL_OUTPUT=str(output))
    if output.exists():
        parser.error(f"output already exists; choose a new path to preserve prior evidence: {output}")
    build_log = output.with_suffix(".build.log")
    log_path = output.with_suffix(".log")
    print(f"Evaluation records: {output}\nExecution log: {log_path}", flush=True)
    with (target / ".voice-cargo.lock").open("a") as lock, log_path.open("w") as execution_log:
        fcntl.flock(lock, fcntl.LOCK_EX)
        # Cargo shares artifact names across worktrees; force this binary to
        # rebuild from this checkout instead of accepting another lane's file.
        os.utime(root / "server/src/cloud.rs", None)
        command = ["cargo", "test", "-p", "server", "--bin", "server", "--no-run", "--message-format=json"]
        with build_log.open("w") as log:
            build = subprocess.run(command, cwd=root, env=environment, stdout=log, stderr=subprocess.STDOUT)
        if build.returncode:
            print(f"Build failed (exit {build.returncode}); log: {build_log}", file=sys.stderr)
            return build.returncode
        executable = None
        for line in build_log.read_text().splitlines():
            try:
                item = json.loads(line)
            except ValueError:
                continue
            if item.get("reason") == "compiler-artifact" and item.get("target", {}).get("name") == "server" and item.get("executable"):
                executable = item["executable"]
        if not executable:
            print(f"No test executable in {build_log}", file=sys.stderr)
            return 2
        listed = subprocess.run([executable, "live_voice_response_comparison", "--list"], cwd=root, env=environment, capture_output=True, text=True)
        if listed.returncode or listed.stdout.count("live_voice_response_comparison: test") != 1:
            print("Wrong test binary: expected exactly one evaluator; zero tests is a failure", file=sys.stderr)
            return 2
        process = subprocess.Popen([executable, "live_voice_response_comparison", "--ignored", "--nocapture", "--test-threads=1"], cwd=root, env=environment, stdout=execution_log, stderr=subprocess.STDOUT)
        # Popen has completed exec before this lock is released. Subsequent
        # builds may replace the artifact while this process keeps its image.
        fcntl.flock(lock, fcntl.LOCK_UN)
        status = process.wait()
    records = [json.loads(line) for line in output.read_text().splitlines()] if output.exists() else []
    complete = len(records) == args.count * len(groups) and all(sum(record.get("group") == group for record in records) == args.count for group in groups)
    failed = sum(record.get("ok") is not True for record in records)
    if status == 0 and (not complete or failed):
        status = 2
    result = {"exit": status, "samples": len(records), "expected_samples": args.count * len(groups), "transport_failures": failed, "complete": complete}
    output.with_suffix(".status.json").write_text(json.dumps(result, indent=2))
    print(f"Evaluation result: {result}; failures and outputs retained at {output}")
    return status


if __name__ == "__main__":
    raise SystemExit(main())
