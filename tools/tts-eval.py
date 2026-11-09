#!/usr/bin/env python3
"""Compare buffered MP3, buffered PCM and streamed PCM with real project TTS.

Uses fixed synthetic sentences, temporary stores and a loopback client.
No production MCP, model, microphone or real memory is used.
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
        "URSA_TEXT_PROVIDER", "URSA_TEXT_BASE_URL", "URSA_TEXT_MODEL", "URSA_TOKENIZER_FILE",
        "URSA_MODEL_CONTEXT_TOKENS", "URSA_APP_INPUT_TOKENS", "URSA_OUTPUT_TOKENS",
        "URSA_MAINTENANCE_OUTPUT_TOKENS", "URSA_HTTP_TIMEOUT_SECS", "URSA_MAX_RETRIES",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("config", type=Path)
    parser.add_argument("--count", type=int, default=20, help="samples per group; at least 20")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.count < 20:
        parser.error("acceptance requires at least 20 samples per group")
    root = Path(__file__).resolve().parents[1]
    environment = {key: value for key, value in os.environ.items() if not key.startswith("URSA_")}
    for line in args.config.read_text().splitlines():
        key, separator, value = line.strip().partition("=")
        if separator and allowed(key.strip()):
            environment[key.strip()] = value.strip().strip("\"'")
    environment.update({key: value for key, value in os.environ.items() if allowed(key)})
    common = Path(subprocess.check_output(["git", "rev-parse", "--path-format=absolute", "--git-common-dir"], cwd=root, text=True).strip())
    target = common.parent / "target"
    environment["CARGO_TARGET_DIR"] = str(target)
    stamp = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output = (args.output or Path.home() / ".cache/ursa/tts-baseline" / (stamp + ".jsonl")).resolve()
    output.parent.mkdir(parents=True, exist_ok=True)
    if output.exists():
        parser.error(f"output already exists: {output}")
    environment.update(URSA_TTS_EVAL_COUNT=str(args.count), URSA_TTS_EVAL_OUTPUT=str(output))
    build_log = output.with_suffix(".build.log")
    run_log = output.with_suffix(".log")
    print(f"TTS evaluation records: {output}\nExecution log: {run_log}", flush=True)
    with (target / ".voice-cargo.lock").open("a") as lock, run_log.open("w") as log:
        fcntl.flock(lock, fcntl.LOCK_EX)
        os.utime(root / "server/src/cloud.rs", None)
        os.utime(root / "server/src/lib.rs", None)
        with build_log.open("w") as build_output:
            build = subprocess.run(["cargo", "test", "-p", "server", "--bin", "server", "--no-run", "--message-format=json"], cwd=root, env=environment, stdout=build_output, stderr=subprocess.STDOUT)
        if build.returncode:
            print(f"Build failed, exit {build.returncode}: {build_log}", file=sys.stderr)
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
            print("No server test executable", file=sys.stderr)
            return 2
        listed = subprocess.run([executable, "live_tts_stream_comparison", "--list"], cwd=root, env=environment, capture_output=True, text=True)
        if listed.returncode or listed.stdout.count("live_tts_stream_comparison: test") != 1:
            print("Expected exactly one TTS evaluator; zero tests is a failure", file=sys.stderr)
            return 2
        process = subprocess.Popen([executable, "live_tts_stream_comparison", "--ignored", "--nocapture", "--test-threads=1"], cwd=root, env=environment, stdout=log, stderr=subprocess.STDOUT)
        fcntl.flock(lock, fcntl.LOCK_UN)
        status = process.wait()
    rows = [json.loads(line) for line in output.read_text().splitlines()] if output.exists() else []
    groups = ["buffered_mp3", "buffered_pcm", "streaming_pcm"]
    complete = len(rows) == args.count * len(groups) and all(sum(row.get("group") == group for row in rows) == args.count for group in groups)
    failed = sum(row.get("ok") is not True for row in rows)
    if not status and (not complete or failed):
        status = 2
    result = {"exit": status, "samples": len(rows), "expected_samples": args.count * len(groups), "complete": complete, "failures": failed}
    output.with_suffix(".status.json").write_text(json.dumps(result, indent=2))
    print(f"TTS evaluation result: {result}")
    return status


if __name__ == "__main__":
    raise SystemExit(main())
