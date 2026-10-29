"""Deterministic public CLI/helper checks; never substitutes for model inference."""
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import wave

from evaluate import counts, decide, manifest, run_rows, validate_groups


def fails(fn):
    try:
        fn()
    except ValueError:
        return
    raise AssertionError("expected rejection")


rows = [
    dict(id="r", speaker="P01", split="registration", recording_id="r", session="r", kind="single", pcm_sha256="a"),
    dict(id="c", speaker="P01", split="calibration", recording_id="c", session="c", kind="single", pcm_sha256="b"),
    dict(id="u", speaker="U01", split="calibration", recording_id="u", session="u", kind="single", pcm_sha256="c"),
    dict(id="h", speaker="U02", split="holdout", recording_id="h", session="h", kind="single", pcm_sha256="d"),
]
validate_groups(rows)
fails(lambda: validate_groups(rows + [dict(rows[-1], id="leak", recording_id="r")]))
fails(lambda: validate_groups(rows + [dict(rows[-1], id="leak", speaker="U01")]))
fails(lambda: validate_groups(rows + [dict(rows[-1], id="leak", pcm_sha256="b")]))
fails(lambda: validate_groups(rows + [dict(rows[-1], id="leak", session="c")]))
assert decide({"P01": 0.9, "P02": 0.9}, 0.8) is None
assert decide({"P01": 0.79}, 0.8) is None
assert decide({"P01": 0.8}, 0.8) == "P01"
result = counts([
    dict(status="ok", truth="P01", prediction="P02", kind="single"),
    dict(status="ok", truth="P01", prediction=None, kind="single"),
    dict(status="ok", truth=None, prediction="P01", kind="single"),
    dict(status="inference_failure", truth=None, prediction=None, kind="single"),
    dict(status="ok", truth=None, prediction="P01", kind="overlap"),
])
assert result["registered_wrong"] == dict(count=1, denominator=2, rate=0.5)
assert result["known_unknown"] == dict(count=1, denominator=2, rate=0.5)
assert result["unknown_accepted"] == dict(count=1, denominator=1, rate=1.0)
assert result["failures"] == {"inference_failure": 1}
assert counts([])["unknown_accepted"] == dict(count=0, denominator=0, rate=None)

script = str(Path(__file__).with_name("evaluate.py"))
with tempfile.TemporaryDirectory() as temporary:
    root = Path(temporary)
    workspace = root / "experiment"
    subprocess.run([sys.executable, script, "init", "--workspace", str(workspace)], check=True)
    source_audio = root / "source.wav"
    with wave.open(str(source_audio), "wb") as wav:
        wav.setnchannels(1)
        wav.setsampwidth(2)
        wav.setframerate(16000)
        wav.writeframes(b"\x01\x00" * 16000)
    source_manifest = root / "source.jsonl"
    imported_row = dict(id="numeric-boundary", speaker="P01", split="registration", day="D1", mode="button", scenario="selfcheck", samples=16000, duration_ms=1000, audio="source.wav", failure=None, recording_id="numeric-boundary", session="registration", kind="single")
    for value in (float("nan"), float("inf"), True):
        source_manifest.write_text(json.dumps(dict(imported_row, duration_ms=value)) + "\n")
        rejected = subprocess.run([sys.executable, script, "import", "--workspace", str(workspace), "--manifest", str(source_manifest)], capture_output=True)
        assert rejected.returncode != 0
        assert not (workspace / "manifest.jsonl").exists() and not list((workspace / "audio").iterdir())
    source_manifest.write_text(json.dumps(imported_row).replace('"duration_ms": 1000', '"duration_ms": 1e999') + "\n")
    rejected = subprocess.run([sys.executable, script, "import", "--workspace", str(workspace), "--manifest", str(source_manifest)], capture_output=True)
    assert rejected.returncode != 0 and not (workspace / "manifest.jsonl").exists()
    (root / "bad.wav").write_bytes(b"not a WAV")
    failure_rows = [
        dict(imported_row, id="bad-wav", audio="bad.wav"),
        dict(imported_row, id="disk-failure", audio=None, samples=0, duration_ms=0, failure="permission denied writing WAV"),
        dict(imported_row, id="empty", audio=None, samples=0, duration_ms=0, failure="empty_pcm"),
        dict(imported_row, id="silent", audio=None, failure="all_silence"),
    ]
    source_manifest.write_text("".join(json.dumps(row) + "\n" for row in failure_rows))
    subprocess.run([sys.executable, script, "import", "--workspace", str(workspace), "--manifest", str(source_manifest)], check=True)
    failure_report = counts(run_rows(workspace, None, manifest(workspace), {}, 0.8, 0))
    assert failure_report["failures"] == {"invalid_input": 3, "sampling_failure": 1}
    assert failure_report["completed"] == 0
    assert failure_report["unknown_rejected"] == dict(count=0, denominator=0, rate=None)
    for name in ("audio/clip.wav", "models/checkpoint", "frozen/campplus.json", "results/ecapa.json", "cache/item"):
        path = workspace / name
        path.parent.mkdir(exist_ok=True)
        path.write_bytes(b"sensitive")
    outside = root / "outside"
    outside.write_text("keep")
    (workspace / "escape").symlink_to(outside)
    rejected = subprocess.run([sys.executable, script, "delete", "--workspace", str(workspace)], capture_output=True)
    assert rejected.returncode != 0 and outside.read_text() == "keep" and workspace.exists()
    (workspace / "escape").unlink()
    blocked_audio = workspace / "audio" / "blocked.wav"
    blocked_audio.mkdir()
    withdrawal_row = {"id": "withdraw-me", "speaker": "P01", "audio": "audio/blocked.wav"}
    manifest_path = workspace / "manifest.jsonl"
    manifest_path.write_text(json.dumps(withdrawal_row) + "\n")
    command = [sys.executable, script, "withdraw", "--workspace", str(workspace), "--speaker", "P01"]
    rejected = subprocess.run(command, capture_output=True)
    assert rejected.returncode != 0 and blocked_audio.is_dir()
    assert json.loads(manifest_path.read_text()) == withdrawal_row
    blocked_audio.rmdir()
    blocked_audio.write_bytes(b"sensitive")
    subprocess.run(command, check=True)
    assert not blocked_audio.exists() and manifest_path.read_text() == ""
    assert all(not list((workspace / name).iterdir()) for name in ("frozen", "results", "cache"))
    subprocess.run([sys.executable, script, "delete", "--workspace", str(workspace)], check=True)
    assert not workspace.exists() and outside.read_text() == "keep"
    unrelated = root / "unrelated"
    unrelated.mkdir()
    rejected = subprocess.run([sys.executable, script, "delete", "--workspace", str(unrelated)], capture_output=True)
    assert rejected.returncode != 0 and unrelated.exists()
print("speaker evaluation selfcheck passed (no model claims)")
