#!/usr/bin/env python3
"""Local-only CAMPPlus/ECAPA evaluation. See README.md for consent and evidence limits."""
import argparse
from collections import Counter, defaultdict
import hashlib
import importlib.metadata
import json
import math
import os
from pathlib import Path
import platform
import resource
import shutil
import subprocess
import sys
import time
import urllib.request
import wave

MARKER = ".ursa-speaker-eval"
MODELS = {
    "campplus": {
        "repo": "funasr/campplus", "revision": "e4b6ede7ce16997aff4ae69fbca1f0175e2afede",
        "files": ["README.md", "config.yaml", "configuration.json", "campplus_cn_common.bin"],
        "license": "Apache-2.0 (publisher model card); FunASR code MIT",
        "preprocessing": "FunASR extract_feature: official 80-bin Kaldi FBank, utterance mean subtraction; PCM float32 /32768",
    },
    "ecapa": {
        "repo": "speechbrain/spkrec-ecapa-voxceleb", "revision": "0f99f2d0ebe89ac095bcc5903c4dd8f72b367286",
        "files": ["README.md", "hyperparams.yaml", "embedding_model.ckpt", "mean_var_norm_emb.ckpt", "classifier.ckpt", "label_encoder.txt", "example1.wav", "example2.flac"],
        "license": "Apache-2.0 (publisher model card); SpeechBrain code Apache-2.0",
        "preprocessing": "SpeechBrain EncoderClassifier.encode_batch(normalize=False): official 80-bin FBank, sentence mean normalization, embedding network; PCM float32 /32768",
    },
}


def dump(path, value):
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, ensure_ascii=False, indent=2, allow_nan=False) + "\n", encoding="utf-8")
    temporary.replace(path)


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def no_links(path):
    absolute = path.absolute()
    if any(p.is_symlink() for p in (absolute, *absolute.parents)):
        raise ValueError("symlink paths are not permitted")
    if path.is_dir():
        for directory, dirs, files in os.walk(path, followlinks=False):
            for name in dirs + files:
                item = Path(directory) / name
                if item.is_symlink() or not (item.is_file() or item.is_dir()):
                    raise ValueError("symlinks and special files are not permitted")


def workspace(path, create=False):
    path = Path(path).expanduser().absolute()
    no_links(path)
    if create and not path.exists():
        path.mkdir(parents=True, mode=0o700)
        dump(path / MARKER, {"root": str(path.resolve()), "version": 1})
    if path == Path("/") or not (path / MARKER).is_file():
        raise ValueError("not a marked speaker-evaluation workspace")
    if json.loads((path / MARKER).read_text())["root"] != str(path.resolve()):
        raise ValueError("workspace marker belongs to another path")
    for name in ("audio", "models", "frozen", "results", "cache"):
        if create:
            (path / name).mkdir(exist_ok=True, mode=0o700)
    return path


def manifest(root):
    path = root / "manifest.jsonl"
    rows = [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()] if path.exists() else []
    for row in rows:
        audio = row.get("audio")
        if audio is not None and (Path(audio).parent != Path("audio") or Path(audio).name in ("", ".", "..")):
            raise ValueError("managed audio path must be a direct child of audio/")
    return rows


def save_manifest(root, rows):
    temporary = root / "manifest.jsonl.tmp"
    temporary.write_text("".join(json.dumps(row, ensure_ascii=False) + "\n" for row in rows), encoding="utf-8")
    temporary.replace(root / "manifest.jsonl")


def validate_groups(rows):
    seen = {}
    ids = set()
    registered = {r["speaker"] for r in rows if r["split"] == "registration"}
    unknown = defaultdict(set)
    independent_holdout = set()
    for row in rows:
        if row["id"] in ids:
            raise ValueError("duplicate clip id")
        ids.add(row["id"])
        for field in ("recording_id", "session", "pcm_sha256"):
            value = row.get(field)
            if not value:
                continue
            key = (field, value)
            if key in seen and seen[key] != row["split"]:
                raise ValueError(f"cross-split {field} leakage")
            seen[key] = row["split"]
            if row["split"] == "holdout" and field in ("recording_id", "pcm_sha256"):
                if key in independent_holdout:
                    raise ValueError(f"duplicate holdout {field}; slices are not independent evidence")
                independent_holdout.add(key)
        if row["split"] == "registration" and row["kind"] != "single":
            raise ValueError("registration must be single-speaker speech")
        if row["kind"] == "single" and row["speaker"] not in registered:
            unknown[row["speaker"]].add(row["split"])
    if any({"calibration", "holdout"} <= splits for splits in unknown.values()):
        raise ValueError("unknown participants overlap calibration and holdout")
    return registered


def pcm(path):
    with wave.open(str(path), "rb") as wav:
        if (wav.getnchannels(), wav.getsampwidth(), wav.getframerate(), wav.getcomptype()) != (1, 2, 16000, "NONE"):
            raise ValueError("requires 16kHz mono PCM16 WAV")
        frames = wav.getnframes()
        raw = wav.readframes(frames)
        if len(raw) != frames * 2 or not frames:
            raise ValueError("empty or truncated PCM")
    return raw, frames


def import_manifest(root, source):
    source = Path(source).expanduser().absolute()
    no_links(source)
    rows = manifest(root)
    new = []
    for line in source.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        row = json.loads(line)
        for field in ("id", "recording_id", "session", "day", "scenario"):
            if not isinstance(row.get(field), str) or not row[field].strip():
                raise ValueError(f"missing annotation: {field}")
        if row.get("kind") not in ("single", "overlap", "noise", "playback"):
            raise ValueError("missing/invalid kind annotation")
        if row["kind"] == "single" and (not isinstance(row.get("speaker"), str) or not row["speaker"].strip() or row["speaker"] == "unknown"):
            raise ValueError("single-speaker rows need a participant pseudonym, including unknown people")
        if row.get("split") not in ("registration", "calibration", "holdout") or row.get("mode") not in ("button", "realtime"):
            raise ValueError("missing/invalid split or mode annotation")
        if row.get("cohort", "unspecified") not in ("adult", "child", "unspecified"):
            raise ValueError("invalid cohort")
        if type(row.get("samples")) is not int or row["samples"] < 0 or type(row.get("duration_ms")) not in (int, float) or not math.isfinite(row["duration_ms"]) or row["duration_ms"] < 0:
            raise ValueError("missing/invalid actual sample count or duration")
        row = {k: row.get(k) for k in ("id", "speaker", "split", "recording_id", "session", "day", "mode", "scenario", "samples", "duration_ms", "kind", "failure")}
        row["cohort"] = json.loads(line).get("cohort", "unspecified")
        original_audio = json.loads(line).get("audio")
        row["audio"] = None
        row["pcm_sha256"] = None
        if original_audio:
            relative = Path(original_audio)
            if relative.is_absolute() or ".." in relative.parts:
                raise ValueError("audio must stay beneath its source manifest directory")
            audio = source.parent / relative
            no_links(audio)
            if not audio.is_file():
                row["failure"] = row["failure"] or "audio_missing"
            else:
                try:
                    raw, frames = pcm(audio)
                    if frames != row["samples"] or abs(frames / 16 - row["duration_ms"]) >= 1:
                        raise ValueError("manifest sample count/duration disagrees with WAV")
                    row["pcm_sha256"] = hashlib.sha256(raw).hexdigest()
                except (ValueError, wave.Error, EOFError) as error:
                    row["failure"] = row["failure"] or f"invalid_input: {error}"
                row["audio"] = "audio/" + hashlib.sha256(row["id"].encode()).hexdigest() + ".wav"
                row["_source"] = audio
        elif not row["failure"]:
            row["failure"] = "audio_missing"
        new.append(row)
    if len({r["id"] for r in rows + new}) != len(rows + new):
        raise ValueError("duplicate clip id; prefix ids when merging windows")
    # Validate all available split constraints once every window has been imported, at calibration.
    for row in new:
        if "_source" in row:
            shutil.copyfile(row.pop("_source"), root / row["audio"])
    save_manifest(root, rows + new)


def prepare(root):
    for name, model in MODELS.items():
        target = root / "models" / name
        target.mkdir(exist_ok=True)
        for filename in model["files"]:
            path = target / filename
            if not path.exists():
                url = f"https://huggingface.co/{model['repo']}/resolve/{model['revision']}/{filename}"
                temporary = path.with_suffix(path.suffix + ".download")
                urllib.request.urlretrieve(url, temporary)
                temporary.replace(path)
        dump(target / "provenance.json", {**model, "sha256": {f: digest(target / f) for f in model["files"]}})


def model_provenance(root, name):
    target = root / "models" / name
    value = json.loads((target / "provenance.json").read_text())
    if any(value.get(k) != v for k, v in MODELS[name].items()):
        raise ValueError("model provenance does not match fixed candidate")
    if any(digest(target / filename) != value["sha256"].get(filename) for filename in MODELS[name]["files"]):
        raise ValueError("model file changed after preparation")
    return value


def rss():
    for line in Path("/proc/self/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) * 1024
    raise ValueError("Linux /proc RSS unavailable")


def hardware():
    return {
        "os": platform.platform(), "machine": platform.machine(), "processor": platform.processor(),
        "cpu": next((line.split(":", 1)[1].strip() for line in Path("/proc/cpuinfo").read_text().splitlines() if line.startswith("model name")), "unknown"),
        "logical_cpus": os.cpu_count(), "python": platform.python_version(), "backend": "PyTorch CPU", "gpu": "not used",
        "dependencies": {d.metadata["Name"]: d.version for d in importlib.metadata.distributions()},
    }


class Encoder:
    def __init__(self, root, name, threads):
        self.name = name
        self.baseline = rss()
        started = time.perf_counter()
        import torch
        self.torch = torch
        torch.set_num_threads(threads)
        self.provenance = model_provenance(root, name)
        target = root / "models" / name
        if name == "campplus":
            from funasr.models.campplus.model import CAMPPlus
            from funasr.models.campplus.utils import extract_feature
            self.extract_feature = extract_feature
            self.model = CAMPPlus()
            self.model.load_state_dict(torch.load(target / "campplus_cn_common.bin", map_location="cpu", weights_only=True), strict=True)
            self.model.eval()
        else:
            from speechbrain.inference.classifiers import EncoderClassifier
            from speechbrain.utils.fetching import LocalStrategy
            from hyperpyyaml import load_hyperpyyaml
            with (target / "hyperparams.yaml").open(encoding="utf-8") as source:
                hparams = load_hyperpyyaml(source, {"pretrained_path": str(target)})
            pretrainer = hparams["pretrainer"]
            pretrainer.set_collect_in(str(root / "cache" / "ecapa"))
            pretrainer.collect_files(default_source=str(target), local_strategy=LocalStrategy.COPY)
            pretrainer.load_collected()
            self.model = EncoderClassifier(hparams["modules"], hparams, run_opts={"device": "cpu"})
        self.cold_ms = (time.perf_counter() - started) * 1000
        self.loaded_rss = rss()
        self.threads = threads

    def encode(self, raw):
        import numpy as np
        tensor = self.torch.from_numpy(np.frombuffer(raw, dtype="<i2").astype("float32") / 32768)
        with self.torch.inference_mode():
            if self.name == "campplus":
                features, _, _ = self.extract_feature([tensor])
                embedding = self.model(features.float()).reshape(-1)
            else:
                embedding = self.model.encode_batch(tensor.unsqueeze(0), normalize=False).reshape(-1)
            norm = embedding.norm()
            if embedding.numel() != 192 or not self.torch.isfinite(embedding).all() or norm <= 0:
                raise ValueError("invalid speaker embedding")
            return (embedding / norm).tolist()

    def measurements(self, observations):
        ordered = sorted(observations)
        return {
            "cold_load_ms": self.cold_ms, "rss_before_runtime_load_bytes": self.baseline,
            "rss_after_model_load_bytes": self.loaded_rss, "rss_after_warmup_bytes": self.warm_rss,
            "rss_current_bytes": rss(), "process_peak_rss_bytes": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
            "memory_scope": "fresh per-model Linux process lifetime peak; includes runtime/model/templates/inputs; not integrated Ursa increment",
            "rss_tool": "/proc/self/status VmRSS; resource.getrusage ru_maxrss (Linux KiB); independently sampled counters can differ slightly",
            "threads": self.threads, "offline_serial_ms": observations, "count": len(observations),
            "p50_ms": ordered[math.ceil(0.5 * len(ordered)) - 1] if ordered else None,
            "p95_ms": ordered[math.ceil(0.95 * len(ordered)) - 1] if ordered else None,
            "max_ms": max(ordered) if ordered else None,
            "latency_scope": "complete PCM in memory through preprocessing/embedding/template comparison/rejection; excludes disk/network/turn segmentation; not board end-to-end",
            "quantiles": "nearest rank; small sample quantiles do not establish reliable tail latency",
        }


def dot(left, right):
    return sum(a * b for a, b in zip(left, right))


def decide(scores, threshold):
    if not scores:
        return None
    ordered = sorted(scores.items(), key=lambda item: item[1], reverse=True)
    if ordered[0][1] < threshold or (len(ordered) > 1 and abs(ordered[0][1] - ordered[1][1]) <= 1e-7):
        return None
    return ordered[0][0]


def infer(encoder, raw, templates, min_duration_ms):
    if len(raw) / 32 < min_duration_ms:
        return {}, "short_reject"
    vector = encoder.encode(raw)
    return {person: max(-1.0, min(1.0, dot(vector, template))) for person, template in templates.items()}, "scored"


def check_row_pcm(root, row):
    if row["failure"]:
        raise ValueError(row["failure"])
    raw, _ = pcm(root / row["audio"])
    if hashlib.sha256(raw).hexdigest() != row["pcm_sha256"]:
        raise ValueError("audio changed since import")
    if not any(raw):
        raise ValueError("all-zero PCM; no valid input")
    return raw


def rate(number, denominator):
    return {"count": number, "denominator": denominator, "rate": number / denominator if denominator else None}


def counts(results):
    known = [r for r in results if r["status"] == "ok" and r["kind"] == "single" and r["truth"] is not None]
    unknown = [r for r in results if r["status"] == "ok" and r["kind"] == "single" and r["truth"] is None]
    difficult = [r for r in results if r["status"] == "ok" and r["kind"] != "single"]
    confusion = Counter((r["truth"] or "unknown", r["prediction"] or "unknown") for r in results if r["status"] == "ok" and r["kind"] == "single")
    return {
        "planned": len(results), "completed": sum(r["status"] == "ok" for r in results),
        "obtained_audio": sum(r.get("audio") is not None for r in results),
        "failures": dict(Counter(r["status"] for r in results if r["status"] != "ok")),
        "failure_reasons": dict(Counter(r.get("reason", "unspecified") for r in results if r["status"] != "ok")),
        "registered_correct": rate(sum(r["prediction"] == r["truth"] for r in known), len(known)),
        "registered_wrong": rate(sum(r["prediction"] is not None and r["prediction"] != r["truth"] for r in known), len(known)),
        "known_unknown": rate(sum(r["prediction"] is None for r in known), len(known)),
        "unknown_accepted": rate(sum(r["prediction"] is not None for r in unknown), len(unknown)),
        "unknown_rejected": rate(sum(r["prediction"] is None for r in unknown), len(unknown)),
        "difficult_named": rate(sum(r["prediction"] is not None for r in difficult), len(difficult)),
        "difficult_rejected": rate(sum(r["prediction"] is None for r in difficult), len(difficult)),
        "confusion": [{"truth": t, "prediction": p, "count": n} for (t, p), n in sorted(confusion.items())],
    }


def report(results):
    strata = {}
    for field in ("mode", "day", "speaker", "cohort", "scenario", "duration_bucket", "kind"):
        groups = defaultdict(list)
        for row in results:
            groups[str(row.get(field, "unspecified"))].append(row)
        strata[field] = {key: counts(group) for key, group in sorted(groups.items())}
    return {"overall": counts(results), "strata": strata}


def rows_fingerprint(rows):
    return hashlib.sha256(json.dumps(rows, sort_keys=True, ensure_ascii=False).encode()).hexdigest()


def run_rows(root, encoder, rows, templates, threshold, minimum):
    results = []
    for row in rows:
        result = dict(row, truth=row["speaker"] if row["kind"] == "single" and row["speaker"] in templates else None, prediction=None)
        duration = row["duration_ms"]
        result["duration_bucket"] = "<1s" if duration < 1000 else "1-3s" if duration < 3000 else ">=3s"
        try:
            raw = check_row_pcm(root, row)
        except (ValueError, OSError, wave.Error, EOFError) as error:
            failure = row["failure"]
            invalid = not failure or failure in ("empty_pcm", "all_silence") or failure.startswith("invalid_input:")
            result.update(status="invalid_input" if invalid else "sampling_failure", reason=str(error))
            results.append(result)
            continue
        started = time.perf_counter()
        try:
            scores, reason = infer(encoder, raw, templates, minimum)
            result.update(status="ok", prediction=decide(scores, threshold), scores=scores, reason=reason)
        except Exception as error:
            result.update(status="inference_failure", reason=f"{type(error).__name__}: {error}")
        result["offline_ms"] = (time.perf_counter() - started) * 1000
        results.append(result)
    return results


def calibrate(root, name, minimum, threads):
    rows = manifest(root)
    registered = validate_groups(rows)
    if (root / "frozen" / f"{name}.json").exists():
        raise ValueError("candidate already frozen; use a new experiment after inspecting holdout")
    reg = [r for r in rows if r["split"] == "registration"]
    calibration = [r for r in rows if r["split"] == "calibration"]
    if not registered or not calibration or not any(r["kind"] == "single" and r["speaker"] not in registered for r in calibration):
        raise ValueError("requires registration and calibration containing known and separately identified unknown people")
    if not registered <= {r["speaker"] for r in calibration if r["kind"] == "single"}:
        raise ValueError("each registered participant needs independent calibration speech")
    encoder = Encoder(root, name, threads)
    embeddings = defaultdict(list)
    for row in reg:
        raw = check_row_pcm(root, row)
        if len(raw) / 32 < minimum:
            raise ValueError("registration below frozen minimum input duration")
        embeddings[row["speaker"]].append(encoder.encode(raw))
    templates = {}
    for person, vectors in embeddings.items():
        mean = [sum(values) / len(vectors) for values in zip(*vectors)]
        norm = math.sqrt(dot(mean, mean))
        if norm <= 0:
            raise ValueError("degenerate registration template")
        templates[person] = [value / norm for value in mean]
    encoder.warm_rss = rss()
    results = run_rows(root, encoder, calibration, templates, 2.0, minimum)
    if not any(r["status"] == "ok" and r["truth"] is not None for r in results) or not any(r["status"] == "ok" and r["kind"] == "single" and r["truth"] is None for r in results):
        raise ValueError("no completed known/unknown calibration decisions")
    thresholds = sorted({2.0, -1.0, *(score for r in results for score in r.get("scores", {}).values())})
    tradeoffs = []
    for threshold in thresholds:
        predictions = [dict(r, prediction=decide(r.get("scores", {}), threshold)) for r in results]
        summary = counts(predictions)
        bad = summary["registered_wrong"]["count"] + summary["unknown_accepted"]["count"] + summary["difficult_named"]["count"]
        tradeoffs.append({"threshold": threshold, "bad_accepts": bad, "known_rejected": summary["known_unknown"]["count"], "counts": summary})
    selected = min(tradeoffs, key=lambda value: (value["bad_accepts"], value["known_rejected"], -value["threshold"]))
    for result in results:
        result["prediction"] = decide(result.get("scores", {}), selected["threshold"])
    frozen = {
        "model": name, "provenance": encoder.provenance, "templates": templates,
        "threshold": selected["threshold"], "min_duration_ms": minimum,
        "rules": "L2 each embedding; unweighted mean then L2 per person; cosine; top tie within 1e-7 rejects; no overlap/VAD detector; labels never enter inference",
        "selection": "calibration only: lexicographically minimize wrong-known + unknown-accepted + difficult-named, then known-rejected, then prefer higher threshold; no accuracy target",
        "registration": {p: {"clips": len(embeddings[p]), "total_input_ms": sum(r["duration_ms"] for r in reg if r["speaker"] == p)} for p in templates},
        "effective_speech_duration": "unmeasured; total input duration is not speech duration",
        "development_fingerprint": rows_fingerprint([r for r in rows if r["split"] != "holdout"]),
        "calibration_tradeoffs": tradeoffs, "calibration_report": report(results),
        "hardware": hardware(), "resources": encoder.measurements([r["offline_ms"] for r in results if "offline_ms" in r]),
    }
    dump(root / "frozen" / f"{name}.json", frozen)
    dump(root / "results" / f"{name}-calibration.json", results)


def evaluate_one(root, name, threads):
    rows = manifest(root)
    validate_groups(rows)
    frozen = json.loads((root / "frozen" / f"{name}.json").read_text())
    if frozen["development_fingerprint"] != rows_fingerprint([r for r in rows if r["split"] != "holdout"]):
        raise ValueError("registration/calibration changed after freeze")
    held = [r for r in rows if r["split"] == "holdout"]
    if not held:
        raise ValueError("no holdout rows")
    output = root / "results" / f"{name}-holdout.json"
    if output.exists():
        raise ValueError("holdout already evaluated; do not tune on a used holdout")
    encoder = Encoder(root, name, threads)
    if encoder.provenance != frozen["provenance"]:
        raise ValueError("candidate changed since freeze")
    # Warm on development speech only; holdout inference is exactly once per clip.
    current = hardware()
    if current["dependencies"] != frozen["hardware"]["dependencies"] or threads != frozen["resources"]["threads"]:
        raise ValueError("runtime dependencies or thread setting changed after freeze; start a new experiment")
    warm = next(r for r in rows if r["split"] == "registration")
    infer(encoder, check_row_pcm(root, warm), frozen["templates"], frozen["min_duration_ms"])
    encoder.warm_rss = rss()
    results = run_rows(root, encoder, held, frozen["templates"], frozen["threshold"], frozen["min_duration_ms"])
    dump(output, {"model": name, "holdout_ids": [r["id"] for r in held], "holdout_fingerprint": rows_fingerprint(held), "rules_sha256": digest(root / "frozen" / f"{name}.json"), "results": results, **report(results), "hardware": hardware(), "resources": encoder.measurements([r["offline_ms"] for r in results if "offline_ms" in r]), "unverified": ["household suitability and accuracy", "children unless separately evidenced", "board source and consent must be established by operator", "cross-day generalization", "playback interruption", "effective speech duration", "automatic overlap/no-speech detection", "board end-to-end latency"]})


def smoke_one(root, name, threads):
    import soundfile as sf
    import numpy as np
    encoder = Encoder(root, name, threads)
    target = root / "models" / "ecapa"
    waves = []
    for filename in ("example1.wav", "example2.flac"):
        data, sample_rate = sf.read(target / filename, dtype="int16")
        if sample_rate != 16000 or data.ndim != 1:
            raise ValueError("official smoke sample is not 16kHz mono")
        waves.append(np.asarray(data, dtype="<i2").tobytes())
    first = encoder.encode(waves[0])
    encoder.warm_rss = rss()
    started = time.perf_counter()
    same = encoder.encode(waves[0])
    same_cosine = dot(first, same)
    same_ms = (time.perf_counter() - started) * 1000
    started = time.perf_counter()
    other = encoder.encode(waves[1])
    other_cosine = dot(first, other)
    other_ms = (time.perf_counter() - started) * 1000
    if not all(math.isfinite(value) for value in (same_cosine, other_cosine)):
        raise ValueError("non-finite smoke comparison")
    dump(root / "results" / f"{name}-smoke.json", {
        "model": name, "provenance": encoder.provenance,
        "source": f"https://huggingface.co/{MODELS['ecapa']['repo']}/tree/{MODELS['ecapa']['revision']}",
        "samples": [{"audio": filename, "samples": len(raw) // 2, "duration_ms": len(raw) / 32} for filename, raw in zip(("example1.wav", "example2.flac"), waves)],
        "comparison": {"same_file_cosine": same_cosine, "other_file_cosine": other_cosine, "embedding_dimensions": len(first)},
        "resources": {**encoder.measurements([same_ms, other_ms]), "latency_scope": "official sample PCM in memory through preprocessing/embedding/cosine; no household template or calibrated rejection"},
        "hardware": hardware(),
        "limitations": "official demo files, repeated same file is not independent identity validation; cosine is not probability; no household accuracy, threshold or suitability conclusion",
    })


def withdraw(root, speaker, clip_id):
    rows = manifest(root)
    removed = [r for r in rows if (speaker is not None and r["speaker"] == speaker) or (clip_id is not None and r["id"] == clip_id)]
    if not removed:
        raise ValueError("withdrawal matched no clips")
    for name in ("frozen", "results", "cache"):
        shutil.rmtree(root / name)
        (root / name).mkdir(mode=0o700)
    for row in removed:
        if row["audio"]:
            (root / row["audio"]).unlink(missing_ok=True)
    save_manifest(root, [r for r in rows if r not in removed])
    # No withdrawn pseudonym or per-person counts are retained in an audit file.


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("init", "prepare", "import", "calibrate", "evaluate", "smoke", "withdraw", "delete", "_evaluate", "_smoke"))
    parser.add_argument("--workspace", required=True)
    parser.add_argument("--manifest")
    parser.add_argument("--model", choices=MODELS)
    parser.add_argument("--min-duration-ms", type=int, default=0)
    parser.add_argument("--threads", type=int, default=1)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--speaker")
    group.add_argument("--id", dest="clip_id")
    args = parser.parse_args()
    if args.threads < 1 or args.min_duration_ms < 0:
        parser.error("threads must be positive and minimum duration nonnegative")
    root = workspace(args.workspace, create=args.command in ("init", "prepare"))
    os.environ["HF_HOME"] = str(root / "cache" / "huggingface")
    os.environ["TORCH_HOME"] = str(root / "cache" / "torch")
    os.environ["XDG_CACHE_HOME"] = str(root / "cache")
    if args.command != "prepare":
        os.environ["HF_HUB_OFFLINE"] = "1"
        os.environ["HF_DATASETS_OFFLINE"] = "1"
    if args.command == "init":
        return
    if args.command == "prepare":
        prepare(root)
    elif args.command == "import":
        if not args.manifest:
            parser.error("import requires --manifest")
        import_manifest(root, args.manifest)
    elif args.command == "calibrate":
        if not args.model:
            parser.error("calibrate requires --model")
        calibrate(root, args.model, args.min_duration_ms, args.threads)
    elif args.command in ("evaluate", "smoke"):
        if args.command == "evaluate":
            for name in MODELS:
                if not (root / "frozen" / f"{name}.json").exists():
                    raise ValueError("freeze both candidates before opening holdout")
        for name in MODELS:
            subprocess.run([sys.executable, str(Path(__file__).resolve()), "_" + args.command, "--workspace", str(root), "--model", name, "--threads", str(args.threads)], check=True)
        if args.command == "evaluate":
            reports = {name: json.loads((root / "results" / f"{name}-holdout.json").read_text()) for name in MODELS}
            if len({value["holdout_fingerprint"] for value in reports.values()}) != 1:
                raise ValueError("candidate holdout inputs differ")
            dump(root / "results" / "comparison.json", {name: {k: value[k] for k in ("overall", "strata", "resources", "unverified")} for name, value in reports.items()})
    elif args.command == "_evaluate":
        evaluate_one(root, args.model, args.threads)
    elif args.command == "_smoke":
        smoke_one(root, args.model, args.threads)
    elif args.command == "withdraw":
        if args.speaker is None and args.clip_id is None:
            parser.error("withdraw requires --speaker or --id")
        withdraw(root, args.speaker, args.clip_id)
    elif args.command == "delete":
        shutil.rmtree(root)


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        sys.exit(f"speaker-eval: {type(error).__name__}: {error}")
