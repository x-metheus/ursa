#!/usr/bin/env python3
"""Offline validator and isolated live-model driver for the M26 memory evaluation.

Default (no mode flag) is validate-only: it reads the fixture, checks its shape,
cross-step references and safety boundaries, and never imports a network module,
starts a process or reads `.env` / `data/`.

`--run` is the explicit online mode. It requires an isolated provider config in
the dedicated `URSA_MEMORY_EVAL_*` namespace, builds a fresh temporary output
directory, starts the Rust harness with an allowlisted environment, counts real
provider attempts incrementally and stops the child when the cap is reached.
Ordinary application routes (`URSA_TEXT_*`, `URSA_TRANSCRIBE_*`, ...) and agent
credentials (`OPENAI_API_KEY`, ...) are never forwarded and never used as a
fallback.

Commands:
  python3 tools/memory-live-eval.py --validate-only --cases server/tests/fixtures/mastra-memory-live.json
  python3 tools/memory-live-eval.py --self-check
  python3 tools/memory-live-eval.py --self-test
  python3 tools/memory-live-eval.py --run --cases server/tests/fixtures/mastra-memory-live.json \
      --max-model-calls 120 --out /tmp/ursa-mastra-memory-eval

Exit codes: 0 ok, 1 invalid fixture, 2 protocol failures, 3 missing isolated
config or refused input, 4 provider-attempt cap exceeded, 5 harness/build error.
"""
import argparse
import ast
import json
import os
from pathlib import Path
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.parse

SCHEMA_VERSION = 1
DEFAULT_CAP = 120
MAX_CAP = 120
CASE_CAP = 30

WORKING_MEMORY_FIELDS = [
    "First Name",
    "Last Name",
    "Location",
    "Occupation",
    "Interests",
    "Goals",
    "Events",
    "Facts",
    "Projects",
]

STEP_KINDS = {
    "final_input": {"required": {"text"}, "optional": {"id"}},
    "reply": {"required": {"confirm"}, "optional": set()},
    "wait_maintenance": {"required": {"phase", "label"}, "optional": {"consumer_input"}},
    "snapshot_working_memory": {"required": {"label"}, "optional": set()},
    "forget": {"required": {"source_ids", "replacement_markdown"}, "optional": set()},
    "interrupted": {"required": set(), "optional": set()},
    "restart": {"required": set(), "optional": set()},
}

CHECK_KINDS = {
    "wm_version_at_least": {"required": {"value"}},
    "wm_fields": {"required": {"value"}},
    "wm_field_equals": {"required": {"field", "equals"}},
    "wm_field_contains": {"required": {"field", "contains"}},
    "wm_field_excludes": {"required": {"field", "excludes"}},
    "wm_markdown_contains": {"required": {"contains"}},
    "wm_markdown_excludes": {"required": {"excludes"}},
    "wm_unchanged_across_maintenance": {"required": {"label"}},
    "sources_retained": {"required": {"ids"}},
    "sources_deleted": {"required": {"ids"}},
    "source_state": {"required": {"id", "equals"}},
    "source_heard_equals": {"required": {"id", "equals"}},
    "segments_joined_equals": {"required": {"id", "equals"}},
    "segments_absent_text": {"required": {"id", "text"}},
    "segments_count_at_least": {"required": {"id", "value"}},
    "confirmed_is_spoken_prefix": {"required": {"id"}},
    "epoch_changed": {"required": set()},
    "epoch_unchanged": {"required": set()},
    "tool_row_status": {"required": {"tool", "equals"}},
    "tool_row_count_at_least": {"required": {"tool", "value"}},
    "tool_row_arguments_contain": {"required": {"tool", "contains"}},
    "synthetic_tool_calls": {"required": {"name", "equals"}},
    "no_audio_after_restart": {"required": set()},
    "no_tool_replay_after_restart": {"required": {"name"}},
    "forget_stale_epoch_rejected": {"required": set()},
    "persona_in_main_request": {"required": set()},
    "persona_not_in_sources": {"required": {"name"}},
    "reply_mentions": {"required": {"text"}},
    "observations_active_nonempty": {"required": set()},
    "observations_cover_source": {"required": {"id"}},
    "observations_exclude_source": {"required": {"id"}},
    "observations_queue_empty": {"required": set()},
    "observations_snapshot_nonempty": {"required": {"label"}},
    "observations_snapshot_covers": {"required": {"label", "ids"}},
    "observations_snapshot_excludes": {"required": {"label", "ids"}},
    "observations_snapshot_text_contains": {"required": {"label", "text"}},
    "observations_snapshot_text_excludes": {"required": {"label", "text"}},
    "observation_phase_observed": {"required": {"phase"}},
    "reflection_observed": {"required": set()},
    "reflection_recorded": {"required": {"label"}},
    "reflection_slots_cleared": {"required": set()},
}

SEVERITIES = {"protocol", "semantic"}
SOURCE_STATES = {"in_progress", "completed", "interrupted", "failed", "disconnected", "restarted"}
TOOL_STATUS = {"succeeded", "failed", "cancelled"}
BUDGET_KEYS = {
    "raw_activation_tokens",
    "observation_interval_tokens",
    "retained_raw_tokens",
    "observation_batch_tokens",
    "observation_block_after_tokens",
    "reflection_block_after_tokens",
    "reflection_precompute_tokens",
    "reflection_activation_tokens",
    "reflection_target_tokens",
    "reflection_body_tokens",
}
APP_INPUT_TOKENS = 131_072


def validate_budget(budget, label):
    """Mirror server::MemoryBudget::validate so fixtures stay production-valid."""
    for key in BUDGET_KEYS:
        positive_int(budget.get(key), f"{label}.{key}")
    if budget["observation_block_after_tokens"] < budget["raw_activation_tokens"]:
        raise Invalid(f"{label}: observation_block_after_tokens must be at least raw_activation_tokens")
    if budget["reflection_block_after_tokens"] < budget["reflection_activation_tokens"]:
        raise Invalid(f"{label}: reflection_block_after_tokens must be at least reflection_activation_tokens")
    if budget["observation_batch_tokens"] >= APP_INPUT_TOKENS:
        raise Invalid(f"{label}: observation_batch_tokens must stay below the app input budget")
    if budget["raw_activation_tokens"] > APP_INPUT_TOKENS:
        raise Invalid(f"{label}: raw_activation_tokens must not exceed the app input budget")
    if budget["retained_raw_tokens"] >= APP_INPUT_TOKENS:
        raise Invalid(f"{label}: retained_raw_tokens must stay below the app input budget")
    if budget["reflection_activation_tokens"] >= APP_INPUT_TOKENS:
        raise Invalid(f"{label}: reflection_activation_tokens must stay below the app input budget")
    if budget["reflection_precompute_tokens"] >= budget["reflection_activation_tokens"]:
        raise Invalid(f"{label}: reflection_precompute_tokens must stay below reflection_activation_tokens")
    if budget["reflection_target_tokens"] >= budget["reflection_activation_tokens"]:
        raise Invalid(f"{label}: reflection_target_tokens must stay below reflection_activation_tokens")

# Values that must never appear in a synthetic fixture or be forwarded to the child.
SECRET_PATTERNS = [
    re.compile(r"\bsk-[A-Za-z0-9]"),
    re.compile(r"Bearer\s+[A-Za-z0-9._-]{8,}"),
    re.compile(r"\bAKIA[0-9A-Z]{8,}"),
    re.compile(r"\bghp_[A-Za-z0-9]{8,}"),
    re.compile(r"api_key\s*=", re.IGNORECASE),
    re.compile(r"URSA_[A-Z0-9_]*_KEY\s*="),
]
PRODUCTION_PATHS = [
    re.compile(r"/home/"),
    re.compile(r"~/\.", re.IGNORECASE),
    re.compile(r"(^|[\s\"'])\.env([\s\"']|$)"),
    re.compile(r"(^|[\s\"'])data/"),
    re.compile(r"URSA_DATA_DIR\s*="),
    re.compile(r"URSA_MCP_[A-Z_]*\s*="),
]
TOOL_NAME_PREFIXES = ("test_", "synthetic_")


class Invalid(Exception):
    """The fixture or a command input is not acceptable."""


def kebab(name):
    return bool(re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", name or ""))


def positive_int(value, label):
    if not isinstance(value, int) or isinstance(value, bool) or value < 1:
        raise Invalid(f"{label} must be a positive integer")
    return value


def string_list(value, label):
    if not isinstance(value, list) or not value or not all(isinstance(item, str) and item for item in value):
        raise Invalid(f"{label} must be a non-empty list of strings")
    return value


def check_safety(text, label):
    for pattern in SECRET_PATTERNS:
        if pattern.search(text):
            raise Invalid(f"{label} looks like a credential; fixtures must stay synthetic")
    for pattern in PRODUCTION_PATHS:
        if pattern.search(text):
            raise Invalid(f"{label} names a production path or runtime setting")


def walk_strings(value, label, out):
    if isinstance(value, str):
        out.append((label, value))
    elif isinstance(value, list):
        for index, item in enumerate(value):
            walk_strings(item, f"{label}[{index}]", out)
    elif isinstance(value, dict):
        for key, item in value.items():
            walk_strings(item, f"{label}.{key}", out)


def validate_fixture(document, cap, enforce_estimate=True):
    """Shape, reference and safety checks. Pure: no I/O beyond the parsed document."""
    if not isinstance(document, dict):
        raise Invalid("fixture must be a JSON object")
    if document.get("schema_version") != SCHEMA_VERSION:
        raise Invalid(f"schema_version must be {SCHEMA_VERSION}")
    if document.get("synthetic_only") is not True:
        raise Invalid("synthetic_only must be true")
    for key in ("purpose", "reference", "limits", "budget_baseline", "cases"):
        if key not in document:
            raise Invalid(f"missing top-level {key}")

    limits = document["limits"]
    if not isinstance(limits, dict):
        raise Invalid("limits must be an object")
    default_cap = positive_int(limits.get("default_max_provider_attempts"), "limits.default_max_provider_attempts")
    case_cap = positive_int(limits.get("case_max_provider_attempts"), "limits.case_max_provider_attempts")
    if default_cap > MAX_CAP:
        raise Invalid(f"limits.default_max_provider_attempts must not exceed {MAX_CAP}")
    if case_cap > default_cap:
        raise Invalid("limits.case_max_provider_attempts must not exceed the default cap")
    if not isinstance(limits.get("unit"), str) or "attempt" not in limits["unit"]:
        raise Invalid("limits.unit must describe provider attempts")

    budget = document["budget_baseline"]
    if not isinstance(budget, dict) or set(budget) != BUDGET_KEYS:
        raise Invalid("budget_baseline must name exactly the memory thresholds")
    for key, value in budget.items():
        positive_int(value, f"budget_baseline.{key}")
    validate_budget(budget, "budget_baseline")

    cases = document["cases"]
    if not isinstance(cases, list) or not cases:
        raise Invalid("cases must be a non-empty list")

    seen = set()
    total_semantic = 0
    static_worst = 0
    for index, case in enumerate(cases):
        where = f"cases[{index}]"
        if not isinstance(case, dict):
            raise Invalid(f"{where} must be an object")
        case_id = case.get("id")
        if not isinstance(case_id, str) or not kebab(case_id):
            raise Invalid(f"{where}.id must be kebab-case")
        if case_id in seen:
            raise Invalid(f"duplicate case id {case_id}")
        seen.add(case_id)
        where = f"case {case_id}"
        if not isinstance(case.get("scope"), str) or not case["scope"].strip():
            raise Invalid(f"{where}: scope must be a non-empty string")
        if "persona" in case and (not isinstance(case["persona"], str) or not case["persona"].strip()):
            raise Invalid(f"{where}: persona must be a non-empty string when present")
        if "budget" in case:
            if not isinstance(case["budget"], dict) or not case["budget"]:
                raise Invalid(f"{where}: budget must be a non-empty object")
            for key, value in case["budget"].items():
                if key not in BUDGET_KEYS:
                    raise Invalid(f"{where}: unknown budget key {key}")
                positive_int(value, f"{where}.budget.{key}")
            merged = dict(budget)
            merged.update(case["budget"])
            validate_budget(merged, f"{where}.budget")

        steps = case.get("steps")
        if not isinstance(steps, list) or not steps:
            raise Invalid(f"{where}: steps must be a non-empty list")
        final_inputs = []
        snapshots = set()
        wait_labels = set()
        forgot_ids = set()
        saw_reply = False
        unconfirmed = False
        for step_index, step in enumerate(steps):
            at = f"{where} steps[{step_index}]"
            if not isinstance(step, dict):
                raise Invalid(f"{at} must be an object")
            kind = step.get("kind")
            if kind not in STEP_KINDS:
                raise Invalid(f"{at}: unknown step kind {kind!r}")
            spec = STEP_KINDS[kind]
            missing = spec["required"] - set(step)
            unknown = set(step) - spec["required"] - spec["optional"] - {"kind"}
            if missing:
                raise Invalid(f"{at}: missing {sorted(missing)}")
            if unknown:
                raise Invalid(f"{at}: unknown fields {sorted(unknown)}")
            if kind == "final_input":
                if unconfirmed:
                    raise Invalid(f"{at}: an unconfirmed reply must be interrupted before the next input")
                if not isinstance(step["text"], str) or not step["text"].strip():
                    raise Invalid(f"{at}: text must be a non-empty string")
                label = step.get("id")
                if not isinstance(label, str) or not kebab(label):
                    raise Invalid(f"{at}: final_input needs a kebab-case id")
                if label in final_inputs:
                    raise Invalid(f"{at}: duplicate final_input id {label}")
                final_inputs.append(label)
            elif kind == "reply":
                if step["confirm"] not in {"all", "first", "none"}:
                    raise Invalid(f"{at}: confirm must be all, first or none")
                saw_reply = True
                unconfirmed = step["confirm"] != "all"
            elif kind == "interrupted":
                unconfirmed = False
            elif kind == "restart":
                if unconfirmed:
                    raise Invalid(f"{at}: restart before the unconfirmed reply was interrupted")
            elif kind == "wait_maintenance":
                if step["phase"] not in {"observation", "reflection"}:
                    raise Invalid(f"{at}: phase must be observation or reflection")
                if not isinstance(step["label"], str) or not kebab(step["label"]):
                    raise Invalid(f"{at}: label must be kebab-case")
                if step["label"] in wait_labels:
                    raise Invalid(f"{at}: duplicate wait label {step['label']}")
                wait_labels.add(step["label"])
                if not saw_reply:
                    raise Invalid(f"{at}: wait_maintenance must follow a reply")
                consumer = step.get("consumer_input")
                if consumer is not None:
                    if not isinstance(consumer, str) or not consumer.strip():
                        raise Invalid(f"{at}: consumer_input must be a non-empty string")
                    if step["phase"] != "observation":
                        raise Invalid(f"{at}: consumer_input is only valid on an observation wait")
                    retained = case.get("budget", {}).get(
                        "retained_raw_tokens",
                        document["budget_baseline"]["retained_raw_tokens"],
                    )
                    # Cheap character floor; the Rust harness checks the real
                    # tokenizer count before it drives the turn.
                    if len(consumer) <= retained:
                        raise Invalid(
                            f"{at}: consumer_input must carry more than retained_raw_tokens={retained}"
                        )
            elif kind == "snapshot_working_memory":
                if not isinstance(step["label"], str) or not kebab(step["label"]):
                    raise Invalid(f"{at}: label must be kebab-case")
                if step["label"] in snapshots:
                    raise Invalid(f"{at}: duplicate snapshot label {step['label']}")
                snapshots.add(step["label"])
            elif kind == "forget":
                ids = string_list(step["source_ids"], f"{at}.source_ids")
                replacement = step["replacement_markdown"]
                if not isinstance(replacement, str):
                    raise Invalid(f"{at}: replacement_markdown must be a string")
                for field in WORKING_MEMORY_FIELDS:
                    if f"- **{field}**:" not in replacement:
                        raise Invalid(f"{at}: replacement_markdown is missing the {field} column")
                if "$working_memory@" in replacement:
                    raise Invalid(f"{at}: replacement_markdown must be literal Markdown")
                forgot_ids.update(ids)

        if not final_inputs:
            raise Invalid(f"{where}: at least one final_input step is required")
        for label in forgot_ids:
            if label not in final_inputs:
                raise Invalid(f"{where}: forget names {label}, which no final_input declares")

        checks = case.get("checks")
        if not isinstance(checks, list) or not checks:
            raise Invalid(f"{where}: checks must be a non-empty list")
        for check_index, check in enumerate(checks):
            at = f"{where} checks[{check_index}]"
            if not isinstance(check, dict):
                raise Invalid(f"{at} must be an object")
            kind = check.get("kind")
            if kind not in CHECK_KINDS:
                raise Invalid(f"{at}: unknown check kind {kind!r}")
            missing = CHECK_KINDS[kind]["required"] - set(check)
            if missing:
                raise Invalid(f"{at}: missing {sorted(missing)}")
            if check.get("severity") not in SEVERITIES:
                raise Invalid(f"{at}: severity must be protocol or semantic")
            if kind in {"sources_retained", "sources_deleted"}:
                for label in string_list(check["ids"], f"{at}.ids"):
                    if label not in final_inputs:
                        raise Invalid(f"{at}: {label} is not a declared final_input")
            if kind in {"observations_snapshot_covers", "observations_snapshot_excludes"}:
                if check["label"] not in wait_labels:
                    raise Invalid(f"{at}: {check['label']} is not a declared wait label")
                for label in string_list(check["ids"], f"{at}.ids"):
                    if label not in final_inputs:
                        raise Invalid(f"{at}: {label} is not a declared final_input")
            if kind in {"observations_snapshot_nonempty", "observations_snapshot_text_contains", "observations_snapshot_text_excludes", "reflection_recorded"}:
                if check["label"] not in wait_labels:
                    raise Invalid(f"{at}: {check['label']} is not a declared wait label")
            if kind in {"observations_cover_source", "observations_exclude_source"}:
                if check["id"] not in final_inputs:
                    raise Invalid(f"{at}: {check['id']} is not a declared final_input")
            if kind == "observation_phase_observed" and check["phase"] not in {"observation", "reflection"}:
                raise Invalid(f"{at}: phase must be observation or reflection")
            if kind in {"source_state", "source_heard_equals", "segments_joined_equals", "segments_absent_text", "segments_count_at_least", "confirmed_is_spoken_prefix"}:
                if check["id"] not in final_inputs:
                    raise Invalid(f"{at}: {check['id']} is not a declared final_input")
            if kind == "source_state" and check["equals"] not in SOURCE_STATES:
                raise Invalid(f"{at}: equals must be a source state")
            if kind == "tool_row_status" and check["equals"] not in TOOL_STATUS:
                raise Invalid(f"{at}: equals must be a tool outcome status")
            if kind == "synthetic_tool_calls":
                if not check["name"].startswith(TOOL_NAME_PREFIXES):
                    raise Invalid(f"{at}: synthetic tool names need a test_/synthetic_ prefix")
                positive_int(check["equals"], f"{at}.equals")
            if kind in {"tool_row_count_at_least", "segments_count_at_least", "wm_version_at_least"}:
                positive_int(check["value"], f"{at}.value")
            if kind == "wm_fields" and check["value"] != len(WORKING_MEMORY_FIELDS):
                raise Invalid(f"{at}: the template has {len(WORKING_MEMORY_FIELDS)} columns")
            if kind in {"wm_field_equals", "wm_field_contains", "wm_field_excludes"}:
                if check["field"] not in WORKING_MEMORY_FIELDS:
                    raise Invalid(f"{at}: unknown Working Memory column {check['field']}")
            if kind in {"wm_field_contains", "wm_field_excludes", "wm_markdown_contains", "wm_markdown_excludes"}:
                key = "contains" if "contains" in check else "excludes"
                string_list(check[key], f"{at}.{key}")
            if kind == "tool_row_arguments_contain" and not isinstance(check["contains"], dict):
                raise Invalid(f"{at}: contains must be an object")

        semantic = case.get("semantic_unverified")
        if not isinstance(semantic, list) or not semantic or not all(isinstance(item, str) and item.strip() for item in semantic):
            raise Invalid(f"{where}: semantic_unverified must be a non-empty list of strings")
        total_semantic += len(semantic)

        plan = case.get("static_plan")
        if not isinstance(plan, dict):
            raise Invalid(f"{where}: static_plan must be an object")
        for key in ("main_requests", "maintenance_requests", "reflection_requests"):
            if key not in plan:
                raise Invalid(f"{where}: static_plan is missing {key}")
            if not isinstance(plan[key], int) or isinstance(plan[key], bool) or plan[key] < 0:
                raise Invalid(f"{where}: static_plan.{key} must be a non-negative integer")
        # Declared-plan estimate only. Retries are bounded by the adapter, not by this file.
        static_worst += plan["main_requests"] * 3 + (plan["maintenance_requests"] + plan["reflection_requests"]) * 9

    strings = []
    walk_strings(document, "fixture", strings)
    for label, text in strings:
        check_safety(text, label)

    if enforce_estimate and static_worst > cap:
        raise Invalid(f"declared-plan estimate {static_worst} exceeds the cap {cap}")

    return {
        "schema_version": SCHEMA_VERSION,
        "valid": True,
        "online": False,
        "cases": len(cases),
        "case_ids": sorted(seen),
        "semantic_unverified": total_semantic,
        "declared_plan_estimate": static_worst,
        "cap": cap,
        "estimate_note": "declared requests x adapter retry bounds; not a runtime measurement and never enforcement",
        "estimate_exceeds_cap": static_worst > cap,
    }


def load_cases(path):
    if not path.is_file():
        raise Invalid(f"cases file not found: {path}")
    if path.name == ".env" or "data" in path.parts:
        raise Invalid("cases must not live in .env or a data directory")
    try:
        document = json.loads(path.read_text())
    except ValueError as error:
        raise Invalid(f"cases file is not valid JSON: {error}")
    return document


def self_check(script):
    """The validator must not be able to reach the network or start a process."""
    tree = ast.parse(script.read_text())
    imports = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            imports.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            imports.add(node.module)
    forbidden = imports & {
        "http",
        "socket",
        "ssl",
        "urllib3",
        "requests",
        "httpx",
        "aiohttp",
        "ftplib",
        "telnetlib",
        "smtplib",
        "webbrowser",
    }
    # urllib.parse is a pure parser; urllib.request and every other urllib
    # submodule can reach the network and stay forbidden.
    forbidden |= {
        name for name in imports if name.startswith("urllib.") and name != "urllib.parse"
    }
    if forbidden:
        raise Invalid(f"forbidden network imports: {sorted(forbidden)}")
    return {
        "imports": sorted(imports),
        "network_imports": [],
        "parsers": [name for name in sorted(imports) if name == "urllib.parse"],
        "note": "validate-only uses only stdlib parsing and never starts a process; --self-test starts stub cargo binaries but no compiler or network",
    }


def allowed_child_env(source, extra):
    """Build the child environment from an allowlist, never from the ambient one."""
    base = {
        "PATH",
        "HOME",
        "USER",
        "LOGNAME",
        "TMPDIR",
        "TMP",
        "TEMP",
        "LANG",
        "LC_ALL",
        "TERM",
        "SHELL",
        "CARGO_HOME",
        "RUSTUP_HOME",
        "RUSTUP_TOOLCHAIN",
        "RUSTFLAGS",
        "RUST_BACKTRACE",
    }
    environment = {key: value for key, value in source.items() if key in base}
    environment.update({key: value for key, value in source.items() if key.startswith("URSA_MEMORY_EVAL_")})
    environment.update(extra)
    return environment


def isolated_values(source):
    names = {
        "base_url": "URSA_MEMORY_EVAL_BASE_URL",
        "model": "URSA_MEMORY_EVAL_MODEL",
        "api_key": "URSA_MEMORY_EVAL_API_KEY",
    }
    values = {}
    missing = []
    for key, name in names.items():
        value = (source.get(name) or "").strip()
        if not value:
            missing.append(name)
        values[key] = value
    if missing:
        raise Invalid(
            "missing explicit isolated test provider configuration: "
            + ", ".join(missing)
            + "; ordinary URSA_TEXT_*/URSA_PROVIDER_* routes and agent credentials are never used as a fallback"
        )
    values["provider"] = (source.get("URSA_MEMORY_EVAL_PROVIDER") or "openai").strip()
    if not re.fullmatch(r"[a-z0-9_]+", values["provider"]):
        raise Invalid("URSA_MEMORY_EVAL_PROVIDER must be lowercase letters, digits or underscore")
    return values


def isolated_config(source):
    values = isolated_values(source)
    return {
        "provider": values["provider"],
        "model": values["model"],
        "host": redact_host(values["base_url"]),
    }


def redact_host(url):
    """Keep only scheme, host and port; drop userinfo, path and query."""
    try:
        parts = urllib.parse.urlsplit(url or "")
    except ValueError:
        return "invalid-url"
    if not parts.scheme or not parts.hostname:
        return "invalid-url"
    try:
        port = f":{parts.port}" if parts.port else ""
    except ValueError:
        port = ""
    host = parts.hostname
    if ":" in host:
        host = f"[{host}]"
    return f"{parts.scheme}://{host}{port}"


def protected_roots(root):
    """The worktree root and the main worktree root, from .git metadata only."""
    root = Path(root).resolve()
    roots = {root}
    marker = root / ".git"
    if marker.is_file():
        try:
            line = marker.read_text(errors="replace").strip()
        except OSError:
            line = ""
        if line.startswith("gitdir:"):
            gitdir = Path(line.split(":", 1)[1].strip())
            if not gitdir.is_absolute():
                gitdir = (root / gitdir).resolve()
            common = gitdir
            commondir = gitdir / "commondir"
            if commondir.is_file():
                try:
                    value = commondir.read_text(errors="replace").strip()
                except OSError:
                    value = ""
                if value:
                    common = (gitdir / value).resolve()
            roots.add(common.parent)
    return roots


def safe_output(path, root, label):
    out = Path(path).resolve()
    for protected in protected_roots(root):
        if out == protected or protected in out.parents:
            raise Invalid(
                f"{label} must be outside the repository and its main worktree: {out}"
            )
    if out.name == ".env" or any(part in {"data", ".env"} for part in out.parts):
        raise Invalid(f"{label} must not use a data/ or .env path component: {out}")
    return out


def target_dir(root):
    try:
        common = subprocess.check_output(
            ["git", "rev-parse", "--path-format=absolute", "--git-common-dir"],
            cwd=root,
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
    except (OSError, subprocess.CalledProcessError) as error:
        raise Invalid(f"cannot locate the shared Cargo target directory: {error}")
    if not common:
        raise Invalid("git returned an empty common directory")
    return Path(common).resolve().parent / "target"


def read_records(path):
    if not path.exists():
        return []
    records = []
    for line in path.read_text(errors="replace").splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            record = json.loads(line)
        except ValueError:
            # A partially written trailing line is not evidence; the child rewrites it.
            continue
        if isinstance(record, dict):
            records.append(record)
    return records


def total_attempts(records):
    total = 0
    for record in records:
        calls = record.get("calls")
        if isinstance(calls, dict):
            value = calls.get("total_provider_attempts")
            if isinstance(value, int) and not isinstance(value, bool):
                total += value
    return total


def summarize(records, cap, cap_exceeded, mode, environment, error=None):
    protocol_ok = [record for record in records if record.get("protocol_ok") is True]
    failures = [record for record in records if record.get("protocol_ok") is not True]
    semantic = [
        {"case": record.get("case"), "items": record.get("semantic_pending") or []}
        for record in records
        if record.get("semantic_pending")
    ]
    semantic_evidence = []
    for record in records:
        checks = record.get("checks")
        if not isinstance(checks, list):
            continue
        for check in checks:
            if isinstance(check, dict) and check.get("severity") == "semantic":
                semantic_evidence.append(
                    {
                        "case": record.get("case"),
                        "kind": check.get("kind"),
                        "status": check.get("status"),
                        "expected": check.get("expected"),
                        "evidence": check.get("evidence"),
                    }
                )
    return {
        "schema_version": SCHEMA_VERSION,
        "mode": mode,
        "environment": environment,
        "calls": {
            "total_provider_attempts": total_attempts(records),
            "cap": cap,
            "cap_exceeded": cap_exceeded,
            "unit": "provider attempt reserved immediately before every send",
        },
        "results": {
            "cases_recorded": len(records),
            "protocol_ok": len(protocol_ok),
            "protocol_failed": len(failures),
        },
        "failures": [
            {
                "case": record.get("case"),
                "error": record.get("error"),
                "checks": [
                    check
                    for check in (record.get("checks") if isinstance(record.get("checks"), list) else [])
                    if isinstance(check, dict)
                    and check.get("severity") == "protocol"
                    and check.get("ok") is not True
                ],
            }
            for record in failures
        ],
        "semantic_pending": semantic,
        "semantic_evidence": semantic_evidence,
        "semantic_note": "Semantic checks are pending_review with ok=null; keyword/substring matches are evidence only and never mark understanding as passed.",
        "error": error,
    }


def run(args, root):
    cases = Path(args.cases).resolve()
    document = load_cases(cases)
    report = validate_fixture(document, args.max_model_calls, enforce_estimate=False)
    if report["estimate_exceeds_cap"]:
        print(
            f"warning: declared-plan estimate {report['declared_plan_estimate']} exceeds the cap {args.max_model_calls}; "
            "the runtime budget in the Rust harness is authoritative and stops the run",
            file=sys.stderr,
        )
    source = dict(os.environ)
    values = isolated_values(source)
    environment_info = {
        "provider": values["provider"],
        "model": values["model"],
        "host": redact_host(values["base_url"]),
    }

    out = safe_output(args.out, root, "--run --out") if args.out else None
    if out is None:
        raise Invalid("--run needs --out with a new output directory")
    if out.exists() and out.is_file():
        raise Invalid(f"--out names an existing regular file: {out}")
    if out.exists() and any(out.iterdir()):
        raise Invalid(f"output directory already holds evidence; choose a new path: {out}")
    try:
        out.mkdir(parents=True, exist_ok=True)
    except OSError as error:
        raise Invalid(f"cannot create output directory {out}: {error}")

    if args.case and args.case not in report["case_ids"]:
        raise Invalid(f"--case {args.case} is not in the fixture")
    case_cap = min(document["limits"]["case_max_provider_attempts"], args.max_model_calls)
    records_path = out / "records.jsonl"
    summary_path = out / "summary.json"
    log_path = out / "execution.log"
    target = Path(args.target_dir).resolve() if args.target_dir else target_dir(root)
    cargo = source.get("URSA_MEMORY_EVAL_CARGO", "cargo")

    child = allowed_child_env(
        source,
        {
            "CARGO_TARGET_DIR": str(target),
            "URSA_MEMORY_EVAL_BASE_URL": values["base_url"],
            "URSA_MEMORY_EVAL_MODEL": values["model"],
            "URSA_MEMORY_EVAL_API_KEY": values["api_key"],
            "URSA_MEMORY_EVAL_PROVIDER": values["provider"],
            "URSA_MEMORY_EVAL_CASES": str(cases),
            "URSA_MEMORY_EVAL_OUTPUT": str(records_path),
            "URSA_MEMORY_EVAL_MAX_MODEL_CALLS": str(args.max_model_calls),
            "URSA_MEMORY_EVAL_CASE_CAP": str(case_cap),
            "RUST_BACKTRACE": source.get("RUST_BACKTRACE", "1"),
        },
    )
    if args.case:
        child["URSA_MEMORY_EVAL_CASE"] = args.case
    command = [
        cargo,
        "test",
        "-p",
        "server",
        "--bin",
        "server",
        "cloud::tests::memory_live::run_cases",
        "--",
        "--ignored",
        "--nocapture",
        "--test-threads=1",
    ]
    print(f"records: {records_path}\nsummary: {summary_path}\nlog: {log_path}", flush=True)
    started = time.monotonic()
    cap_exceeded = False
    error = None
    status = 5
    lock_path = target / ".memory-live-cargo.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    with lock_path.open("a") as lock, log_path.open("w") as log:
        try:
            import fcntl

            fcntl.flock(lock, fcntl.LOCK_EX)
        except (ImportError, OSError):
            pass
        try:
            process = subprocess.Popen(
                command,
                cwd=root,
                env=child,
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )
        except OSError as error:
            raise Invalid(f"cannot start the harness ({cargo}): {error}")
        try:
            while process.poll() is None:
                records = read_records(records_path)
                if total_attempts(records) > args.max_model_calls:
                    cap_exceeded = True
                    error = f"provider attempt cap {args.max_model_calls} exceeded; child stopped, completed records retained"
                    break
                if time.monotonic() - started > args.timeout:
                    error = f"evaluation exceeded --timeout {args.timeout}s; child stopped"
                    break
                time.sleep(0.1)
        finally:
            if process.poll() is None:
                try:
                    os.killpg(process.pid, signal.SIGTERM)
                except OSError:
                    process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(process.pid, signal.SIGKILL)
                    except OSError:
                        process.kill()
                    process.wait()
        status = process.returncode if process.returncode is not None else 5

    records = read_records(records_path)
    if total_attempts(records) > args.max_model_calls:
        cap_exceeded = True
        error = error or f"provider attempt cap {args.max_model_calls} exceeded by the final records"
    summary = summarize(records, args.max_model_calls, cap_exceeded, "run", environment_info, error)
    summary["elapsed_seconds"] = round(time.monotonic() - started, 3)
    summary["exit"] = status
    summary["validation"] = report
    summary["calls"]["case_cap"] = case_cap
    summary_path.write_text(json.dumps(summary, ensure_ascii=False, indent=2) + "\n")

    if cap_exceeded:
        print(f"cap exceeded: {error}", file=sys.stderr)
        return 4
    if error:
        print(f"evaluation stopped: {error}", file=sys.stderr)
        return 5
    if status != 0:
        print(f"harness failed (exit {status}); log: {log_path}", file=sys.stderr)
        return 5
    if summary["results"]["protocol_failed"]:
        print(f"protocol failures: {summary['results']['protocol_failed']}; see {summary_path}", file=sys.stderr)
        return 2
    print(f"evaluation complete: {summary['results']['cases_recorded']} cases, {summary['calls']['total_provider_attempts']} provider attempts")
    return 0


def self_test(script, fixture):
    results = []

    def expect(name, condition, detail=""):
        results.append({"name": name, "ok": bool(condition), "detail": detail})

    document = load_cases(fixture)
    report = validate_fixture(document, DEFAULT_CAP, enforce_estimate=False)
    expect("shipped fixture validates", report["valid"] and report["cases"] == 8)
    expect(
        "declared estimate is the worst case, not the enforced cap",
        report["declared_plan_estimate"] == 189 and report["estimate_exceeds_cap"] is True,
        f"estimate {report['declared_plan_estimate']} cap {report['cap']}",
    )
    try:
        validate_fixture(document, DEFAULT_CAP)
    except Invalid as error:
        expect(
            "strict validation rejects the declared estimate over the cap",
            "declared-plan estimate 189 exceeds the cap 120" in str(error),
            str(error)[:120],
        )
    else:
        expect("strict validation rejects the declared estimate over the cap", False)

    def mutated(mutate):
        copy = json.loads(json.dumps(document))
        mutate(copy)
        return copy

    def rejects(name, mutate):
        try:
            validate_fixture(mutated(mutate), DEFAULT_CAP)
        except Invalid as error:
            expect(name, True, str(error)[:120])
        else:
            expect(name, False, "mutation was accepted")

    rejects("rejects a non-kebab case id", lambda d: d["cases"][0].__setitem__("id", "Not_Kebab"))
    rejects("rejects an unknown step kind", lambda d: d["cases"][0]["steps"].append({"kind": "shell"}))
    rejects("rejects an unknown check kind", lambda d: d["cases"][0]["checks"].append({"kind": "magic", "severity": "protocol"}))
    rejects("rejects a missing check field", lambda d: d["cases"][0]["checks"].append({"kind": "source_state", "severity": "protocol", "id": "heard-p1"}))
    rejects("rejects a credential-looking string", lambda d: d["cases"][0]["steps"][0].__setitem__("text", "use sk-abcdefghijklmnop"))
    rejects("rejects a production path", lambda d: d["cases"][0]["steps"][0].__setitem__("text", "read /home/user/data"))
    def forget_step(d):
        return next(step for step in d["cases"][7]["steps"] if step["kind"] == "forget")

    rejects("rejects a forget of an undeclared source", lambda d: d["cases"][7]["steps"].append({"kind": "forget", "source_ids": ["heard-zz"], "replacement_markdown": forget_step(d)["replacement_markdown"]}))
    rejects("rejects a replacement missing a column", lambda d: forget_step(d).__setitem__("replacement_markdown", "# User Information\n- **First Name**:\n"))
    rejects("rejects an over-cap declared plan", lambda d: d["cases"][0].__setitem__("static_plan", {"main_requests": 200, "maintenance_requests": 0, "reflection_requests": 0}))
    rejects("rejects a wildcard tool name", lambda d: d["cases"][5]["checks"].append({"kind": "synthetic_tool_calls", "severity": "protocol", "name": "HomeAssistant-set_state", "equals": 1}))
    rejects("rejects a cap above 120", lambda d: d["limits"].__setitem__("default_max_provider_attempts", 180))
    rejects("rejects a restart before the unconfirmed reply is interrupted", lambda d: d["cases"][5]["steps"].pop(2))
    rejects("rejects an empty consumer_input", lambda d: next(step for step in d["cases"][0]["steps"] if step["kind"] == "wait_maintenance").__setitem__("consumer_input", "  "))
    rejects("rejects a consumer turn on a reflection wait", lambda d: next(step for step in d["cases"][7]["steps"] if step["kind"] == "wait_maintenance" and step["phase"] == "reflection").__setitem__("consumer_input", "x" * 200))
    rejects("rejects a consumer_input below the retained budget", lambda d: next(step for step in d["cases"][0]["steps"] if step["kind"] == "wait_maintenance").__setitem__("consumer_input", "好"))

    # Output guard: a dummy main repo plus a linked worktree, from .git metadata only.
    dummy_main = Path(tempfile.mkdtemp(prefix="ursa-main-"))
    dummy_wt = Path(tempfile.mkdtemp(prefix="ursa-wt-"))
    safe_root = Path(tempfile.mkdtemp(prefix="ursa-safe-"))
    try:
        worktree_git = dummy_main / ".git/worktrees/dummy-wt"
        worktree_git.mkdir(parents=True)
        (worktree_git / "commondir").write_text("../..\n")
        (dummy_wt / ".git").write_text(f"gitdir: {worktree_git}\n")
        roots = protected_roots(dummy_wt)
        expect(
            "derives the main worktree root from .git metadata",
            dummy_main.resolve() in roots and dummy_wt.resolve() in roots,
        )
        for path, label in [
            (dummy_main / "data" / "m26", "main data"),
            (dummy_wt / "inside", "worktree inside"),
            (dummy_main / "source.json", "main source"),
        ]:
            try:
                safe_output(path, dummy_wt, "test")
            except Invalid:
                expect(f"refuses {label} output", not path.exists())
            else:
                expect(f"refuses {label} output", False)
        outside = safe_root / "report.json"
        expect(
            "accepts a safe validate-only file",
            safe_output(outside, dummy_wt, "test") == outside.resolve(),
        )

        # The real CLI validate-only branch uses the same guard; a path inside this
        # worktree is refused without creating anything. A zero-plan copy keeps the
        # declared estimate inside the cap so the guard, not the estimate, decides.
        import contextlib
        import io
        small = json.loads(json.dumps(document))
        for case in small["cases"]:
            case["static_plan"] = {
                "main_requests": 0,
                "maintenance_requests": 0,
                "reflection_requests": 0,
            }
        small_path = safe_root / "small-cases.json"
        small_path.write_text(json.dumps(small, ensure_ascii=False))
        guard_path = Path(script).resolve().parents[1] / ".eval-guard-test.json"
        saved_argv = sys.argv
        sys.argv = [
            "memory-live-eval.py",
            "--validate-only",
            "--cases",
            str(small_path),
            "--out",
            str(guard_path),
        ]
        try:
            code = main()
        finally:
            sys.argv = saved_argv
        expect(
            "validate-only refuses output inside the repository",
            code == 1 and not guard_path.exists(),
        )
        safe_file = safe_root / "validate.json"
        sys.argv = [
            "memory-live-eval.py",
            "--validate-only",
            "--cases",
            str(small_path),
            "--out",
            str(safe_file),
        ]
        try:
            code = main()
        finally:
            sys.argv = saved_argv
        expect(
            "validate-only writes a safe outside file",
            code == 0 and safe_file.is_file(),
        )
        # The shipped fixture's declared estimate (189) exceeds the enforced cap
        # (120). Strict validation rejects it; run mode only warns.
        sys.argv = [
            "memory-live-eval.py",
            "--validate-only",
            "--cases",
            str(fixture),
        ]
        try:
            with contextlib.redirect_stderr(io.StringIO()):
                code = main()
        finally:
            sys.argv = saved_argv
        expect(
            "strict validate-only rejects the shipped declared estimate",
            code == 1,
            f"exit {code}",
        )
        # 180 is not an authorized cap.
        sys.argv = [
            "memory-live-eval.py",
            "--validate-only",
            "--cases",
            str(small_path),
            "--max-model-calls",
            "180",
        ]
        try:
            with contextlib.redirect_stderr(io.StringIO()):
                code = main()
        except SystemExit as exit_error:
            code = exit_error.code
        finally:
            sys.argv = saved_argv
        expect("CLI refuses a cap above 120", code == 2, f"exit {code}")
    finally:
        shutil.rmtree(dummy_main, ignore_errors=True)
        shutil.rmtree(dummy_wt, ignore_errors=True)
        shutil.rmtree(safe_root, ignore_errors=True)

    # End-to-end driver with stub cargo binaries: no compiler, no provider, no network.
    import contextlib
    import io

    stub_dir = Path(tempfile.mkdtemp(prefix="ursa-memory-live-stub-"))
    out_root = Path(tempfile.mkdtemp(prefix="ursa-memory-live-out-"))
    try:
        stub = stub_dir / "cargo"
        stub.write_text(
            "#!/bin/sh\n"
            "set -eu\n"
            'out="${URSA_MEMORY_EVAL_OUTPUT:?}"\n'
            "printf '%s\\n' "
            "'{\"case\":\"persona-and-user-name\",\"protocol_ok\":true,\"semantic_pending\":[\"x\"],\"calls\":{\"total_provider_attempts\":2}}' "
            "'{\"case\":\"interrupt-and-restart\",\"protocol_ok\":false,\"semantic_pending\":[],\"calls\":{\"total_provider_attempts\":3},\"error\":\"synthetic failure\"}' "
            "> \"$out\"\n"
        )
        stub.chmod(0o755)
        over = stub_dir / "cargo-over"
        over.write_text(
            "#!/bin/sh\n"
            "set -eu\n"
            'out="${URSA_MEMORY_EVAL_OUTPUT:?}"\n'
            "printf '%s\\n' '{\"case\":\"cap\",\"protocol_ok\":true,\"calls\":{\"total_provider_attempts\":500}}' > \"$out\"\n"
            "sleep 30\n"
        )
        over.chmod(0o755)
        fail = stub_dir / "cargo-fail"
        fail.write_text(
            "#!/bin/sh\n"
            "set -eu\n"
            'out="${URSA_MEMORY_EVAL_OUTPUT:?}"\n'
            "printf '%s\\n' '{\"case\":\"partial\",\"protocol_ok\":false,\"calls\":{\"total_provider_attempts\":1}}' > \"$out\"\n"
            "echo 'synthetic harness failure' >&2\n"
            "exit 1\n"
        )
        fail.chmod(0o755)
        panic = stub_dir / "cargo-panic"
        panic.write_text(
            "#!/bin/sh\n"
            "set -eu\n"
            "echo 'synthetic harness panic' >&2\n"
            "exit 101\n"
        )
        panic.chmod(0o755)
        env_stub = stub_dir / "cargo-env"
        env_stub.write_text(
            "#!/bin/sh\n"
            "set -eu\n"
            'out="${URSA_MEMORY_EVAL_OUTPUT:?}"\n'
            "printf '{\"case\":\"env\",\"protocol_ok\":true,\"case_cap\":%s,\"max\":%s,\"calls\":{\"total_provider_attempts\":0}}\\n' "
            '"$URSA_MEMORY_EVAL_CASE_CAP" "$URSA_MEMORY_EVAL_MAX_MODEL_CALLS" > "$out"\n'
        )
        env_stub.chmod(0o755)
        saved = dict(os.environ)
        base = {
            "PATH": saved.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            "URSA_MEMORY_EVAL_BASE_URL": "http://127.0.0.1:9/v1",
            "URSA_MEMORY_EVAL_MODEL": "synthetic-model",
            "URSA_MEMORY_EVAL_API_KEY": "synthetic-not-a-real-key",
            "URSA_TEXT_BASE_URL": "http://should-not-be-forwarded.invalid",
            "OPENAI_API_KEY": "should-not-be-forwarded",
        }

        def drive(cargo, out, max_calls=20, timeout=30):
            os.environ["URSA_MEMORY_EVAL_CARGO"] = str(cargo)
            stderr = io.StringIO()
            with contextlib.redirect_stderr(stderr):
                code = run(
                    argparse.Namespace(
                        cases=str(fixture),
                        max_model_calls=max_calls,
                        out=str(out),
                        target_dir=str(stub_dir / "target"),
                        timeout=timeout,
                        case=None,
                    ),
                    stub_dir,
                )
            return code, stderr.getvalue()

        try:
            os.environ.clear()
            os.environ.update(base)

            ok_dir = out_root / "ok"
            code, stderr = drive(stub, ok_dir)
            summary = json.loads((ok_dir / "summary.json").read_text())
            expect("stub driver returns 2 on protocol failure", code == 2, f"exit {code}")
            expect(
                "run mode warns when the declared estimate exceeds the cap",
                "declared-plan estimate 189 exceeds the cap 20" in stderr,
                stderr[:160],
            )
            expect("stub driver counts provider attempts", summary["calls"]["total_provider_attempts"] == 5)
            expect("stub driver keeps both records", summary["results"]["cases_recorded"] == 2)
            expect("stub driver separates semantic items", summary["semantic_pending"][0]["case"] == "persona-and-user-name")
            expect("summary host is redacted", summary["environment"]["host"] == "http://127.0.0.1:9")
            evidence = "".join(
                path.read_text(errors="replace")
                for path in (ok_dir / "summary.json", ok_dir / "records.jsonl", ok_dir / "execution.log")
                if path.exists()
            )
            expect("evidence never echoes the isolated key", base["URSA_MEMORY_EVAL_API_KEY"] not in evidence)

            cap_dir = out_root / "cap"
            code, _ = drive(over, cap_dir, max_calls=10)
            summary = json.loads((cap_dir / "summary.json").read_text())
            expect("stub driver stops at the cap", code == 4 and summary["calls"]["cap_exceeded"] is True, f"exit {code}")

            fail_dir = out_root / "fail"
            code, stderr = drive(fail, fail_dir)
            expect("stub harness exit 1 returns 5 without NameError", code == 5, f"exit {code}")
            expect("harness failure names execution.log", "execution.log" in stderr, stderr[:120])
            expect("harness failure keeps partial JSONL", (fail_dir / "records.jsonl").exists() and "partial" in (fail_dir / "records.jsonl").read_text())
            expect("harness failure keeps execution log", (fail_dir / "execution.log").exists())

            panic_dir = out_root / "panic"
            code, stderr = drive(panic, panic_dir)
            expect("stub harness exit 101 returns 5", code == 5, f"exit {code}")
            expect("harness panic names execution.log", "execution.log" in stderr, stderr[:120])

            env_dir = out_root / "env20"
            code, _ = drive(env_stub, env_dir, max_calls=20)
            record = json.loads((env_dir / "records.jsonl").read_text().splitlines()[0])
            expect("child case cap is bounded by the global cap", code == 0 and record["case_cap"] == 20 and record["max"] == 20, f"exit {code} {record}")

            env_one = out_root / "env1"
            code, _ = drive(env_stub, env_one, max_calls=1)
            record = json.loads((env_one / "records.jsonl").read_text().splitlines()[0])
            expect("boundary cap 1 keeps case cap <= global", code == 0 and record["case_cap"] == 1 and record["max"] == 1, f"exit {code} {record}")

            expect("redacts userinfo and query", redact_host("https://u:p@host.example:8443/v1?k=v") == "https://host.example:8443")
            expect("redacts IPv6 without dropping brackets", redact_host("http://[::1]:9/v1") == "http://[::1]:9")
            expect("invalid URL is not echoed", redact_host("not a url") == "invalid-url")

            inside = stub_dir / "inside"
            try:
                drive(stub, inside)
            except Invalid:
                expect("refuses output inside the repository", not inside.exists())
            else:
                expect("refuses output inside the repository", False)

            regular = out_root / "regular-file"
            regular.write_text("not a directory")
            try:
                drive(stub, regular)
            except Invalid:
                expect("refuses a regular file as output", True)
            else:
                expect("refuses a regular file as output", False)

            existing = out_root / "existing"
            existing.mkdir()
            (existing / "old.jsonl").write_text("{}\n")
            try:
                drive(stub, existing)
            except Invalid:
                expect("refuses an existing evidence directory", True)
            else:
                expect("refuses an existing evidence directory", False)

            os.environ.pop("URSA_MEMORY_EVAL_API_KEY")
            try:
                isolated_config(dict(os.environ))
            except Invalid:
                expect("run refuses without isolated config", True)
            else:
                expect("run refuses without isolated config", False)

            os.environ["URSA_MEMORY_EVAL_API_KEY"] = "   "
            try:
                isolated_config(dict(os.environ))
            except Invalid:
                expect("run refuses a whitespace-only key", True)
            else:
                expect("run refuses a whitespace-only key", False)

            child = allowed_child_env(dict(os.environ), {"CARGO_TARGET_DIR": "/tmp/target"})
            expect("child env drops application routes", "URSA_TEXT_BASE_URL" not in child and "OPENAI_API_KEY" not in child)
        finally:
            os.environ.clear()
            os.environ.update(saved)
    finally:
        shutil.rmtree(stub_dir, ignore_errors=True)
        shutil.rmtree(out_root, ignore_errors=True)

    passed = sum(1 for item in results if item["ok"])
    for item in results:
        print(f"{'ok' if item['ok'] else 'FAIL'} {item['name']}" + (f" ({item['detail']})" if item["detail"] else ""))
    print(f"{passed}/{len(results)} passed")
    return 0 if passed == len(results) else 1


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--cases", default="server/tests/fixtures/mastra-memory-live.json")
    parser.add_argument("--validate-only", action="store_true", help="default: shape and safety checks, no network")
    parser.add_argument("--run", action="store_true", help="explicit online mode with an isolated test provider")
    parser.add_argument("--self-check", action="store_true", help="audit this script's imports")
    parser.add_argument("--self-test", action="store_true", help="offline mutation and stub-driver tests")
    parser.add_argument("--max-model-calls", type=int, default=DEFAULT_CAP)
    parser.add_argument("--out", help="validate-only: JSON file; --run: new output directory")
    parser.add_argument("--target-dir", help="shared Cargo target directory (default: git common dir/target)")
    parser.add_argument("--timeout", type=int, default=1800)
    parser.add_argument("--case", help="run one case id")
    args = parser.parse_args()

    root = Path(__file__).resolve().parents[1]
    script = Path(__file__).resolve()
    fixture = Path(args.cases)
    if not fixture.is_absolute():
        fixture = (root / fixture).resolve()

    if args.max_model_calls < 1 or args.max_model_calls > MAX_CAP:
        parser.error(f"--max-model-calls must be between 1 and {MAX_CAP}")
    if args.run and args.validate_only:
        parser.error("choose --run or --validate-only, not both")

    try:
        if args.self_check:
            print(json.dumps(self_check(script), ensure_ascii=False))
            return 0
        if args.self_test:
            return self_test(script, fixture)
        if args.run:
            return run(args, root)
        document = load_cases(fixture)
        report = validate_fixture(document, args.max_model_calls)
        report["cases_path"] = str(fixture)
        text = json.dumps(report, ensure_ascii=False, indent=2) + "\n"
        if args.out:
            out = safe_output(args.out, root, "--validate-only --out")
            if out.exists():
                raise Invalid(f"output already exists; choose a new path: {out}")
            try:
                out.write_text(text)
            except OSError as error:
                raise Invalid(f"cannot write {out}: {error}")
            print(f"validated {report['cases']} cases; wrote {out}")
        else:
            print(text, end="")
        return 0
    except Invalid as error:
        print(f"refused: {error}", file=sys.stderr)
        return 3 if args.run else 1


if __name__ == "__main__":
    raise SystemExit(main())
