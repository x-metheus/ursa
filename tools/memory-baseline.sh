#!/usr/bin/env bash
# T0 memory baseline: isolated JSON store, deterministic maintenance double,
# no provider calls. Usage and metric definitions: docs/memory-baseline.md.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
common_git="$(git -C "$root" rev-parse --git-common-dir 2>/dev/null || true)"
if [[ -n "$common_git" ]]; then
  main_root="$(cd "$root" && cd "$(dirname "$common_git")" && pwd)"
else
  main_root="$root"
fi
target="${CARGO_TARGET_DIR:-$main_root/target}"
mkdir -p "$target"

stamp="$(date -u +%Y%m%dT%H%M%SZ)"
out="${URSA_MEMORY_BASELINE_OUT:-${XDG_CACHE_HOME:-$HOME/.cache}/ursa/memory-baseline/$stamp.json}"
mkdir -p "$(dirname "$out")"
printf 'baseline log: %s\n' "$out" >&2

exec flock "$target/.om-cargo.lock" env \
  -u URSA_APP_INPUT_TOKENS \
  -u URSA_MODEL_CONTEXT_TOKENS \
  -u URSA_OUTPUT_TOKENS \
  -u URSA_MAINTENANCE_OUTPUT_TOKENS \
  -u URSA_MEMORY_RAW_ACTIVATION_TOKENS \
  -u URSA_MEMORY_OBSERVATION_INTERVAL_TOKENS \
  -u URSA_MEMORY_RETAINED_RAW_TOKENS \
  -u URSA_MEMORY_OBSERVATION_BATCH_TOKENS \
  -u URSA_MEMORY_REFLECTION_PRECOMPUTE_TOKENS \
  -u URSA_MEMORY_REFLECTION_ACTIVATION_TOKENS \
  -u URSA_MEMORY_REFLECTION_TARGET_TOKENS \
  -u URSA_MEMORY_REFLECTION_BODY_TOKENS \
  -u URSA_TOKENIZER_FILE \
  CARGO_TARGET_DIR="$target" \
  URSA_MEMORY_BASELINE_OUT="$out" \
  cargo test -p server --lib memory::baseline::reports -- --ignored --nocapture --test-threads=1
