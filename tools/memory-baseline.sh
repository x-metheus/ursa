#!/usr/bin/env bash
# Memory baseline: isolated local store, deterministic maintenance double,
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
lock="${URSA_CARGO_LOCK:-$target/.om-cargo.lock}"

stamp="$(date -u +%Y%m%dT%H%M%SZ)"
text_out="${URSA_MEMORY_BASELINE_TEXT_OUT:-${XDG_CACHE_HOME:-$HOME/.cache}/ursa/memory-baseline/$stamp-text.json}"
mkdir -p "$(dirname "$text_out")"
printf 'text baseline log: %s\nlock: %s\n' "$text_out" "$lock" >&2

run() {
  local filter="$1" log="$2"
  flock "$lock" env \
    -u URSA_APP_INPUT_TOKENS \
    -u URSA_MODEL_CONTEXT_TOKENS \
    -u URSA_OUTPUT_TOKENS \
    -u URSA_MAINTENANCE_OUTPUT_TOKENS \
    -u URSA_MEMORY_RAW_ACTIVATION_TOKENS \
    -u URSA_MEMORY_OBSERVATION_INTERVAL_TOKENS \
    -u URSA_MEMORY_RETAINED_RAW_TOKENS \
    -u URSA_MEMORY_OBSERVATION_BATCH_TOKENS \
    -u URSA_MEMORY_OBSERVATION_BLOCK_AFTER_TOKENS \
    -u URSA_MEMORY_REFLECTION_BLOCK_AFTER_TOKENS \
    -u URSA_MEMORY_REFLECTION_PRECOMPUTE_TOKENS \
    -u URSA_MEMORY_REFLECTION_ACTIVATION_TOKENS \
    -u URSA_MEMORY_REFLECTION_TARGET_TOKENS \
    -u URSA_MEMORY_REFLECTION_BODY_TOKENS \
    -u URSA_TOKENIZER_FILE \
    CARGO_TARGET_DIR="$target" \
    URSA_MEMORY_BASELINE_LOCK="$lock" \
    URSA_MEMORY_BASELINE_TEXT_OUT="$text_out" \
    cargo test -p server --lib "$filter" -- --ignored --nocapture --test-threads=1 \
    > "$log" 2>&1 || {
      cat "$log" >&2
      return 1
    }
  if ! grep -q 'test result: ok\. 1 passed' "$log"; then
    echo "measurement filter $filter did not run exactly one test" >&2
    cat "$log" >&2
    return 1
  fi
}

# The historical T0/T8/T10 document numbers are archived in docs and are not
# reproduced by this script. Only the current MessageHistory + Working Memory +
# thread text OM combination is measured.
run memory::baseline::reports_text_combination_baseline "${text_out%.json}.log"

python3 -c 'import json,sys; json.load(open(sys.argv[1]))' "$text_out"
printf 'text baseline JSON: %s\n' "$text_out" >&2
