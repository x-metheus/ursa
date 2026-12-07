#!/usr/bin/env bash
# Run once on the integrated commit before handoff.
set -euo pipefail

case "${1:-}" in
  '') esp=false ;;
  --esp) esp=true ;;
  --help) printf 'Usage: %s [--esp]\n' "$0"; exit 0 ;;
  *) printf 'Unknown option: %s\n' "$1" >&2; exit 2 ;;
esac
if (( $# > 1 )); then exit 2; fi

cd "$(dirname "$0")/.."
root=$PWD
sha=$(git rev-parse HEAD)
evidence=${URSA_VALIDATION_DIR:-"$root/target/validation"}/$sha
mkdir -p "$evidence"
evidence=$(cd "$evidence" && pwd)
logs=$(mktemp -d "$evidence/run.XXXXXX")
printf 'commit %s\n' "$sha" > "$logs/source.txt"
git status --porcelain >> "$logs/source.txt"
export CARGO_TERM_COLOR=never
toolchain=${URSA_HOST_RUST_TOOLCHAIN:-1.97.1}
cargo=(cargo "+$toolchain")
firmware=(--manifest-path firmware/Cargo.toml)
failed=0

# Retain the first and subsequent failures in one run.
gate() {
  local name=$1
  shift
  local code
  printf '%s ... ' "$name"
  if "$@" > "$logs/$name.log" 2>&1; then
    printf 'PASS\n'
    code=0
  else
    code=$?
    printf 'FAIL (%s): %s\n' "$code" "$logs/$name.log"
    failed=1
  fi
  printf '%s\t%s\t%s\n' "$name" "$code" "$logs/$name.log" >> "$logs/results.tsv"
}

board_dma() {
  "${CC:-cc}" -std=c11 -Wall -Wextra -Werror -DURSA_AUDIO_OUTPUT_SELF_TEST \
    firmware/components/panel/ursa_board.c -o "$logs/audio-output-test" &&
    "$logs/audio-output-test"
}

standalone_settings() {
  rustc "+$toolchain" --edition=2021 -D warnings --test firmware/src/settings/mod.rs \
    -o "$logs/settings-tests" && "$logs/settings-tests"
}

: > "$logs/results.tsv"
gate compiler rustc "+$toolchain" --version --verbose
gate root-fmt "${cargo[@]}" fmt --all -- --check
gate root-check "${cargo[@]}" check --locked --workspace --all-targets
gate root-clippy "${cargo[@]}" clippy --locked --workspace --all-targets --all-features -- -D warnings
gate root-build "${cargo[@]}" build --locked --workspace
gate root-test "${cargo[@]}" test --locked --workspace --no-fail-fast
gate root-doc "${cargo[@]}" doc --locked --workspace --no-deps
gate firmware-fmt "${cargo[@]}" fmt "${firmware[@]}" -- --check
gate firmware-check "${cargo[@]}" check --locked "${firmware[@]}" --tests
gate firmware-clippy "${cargo[@]}" clippy --locked "${firmware[@]}" --tests --all-features -- -D warnings
gate firmware-test "${cargo[@]}" test --locked "${firmware[@]}" --no-fail-fast
gate dma board_dma
gate settings standalone_settings
gate web-install npm --prefix web ci
gate web-check npm --prefix web run check
gate web-build npm --prefix web run build
if "$esp"; then
  gate esp-build bash -c 'cd firmware && cargo +esp build --locked'
fi
printf 'Validation evidence: %s\n' "$logs"
exit "$failed"
