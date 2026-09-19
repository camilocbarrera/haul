#!/usr/bin/env bash
# Runs the checks CI runs, in the same order, so a green run here is a green
# pull request. Needs scripts/fetch-libduckdb.sh once. cargo-deny and typos are
# optional locally (brew install cargo-deny typos-cli) and skipped when absent.
#
#   scripts/check.sh           everything
#   scripts/check.sh --fast    fmt, clippy and unit tests only
set -euo pipefail

cd "$(dirname "$0")/.."

step() { printf '\n==> %s\n' "$*"; }

step "fmt"
cargo fmt --all --check

step "clippy"
cargo clippy --workspace --all-targets --locked -- -D warnings

step "test"
cargo test --workspace --locked

if [ "${1:-}" = "--fast" ]; then
  exit 0
fi

step "doc"
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked

if command -v cargo-deny >/dev/null; then
  step "deny"
  cargo deny --log-level error check
else
  step "deny (skipped: cargo-deny not installed)"
fi

if command -v typos >/dev/null; then
  step "typos"
  typos
else
  step "typos (skipped: typos not installed)"
fi

printf '\nall checks passed\n'
