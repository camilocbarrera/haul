#!/usr/bin/env bash
# The gate for every change, run on the machine doing the work: nothing runs
# on GitHub for a push or a pull request. It runs every job
# .github/workflows/ci.yml runs, in the same order; that workflow is started
# by hand, before a release. Needs scripts/fetch-libduckdb.sh once.
# cargo-nextest, cargo-deny, typos and zizmor are optional locally
# (brew install cargo-nextest cargo-deny typos-cli zizmor), as is the MSRV
# toolchain; each is skipped when absent, and the line says what is missing.
#
#   scripts/check.sh           everything
#   scripts/check.sh --fast    fmt, clippy and tests only
#
# The Postgres integration tests run when HAUL_TEST_PG_URL is set, as CI sets
# it; they skip themselves when it is not. A database to point it at, once:
#
#   createdb haul_test && psql -d haul_test -f scripts/seed-test-db.sql
#   HAUL_TEST_PG_URL=postgres://$USER@localhost:5432/haul_test scripts/check.sh
set -euo pipefail

cd "$(dirname "$0")/.."

step() { printf '\n==> %s\n' "$*"; }
skipped() { printf '\n==> %s (skipped: %s)\n' "$1" "$2"; }

step "fmt"
cargo fmt --all --check

step "clippy"
cargo clippy --workspace --all-targets --locked -- -D warnings

# CI runs the tests under nextest, which gives each test its own process, so
# nothing shares process state; doc tests need a second run because nextest
# does not run them.
postgres="Postgres integration tests included"
[ -n "${HAUL_TEST_PG_URL:-}" ] || postgres="Postgres integration tests skipped: HAUL_TEST_PG_URL is unset"
if command -v cargo-nextest >/dev/null; then
  step "test ($postgres)"
  cargo nextest run --workspace --locked --no-fail-fast
  step "doc tests"
  cargo test --workspace --locked --doc
else
  step "test with cargo test, CI uses cargo-nextest ($postgres)"
  cargo test --workspace --locked
fi

if [ "${1:-}" = "--fast" ]; then
  exit 0
fi

step "doc"
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --locked

# rust-version in Cargo.toml is a promise to anyone building haul; this keeps it.
msrv="$(sed -n 's/^rust-version = "\(.*\)"$/\1/p' Cargo.toml)"
if rustup toolchain list | grep -q "^${msrv}[.-]"; then
  step "msrv ($msrv)"
  cargo "+$msrv" check --workspace --all-targets --locked
else
  skipped "msrv ($msrv)" "rustup toolchain install $msrv"
fi

if command -v cargo-deny >/dev/null; then
  step "deny"
  cargo deny --log-level error check
else
  skipped "deny" "cargo-deny not installed"
fi

if command -v typos >/dev/null; then
  step "typos"
  typos
else
  skipped "typos" "typos not installed"
fi

# The page haul embeds is built from web/lineage and committed; this keeps the
# two the same.
if command -v pnpm >/dev/null; then
  step "lineage page"
  (cd web/lineage && pnpm install --frozen-lockfile --ignore-workspace --silent && pnpm --silent build >/dev/null)
  git diff --exit-code --stat -- crates/haul-cli/assets/lineage.html
else
  skipped "lineage page" "pnpm not installed"
fi

# The workflows themselves: injection, action pinning, token permissions.
if command -v zizmor >/dev/null; then
  step "zizmor"
  zizmor --quiet .github/workflows/
else
  skipped "zizmor" "zizmor not installed"
fi

printf '\nall checks passed\n'
