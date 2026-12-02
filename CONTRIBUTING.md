# Contributing

`AGENTS.md` is the working guide: what matters in this codebase, the layout,
and the conventions. It is written for people and coding agents alike. This
file is the checklist around it.

## Setup

```sh
scripts/fetch-libduckdb.sh      # once per machine; checks the download's sha256
cargo build
```

`rust-toolchain.toml` pins the compiler, so `cargo` installs the right one on
first use. The Postgres integration tests need a database seeded with
`scripts/seed-test-db.sql`:

```sh
createdb haul_test && psql -d haul_test -f scripts/seed-test-db.sql
export HAUL_TEST_PG_URL=postgres://localhost:5432/haul_test
```

## Before a pull request

```sh
scripts/check.sh                # fmt, clippy, tests, docs, msrv, deny, typos, zizmor
```

This is the gate, and it runs on your machine: no workflow starts for a push
or a pull request. Say in the pull request that it passed. The `ci` workflow
runs the same jobs on Linux and macOS with a fresh Postgres, and a maintainer
starts it by hand before a release (`gh workflow run ci`).

A change is ready when:

- a new behavior has a test next to it, and a new command or flag has a case in
  `crates/haul-cli/tests/cli.rs`;
- `docs/`, the command's `--help` and its JSON shape say the same thing, and
  `docs/cli-contract.md` changes only by adding (codes, fields, commands);
- `CHANGELOG.md` has a line under Unreleased if a user would notice;
- no secret, token or customer data is in code, config, a cassette or a test.

## Commits and releases

Commits follow [Conventional Commits](https://www.conventionalcommits.org):
`feat(cli): ...`, `fix(rest): ...`, `docs: ...`, `chore(deps): ...`. Pull
requests are squash-merged, so the title is the commit.

A release is a tag: bump `version` in the workspace `Cargo.toml`, move
Unreleased in `CHANGELOG.md` under the new version, merge, then
`git tag v<version> && git push origin v<version>`. `docs/install.md` covers
what the workflow builds.

## Security

Report vulnerabilities privately; see `SECURITY.md`.
