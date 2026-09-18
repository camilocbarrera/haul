<!-- Title: a Conventional Commit, e.g. `feat(cli): ...` or `fix(rest): ...`. -->

## What and why

## How it was checked

- [ ] `scripts/check.sh` passes
- [ ] New behavior has a test; a new command or flag has a case in `crates/haul-cli/tests/cli.rs`
- [ ] `docs/`, `--help` and the JSON shape agree; `docs/cli-contract.md` only gained things
- [ ] `CHANGELOG.md` has a line under Unreleased, if a user would notice
- [ ] No secret, token or customer data in code, config, cassettes or tests
