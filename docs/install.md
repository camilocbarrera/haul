# Install

A release is one tarball per platform holding the `haul` binary and the DuckDB
library it links against. The binary finds that library through an rpath
relative to itself, so a release works wherever it is unpacked.

| Platform | Build |
|---|---|
| macOS, Apple silicon | `macos-arm64` |
| Linux, x86_64 | `linux-x64` |

Anything else builds from source: `scripts/fetch-libduckdb.sh && cargo build
--release -p haul-cli`.

## From a release

```sh
scripts/install.sh              # the latest release
scripts/install.sh v0.1.0       # one release
```

It downloads the tarball for this platform, checks it against its `sha256`,
unpacks it into `~/.haul/versions/<tag>`, points `~/.haul/current` at it and
links `~/.local/bin/haul`. Installing another version leaves the old one in
place, so `ln -sfn ~/.haul/versions/v0.1.0 ~/.haul/current` rolls back.

`HAUL_HOME` and `HAUL_BIN_DIR` change where it lands. The repository is
private, so the script uses the GitHub CLI and whatever account `gh auth
status` reports.

## In another repo

An agent working in a dashboard repo needs `haul` on PATH and a read-only
token, and nothing else: no haul.yaml, no source credentials.

```sh
haul context search "mcp calls per organization" --warehouse md:croma --env-file .env.local
claude mcp add haul -- haul mcp --warehouse md:croma --env-file .env.local
```

## Cutting a release

```sh
git tag v0.1.0 && git push origin v0.1.0
```

The `release` workflow builds both platforms from that tag, runs the test
suite on each, unpacks the tarball and runs `haul --version` from it before
publishing, so a release that cannot start never ships. To retry a tag that
already exists, run the workflow by hand with the tag; assets are replaced.

The version in the tag should match `version` in the workspace `Cargo.toml`.
