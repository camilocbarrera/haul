# Install

A release is one tarball per platform holding the `haul` binary and the DuckDB
library it links against. The binary finds that library through an rpath
relative to itself, so a release works wherever it is unpacked.

```
haul-<tag>-<platform>/
  bin/haul
  lib/libduckdb.{so,dylib}
  share/man/man1/haul*.1
  share/bash-completion/completions/haul
  share/zsh/site-functions/_haul
  share/fish/vendor_completions.d/haul.fish
  LICENSE
  COMMIT
```

Each release also carries `SHA256SUMS` for every tarball.

| Platform | Build |
|---|---|
| macOS, Apple silicon | `macos-arm64` |
| Linux, x86_64 | `linux-x64` |

Anything else builds from source: `scripts/fetch-libduckdb.sh && cargo build
--release -p haul-cli`.

## From a release

```sh
curl -fsSL https://raw.githubusercontent.com/camilocbarrera/haul/main/scripts/install.sh | bash
curl -fsSL https://raw.githubusercontent.com/camilocbarrera/haul/main/scripts/install.sh | bash -s -- v0.0.6
```

The first line installs the latest release, the second one release. From a
checkout it is `scripts/install.sh [tag]`.

It downloads the tarball for this platform, checks it against its `sha256`,
unpacks it into `~/.haul/versions/<tag>`, points `~/.haul/current` at it and
links `~/.local/bin/haul`. Installing another version leaves the old one in
place, so `ln -sfn ~/.haul/versions/v0.0.1 ~/.haul/current` rolls back.

`HAUL_HOME` and `HAUL_BIN_DIR` change where it lands.

Shell completions come with the release under `~/.haul/current/share/`, or
from the binary itself:

```sh
haul completions zsh > ~/.zfunc/_haul          # then: fpath+=~/.zfunc; compinit
haul completions bash > ~/.local/share/bash-completion/completions/haul
haul completions fish > ~/.config/fish/completions/haul.fish
```

`man ~/.haul/current/share/man/man1/haul.1` has the manual, a page per
command.

Releases download over plain HTTPS, so the script needs only `curl` and `tar`.
`HAUL_REPO` points it at a fork; when that fork keeps its releases private and
the GitHub CLI is signed in, the download goes through `gh` instead.

## In a project that runs haul on a schedule

A runner installs a release rather than building haul: the tarball carries the
binary and its library, so an image can unpack it and run it. Pin the release
in the project and take a new one deliberately, by keeping the version in a
file the image reads, such as `haul.version`:

```sh
curl -fsSL https://raw.githubusercontent.com/camilocbarrera/haul/main/scripts/install.sh | bash -s -- "$(cat haul.version)"
```

## In another repo

An agent working in a dashboard repo needs `haul` on PATH and a read-only
token, and nothing else: no haul.yaml, no source credentials.

```sh
haul search "calls per organization" --warehouse md:warehouse --env-file .env.local
claude mcp add haul -- haul mcp --warehouse md:warehouse --env-file .env.local
```

## Cutting a release

```sh
git tag v0.0.1 && git push origin v0.0.1
```

The `release` workflow builds both platforms from that tag, runs the test
suite on each, unpacks the tarball and runs `haul --version` from it before
publishing, so a release that cannot start never ships. To retry a tag that
already exists, run the workflow by hand with the tag; assets are replaced.

The tag must match `version` in the workspace `Cargo.toml`; the workflow stops
before building when it does not. Release builds use the toolchain pinned in
`rust-toolchain.toml` and no dependency cache, and `scripts/fetch-libduckdb.sh`
checks the DuckDB library against a pinned sha256 before it goes into a
tarball.
