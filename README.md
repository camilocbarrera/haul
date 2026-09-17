# haul

Agent-first data movement. One Rust binary that discovers a source, syncs it
into a warehouse and builds SQL models on top.

Working name. Private, nothing published.

## What works

- **Postgres**, any schema: parallel initial loads, cursor incremental.
- **REST APIs from YAML manifests** (Clerk and Autumn included), tested offline
  with record/replay.
- **DuckDB and MotherDuck** destinations whose tables evolve as sources change;
  existing databases work as is.
- **Merge, replace and append**, with soft deletes; each stream's tables and
  cursor commit in one transaction, and state lives in the warehouse.
- **SQL models** with `source()` and `ref()`, rebuilt after the syncs they read.
- **Metadata**: descriptions and semantics from Postgres comments, OpenAPI specs,
  haul.yaml and models, as warehouse comments and `_haul` catalog tables.
- **Context for agents**: `haul context search`, `describe` and `check` answer
  what a table means, where it comes from and whether a query reads it well,
  from any repo with a read-only token, as commands or as MCP tools
  (`haul mcp`).
- **Releases** for macOS and Linux, each carrying its DuckDB library, so a
  project runs haul from a pinned version (`docs/install.md`).
- **`_haul_*` system columns**, or the `fivetran` preset for migrations.

## Install

```sh
scripts/install.sh              # the latest release, macOS arm64 or Linux x64
```

It unpacks the binary and its DuckDB library into `~/.haul` and links
`~/.local/bin/haul`. See `docs/install.md`.

## Quickstart

From source instead:

```sh
scripts/fetch-libduckdb.sh      # once per machine
cargo build --release
export PATH="$PWD/target/release:$PATH"

cp examples/haul.yaml haul.yaml
cp .env.example .env            # fill in credentials, never commit
haul doctor
haul run platform_to_local
haul models run
```

Docs are in `docs/`. Working on haul: `AGENTS.md`.
