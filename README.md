<p align="center">
  <img src=".github/assets/banner.jpg" alt="haul" width="100%">
</p>

Agent-first data movement. One Rust binary that discovers a source, syncs it
into a warehouse and builds SQL models on top.

## What works

- **Postgres**, any schema: parallel initial loads, cursor incremental.
- **REST APIs from YAML manifests**, tested offline with record/replay. Clerk,
  Autumn and PokéAPI ship inside the binary: `connector: clerk`, no file to copy.
- **CSV files**, as a path of files whose columns and types come from the files
  themselves (`docs/files.md`).
- **DuckDB and MotherDuck** destinations whose tables evolve as sources change;
  existing databases work as is.
- **Merge, replace and append**, with soft deletes; each stream's tables and
  cursor commit in one transaction, and state lives in the warehouse.
- **SQL models** with `source()` and `ref()`, rebuilt after the syncs they read,
  selected the way dbt selects them (`-s +org_overview`, `source:clerk+`).
- **Schedules** written on the pipeline (`schedule: hourly`). Pipelines sharing
  a cadence run as one group, and `haul schedule list` tells a host what timers
  to register (`docs/schedules.md`).
- **Column selection in haul.yaml**: a stream lists what lands (`select`,
  `exclude`) and what lands as a salted hash (`hash`), so keeping a column out
  needs no view at the source, and `pii: strict` stops personal data nobody
  decided about at the plan (`docs/columns.md`).
- **Metadata**: descriptions and semantics from Postgres comments, OpenAPI specs,
  docs files, haul.yaml and models, as warehouse comments and `_haul` catalog
  tables.
- **Context for agents**: `haul search`, `describe` and `check` answer
  what a table means, where it comes from and whether a query reads it well,
  from any repo with a read-only token, as commands or as MCP tools
  (`haul mcp`).
- **Run history**: `haul history` says what every run did, from a plain table in
  your warehouse (`_haul.runs`).
- **Lineage you can show**: `haul lineage` is one graph of sources, tables and
  models with what is failing or stale: JSON for an agent, a flowchart a pull
  request draws (`--out lineage.md`), or a page to open (`--out lineage.html`,
  one file, no network). See `docs/lineage.md`.
- **Releases** for macOS and Linux, each carrying its DuckDB library, man pages
  and shell completions (`haul completions zsh`), so a project runs haul from a
  pinned version (`docs/install.md`).
- **A CLI contract agents can rely on**: JSON whenever stdout is not a
  terminal, errors that carry a fix, stable exit codes, and credentials that
  never reach output (`docs/cli-contract.md`).
- **`_haul_*` system columns**, or the `fivetran` preset for migrations.

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/camilocbarrera/haul/main/scripts/install.sh | bash
```

The latest release, for macOS arm64 or Linux x64. It checks the download
against its sha256, unpacks the binary and its DuckDB library into `~/.haul`
and links `~/.local/bin/haul`. Pinning a version and everything else:
`docs/install.md`.

## Try it in a minute

No credentials needed. The example project syncs an open API and two CSV
files, then builds models that join them.

```sh
cd examples
haul sync --all --limit 60              # two CSV files and a slice of PokéAPI
haul build                              # materialize the SQL models
haul status                             # what landed, what is stale
haul describe analytics.trainer_picks   # what it means, and where each column came from
haul lineage --out lineage.html         # the whole picture, as a page to open
```

Drop `--limit` for the whole catalog: 1,351 Pokémon in about two and a half
minutes, models rebuilt as part of the run.

## Quickstart

```sh
haul init --connector clerk     # haul.yaml, .env.example, .gitignore
cp .env.example .env            # fill in the credentials, never commit them
haul doctor                     # every source and destination
haul sync app_to_local          # move data
haul build                      # materialize the SQL models
haul status                     # what landed, what is stale
```

Once pipelines carry a `schedule:`, one command runs a whole cadence:

```sh
haul schedule list              # what runs when, and which models follow
haul sync --schedule hourly     # those pipelines, then their models
```

`haul connector list` shows the connectors that need no file.

## From source

```sh
scripts/fetch-libduckdb.sh      # once per machine
cargo build --release
export PATH="$PWD/target/release:$PATH"
```

Docs are in `docs/`. Working on haul: `AGENTS.md` and `CONTRIBUTING.md`
(`scripts/check.sh` runs what CI runs). Changes: `CHANGELOG.md`. Security:
`SECURITY.md`.
