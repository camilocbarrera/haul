<p align="center">
  <img src=".github/assets/banner.jpg" alt="haul: data movement your agents can run" width="100%">
</p>

haul moves data from databases, APIs and files into your warehouse, and builds
SQL models on top. It is one Rust binary, made for agents to run as much as
people: it learns a source's schema by itself, answers in JSON, and every error
says how to fix it.

[Try it](#try-it-in-a-minute) · [Install](#install) · [Docs](docs/) · [Changelog](CHANGELOG.md)

## See what feeds what

[![The lineage page: sources on the left, the tables they land, the models built on them, with one source failing](.github/assets/lineage.jpg)](docs/lineage.md)

`haul lineage --out lineage.html` writes this page: every source, table and
model, what is failing or stale, and everything it reaches. It is one file that
loads nothing from the network. `--out lineage.md` writes the same graph as a
flowchart GitHub draws in a pull request, and with no `--out` an agent gets it
as JSON.

## Try it in a minute

No credentials needed. The example syncs an open API and two CSV files, then
builds models that join them.

```sh
curl -fsSL https://raw.githubusercontent.com/camilocbarrera/haul/main/scripts/install.sh | bash
git clone https://github.com/camilocbarrera/haul && cd haul/examples

haul sync --all --limit 60              # two CSV files and a slice of PokéAPI
haul build                              # materialize the SQL models
haul status                             # what landed, what is stale
haul lineage --out lineage.html         # the whole picture, as a page to open
```

Drop `--limit` for the whole catalog: 1,351 Pokémon in about two and a half
minutes, models rebuilt as part of the run.

## What it does

**Moves data**
- **Postgres**, any schema: parallel initial loads, then only what changed.
- **Deleted rows** are noticed between full loads, with nothing to set up in the
  database ([docs](docs/sync-modes.md#rows-deleted-at-the-source)).
- **REST APIs from YAML manifests**, tested offline. Clerk, Autumn and PokéAPI
  ship inside the binary: `connector: clerk`, no file to copy
  ([docs](docs/manifest.md)).
- **CSV files**, a folder at a time, with types read from the values
  ([docs](docs/files.md)).
- Into **DuckDB and MotherDuck**, with merge, replace, append and soft deletes.
  Rows and cursor commit in one transaction, and tables evolve as sources
  change ([docs](docs/destinations.md)).

**Builds models**
- **SQL files** with `source()` and `ref()`, rebuilt after the syncs they read
  and selected the way dbt selects them ([docs](docs/models.md)).
- **`haul diff`** says what a change does to the rows before it ships
  ([docs](docs/diff.md)).
- **Incremental models** in dbt's syntax, with the same results: a build adds
  what is new instead of starting over
  ([docs](docs/models.md#incremental-models)).

**Tests data**
- **Keys, documented values and references** are checked with nothing to write,
  and your own tests use dbt's format, so the same files run in both
  ([docs](docs/tests.md)).

**Keeps personal data out**
- **Column selection** in haul.yaml: what lands, what lands hashed, and
  `pii: strict` to stop anything nobody decided on ([docs](docs/columns.md)).

**Tells you what is going on**
- **Status and history**: what is fresh, stale or failing now, and what every
  past run did, from a plain table in your warehouse ([docs](docs/context.md)).
- **Alerts** to Slack, Discord or any webhook when something breaks, and when it
  works again ([docs](docs/alerts.md)).
- **Context for agents**: `search`, `describe` and `check` say what a table
  means and whether a query reads it well, as commands or
  [MCP tools](docs/mcp.md).
- **Schedules** written on the pipeline, for any host's timer to run
  ([docs](docs/schedules.md)).

**Lets you leave**
- Your data, history and sync positions are plain tables in your own warehouse,
  readable without haul.
- Coming from Fivetran, haul carries on in the tables it filled, under the same
  names ([docs](docs/moving-from-fivetran.md)).

## Install

```sh
curl -fsSL https://raw.githubusercontent.com/camilocbarrera/haul/main/scripts/install.sh | bash
```

The latest release, for macOS arm64 or Linux x64. It checks the download
against its sha256, unpacks the binary and its DuckDB library into `~/.haul`
and links `~/.local/bin/haul`. Pinning a version and everything else:
[docs/install.md](docs/install.md).

## Start a project

```sh
haul init --connector clerk     # haul.yaml, .env.example, .gitignore
cp .env.example .env            # fill in the credentials, never commit them
haul doctor                     # every source and destination
haul sync app_to_local          # move data
haul build                      # materialize the SQL models
haul test                       # check what landed
```

`haul connector list` shows the connectors that need no file. Once pipelines
carry a `schedule:`, `haul sync --schedule hourly` runs a whole cadence, then
its models. Every command answers in JSON when its output is not a terminal,
with exit codes that never change meaning
([docs/cli-contract.md](docs/cli-contract.md)).

## From source

```sh
scripts/fetch-libduckdb.sh      # once per machine
cargo build --release
export PATH="$PWD/target/release:$PATH"
```

Working on haul: `AGENTS.md` and `CONTRIBUTING.md` (`scripts/check.sh` runs what
CI runs). Security: `SECURITY.md`. License: Apache 2.0.
