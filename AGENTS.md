# haul

Fast, agent-operated data movement. A single Rust binary that discovers a source's schema at runtime, moves it into a destination in Arrow batches, and lands warehouse-ready tables. Working name; nothing is published.

## What matters here

- **Everything is schema-driven at runtime.** No table, column or type is hardcoded for any customer. Discovery queries the source catalog, the type mapper turns source types into canonical types, the naming policy turns source names into destination names, and sync modes are chosen from discovered cursor candidates. If you find yourself writing a table name into code, stop and add a primitive instead.
- **Primitives over one-offs.** New behavior lands as a reusable type in `haul-core` or as a trait implementation in a source or destination crate. Tests live next to the primitive.
- **System columns are a preset, not a constant.** `SystemColumns::preset(Preset::Haul)` gives `_haul_synced`, `_haul_deleted`, `_haul_id`, `_haul_index`. `Preset::Fivetran` swaps the prefix so models from a Fivetran migration run unchanged. Never write a prefixed column name inline.
- **Connectors haul ships are compiled in.** `haul_source_rest::builtin` embeds the manifests in `connectors/`, so a project writes `connector: clerk` and needs no file; `haul connector eject` writes one out for a project that must change it. A new built-in is one entry in that list, and the test compiles every one.
- **Models stay small: `source()` and `ref()`, nothing more.** No macros, no Jinja, no test framework. When a project needs those it needs dbt, and haul should hand off to dbt rather than grow into it.
- **Context is read back, never guessed.** `haul context` (search, describe, check) reads the `_haul` catalog through `WarehouseReader`, which writes nothing; ranking and query review are pure functions in `haul_core::context`. New checks are rules there with a stable `rule` name, and `haul mcp` serves the same three answers as MCP tools over stdio with no second implementation.
- **Metadata travels with the data.** Descriptions and semantics (`ColumnMeta`: pii, unit, format, values, references) come from the source, connector docs and haul.yaml, and land as warehouse comments and `_haul` catalog rows. Semantics are a closed set; add a variant rather than free text.
- **Errors carry a fix.** `HaulError { code, message, fix, next_actions }`. Exit codes: 0 ok, 1 error, 2 auth, 3 validation, 4 confirmation required. JSON on stdout whenever it is not a TTY or `--json` is passed.
- **Secrets never enter code, config files or output.** Config and manifests reference them as `${env:NAME}` or `${secret:NAME}`; values come from the shell, then `.env` next to `haul.yaml` (gitignored, `.env.example` lists the names). `haul_core::env::lookup` is the only way to read them. Never print a value, never ask for one in chat.

## Layout

```
crates/
  haul-core/             primitives: canonical types and widening, schema, metadata (descriptions, semantics), context (search, lineage, query review), naming, column mapping, system columns,
                         sync modes and run decisions, state, config, JSON inference, durations, TLS, source and destination traits
  haul-source-postgres/  Postgres source: catalog discovery, type mapping, block-range partitioned reads, cursor incremental (CDC later)
  haul-source-rest/      declarative REST connectors: manifest schema and compiler, paginators, templates, record shaping,
                         extractor, discovery, HTTP client with retries and rate limits, record/replay cassettes
  haul-dest-duckdb/      DuckDB and MotherDuck destination: staging (same file or local memory), schema evolution,
                         merge / replace / append per stream in one transaction, state in _haul.state;
                         WarehouseReader, the read-only side `haul context` uses
  haul-engine/           plan and run a pipeline: match streams and child tables, decide each run, move batches, advance state
  haul-cli/              the `haul` binary: pipeline, model, connector and context commands, and the MCP server over stdio
connectors/              REST manifests (clerk.yaml, autumn.yaml), their docs (clerk.docs.yaml, from OpenAPI) and tests/cassettes, tests/snapshots
docs/                    manifest reference, sync modes, destinations, metadata, context, mcp, schedules, install, system columns and naming, CLI contract, manifest requirements
examples/                haul.yaml and a model to copy
scripts/                 fetch-libduckdb.sh, install.sh (from a release), seed-test-db.sql
.github/workflows/       haul linux (the build the runners use), release (tarballs per platform)
```

## Working on it

```
scripts/fetch-libduckdb.sh       # once per machine: prebuilt DuckDB into vendor/libduckdb (gitignored)
cargo build                      # links the prebuilt library; see .cargo/config.toml
cargo test --workspace           # unit tests need no network
haul discover platform --json    # against a configured source
haul plan platform_to_local
haul run platform_to_local --json
haul models run                  # rebuild SQL models in the warehouse
haul connector validate connectors/clerk.yaml
haul connector test connectors/clerk.yaml --http replay   # offline, no secrets
```

Writing or fixing a REST connector: read `docs/manifest.md`, run `haul
connector schema` for the exact fields, then loop on `validate` and `test
--http replay`. Never put credentials in a manifest or a cassette.

Compiling DuckDB from source (`--features haul-dest-duckdb/bundled`) needs
several GB of RAM and disk; it is for release builds on a machine that has
them, not for the edit-test loop.

Integration tests that need Postgres read `HAUL_TEST_PG_URL`; they skip when it
is unset. `scripts/seed-test-db.sql` creates the tables they expect. The
MotherDuck test reads `MOTHERDUCK_TOKEN` from the environment (never from
`.env`), skips when it is unset, and drops the throwaway database it creates.
The writer tests run every case in both staging layouts; `open_attached` gives
the MotherDuck layout without an account.

## Conventions

- Rust 2021, `cargo fmt`, `cargo clippy -- -D warnings` clean.
- Async with tokio. Sources are async streams of `SourceBatch` (table name plus `RecordBatch`); one read can fill a root table and its child tables. Destination writers are sync and are called through `block_in_place`.
- Arrow fields carry their canonical type in metadata (`types::field`, `types::canonical_of`). Build fields through those, never `Field::new` directly, or JSON columns turn into plain strings.
- Integration tests use a mock HTTP server (wiremock) for REST and `HAUL_TEST_PG_URL` for Postgres; nothing reaches a real API.
- One Arrow major across the workspace, pinned in the root `Cargo.toml` to what the DuckDB crate requires.
- Public items get a one-line doc comment saying what they are for, not what they do line by line.
- Every feature is documented in the crate's doc comment, `docs/`, the CLI `--help` and the JSON output schema. `README.md` stays short: one line per capability.

## Where the thinking lives

- `docs/` holds the parts that must be true for the code: presets, naming rules, sync-mode selection, manifest requirements.
