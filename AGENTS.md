# haul

Fast, agent-operated data movement. A single Rust binary that discovers a source's schema at runtime, moves it into a destination in Arrow batches, and lands warehouse-ready tables. Working name; nothing is published.

## What matters here

- **Everything is schema-driven at runtime.** No table, column or type is hardcoded for any customer. Discovery queries the source catalog, the type mapper turns source types into canonical types, the naming policy turns source names into destination names, and sync modes are chosen from discovered cursor candidates. If you find yourself writing a table name into code, stop and add a primitive instead.
- **Primitives over one-offs.** New behavior lands as a reusable type in `haul-core` or as a trait implementation in a source or destination crate. Tests live next to the primitive.
- **System columns are a preset, not a constant.** `SystemColumns::preset(Preset::Haul)` gives `_haul_synced`, `_haul_deleted`, `_haul_id`, `_haul_index`. `Preset::Fivetran` swaps the prefix so models from a Fivetran migration run unchanged. Never write a prefixed column name inline.
- **Connectors haul ships are compiled in.** `haul_source_rest::builtin` embeds the manifests in `connectors/`, so a project writes `connector: clerk` and needs no file; `haul connector eject` writes one out for a project that must change it. A new built-in is one entry in that list, and the test compiles every one.
- **haul reads dbt's file formats and a small, fixed set of its template calls. It does not try to be dbt.** Models have `source()`, `ref()`, `config()`, and `is_incremental()` with `this`; data tests have dbt's `data_tests:` YAML, SELECT queries under `tests/` and `{% test %}` blocks with `config()`. The formats are dbt's so a project can move either way, and a test's result, or the table an incremental model builds, must match dbt's on the same file. No macros, no packages, no general Jinja: a project that needs those runs dbt on top of what haul lands. Anything in a dbt file that would change a result and haul does not support is an error, never ignored.
- **Context is read back, never guessed.** `haul status`, `haul history`, `haul search`, `haul describe` and `haul check` read the `_haul` catalog through `WarehouseReader`, which writes nothing; ranking, staleness and query review are pure functions in `haul_core::context`. New checks are rules there with a stable `rule` name, and `haul mcp` serves search, describe and check as MCP tools over stdio, under the same names, with no second implementation.
- **What lands is decided in haul.yaml, once, for every source.** `ColumnSelection` (`select`, `exclude`, `hash`) is applied at plan time, so a database is never asked for a column that does not land, and again on every batch in the engine, so a source that reads whole records cannot land one either. A source never implements selection itself. A stream setting haul does not know is an error, never ignored: a misspelled `exclude` would land the column.
- **A row is marked as deleted only when the source said everything it has**, as of one moment: a full read, or a whole list of keys (`Source::read_with_keys`). A list that failed or was cut short marks nothing, warns, leaves the check due, and is recorded as a failure of its own (`kind` `deletes`), so it is told. A table another pipeline or stream writes too is not compared.
- **Metadata travels with the data.** Descriptions and semantics (`ColumnMeta`: pii, unit, format, values, references) come from the source, connector docs and haul.yaml, and land as warehouse comments and `_haul` catalog rows. Semantics are a closed set; add a variant rather than free text.
- **Leaving haul is as easy as trying it.** Data lands as plain tables in the user's own warehouse, readable without haul, and what haul records about it (state, run history, catalog) is plain tables under `_haul`. Nothing a project depends on may be readable only by haul: a feature that writes something uses a standard format or a plain table, and its docs say how to take it elsewhere.
- **Errors carry a fix, and name what they are about.** `HaulError { code, message, fix, next_actions }`. A file operation in the CLI goes through `commands::file_error`, so the message names the path. Exit codes live in `haul_core::error::exit`: 0 ok, 1 error, 2 auth, 3 validation (usage errors included), 4 confirmation required, 130 interrupted. JSON on stdout whenever it is not a TTY or `--json` is passed; a panic or a Ctrl-C still ends with one JSON document. `docs/cli-contract.md` is the contract and `crates/haul-cli/tests/cli.rs` holds it to it.
- **An alert is news, and never changes a run.** What a command did is compared with the last record of the same thing in `_haul.runs` (`haul_core::alert::News`, pure functions), so a failure is told once and its end once. A command that can fail unattended passes its records to `commands::alerts::Watch` and calls `tell` after its report is out; a mistake in what was typed is not passed. A webhook address is a secret: only its host may reach a message.
- **Secrets never enter code, config files or output.** Config and manifests reference them as `${env:NAME}` or `${secret:NAME}`; values come from the shell, then `.env` next to `haul.yaml` (gitignored, `.env.example` lists the names). `haul_core::env::lookup` is the only way to read them. Never print a value, never ask for one in chat. A URL goes into a message through `display_url` (no query string, no userinfo), a Postgres connection through `connect::describe`.
- **Nothing writes the process environment after `main` starts the runtime.** `set_var` races every thread that reads the environment, C code included. The one write haul needs (`pin_motherduck_host`) runs in `main` before the runtime exists; tests check pure functions or install a `.env` instead.

## Layout

```
crates/
  haul-core/             primitives: canonical types and widening, schema, metadata (descriptions, semantics), context (search, query review), diff (what differs between two sets of rows), lineage (the graph, its focus, Mermaid and Markdown), naming, column mapping, system columns,
                         sync modes and run decisions, column selection and hashing, state, config, JSON inference, durations, TLS, source and destination traits
  haul-source-postgres/  Postgres source: catalog discovery, type mapping, block-range partitioned reads, cursor incremental (CDC later)
  haul-source-rest/      declarative REST connectors: manifest schema and compiler, paginators, templates, record shaping,
                         extractor, discovery, HTTP client with retries and rate limits, record/replay cassettes
                         (public: RestSource, builtin, manifest, metrics, openapi; the rest is crate-private)
  haul-source-csv/       CSV files as a source: a path of files, column types inferred from the values, cursor filtering
  haul-dest-duckdb/      DuckDB and MotherDuck destination: staging (same file or local memory), schema evolution,
                         merge / replace / append per stream in one transaction, state in _haul.state;
                         WarehouseReader, the read-only side status, search, describe, check and diff use
  haul-engine/           plan and run a pipeline: match streams and child tables, decide each run, move batches, advance state
  haul-cli/              the `haul` binary: pipeline, model, connector and context commands, the MCP server over stdio,
                         completions and man pages, signal handling; tests/cli.rs runs the binary against the contract
web/lineage/             the page `haul lineage --out lineage.html` writes: React, built into crates/haul-cli/assets/lineage.html, which is committed
connectors/              REST manifests (clerk.yaml, autumn.yaml, pokeapi.yaml), their docs (clerk.docs.yaml, from OpenAPI) and tests/cassettes, tests/snapshots
docs/                    manifest reference, files, sync modes, data tests, diff, alerts, moving from Fivetran, columns (selection, hashing, personal data), destinations, metadata, context, lineage, mcp, schedules, install, system columns and naming, CLI contract, manifest requirements
examples/                a project that runs with no credentials: PokéAPI and CSV files, with models over both
.github/assets/          the banner, social preview and screenshots; src/banner.html draws the first two and src/render.sh writes them
scripts/                 check.sh (the gate, run locally before every push), fetch-libduckdb.sh (checksum-pinned), install.sh (from a release), seed-test-db.sql
.github/workflows/       ci (the full gate on both platforms) and haul linux (a Linux build of one commit), both started by hand only; release (tarballs per platform, on a tag)
deny.toml, _typos.toml   dependency policy (advisories, licenses, sources) and the spell check, both run in CI
```

## Working on it

```
scripts/fetch-libduckdb.sh       # once per machine: prebuilt DuckDB into vendor/libduckdb (gitignored)
cargo build                      # links the prebuilt library; see .cargo/config.toml
cargo test --workspace           # unit tests need no network
scripts/check.sh                 # every CI job: fmt, clippy, tests, docs, msrv, deny, typos, zizmor
HAUL_TEST_PG_URL=... scripts/check.sh   # with the Postgres integration tests, as CI runs them
haul discover platform --json    # against a configured source
haul plan platform_to_local
haul sync platform_to_local --json
haul build                  # rebuild SQL models in the warehouse
haul test                   # data tests: the project's own and the ones haul derives
haul connector validate connectors/clerk.yaml
haul connector test connectors/clerk.yaml --http replay   # offline, no secrets
cd examples && haul sync files_to_local && haul build     # the example, no credentials
```

Writing or fixing a REST connector: read `docs/manifest.md`, run `haul
connector schema` for the exact fields, then loop on `validate` and `test
--http replay`. Never put credentials in a manifest or a cassette.

Compiling DuckDB from source (`--features haul-dest-duckdb/bundled`) needs
several GB of RAM and disk; it is for release builds on a machine that has
them, not for the edit-test loop.

Integration tests that need Postgres read `HAUL_TEST_PG_URL`; they skip when it
is unset. `scripts/seed-test-db.sql` creates the tables they expect, in a
database of any name; the `ci` workflow seeds a Postgres service for them when
it is started by hand. The
MotherDuck test reads `MOTHERDUCK_TOKEN` from the environment (never from
`.env`), skips when it is unset, and drops the throwaway database it creates.
The writer tests run every case in both staging layouts; `open_attached` gives
the MotherDuck layout without an account.

## Conventions

- Rust 2024. `rust-toolchain.toml` pins the toolchain for everyone and CI; `rust-version` (1.89) is the oldest compiler that builds haul, and CI checks it. Bump either deliberately.
- `cargo fmt` and `cargo clippy --all-targets -- -D warnings` clean. The lint policy is `[workspace.lints]` in the root `Cargo.toml`: no `unsafe` outside a reviewed `#[expect(unsafe_code)]`, no `unwrap()`, `expect()` or panicking index outside tests (use `get`, slice patterns or an error), no lossy `as` casts, no printing except through `Output`. An exception is `#[expect(lint, reason = "...")]` at the site; `#[allow]` is itself a lint error.
- Async with tokio. Sources are async streams of `SourceBatch` (table name plus `RecordBatch`); one read can fill a root table and its child tables. Destination writers are sync and are called through `block_in_place`. A run reads `read.streams` streams side by side, so a destination takes `begin`, `write` and `commit` from several threads and lets one stream at a time change the warehouse.
- Only the engine tries again (`haul_engine::retry`), and only what a source marks `with_transient(true)`: an error that may clear by itself. A whole stream is read again, never part of one, because part of one would land rows twice under `append`. A reader task runs inside `source::guarded`, so a panic in it is an error and not the end of the rows.
- Arrow fields carry their canonical type in metadata (`types::field`, `types::canonical_of`). Build fields through those, never `Field::new` directly, or JSON columns turn into plain strings.
- Integration tests use a mock HTTP server (wiremock) for REST and `HAUL_TEST_PG_URL` for Postgres; nothing reaches a real API. CLI behavior is tested through the real binary (`assert_cmd`) in `crates/haul-cli/tests/cli.rs`: a new command or flag gets a case there.
- Dependencies are declared once in `[workspace.dependencies]`. A new one must pass `cargo deny check` (permissive licenses, no advisories, crates.io only).
- Commits follow Conventional Commits (`feat(cli): ...`, `fix(rest): ...`); `CHANGELOG.md` gets a line under Unreleased for anything a user would notice.
- YAML goes through `haul_core::yaml` only: it holds the parser (serde-saphyr), YAML 1.2 booleans, the size budget that stops a YAML bomb, and one-line errors. Never call the parser directly.
- One Arrow major across the workspace, pinned in the root `Cargo.toml` to what the DuckDB crate requires.
- Public items get a one-line doc comment saying what they are for, not what they do line by line.
- Every feature is documented in the crate's doc comment, `docs/`, the CLI `--help` and the JSON output schema. `README.md` stays short: one line per capability.

## Where the thinking lives

- `docs/` holds the parts that must be true for the code: presets, naming rules, sync-mode selection, manifest requirements.
- `examples/` is the shortest way to see all of it run: no credentials, an open API and two CSV files, two models over both.
