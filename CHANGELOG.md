# Changelog

What changed in each haul release, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); haul is pre-1.0, so
any release may change behavior, and `docs/cli-contract.md` says which parts
never break.

## [Unreleased]

## [0.0.11] - 2026-12-28

A warehouse 0.0.10 wrote is used as it is, and 0.0.10 can read it again afterwards.

### Before you upgrade

What a project that worked on 0.0.10 may notice:

- **The first sync of an incremental Postgres stream marks every row deleted at the
  source since its first load.** Until now they stayed, and counted, unless the
  stream had `full_refresh_every`. `haul plan` shows it under `deletes`;
  `detect_deletes: never` keeps the old behavior.
- **A first load from Postgres over rows that are already there marks the ones the
  source no longer has as deleted**, after `haul state reset` too. They stayed
  before, and counted. `detect_deletes: never` on the stream keeps the old behavior.
- **A changed `schema_prefix` or `naming` starts over in the new tables.** The saved
  cursor was used next to them, so they got only the rows that changed since, and
  nothing said so. If you changed either on a running pipeline, the next sync lands
  the missing rows of incremental Postgres streams. For an API, run
  `haul state reset <pipeline> --confirm` once and sync.
- **Incremental Postgres streams ask the source for its primary keys**, on every run
  up to 100,000 rows and once a day above. It reads one index or the table once.
  `detect_deletes: 24h` on a stream asks less often.

### Added

- **`haul diff`.** What a change to a model does to its data before it ships:
  rows added, removed and changed, and the columns they changed in, for the model
  and everything downstream. `haul diff <before> <after>` compares two tables,
  such as what another tool landed and what haul did. It writes nothing. See
  `docs/diff.md`.
- **Moving from Fivetran.** haul carries on in the tables it filled. `haul plan`
  says what the first run does to a table that is already there, and a table haul
  would damage is refused with a fix. See `docs/moving-from-fivetran.md`.
- **Rows deleted in Postgres are found between full reads.** An incremental stream
  also compares the primary keys of both sides: on every run up to 100,000 rows,
  once a day above that. It lands rows the cursor passed by as well, such as those
  of a transaction that took long to commit. `detect_deletes` on a stream takes
  `always`, `never` or a duration. See `docs/sync-modes.md`.
- **A check for deleted rows that fails is told.** An alert says so once, and once
  more when a check works again. `haul status` shows it under `deletes_failing`, and
  `haul history --kind deletes` lists the ones that failed.
- **Older rows without a column are said to be.** When an incremental Postgres stream
  starts to land a column, only new and changed rows get it, and nothing said so.
  `haul plan` says it under `part_filled`, with the way to fill the others, and the
  run that adds the column warns once. See `docs/columns.md`.

### Changed

- A `full_refresh_every` that is due within a twentieth of its length runs now. A
  daily run that started a few seconds early waited another day.
- A column that a Postgres table no longer has keeps its value when haul rewrites
  the row. It was emptied. One you `exclude` still is.

## [0.0.10] - 2026-12-28

A warehouse 0.0.9 wrote is used as it is, and 0.0.9 can read it again afterwards.

### Before you upgrade

What a project that worked on 0.0.9 may notice:

- **Models in subfolders are built now.** They were skipped without a word. Look
  at `haul models list` before the first sync.
- **`.yml` files in the models directory are read now.** 0.0.9 ignored them. Their
  descriptions, `config:` and data tests count, and a setting haul does not have
  is an error.
- **`_haul_synced` moves when a row is soft-deleted.** A query for recently
  written rows returns deleted ones too: filter on `_haul_deleted`.
- **`haul sync` answers `ok: false` when a model after it failed.** The exit code
  was already 1.
- **A typo is an error**: a `--stream` the pipeline does not have, or a section of
  haul.yaml one letter away from a real one.
- Four streams are read at once. `read: { streams: 1 }` goes back to one.

### Added

- **Incremental models**, in dbt's syntax and with its results:
  `{{ config(materialized='incremental', unique_key='id') }}`,
  `{% if is_incremental() %}` and `{{ this }}`, with `delete+insert`, `merge` and
  `append`, and `on_schema_change`. `haul build --full-refresh` starts over. See
  `docs/models.md`.
- Models read their settings from a `config()` call, or from `config:` in a
  `.yml` file. One haul does not have is an error.
- `haul test` checks the `unique_key` of an incremental model.
- `haul build` prints a model's warnings. They were only in the JSON.
- **Alerts.** `alerts: { url: ${secret:HAUL_ALERTS_URL} }` posts to Slack,
  Discord or any webhook when a sync, a model or a data test breaks, and once
  more when it works again. `haul alerts test` sends one now. See
  `docs/alerts.md`.
- **Streams sync side by side**, four at a time, without more connections to the
  source than before. `read: { streams: 1 }` goes back to one after another. See
  `docs/sync-modes.md`.
- **A dropped Postgres connection no longer fails the sync.** The stream is read
  again from the start, up to three times, and nothing lands twice. The report
  counts them in `retries`.
- A Postgres server that stops answering is noticed in about a minute. It could
  hold a sync, and the warehouse file, for hours.
- "Cannot connect to postgres" says why.
- **`haul test`.** Data tests from three places: what haul knows about a synced
  table (its key, documented values and references), `data_tests:` in `.yml`
  files beside the models, and SQL under `tests/`, `{% test %}` blocks included.
  The formats are dbt's, so the same files run in both. Results are kept in
  `_haul.runs`. See `docs/tests.md`.
- `haul history --kind sync|model|test`. Tests that passed are listed only with
  `--kind test`.
- `haul describe` says when a table is `append_only`, so its key can repeat.
- Models can sit in subfolders, and take descriptions from the same `.yml`
  files. Files in subfolders were skipped without a word before, so a project
  that has some will now build them.
- **Run history.** Every sync and build appends what it did to `_haul.runs`, a
  plain table: status, rows, time and error for each table and model.
  `haul history` reads it back, `--failed` shows only what went wrong. See
  `docs/context.md`.
- `haul status` says when a pipeline's last run did not start, such as a source
  that refused the password. It read as `ok` before, because no stream had
  recorded a failure.

### Fixed

- **A Postgres table dropped while haul looked at the database stopped the command**
  with a panic, whether or not a stream read it. One that was made again at that
  moment could seem to have no primary key.
- **A full read of a busy Postgres table could mark rows that were still there as
  deleted.** A large table is read over several connections, and each saw it at a
  slightly different moment, so a row updated in between could be missed, or read
  twice. They now share one snapshot. An incremental stream could miss a row for
  good on its first load.
- A soft delete updates `_haul_synced`, as any other write does. A query for the
  rows written since a moment missed the deleted ones.
- `haul sync <pipeline> --stream <name>` with a name the pipeline does not have
  synced nothing and answered `ok: true`. It exits 3 and names the closest one.
- A section of haul.yaml one typo away from a real one, such as `model:`, was
  read past. It is an error that names the real one. A key of your own can start
  with `x-`.
- A sync that stopped after the plan, for want of its `hash_salt`, and a build
  whose files could not be read are in the run history.
- Ctrl-C after a command had answered could print a second JSON document.
- A reader that crashed looked like the end of the rows, so a run could commit
  part of a table and mark the rest deleted. It fails the stream now.
- `haul sync <pipeline>` printed `ok` twice in its JSON, and the one parsers
  keep left out the models: a sync that landed while a model after it failed
  read as `ok: true`. There is one `ok` now, and it covers both. The exit code
  was already 1.

## [0.0.9] - 2026-12-17

### Added

- **Column selection in haul.yaml.** A stream says which columns land with
  `exclude: [...]` or `select: [...]`, and which land as a salted SHA-256
  with `hash: [...]` and the pipeline's `hash_salt: ${secret:NAME}`. A
  Postgres source is never asked for an excluded column; for an API or a file
  it is dropped from every batch before staging. `haul plan` lists what each
  table leaves out, hashes and lands as personal data. See `docs/columns.md`.
- **`pii: strict` on a pipeline.** The plan fails when a column its docs mark
  as personal data is not under `exclude`, `hash` or `allow_pii`.
- **A docs file for database and CSV sources.** `docs: path` on the source
  names a file of table and column descriptions, in the shape of a
  connector's `<name>.docs.yaml`, so haul.yaml holds what a pipeline does and
  not pages of descriptions. haul.yaml still wins over it. See
  `docs/metadata.md`.

- A Postgres role granted only the columns a stream lands can sync it
  (`GRANT SELECT (a, b) ON t TO reader`), since an excluded column is never
  in the `SELECT`.

### Changed

- A failed Postgres read says what the database said (`reading public.users
  failed: permission denied for table users`) where it said `db error`, and
  a refused read's fix names the grant.
- A stream entry no longer needs `mode:`; without it the stream is `auto`.
- A stream setting haul does not know is a config error that suggests the
  closest one. It was ignored before, so a misspelled key did nothing; a
  haul.yaml that carried one now fails to load until it is fixed.

## [0.0.8] - 2026-12-16

### Added

- **`haul lineage`.** The sources, tables and models of a warehouse as one
  graph, each with its state: `failing` for a stream whose last run did not
  land (and its source), `stale` for a model built before the last sync
  upstream. It prints JSON for an agent, and `--out` writes it for a person by
  the file's extension: `.md` is a Mermaid flowchart with what needs attention,
  which a pull request draws (`gh pr comment --body-file lineage.md`); `.html`
  is a page to open, one file with no network in it, with search and each
  table's columns; `.mmd` and `.json` are the flowchart and the graph alone. A
  table name narrows it to that table, what feeds it and what reads it. It
  reads the warehouse read-only, like `status`. See `docs/lineage.md`.

### Fixed

- `serde_json` is 1.0.157, past three advisories on 1.0.154 (a nesting depth
  that untrusted input could exceed among them), and `serde` is off a yanked
  release.

## [0.0.7] - 2026-12-02

### Added

- **`tls: unverified` on a Postgres source.** haul checks the server's
  certificate against the public authorities whatever `sslmode` says, so a
  database behind a proxy that signs its own certificate (Railway's TCP proxy)
  could not be read at all: the handshake failed. With `tls: unverified` the
  connection is still encrypted and the certificate is accepted as presented,
  which is what `sslmode=require` means to libpq. The default stays `verified`,
  and a failed handshake over a certificate now says so and names the setting.

### Changed

- Nothing runs on GitHub for a push or a pull request. `scripts/check.sh` is
  the gate, run on the machine doing the work; the `ci` and `haul linux`
  workflows run the same checks when started by hand, and `release` still
  builds on a tag.

## [0.0.6] - 2026-12-02

### Added

- **CSV files as a source.** `type: csv` with a `path` naming a file, a
  directory of them, or a glob: each file is a table, the header names the
  columns and the values decide their types. Inference reads the whole file by
  default, which also counts its rows exactly; `infer_rows:` caps it. Only ISO
  dates and timestamps are recognized, and numbers that would lose meaning as
  numbers (`02134`) stay text. A file states no key, so `auto` re-reads and
  replaces it; a `primary_key` and a `cursor` make it incremental, filtering
  rows as it streams. `docs/files.md`.
- **PokéAPI ships inside the binary**: `connector: pokeapi` needs no
  credentials, so haul can be run end to end without an account anywhere.
- **An example that runs with no credentials.** `examples/` syncs PokéAPI and
  two CSV files into a local DuckDB file and builds two models over both, one
  of them joining a file to the API. `README.md` opens with it.

### Changed

- `haul init` names a `csv` source, commented out, in the config it writes.
- **Installing needs only `curl` and `tar`.** `scripts/install.sh` downloads a
  release over plain HTTPS and can be piped straight from the repository, so a
  machine or an image needs no GitHub CLI and no token. A fork that keeps its
  releases private still installs through `gh`. `docs/install.md`.

### Documentation

- `docs/files.md`: what a `csv` source reads, how types are inferred and what
  is deliberately not read.
- The docs and fixtures no longer carry the first pilot's name, and `AGENTS.md`
  no longer links documents that are not public. `docs/models.md` describes the
  models in `examples/` instead.

### Security

- rustls 0.23.46, rustls-webpki 0.103.16, webpki-roots 1.0.11, tokio 1.54 and
  ctutils 0.4.6, for RUSTSEC-2026-0346 to -0349, -0381, -0382, -0385 and
  -0386. The `zip` advisories (-0367 to -0369) are ignored with a reason in
  `deny.toml`: DuckDB's build script only extracts an archive when
  `DUCKDB_DOWNLOAD_LIB` is set, and haul never sets it.
- url 2.5.9 for RUSTSEC-2026-0592, and pin-project-lite moves off a yanked
  release. Four more `zip` advisories (-0429, -0545, -0547, -0548) are ignored
  for the same reason as the earlier ones, and chrono's unmaintained notice
  (-0543) is ignored with a reason: it is not a vulnerability, and arrow,
  duckdb and tokio-postgres all require it.

### Fixed

- The macOS test and release jobs run on `macos-15`; GitHub no longer offers
  the `macos-14` runner they named, so a macOS release could not be built.

### Internal

- Every connector haul ships replays from its cassette in the CLI tests, not
  only Clerk, and a connector without `auth:` is allowed to name no secret.

## [0.0.5] - 2026-09-20

### Added

- `haul status`: every pipeline that lands in the warehouse with its last sync
  and the streams whose last run failed, every model with its last build, and
  which models a sync has left stale. It runs nothing and opens the warehouse
  read-only.
- A failed run records why: `last_attempt_at` and `last_error` on each stream's
  state, written outside the data transaction through the new
  `StateBackend::save_stream`, leaving the cursor and the last successful run
  alone. `haul status` and `haul state get` report it, and freshness is now
  read from the last run that landed data rather than from when the state row
  was last written.
- `_haul.tables.built_at` records when each model was last built, stamped on
  every build. `haul describe` reports it, and staleness is derived from it
  against the newest sync upstream.
- Model selectors in dbt's syntax on `haul build` and `haul models list`:
  `--select` (`-s`) and `--exclude`, both repeatable, taking a model name,
  `+name` for what it reads, `name+` for what reads it, and
  `source:<name>[.<table>]` for the models built from a source. A selector that
  matches no model exits 3 with the names it could have meant.
- `haul models compile` prints the SQL a model runs, with every `ref()` and
  `source()` resolved, without opening the warehouse.
- Schedules: `schedule:` on a pipeline, `haul schedule list`, and
  `haul sync --schedule <name>` / `--all`, which run a cadence's pipelines and
  then rebuild the models they made stale, once.
- `haul completions <shell>` prints completion scripts for bash, zsh, fish,
  elvish and PowerShell. Releases carry them and a man page per command under
  `share/`, plus the license and a `SHA256SUMS` for every tarball.
- `-v`/`-vv`/`-vvv` and `-q` set how much haul logs to stderr.
- `haul --version` names the commit and target it was built from.
- Ctrl-C and SIGTERM print an `interrupted` error (JSON when stdout is not a
  terminal), then end the process by the signal: exit 130 or 143.
- `--help` on `init`, `run`, `context search` and `connector test` ends with
  examples.
- Staging tables a killed run leaves in `haul_stage` are cleaned up: a local
  DuckDB file drops them when haul next opens it, and a MotherDuck database
  drops those from runs that started more than a day ago, since another
  machine may be merging from a recent one. Run ids now start with the run's
  start time (`20260919021530_1a2b3c4d`), which is how a table's age is known.

### Changed

- **Breaking:** one verb per action, so no command name has to be inferred.
  `haul sync` moves data (was `haul run`) and `haul build` materializes models
  (was `haul models run`); the context commands became verbs of their own,
  `haul search`, `haul describe` and `haul check` (were `haul context ...`),
  and the MCP tools carry those same names (were `search_tables`,
  `describe_table`, `check_sql`). The old names exit 3 naming the command that
  replaced them, rebuilt from what was typed, so a script or an agent's
  instructions are one edit away.

- Usage errors (an unknown flag, a missing argument) exit 3 with the JSON error
  shape and the usage line as the fix. They used to exit 2, which the contract
  reserves for authentication.
- A crash (a bug) prints an `internal` error document and exits 1, rather than
  Rust's bare panic and exit 101.
- Durations longer than 100 years are rejected with a fix instead of
  overflowing.
- `haul mcp` reports a failure to start on stderr, keeping stdout for protocol
  messages only.
- A file haul cannot read or write is named in the error, which is a `config`
  error (exit 3) rather than an `internal` one without a path.
- A variable a Postgres URL or MotherDuck token needs and nobody set is an
  `auth` error (exit 2), as the contract says for a missing secret and as REST
  connectors already did. It used to exit 3.
- `connector validate` warns about `rate_limit.respect` on a stream, which
  is ignored: those headers apply to the whole connector.
- YAML is parsed by serde-saphyr instead of the archived serde_yaml, through
  one module (`haul_core::yaml`). Every haul.yaml, manifest, docs file and
  the Clerk, GitHub and Stripe OpenAPI specs parse to the same values as
  before. Only `true` and `false` are booleans (YAML 1.2), a duplicate key is
  an error, and errors are one line with line and column. One difference: an
  unquoted number with a leading zero (`017`) in an OpenAPI spec now reads as
  a number, where it used to stay a string. The minimum Rust is 1.89.

### Fixed

- `haul plan` shows a periodic full refresh that is due as the run will do it:
  a whole-table read split into partitions, from no cursor. It used to show an
  incremental read from the saved cursor.

### Documentation

- Every public item in the library crates has a doc comment, and CI keeps it
  so. Manifest types carry theirs into `haul connector schema`, so the JSON
  Schema agents write manifests from now states defaults and valid values.
- `docs/manifest.md`, `docs/sync-modes.md` and
  `docs/system-columns-and-naming.md` corrected where they disagreed with the
  code: `params` in POST query strings, where templates work in headers, when
  paginators stop, which rate-limit and retry settings are connector-wide,
  `lookback` on non-timestamp cursors, the write mode of a first run with
  `full_refresh_every`, source-hinted write modes in auto selection, `source`
  naming keeping case, and `_haul_index` being reserved rather than written.

### Security

- A REST connector that sends its API key as a query parameter no longer
  leaks it in error messages when a request fails. URLs in messages lose their
  query string and userinfo.
- Postgres connections print without their password in every form Postgres
  accepts, including `?password=` and `key=value` connection strings;
  `haul doctor` used to print those two in full.
- The DuckDB library that ships in releases is checked against a pinned
  sha256 when it is downloaded.
- YAML is parsed under a budget (nodes, depth, aliases), so a YAML bomb in a
  config or manifest fails fast instead of exhausting memory; the parser has
  no unsafe code.
- `MOTHERDUCK_HOST` is pinned once, before haul starts any thread, instead of
  being rewritten while other threads could read the environment.

### Internal

- Rust 2024 edition, resolver 3, a pinned toolchain (`rust-toolchain.toml`),
  and a checked minimum Rust version of 1.88. It was declared as 1.85, which
  no longer built.
- A workspace lint policy: no `unsafe` without review, no `unwrap`,
  `expect` or panicking index outside tests, no lossy numeric casts,
  `#[expect]` with a reason instead of `#[allow]`.
- CI on every pull request: formatting, clippy, tests on Linux and macOS with
  the Postgres integration tests against a real database, docs, MSRV,
  `cargo deny`, typos, and zizmor for the workflows. Actions are pinned to
  commits, with read-only tokens by default.
- The CLI contract is tested end to end against the built binary.
- `haul-source-rest` exposes only what other crates use (`builtin`,
  `manifest`, `metrics`, `openapi` and the source itself); the HTTP client,
  paginators, templates and extraction are private to it.
- `row_hash`, which gives keyless rows their `_haul_id`, has a golden-value
  test, so a change that would duplicate those rows on the next merge fails.
- Dependabot for Cargo and Actions; `deny.toml` for licenses, advisories and
  sources. The crates are marked `publish = false`, and every dependency is
  declared once in `[workspace.dependencies]`.

## [0.0.4] - 2026-09-17

### Added

- Clerk and Autumn ship inside the binary: `connector: clerk` needs no file,
  `haul connector list` shows them, `haul init --connector <name>` adds one,
  and `haul connector eject` writes one out to change it.

### Fixed

- `haul init` writes a starter config whose every reference exists, so
  `haul doctor` on a clean install fails only on the credentials still to
  supply.

## [0.0.3] - 2026-09-17

### Fixed

- `haul context` no longer reports haul's own `_haul` tables as unknown.

### Removed

- The first pilot's models and scheduled runner moved to that project's own
  repository; haul keeps the engine, the connectors and one example.

## [0.0.2] - 2026-09-17

### Fixed

- A `MOTHERDUCK_HOST` that haul did not ask for is ignored, so an attach no
  longer spins forever against the Postgres endpoint. `HAUL_MOTHERDUCK_HOST`
  points haul elsewhere on purpose.

## [0.0.1] - 2026-09-17

### Added

- Postgres source: catalog discovery, parallel initial loads, cursor
  incremental reads.
- Declarative REST connectors from YAML manifests, tested offline with
  record/replay cassettes; descriptions imported from OpenAPI.
- DuckDB and MotherDuck destinations with schema evolution; merge, replace and
  append with soft deletes, each stream committed in one transaction with its
  state.
- SQL models with `source()` and `ref()`.
- Metadata from Postgres comments, OpenAPI, haul.yaml and models, as warehouse
  comments and `_haul` catalog tables.
- `haul context search`, `describe` and `check`, and the same answers as MCP
  tools over stdio (`haul mcp`).
- Release tarballs for macOS arm64 and Linux x64, each with its DuckDB library.

[Unreleased]: https://github.com/camilocbarrera/haul/compare/v0.0.11...HEAD
[0.0.11]: https://github.com/camilocbarrera/haul/compare/v0.0.10...v0.0.11
[0.0.10]: https://github.com/camilocbarrera/haul/compare/v0.0.9...v0.0.10
[0.0.9]: https://github.com/camilocbarrera/haul/compare/v0.0.8...v0.0.9
[0.0.8]: https://github.com/camilocbarrera/haul/compare/v0.0.7...v0.0.8
[0.0.7]: https://github.com/camilocbarrera/haul/compare/v0.0.6...v0.0.7
[0.0.6]: https://github.com/camilocbarrera/haul/compare/v0.0.5...v0.0.6
[0.0.5]: https://github.com/camilocbarrera/haul/compare/v0.0.4...v0.0.5
[0.0.4]: https://github.com/camilocbarrera/haul/compare/v0.0.3...v0.0.4
[0.0.3]: https://github.com/camilocbarrera/haul/compare/v0.0.2...v0.0.3
[0.0.2]: https://github.com/camilocbarrera/haul/compare/v0.0.1...v0.0.2
[0.0.1]: https://github.com/camilocbarrera/haul/releases/tag/v0.0.1
