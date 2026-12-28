# CLI contract

Rules the `haul` binary never breaks. Agents depend on them, so they are frozen
once a command ships.

## Output

- JSON on stdout whenever stdout is not a terminal, or `--json` is passed. Every
  JSON document has one `ok` boolean at the top, and it covers everything the
  command did: a sync that landed while a model after it failed is `false`. Two
  commands print something other than a haul document, by design: `connector
  schema` prints the JSON Schema itself, and `completions` prints a shell
  script.
- Human output is for terminals only and may change. JSON shapes only gain
  fields, and `error.code` only gains values.
- Logs go to stderr: `warn` by default, `-v` for info, `-vv` debug, `-vvv`
  trace (haul's own crates), `-q` for errors only. `HAUL_LOG` (a tracing
  filter such as `haul_engine=debug`) overrides the flags. Colour only on a
  terminal, never with `NO_COLOR` set.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | ok, including `--help` and `--version` |
| 1 | error, or a failed stream or test; also a crash (a bug), reported as `internal` |
| 2 | authentication failed or a secret is missing |
| 3 | validation or config error, including an unknown flag or a missing argument |
| 4 | confirmation required; the JSON carries `confirm_command` |
| 130 | interrupted by Ctrl-C (SIGTERM ends the process as 143) |

`haul_core::error::exit` holds these as constants; commands return them rather
than bare numbers.

An interrupted command prints an `interrupted` error, then ends by the signal
itself, so a parent process sees a signal exit rather than a normal one. A sync
commits each stream in its own transaction: streams that finished stay
committed, and the stream in flight leaves its tables and cursor unchanged. Its
scratch tables in `haul_stage` are dropped the next time haul opens a local
DuckDB file, and in MotherDuck, where another machine may be mid-merge, once
they are a day old.

## Errors

Every error is `{ "ok": false, "error": { "code", "message", "fix", "next_actions" } }`.
Manifest problems also carry a JSON `pointer` into the manifest. Usage errors
(an unknown flag, a missing argument) use the same shape with code
`validation`, and the usage line as the fix.

Messages never carry credentials: URLs in errors lose their query string and
userinfo, and Postgres connections print as `postgres://user@host:port/db`.

## Secrets

Config and manifests reference secrets as `${env:NAME}` or `${secret:NAME}`.
Values come from the shell environment first, then from `.env` next to the
config (or `--env-file`, also `HAUL_ENV_FILE`). Empty values count as unset.
They resolve only when the source that uses them is built, so a pipeline never
needs another source's credentials. `doctor` lists the names a `.env` defines,
never the values; `connector validate` says whether each secret is set and where
it comes from. Connection details print with passwords
replaced. No command accepts a secret as an argument. Cassettes never contain
request headers.

## Commands

```
haul doctor
haul discover <source> [--pattern glob]
haul plan <pipeline>
haul sync <pipeline> [--limit N] [--dry-run] [--stream name ...]
haul sync --schedule <name|cron> [--limit N] [--dry-run]
haul sync --all [--limit N] [--dry-run]
haul schedule list
haul state get <pipeline>
haul state reset <pipeline> [--stream s] --confirm
haul build [--select s ...] [--exclude s ...] [--full-refresh]
haul test [--select s ...] [--exclude s ...]
haul diff [--select s ...] [--exclude s ...] [--key c ...] [--ignore c ...]
haul diff <before> <after> [--key c ...] [--ignore c ...]
haul alerts test
haul models list [--select s ...] [--exclude s ...]
haul models compile [--select s ...] [--exclude s ...]
haul status [--destination d | --warehouse md:<db>|file]
haul history [--pipeline p] [--failed] [--kind sync|model|test] [--limit N] [--destination d | --warehouse md:<db>|file]
haul search <words ...> [--limit N] [--destination d | --warehouse md:<db>|file]
haul describe <table> [--destination d | --warehouse md:<db>|file]
haul lineage [<table>] [--out <file.html|.md|.mmd|.json>] [--destination d | --warehouse md:<db>|file]
haul check <file.sql|-> [--destination d | --warehouse md:<db>|file]
haul mcp [--destination d | --warehouse md:<db>|file]
haul init [--connector <name> ...] [--force]
haul connector list
haul connector eject <name> [--into <dir>]
haul connector validate <manifest>
haul connector schema
haul connector docs <manifest> --openapi <file|url> [--overwrite]
haul connector test <manifest> [--http live|record|replay] [--cassette path] [--limit N] [--stream name ...] [--update-snapshot]
haul completions <bash|zsh|fish|elvish|powershell>
```

Global flags: `--config <path>` (also `HAUL_CONFIG`), `--env-file <path>` (also
`HAUL_ENV_FILE`), `--json`, `-v`/`--verbose` (repeatable), `-q`/`--quiet`.
`haul --version` prints the release, the commit and the target, for example
`haul 0.0.10 (c517b0a26a74 aarch64-apple-darwin)`.

Each action has one verb: `sync` moves data, `build` materializes SQL models.
`haul run`, `haul models run` and `haul context <verb>` were the earlier names;
they exit 3 naming the command that replaced them, with it rebuilt from what
was typed in `next_actions`.

`sync --limit N` and `sync --dry-run` are previews: cursors are not advanced,
replace degrades to merge, and the report carries `state_saved: false`.

`plan` lists, per stream and child table, the columns the stream leaves at
the source (`excluded`), lands as a hash (`hashed`) and lands readable though
its docs mark them as personal data (`personal_data`); each is absent when
empty. Under `pii: strict` an undecided column of personal data exits 3 at the
plan, before `sync` reads anything. A stream setting haul does not know is a
config error that names the closest one. See `docs/columns.md`.

`sync --stream` with a name the pipeline does not have exits 3.

With `alerts:` in haul.yaml, `sync`, `build` and `test` post to its webhook
after their report is printed, so nothing about an alert is in the document or
the exit code. One that cannot be sent is a warning on stderr. `alerts test`
sends one message, prints `{ "ok": true, "sent_to": "<host>" }`, and fails when
it does not arrive. See `docs/alerts.md`.

`plan`, `sync` and `state` open the pipeline's destination, because state lives
there (`_haul.state`, see `docs/destinations.md`). `state get` reports it as
`location`.

`sync --schedule` and `sync --all` run several pipelines in config order, then
rebuild the models they made stale in one pass. One pipeline failing does not
stop the others, and only the models fed by pipelines that landed rebuild. When
every failure in a group shares an exit code the group exits with it, so a group
that failed only on credentials still exits 2; a mixed result exits 1.

`schedule list` prints the cadences haul.yaml declares, derived from the
`schedule:` on each pipeline, with what each one runs and when it next fires.
A host that runs haul on a timer reads it instead of being told twice. See
`docs/schedules.md`.

`build` and the `models` commands choose what they act on with dbt's selector syntax on
`--select` (`-s`) and `--exclude`, both repeatable: a model name, `+name` for
what it reads, `name+` for what reads it, `source:<name>[.<table>]` for the
models built from a source. A selector that matches no model exits 3 with the
names it could have meant. `models compile` prints the SQL with every `ref()`
and `source()` resolved and opens no warehouse. See `docs/models.md`.

An incremental model reports `rows_loaded`, the rows its build brought; it is
absent when the build filled the table from nothing, as the first one and
`--full-refresh` do. `models compile` prints both queries, as `sql` and
`incremental_sql`.

`plan` describes a table that is already where a stream first lands in
`takes_over`: `rows`, `written_by`, `marks_deleted`, `columns_added`,
`columns_widened`, `columns_kept`, `columns_emptied`, and `refused` with a
`message` and a `fix` when haul would damage it. A sync fails that stream with
the same error, and the table is not touched.

`plan` lists under `part_filled` the columns that rows landed before may be
without: `columns`, each with the run it landed `since` (absent when that is the
next one), and a `fix`. The run that adds a column says it in `warnings`. See
`docs/columns.md`.

`plan` says how rows deleted at the source are found: `deletes_every_seconds` is
how often, 0 on every run and absent for never, and `lists_keys` whether the next
run compares keys. In a sync's report each stream has `deletes_checked`,
`rows_recovered` for rows found behind the cursor, and `warnings` for what went
wrong without stopping it; the last two are absent when there are none. A warning
does not change `ok` or the exit code. See `docs/sync-modes.md`.

`diff` compares what each model's file returns with the table in the warehouse,
or two tables, and writes nothing. It reports `{ ok, same, diffs: [...] }`, each
with `before`, `after`, `status`, `rows_before`, `rows_after`, `added`,
`removed`, `changed`, `columns` and `sql`. A difference exits 0; `ok` is false,
and the exit code 1, when something could not be compared. See `docs/diff.md`.

`test` runs data tests and exits 1 when one fails or cannot run; a test that
only warns keeps 0. `--select` and `--exclude` take a test's name, a model with
its `+` neighbours, or `source:<name>[.<table>]` for the tests on what a source
lands. The report carries counts and the query that finds the bad rows, never
the rows. See `docs/tests.md`.

`status`, `history`, `search`, `describe` and `check` open the warehouse read-only and
write nothing, so a read-only token works; `--warehouse` needs no haul.yaml.
`status` lists every pipeline that lands there with its last sync and the
streams whose last run failed, and every model with its last build and whether
a sync has landed since. A failed run records the reason in `_haul.state`
without moving the cursor or the last sync, so `status` and `state get` can
report it after the process is gone. A pipeline that failed before it read any
stream carries `failed_to_start`, and streams that landed while their check for
deleted rows failed are in `deletes_failing`. `history` prints what past runs did, newest
first, from `_haul.runs`; previews are not in it. `check` exits 1
when the query has an error finding. See `docs/context.md`.

`lineage` opens the warehouse the same way and prints one graph: every source,
table and model with its state, and every arrow between them. A table name
narrows it to that table, what feeds it and what reads it. `--out` writes a
file instead, in the format its extension names, and prints what was written;
an extension it does not know exits 3 before the warehouse is opened. See
`docs/lineage.md`.

`mcp` serves `search`, `describe` and `check` as MCP tools over stdio, under
those same names, so stdout carries protocol messages only; an error starting
the server goes to stderr. See `docs/mcp.md`.

`completions` prints a completion script for the shell named. Releases carry
them already, with the man pages, under `share/` (see `docs/install.md`).

`connector list` prints the connectors haul ships, which a source uses by name
(`connector: clerk`) with no file in the project. `connector eject` writes one
into the project for a change, and the source then points at `manifest:`.

`connector test` writes to `.haul/test/<connector>/` (wiped each run) and to
`<manifest dir>/tests/snapshots/<connector>.schema.json`.

## Coming

`auth set`, `connector new --from-openapi`, `connector eval`, `connector
publish`, `preview`, `jobs`, `skills install`, `api`.
