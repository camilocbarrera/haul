# Destinations

Two destination types today, both built on DuckDB. They write the same tables,
keep state the same way and run the same models; they differ in where the
warehouse lives and where batches are staged.

```yaml
# haul.yaml
destinations:
  local:
    type: duckdb
    path: ./haul.duckdb                  # created if missing
  warehouse:
    type: motherduck
    database: warehouse                  # used as is if it exists, created if not
    token: ${secret:MOTHERDUCK_TOKEN}    # the default when omitted
```

## How a stream is written

1. Each table of the stream (a root and its child tables) is created, or
   evolved to fit the planned columns.
2. Batches are appended to a staging table: in the same file for `duckdb`, in
   local memory for `motherduck`. New columns and wider types evolve the
   target as they arrive.
3. `motherduck` uploads each staged table once.
4. One transaction applies every table under its write mode, the comments and
   `_haul` catalog rows that changed, and the stream's new cursor in
   `_haul.state`. If anything fails, nothing is applied and the cursor does
   not move.

Steps 1, 3 and 4 happen one stream at a time, however many are read side by
side (`docs/sync-modes.md`).

Tables with no staged rows are skipped, except under `replace`, where an empty
full read still soft-deletes what the source no longer has.

Staging tables are named for the run and dropped when the stream finishes. A
run id starts with the time the run began (`20260919021530_1a2b3c4d`), so a
table a killed run leaves in `haul_stage` says how old it is. A `duckdb` file
drops every one the next time haul opens it, since no other process can be
writing to it. A `motherduck` database is shared, and another machine may be
merging from its stage at that moment, so haul drops only tables from runs
that started more than a day ago. Tables from haul 0.0.4 and earlier carry no
time; haul names them in a warning, to drop by hand once no run is active.

## State

Sync state lives in the warehouse, in `_haul.state`: one row per pipeline and
stream with the cursor as text, the full state as JSON, and when it changed. A
laptop and a cloud runner writing the same warehouse share it. `haul state get`
shows where it is; `haul state reset` deletes rows.

A run that lands data commits its state in the same transaction as the rows. A
run that fails writes the row too, but only to record `last_attempt_at` and
`last_error`: the cursor, the last successful run and the row counts stay as
the last landing left them, so nothing re-reads and nothing looks fresher than
it is. The next run that lands data clears the error, which is how
`haul status` knows a stream is failing now rather than once.

A pipeline pointed at a new warehouse starts with no state, so its first run is
an initial load. That is on purpose: a cursor only means something next to the
data it describes.

## Existing databases

haul writes only to schemas it owns: one per source (`platform_public`,
`clerk`, ...), `analytics` for models, `haul_stage` for staging and `_haul` for
state, run history and the catalog (`state`, `runs`, `sources`, `tables`,
`columns`; see `docs/metadata.md`). Other schemas and tables in the database are left alone,
so an existing DuckDB file or MotherDuck database works as a destination. An existing table
with a synced table's name is evolved, never dropped, and `haul plan` says what the
first run does to it. See `docs/moving-from-fivetran.md`.

For MotherDuck, an existing database is attached as is, so a token that can
write to it but not create databases is enough. A missing database is created.

## MotherDuck

- **Token.** Create a `read_write` token in MotherDuck settings, ideally for a
  service account that owns only this database, and put it in `.env` as
  `MOTHERDUCK_TOKEN`. It is handed to the MotherDuck extension on haul's own
  connection and never printed. A rejected token exits with code 2.
- **Extension.** DuckDB downloads the MotherDuck extension on first use (about
  6 s) and caches it under `~/.duckdb/extensions`; later runs load it in under
  a second.
- **`MOTHERDUCK_HOST` in the environment is ignored.** The extension reads it as
  the MotherDuck API host and prefers it over any setting. An app that also
  reaches MotherDuck over its Postgres endpoint sets that variable to the
  Postgres host, and the attach then never answers and never fails: it spins at
  full CPU. haul clears a host it was not asked for and warns. To point it
  somewhere else on purpose, set `HAUL_MOTHERDUCK_HOST`.
- **Versions.** haul links DuckDB 1.5.5, which MotherDuck supports until May
  2027. Upgrade DuckDB only after MotherDuck lists the new version.
- **Measured on a pilot.** 63,884 rows landed in 9 s. An incremental run with
  nothing new takes about 1.6 s per stream, most of it round trips.

## Reading the data

DataGrip and other JDBC tools:

| Destination | Driver | URL |
|---|---|---|
| `duckdb` | DuckDB | `jdbc:duckdb:/path/to/haul.duckdb` with `duckdb.read_only=true`; disconnect before `haul sync`, the file allows one writer |
| `motherduck` | DuckDB (JDBC 1.5.x) | `jdbc:duckdb:md:<database>` with property `motherduck_token`; no file lock |

For people who only read, create a `read_scaling` token: it cannot write.
