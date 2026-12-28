# Sync modes and how they are chosen

Every stream has a sync mode and a write mode. Both can be set explicitly in
`haul.yaml`. When the stream says `mode: auto`, the engine chooses from what
discovery found.

## Sync modes

| Mode | Reads | State | Needs |
|---|---|---|---|
| `full_refresh` | the whole table; Postgres splits it into `ctid` block ranges across connections | none | nothing |
| `incremental` | rows past the saved cursor, optional lookback | max cursor seen | a cursor column, ideally indexed |
| `append` | same as incremental, written with append semantics | max cursor seen | a cursor column |
| `cdc` | pgoutput logical replication, DBLog snapshot | LSN | logical replication (week 3) |
| `xmin` | rows with `xmin` newer than the last snapshot | xmin ceiling | later |

`lookback` in `haul.yaml` applies to Postgres and CSV cursors. A REST stream
takes its `lookback` from the manifest instead (`docs/manifest.md`). A CSV
file has no key of its own, so `auto` reads it whole and replaces what it
landed (`docs/files.md`).

## Write modes

| Mode | Behavior on the destination |
|---|---|
| `merge` | upsert by key, newest staged row per key wins |
| `replace` | upsert by key, then mark rows missing from this run as deleted |
| `append` | insert only, repeated rows allowed |

The key is the primary key, or the surrogate id (a hash of the row's non-null
values by column name) when the table has none. Destinations enforce no key
constraints; merges delete matching keys and insert, so tables stay alterable.

## Auto selection

1. No primary key: `full_refresh` with `replace`, keyed by the surrogate id.
2. A source hint wins next. REST manifests hint their incremental cursor and
   write mode.
3. Otherwise the cursor preference list, case-insensitive: `updated_at`,
   `updatedat`, `updated`, `modified_at`, `modifiedat`, `last_modified`,
   `last_updated`, `created_at`, `createdat`, `created`, `inserted_at`,
   `timestamp`, `ts`, `id` (integer only). First match gives `incremental`
   with `merge`.
4. No match: `full_refresh` with `replace`.

In every case, a write mode the source hints (REST manifests can) wins over
the default above. The plan shows the chosen mode and why.

## What each run does

A cursor stream decides per run:

| Situation | Reads | Writes |
|---|---|---|
| no saved cursor | everything (initial load; Postgres splits it into block ranges) | the resolved write mode, or `replace` when the stream has `full_refresh_every` |
| no saved cursor, Postgres, and the table already has rows | everything | `replace`, so rows gone at the source are soft-deleted |
| `full_refresh_every` elapsed | everything | `replace`, so rows gone at the source are soft-deleted |
| a check for deleted rows is due, Postgres | past the saved cursor, then the key of every row | the resolved write mode; rows whose key is gone are soft-deleted |
| otherwise | past the saved cursor | the resolved write mode |

The second row is a table another tool filled (`docs/moving-from-fivetran.md`), or
one whose state was reset. It does not apply when another pipeline writes the
same table, or when the stream sets `detect_deletes: never`. `haul plan` says what
it finds there.

A cursor belongs to the table it was saved for. A pipeline that starts landing
somewhere else, because its `schema_prefix` or `naming` changed, has no saved
cursor there and reads everything.

An `append` stream stays `append` in every row: a full read adds rows and
never soft-deletes. `haul plan` makes the same decision, so it shows a due
refresh as the full read it is.

`full_refresh_every` works for any cursor stream, Postgres or REST, set in
`haul.yaml` or in a manifest.

Previews (`--limit`, `--dry-run`) never save state and never soft-delete.

A stream's cursor is committed in the same transaction as its tables, in the
warehouse's `_haul.state` table, so it never moves past rows that did not land.

## Rows deleted at the source

A cursor finds new and changed rows. A row that is gone changes nothing, so haul
also compares keys: after the new rows, Postgres sends the primary key of every
row, and what the table holds beyond those is marked as deleted
(`_haul_deleted`). Nothing has to be set up in the database.

```yaml
streams:
  public.orders: { detect_deletes: 1h }
```

| `detect_deletes` | Keys are compared |
|---|---|
| not set | on every run up to 100,000 rows, once a day above that, never for a view |
| `always` | on every run |
| a duration, `24h` | when that long has passed |
| `never` | never, and no row is ever marked as deleted, by a full read either |

The plan shows it under `deletes`. Durations count from the last check or full
read, and a run up to a twentieth early counts, so a daily run that starts a few
seconds sooner is not put off by a day. `full_refresh_every` does the same.

- **Rows and keys are read as of one moment**, in one transaction on one
  connection. A row deleted or added meanwhile is neither lost nor marked by
  mistake.
- **A list that is not whole marks nothing.** If the source refuses it or a
  timeout cuts it short, the new rows land, the report carries a warning, and the
  next run tries again. `haul status` shows it and an [alert](alerts.md) says so
  once. If a timeout stops it every time, give haul's database user a longer one:
  `ALTER ROLE haul SET statement_timeout = '10min'`.
- **Rows the cursor passed by are read too.** A transaction that took long to
  commit, or a restored backup, saves rows with a cursor value the stream is
  already past, and some rows have none. Their keys are at the source and not in the table, so haul reads
  them. The report counts them in `rows_recovered`.
- **A late *change* to a row that already landed is not found**, because its key is
  in both places. Use `lookback`, or `full_refresh_every`.
- A stream that hashes its key finds deleted rows, and warns about the ones it
  cannot look up.

Listing keys reads one index or the table once. A table of 3 million rows with
uuid keys took about a second on a laptop.

A table that two pipelines write, or two streams, is not compared: what one
source does not have may be the other's. The plan says so. If the other pipeline
no longer exists, forget its position in the warehouse:

```sql
DELETE FROM _haul.state WHERE pipeline = 'the_old_one';
```

An API or a CSV file cannot list its keys, so `detect_deletes` with a duration is
an error there. `full_refresh_every: 24h` finds deleted rows by reading
everything.

## Streams side by side

```yaml
pipelines:
  platform_to_warehouse:
    source: platform
    destination: warehouse
    read:
      streams: 4        # streams read at the same time
      partitions: 4     # connections one large table is split over, in Postgres
      batch_rows: 10000
```

These are the defaults. `streams: 1` reads one stream after another.

- **The source is asked for no more than before.** A Postgres pipeline holds at
  most the larger of `streams` and `partitions` connections, counted over every
  stream it reads. An API's `rate_limit` is one budget for all its streams.
- **The warehouse has one writer.** Streams read and stage side by side; each
  commit waits for the one before it. So the gain is largest where time goes
  to waiting for the source: many tables, or an API.
- The report lists streams in plan order, whichever finished first.
- **One table is read as of one moment**, however many connections it is split
  over: they share one snapshot. A server that cannot share one is read over a
  single connection.

## When the source drops

A stream whose Postgres connection drops, or whose server is restarting, failing
over or out of connections, is read again from the start after 1, 5 and 20
seconds. A try lands nothing until it has read everything, so no row lands
twice, `append` included. The report says how often in `retries`. The same
applies to the first connection of a `haul sync`.

What would fail the same way again is not tried again: a wrong password, a
missing permission, a statement timeout. Previews (`--limit`, `--dry-run`) and
every other command answer at once. API requests have retries of their own,
one request at a time (`docs/manifest.md`).

A database that stops answering without closing the connection is noticed in
about a minute. `connect_timeout` and `keepalives_idle` in the url change that.

## Child tables

A REST stream can fill several tables in one read (`flatten`). Child tables
follow their root: same run decision, same write mode, one state entry. A
child can be turned off with a stream pattern that names it and
`enabled: false`.

## Schema changes

Batches may bring new columns or wider types mid-run. Destinations add the
column or widen the type (integers to wider integers, numbers to double, dates
to instants, anything to text) and report it as `columns_added` and
`columns_widened`. Types never narrow; columns are never dropped.

A stream chooses which columns land with `select`, `exclude` and `hash`; a
column it leaves out is not a schema change, and one left out after it landed
stays in the warehouse unfilled. See `docs/columns.md`. A column that a Postgres
table no longer has keeps the values that landed.
