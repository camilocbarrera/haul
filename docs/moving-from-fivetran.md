# Moving from Fivetran

haul can carry on in the tables Fivetran filled: same schemas, same names, same
`_fivetran_synced` and `_fivetran_deleted` columns, so what reads them keeps
working. This is for Postgres sources landing in DuckDB or MotherDuck.

Try it beside what you have first. Nothing Fivetran wrote is touched until step 3.

## 1. Land the same data beside it

```yaml
version: 1
sources:
  app: { type: postgres, url: "${env:APP_DATABASE_URL}" }
destinations:
  warehouse: { type: motherduck, database: analytics, token: "${secret:MOTHERDUCK_TOKEN}" }
pipelines:
  app_to_warehouse:
    source: app
    destination: warehouse
    system_columns: fivetran
    schema_prefix: trial          # lands in trial_public
```

```sh
haul sync app_to_warehouse
```

## 2. Compare

```sh
haul diff app_public.orders trial_public.orders
```

Rows that changed since Fivetran's last sync differ, and that is expected.
`docs/diff.md` says how to read the rest.

## 3. Take the tables over

**Pause the Fivetran connection first.** Two tools writing one table undo each
other.

Give `schema_prefix` the name Fivetran's schemas start with: `app` when they are
`app_public`, `app_billing`. Then look before you run:

```sh
haul plan app_to_warehouse
```

```
app_public.orders already holds 81204 rows haul did not write
  the first run reads every row and marks the ones the source no longer has as deleted
  adds: region
  keeps, though the source does not have them: legacy_note
```

```sh
haul sync app_to_warehouse
```

The first run reads each table whole, which is how it finds the rows deleted
since Fivetran's last sync. Later ones read what changed.

- Rows Fivetran marked deleted stay, marked.
- A column the source no longer has keeps its values.
- A column you `exclude` is emptied in every row haul writes.
- A table with no primary key is keyed by a hash, and haul's is not Fivetran's.
  Every row lands again and the old ones are marked deleted.

## Tables haul refuses

It says so in `haul plan`, with a fix, and a sync fails that stream and leaves
the table alone:

| When | What to do |
|---|---|
| the pipeline is not on `system_columns: fivetran` | set it, or deletes would go to a column nothing reads |
| the table is in history mode (`_fivetran_active`) | keep it as it is and land beside it; haul keeps one version of a row |
| it has no column with the source's key | rename the column |
| its key constraint is on other columns, or on a narrower type | run the SQL haul prints, which rebuilds the table without the constraint |

## What is different afterwards

- Deletes are found by comparing keys, not from the database's log: on every run
  for tables up to 100,000 rows, once a day for larger ones. `detect_deletes: 1h`
  on a stream changes that (`docs/sync-modes.md`). A row added and deleted between
  two runs is never seen.
- haul runs when you run it: see `docs/schedules.md`.

## Going back

Resume the Fivetran connection. The tables are plain tables with its columns, and
the extra schemas `_haul` and `haul_stage` can be dropped.
