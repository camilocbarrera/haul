# haul diff

What a change does to the data, before it ships.

```sh
haul diff                               # every model against the table it built
haul diff -s orders_daily               # one model
haul diff -s orders+                    # a model and everything it changes downstream
haul diff fivetran.orders app.orders    # any two tables
```

```
table               status   rows        added  removed  changed
analytics.orders    differs  200 -> 201  1      0        3

analytics.orders and models/orders.sql
  rows matched by id
  ~ total, 3 rows changed
  + region VARCHAR
```

It writes nothing to the warehouse, which it opens read-only. A model's query
runs as the file has it now, into a temporary table, and is compared with the
table there. With several models selected, one that reads another reads its new
rows, so a change shows everywhere it reaches.

## What identifies a row

With a key, haul says which rows changed and in which columns. It takes the first
of these there is:

1. `--key id`, or `--key org_id,day`;
2. an incremental model's `unique_key`;
3. a column with a `unique` data test (`docs/tests.md`);
4. between two tables, the primary key a pipeline landed one of them with.

Without one, or when the key repeats, whole rows are compared: a changed row
counts as one removed and one added, and haul says so.

## What counts as different

Values, not types. `1` in an INTEGER equals `1.00` in a DECIMAL, and a time
without a zone is read as UTC. The change of type is still reported as one.

Two DOUBLE values that agree to about nine digits are the same, and a FLOAT to
six. A sum of doubles comes out a little different each time it is computed, so
an exact comparison would report every one of them.

`--ignore updated_at` leaves a column out.

## Reading the result

| Status | Means |
|---|---|
| `same` | no row and no column differs |
| `differs` | some do |
| `new` | the warehouse has no such table yet |
| `error` | it could not be compared, such as a query that does not run |
| `skipped` | a model it reads could not be compared |

A difference is an answer, so it exits 0. It exits 1 when something could not be
compared. For a script, `same` in the JSON is true when nothing differs anywhere.

The report has counts and never the rows, which may hold personal data. `sql` is
the query that returns the first 100 that differ, to run where you like.

Two notes it may add to a model:

- **Something it reads synced after it was built.** Part of the difference is new
  data and not your change.
- **It is incremental.** The comparison is with the whole query, which is what
  `haul build --full-refresh` would leave. A plain build runs the new query for
  new rows only. With the file unchanged, a difference here means the table has
  drifted from its query.

## Moving from another tool

Land the same source with haul next to what is there, and compare:

```sh
haul diff fivetran_app.orders app_public.orders --key id
```

Between two tables, rows marked deleted at the source (`_haul_deleted`,
`_fivetran_deleted`) are left out and counted apart, since a tool that has run
for longer remembers more of them. `_haul_synced` and `_fivetran_synced` are left
out too. `--warehouse path/to/file.duckdb` or `md:<database>` compares tables in a
warehouse haul has never written to, with no haul.yaml.
