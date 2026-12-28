# Choosing columns

A stream says which columns land, and which land as a hash, in haul.yaml. A
source table is then declared like any other stream, and nothing has to be
written at the source to keep a column out: no view, no query, no second
place that decides what the warehouse holds.

```yaml
# haul.yaml
pipelines:
  app_to_warehouse:
    source: app
    destination: warehouse
    hash_salt: ${secret:HAUL_HASH_SALT}
    streams:
      public.users:
        exclude: [password_hash, reset_token]
        hash: [email]
      public.payment_methods:
        mode: incremental
        cursor: updated_at
        select: [id, user_id, brand, updated_at]
```

| Setting | What lands |
|---|---|
| `exclude: [a, b]` | Every column but these, including ones the source adds later |
| `select: [a, b]` | Only these. A column the source adds later stays out until it is listed |
| `hash: [a]` | The column, as a salted SHA-256 of its value |

`exclude` is the short form for most tables: one line, and new columns keep
arriving. `select` is for a table where a new column must be looked at before
it lands, such as one holding payment or health data. A stream takes one or
the other, and `hash` works with either.

A stream entry needs none of this, and needs no `mode:` either: an entry with
only `exclude:` syncs in `auto` mode.

## Where the column stops

An excluded column is taken out twice.

- **At the plan.** The table a source is asked to read no longer lists it. A
  Postgres source builds its `SELECT` from that list, so the column is never
  sent: not over the wire, not into memory.
- **In every batch.** A source that reads whole records, such as an API or a
  file, still receives the field. haul drops it from each batch before
  anything is staged, so it never reaches the warehouse. This also covers a
  field an API reveals mid-run that discovery did not see.

Because a database is never asked for an excluded column, the role haul
connects as does not need to be able to read it. On Postgres, granting the
reader only the columns that land (`GRANT SELECT (id, email) ON users TO
reader`) makes the database itself refuse the rest, and the stream still
syncs.

`haul plan` shows the result before anything moves:

```
public.users not landed: password_hash, reset_token
public.users hashed: email
```

and in JSON, on each stream and child table: `excluded` (source names),
`hashed` and `personal_data` (destination names).

## Hashing

A hashed column lands as 64 hexadecimal characters, text whatever the source
type was. The same value hashes the same on every run, so the column still
joins, groups and counts; the value itself cannot be read back. A null stays
null.

The hash is SHA-256 over the pipeline's salt and the value. The salt is
`hash_salt` on the pipeline, always a reference (`${secret:NAME}`), never the
value: haul refuses a salt written into the file. Without a salt, hashing an
email or a phone number hides little, because the possible values can be
hashed and compared.

- Pipelines that share a salt produce hashes that join across sources: the
  same email hashed from a database and from an API is the same text.
- Changing the salt changes every hash. Keep it for as long as the hashes
  must join with what already landed.
- A hashed column keeps its description, with a note that it is a hash, and
  loses `pii`, `format`, `values` and `references`: they described the value
  it replaced.

A primary key may be hashed, and the table still merges on it. The cursor of
an incremental stream may not be excluded or hashed, because the next read
starts past the greatest value that landed.

## Names that do not match

A misspelled setting is an error, not a setting that is ignored:
`exlude: [email]` stops the config from loading and suggests `exclude`.

A column name is checked against what discovery found:

- An entry that names one table (`public.users`) must name columns the table
  has. A typo in `exclude` would land the column, so the plan fails and
  suggests the closest name.
- An entry that matches by a glob (`public.*`) may name a column only some
  of its tables have, so one entry can keep `password_hash` out wherever it
  appears.
- A table whose source can reveal columns later (a REST connector) accepts a
  name it has not shown yet, which is how a field is kept out before it first
  arrives.

A key column cannot be excluded: without it rows could not be told apart.

## Personal data

Docs mark a column as personal data with `pii`, or with a `format` that
implies it (`email`, `phone`, `ipv4`, `ipv6`); see `docs/metadata.md`. The
plan lists the ones that land readable as `personal_data`.

A pipeline can require a decision about each of them:

```yaml
pipelines:
  app_to_warehouse:
    pii: strict
    streams:
      public.users:
        hash: [email]
        allow_pii: [name]      # the warehouse needs it; said on purpose
```

Under `pii: strict` the plan fails, before any data moves, when a column
marked as personal data is not under `exclude`, `hash` or `allow_pii`. Marking
a new column as personal data in the docs is then enough to stop it landing
until someone decides.

## Changing the selection later

A column you list later, stop excluding, or that the database gains, lands from
the next run on. An incremental stream reads only new and changed rows, so the
others stay without it. For a Postgres stream `haul plan` says so before the
run and until they are filled:

```
public.users not in rows that landed before and have not changed: plan (landing from the next run)
  to fill them, run `haul state reset app_to_warehouse --stream public.users --confirm`, then `haul sync app_to_warehouse`
```

The run that adds the column says it once, in `warnings`. A full read fills it,
so a stream with `full_refresh_every` needs nothing, and a stream with
`mode: full_refresh` never has the problem. `write: append` never writes a row
again. When the column is new in the database and empty there too, nothing is
missing and nothing has to be done.

haul fills warehouse columns; it never drops one. Excluding a column that
already landed leaves the column in the warehouse:

- rows written after the change hold null in it;
- rows no run touches again keep the value they had.

To remove what already landed, drop the column in the warehouse, or run the
stream as a full refresh so every row is rewritten.

Hashing a column that already landed readable works the same way: rows
written after the change hold the hash, and a numeric column widens to text.
Until every row is rewritten the column holds both.

A table with no primary key is keyed by a hash of the values that land, so
changing which columns land changes every row's key. A full refresh replaces
the rows; an append stream would land them a second time.
