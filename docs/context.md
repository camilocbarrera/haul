# Context

Five commands answer what an agent or a person needs before building on a
warehouse: what is in it and how fresh it is, what past runs did, which table
answers a question, what a column means, and whether a query reads it well. They read what haul
already records as it syncs and builds models (see `docs/metadata.md`),
through a connection that writes nothing.

```
haul status
haul history --failed
haul search mcp calls per organization
haul describe analytics.org_profiles
haul check panels/usage.sql
```

## Where it reads

- **In a haul project**: the destination models run in, the only destination,
  or `--destination <name>`.
- **In any other repo**, such as a dashboard app, with no haul.yaml:
  `--warehouse md:<database>` with the token in `MOTHERDUCK_TOKEN`, or
  `--warehouse path/to/file.duckdb`. A read-only token is enough.
  `--env-file .env.local` reads the token from another file.

A DuckDB file opens read-only, so it cannot be read while `haul sync` is
writing to it.

## status

One screen for a whole project: every pipeline that lands in this warehouse
with the time it last synced and how many tables it holds, then every model
with when it was last built and whether a table it reads has synced since.

```
duckdb file ./haul.duckdb

pipeline            last synced           tables  schedule  last run
clerk_to_local      2026-09-19T14:02:11Z  7       hourly    ok
platform_to_local   2026-09-19T14:05:44Z  12      hourly    1 failing
autumn_to_local     never                 0       -         ok

model                    as     last built            state
analytics.org_identity   table  2026-09-19T14:02:31Z  fresh
analytics.org_overview   table  2026-09-19T11:00:02Z  stale

platform_to_local / public.requests failed: connection refused
  last tried 2026-09-19T15:00:02Z
  fix: haul sync platform_to_local

1 built before the last sync upstream: analytics.org_overview
  fix: haul build
```

A pipeline that has never synced reads `never`. **Last synced** is the last run
that landed data, never a run that failed after it. A stream is **failing**
when its last run did not land: the run records why in `_haul.state`, and the
next run that lands data clears it. A model is **stale** when a table it reads,
directly or through another model, synced after the model was last built;
`haul build` clears it. Models built before haul recorded build times show `-`
until their next build.

A pipeline can also fail before it reads any stream: a password that expired, a
source that does not answer. Its last run then reads **did not start**, with
the reason, until a run gets further. The JSON carries it as
`failed_to_start`.

A stream can land its rows while its check for deleted rows fails. The last run
then reads **ok, deletes not checked**, with the reason, until a check works. The
JSON carries it as `deletes_failing`.

`status` runs nothing and writes nothing, so it is safe to put on a dashboard
or in an agent's first step. The JSON carries `pipelines` (each with
`last_synced_at`, `tables`, `schedule` and any `failing` streams with their
error) and `models` (each with `built_at`, `stale` and `data_as_of`).

## history

`status` says how things are now; `history` says how they got there. One row
per table a sync wrote, per model a build covered and per data test run, newest
first, with its status, rows, time and error. A check for deleted rows has a row
only when it failed.

```
haul history                          # the last 20
haul history --failed                 # what went wrong, and when
haul history --pipeline app_to_local --limit 100
haul history --kind test              # data tests, the ones that passed too
haul history --kind deletes           # checks for deleted rows that failed
```

Data tests that passed are kept and left out of the list unless `--kind test`
asks for them, so running the tests does not push the syncs off the page.

It reads `_haul.runs`, an ordinary table, so any SQL tool can ask it more:

```sql
select date_trunc('day', started_at) as day, sum(rows_written) as rows
from _haul.runs
where schema_name = 'platform_public' and table_name = 'users' and status = 'ok'
group by day order by day;
```

| Column | Holds |
|---|---|
| `run_id` | shared by everything one run did |
| `kind` | `sync`, `model`, `test` or `deletes` |
| `pipeline`, `stream` | what ran; both null for a model or a test, `stream` null when the pipeline did not start |
| `schema_name`, `table_name` | the table or model, as in `_haul.tables`; both null when a pipeline did not start, or when no model or no test could run |
| `status` | `ok`, `failed`, `skipped`, or `warned` for a test that only warns |
| `mode` | how it ran: `incremental`, `full refresh` (a sync, or an incremental model), `table`, `view`, or which kind of test |
| `started_at`, `duration_ms` | when it started and how long it took |
| `rows_read`, `rows_written`, `rows_soft_deleted` | row counts; for a model, `rows_written` is the rows its table holds and `rows_read` the ones an incremental build brought |
| `test`, `failures` | for a data test, its name and how many rows or groups break it |
| `error_code`, `error` | why it failed |

When one stream fills several tables, `rows_read` and `duration_ms` are on the
root table only, so a sum counts them once. Rows are written when the run ends,
so a run that is killed leaves none. Previews are not recorded. haul never
rewrites or deletes history; delete old rows whenever you like.

## search

Ranks tables for a question in plain words. Every word counts once per table,
at its best match in the table's name, its description, a column name or a
column description; tables that match more of the words rank higher, and models
win ties with raw tables because their definitions are already applied. Plurals
and prefixes match (`orgs`, `organization`).

```json
{
  "ok": true,
  "location": "motherduck database warehouse",
  "query": "mcp calls per organization",
  "results": [
    {
      "table": "analytics.api_calls",
      "kind": "model",
      "description": "The platform request log, one row per API call, ...",
      "score": 6.88,
      "columns": [{ "name": "channel", "description": "mcp for calls through the MCP server ..." }],
      "freshness": "2026-09-17T14:14:58Z"
    }
  ]
}
```

A synced table in the results lists the models built from it under `prefer`.
Columns carry `pii` when they hold personal data.

## describe

Everything known about one table or model: description, kind (`synced` or
`model`, and whether it is a view), the source, source table and pipeline it
comes from, primary key, every column with its meaning and semantics (pii,
unit, format, allowed values, the column it refers to), and lineage.

- `last_synced_at`: when its pipeline last committed, for synced tables.
- `reads`: what a model reads. `read_by`: the models that read this table.
- `data_as_of`: for models, the oldest last sync among the synced tables
  upstream, directly or through other models.

Names resolve as `schema.table`, `catalog.schema.table`, or a bare name only one
table has. A typo gets a suggestion.

## check

Reviews one SELECT before it ships. DuckDB parses it into a syntax tree and
plans it with `DESCRIBE`; nothing runs, and statements other than SELECT are
rejected before planning. `{{ ref() }}` and `{{ source() }}` resolve through
haul.yaml, so a model file can be checked as it is. Pass `-` to read stdin.

| Rule | Severity | Means |
|---|---|---|
| `does_not_parse` | error | The text is not a SELECT DuckDB can parse |
| `does_not_plan` | error | The warehouse cannot plan it, for example a misspelled column |
| `unknown_table` | error | A table it reads is not in the warehouse; the fix names the closest one |
| `model_exists` | warning | It reads a synced table directly while models are built from it |
| `deleted_rows_included` | warning | It reads a synced table and never uses the column that flags rows deleted at the source |
| `several_statements` | warning | The text holds more than one statement |
| `personal_data` | info | It selects columns tagged as personal data, or `*` from a table that has them |
| `undocumented_table` | info | It reads a table haul did not write, so there is no meaning or lineage |
| `not_planned` | info | It has parameters such as `$1`, so it was parsed but not planned |

A query may read `_haul` itself, as a freshness panel reads `_haul.state`. Those
tables are real but hold bookkeeping rather than data, so they are reported as
read with kind `haul` and raise nothing.

The JSON has `ok`, the tables it `reads` (with kind and freshness), the
`output_columns` it returns, and the `findings`. The command exits 1 when any
finding is an error, so an agent loop or CI can stop on it.

`model_exists` is how definitions stay in one place: a panel that derives
"internal" or "MCP" from raw tables again drifts from the model that already
defines it.

## Lineage

`haul build` records what each model reads, from its `ref()` and
`source()` calls, in `_haul.tables.reads`. `read_by` and `data_as_of` are
derived from it when context is read. A model that reads a plain `schema.table`
is not linked. A catalog written before lineage existed gains the column the
next time haul writes to it; run `haul build` once to fill it in.

`haul lineage` reads the same record as one graph, with each node's state, and
writes it as a flowchart for a pull request or a page to open: see
`docs/lineage.md`.

## For agents in another repo

Register it as an MCP server and the agent gets the same three answers as
tools, with instructions to use them in order: see `docs/mcp.md`.

Without MCP, put this in the repo's agent instructions:

```
Before writing SQL against the warehouse:
1. haul search <the question> --warehouse md:warehouse
2. haul describe <table> --warehouse md:warehouse
3. Write the query, reading models before raw tables.
4. haul check <file.sql> --warehouse md:warehouse, and fix every error and warning.
If no model fits, say so: the fix may be a new model in the haul project, not SQL in this repo.
```
