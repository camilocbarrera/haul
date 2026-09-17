# Context

`haul context` answers what an agent or a person needs before building on a
warehouse: which table answers a question, what a column means, where the data
comes from, how fresh it is, and whether a query reads it well. It reads what
haul already records as it syncs and builds models (see `docs/metadata.md`),
through a connection that writes nothing.

```
haul context search mcp calls per organization
haul context describe analytics.org_profiles
haul context check panels/usage.sql
```

## Where it reads

- **In a haul project**: the destination models run in, the only destination,
  or `--destination <name>`.
- **In any other repo**, such as a dashboard app, with no haul.yaml:
  `--warehouse md:<database>` with the token in `MOTHERDUCK_TOKEN`, or
  `--warehouse path/to/file.duckdb`. A read-only token is enough.
  `--env-file .env.local` reads the token from another file.

A DuckDB file opens read-only, so it cannot be read while `haul run` is
writing to it.

## search

Ranks tables for a question in plain words. Every word counts once per table,
at its best match in the table's name, its description, a column name or a
column description; tables that match more of the words rank higher, and models
win ties with raw tables because their definitions are already applied. Plurals
and prefixes match (`orgs`, `organization`).

```json
{
  "ok": true,
  "location": "motherduck database croma",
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

`haul models run` records what each model reads, from its `ref()` and
`source()` calls, in `_haul.tables.reads`. `read_by` and `data_as_of` are
derived from it when context is read. A model that reads a plain `schema.table`
is not linked. A catalog written before lineage existed gains the column the
next time haul writes to it; run `haul models run` once to fill it in.

## For agents in another repo

Register it as an MCP server and the agent gets the same three answers as
tools, with instructions to use them in order: see `docs/mcp.md`.

Without MCP, put this in the repo's agent instructions:

```
Before writing SQL against the warehouse:
1. haul context search <the question> --warehouse md:croma
2. haul context describe <table> --warehouse md:croma
3. Write the query, reading models before raw tables.
4. haul context check <file.sql> --warehouse md:croma, and fix every error and warning.
If no model fits, say so: the fix may be a new model in the haul project, not SQL in this repo.
```
