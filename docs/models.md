# SQL models

Models turn landed tables into the tables people query. Each model is one
`.sql` file holding one SELECT; haul materializes it in the warehouse under the
file's name.

```yaml
# haul.yaml
models:
  destination: local
  path: models                    # .sql files, subfolders included, relative to haul.yaml
  tests: tests                    # data tests written in SQL; see docs/tests.md
  schema: analytics               # where models land
  rebuild: after_sync             # after_sync (default) | manual
```

With `after_sync`, a successful, non-preview sync rebuilds the models that read
its tables through `source()`, plus every model downstream of them through
`ref()`. A Clerk sync rebuilds `org_identity` and `org_overview`, not
`org_usage_daily`. With `manual`, only `haul build` builds models.

## Writing one

```sql
-- description: One row per organization across identity, usage and billing.
-- materialized: table            -- or view
-- column calls: API calls in the last 30 days.
select o.id, count(r.id) as calls
from {{ source('clerk', 'organizations') }} o
left join {{ source('platform', 'public.requests') }} r on r.organization_clerk_id = o.id
left join {{ ref('org_billing') }} b on b.customer_id = o.id
group by o.id
```

`-- column <name>: <text>` lines describe output columns. Descriptions become
comments on the warehouse table and its columns, and rows in `_haul.columns`;
see `docs/metadata.md`.

Two template calls, and only these two:

- **`{{ source('name', 'table') }}`** reads a synced table. `name` is a source
  in haul.yaml; `table` is the table as `haul plan` lists it, `schema.table`
  for databases. haul finds the pipeline that lands that source in the models'
  destination and applies the same naming rules as the sync, so
  `source('platform', 'public.requests')` becomes `"platform_public"."requests"`
  and follows along if `schema_prefix` or `naming` changes.
- **`{{ ref('name') }}`** reads another model and decides the run order.

Checked before any SQL runs: unknown sources (with a "did you mean"), sources
no pipeline lands in the models' destination, two pipelines landing the same
source there, missing models and cycles. Checked before each model runs: every
table it reads exists in the warehouse; if not, the model fails with the likely
typo or the `haul sync` that lands it, and its dependents are skipped.

Other notes:

- Plain `schema.table` still works, but those models are not rebuilt after
  syncs and nothing checks the names.
- Filter soft-deleted rows with `where _haul_deleted is not true` (or
  `_fivetran_deleted` under the `fivetran` preset).
- SQL is the destination's dialect: DuckDB today.
- A model is named after its file whatever folder it is in, so two files cannot
  share a name.
- Descriptions can also sit in a `.yml` file beside the models, in dbt's format,
  with the data tests: see `docs/tests.md`.
- Macros, packages and general Jinja are out of scope on purpose. Projects that
  need them should use dbt on top of what haul lands.

## Running

```
haul build                            # every model
haul build -s org_overview            # only this one
haul models list                      # run order, what each model reads
haul models compile -s org_overview   # the SQL it would run, nothing built
```

`--select` (`-s`) and `--exclude` take dbt's selector syntax, so a dbt user
already knows them:

| Selector | Chooses |
|---|---|
| `org_overview` | that model |
| `+org_overview` | it and every model it reads, directly or not |
| `org_identity+` | it and every model that reads it |
| `+org_overview+` | both sides |
| `source:clerk` | the models built from that source |
| `source:clerk+` | those, and every model downstream of them |
| `source:platform.public.requests` | the models reading one source table |

Both flags are repeatable and `--exclude` wins. A selector that matches no
model is an error naming what it could have meant, so a typo never rebuilds
everything. Depth (`2+model`), tags and paths are not selectors here.

Coming from dbt: `haul build` is `dbt run`, `haul models list` is `dbt ls`,
`haul models compile` is `dbt compile`, and moving data is `haul sync`, which
is a different verb because it is a different thing. `haul test` is `dbt test`
and reads the same files. A CSV source does what `dbt seed` does. `snapshot` and
macros have no equivalent.

Each build records what the model reads in `_haul.tables.reads` and when it
ran in `_haul.tables.built_at`, so `haul describe` shows lineage from any repo
and `haul status` says which models a sync has left behind
(`docs/context.md`).

A failing model reports the database error with its file; models that depend
on it are skipped, independent ones still run. Tables are replaced atomically,
so a failed run leaves the previous version in place.

## The example models

`examples/` is a project that runs with no credentials: it syncs the open
PokéAPI and two CSV files, then builds two models over both.

| Model | Grain | Built from |
|---|---|---|
| `pokemon_by_type` | type | `pokeapi.pokemon_types` and `pokeapi.pokemon`: how many Pokémon carry each type, and how heavy they are |
| `trainer_picks` | trainer | `files.trainers` and `files.regions`, joined to `pokeapi.pokemon` and `ref('pokemon_by_type')` |

`trainer_picks` is the one worth reading: a file a team keeps by hand and a
public API join like any two tables once both have landed, and
`haul describe analytics.trainer_picks` reads the lineage back across both.

```sh
cd examples
haul sync --all --limit 60   # a preview; drop --limit for all 1,351 Pokémon
haul build
haul status
```
