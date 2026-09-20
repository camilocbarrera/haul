# SQL models

Models turn landed tables into the tables people query. Each model is one
`.sql` file holding one SELECT; haul materializes it in the warehouse under the
file's name.

```yaml
# haul.yaml
models:
  destination: local
  path: models                    # directory of .sql files, relative to haul.yaml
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
- Macros, tests and Jinja are out of scope on purpose. Projects that need them
  should use dbt on top of what haul lands.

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
is a different verb because it is a different thing. `dbt test`, `seed`,
`snapshot` and macros have no equivalent on purpose.

Each build records what the model reads in `_haul.tables.reads` and when it
ran in `_haul.tables.built_at`, so `haul describe` shows lineage from any repo
and `haul status` says which models a sync has left behind
(`docs/context.md`).

A failing model reports the database error with its file; models that depend
on it are skipped, independent ones still run. Tables are replaced atomically,
so a failed run leaves the previous version in place.

## The Croma models

| Model | Grain | Built from |
|---|---|---|
| `org_identity` | organization | Clerk organizations, memberships, API keys, invitations; platform terms acceptances |
| `org_usage_daily` | organization, day, endpoint | platform request log |
| `org_billing` | Autumn customer | subscriptions, credits balance, 30-day usage events, invoices |
| `org_overview` | organization | the three above, plus an `attention` flag |
| `team_users` (view) | user | Clerk users with a verified team email, plus members of listed team organizations |
| `team_orgs` (view) | organization | organizations whose members are all team users |
| `api_calls` (view) | API call | platform request log, with channel (api or mcp), auth, market, data source and error kind |
| `org_profiles` | organization | identity, billing and `api_calls`: first call, usage, errors, day-one signals, `stage` and `recency` |
| `org_active_weeks` | organization, basis, week offset | `org_profiles` and `api_calls`: calls per week since signup or first call |
| `org_retention_weekly` | basis, cohort week, week offset | `org_active_weeks`, team excluded |
| `error_groups` | status, error code, endpoint | `api_calls`: volume, 24 h and 7 day trend, affected orgs, latest request ids |

Autumn customers are keyed by the Clerk organization id, which is what makes
the cross-source join exact. Error kinds: `upstream` (a government source down
or busy), `limit` (429, 402), `platform` (other 5xx) and `request` (other 4xx).
Croma BI (`apps/bi` in the Croma monorepo) reads these models, so a column rename
here is a change there too.
