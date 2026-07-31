# SQL models

Models turn landed tables into the tables people query. Each model is one
`.sql` file holding one SELECT; haul materializes it in the warehouse under the
file's name.

```yaml
# haul.yaml
models:
  destination: local
  path: examples/croma/models     # directory of .sql files, relative to haul.yaml
  schema: analytics               # where models land
  after: [platform_to_local, clerk_to_local, autumn_to_local]
```

`after` lists pipelines whose successful, non-preview runs rebuild every model.
A model can only read tables in its own destination, so each pipeline listed
must write there.

## Writing one

```sql
-- description: One row per organization across identity, usage and billing.
-- materialized: table            -- or view
select i.organization_id, b.plan_id
from {{ ref('org_identity') }} i
left join {{ ref('org_billing') }} b on b.customer_id = i.organization_id
```

- Source tables are plain `schema.table`, for example `clerk.organizations`.
- Other models are `{{ ref('name') }}`. References decide the run order; a
  missing model or a cycle is an error before anything runs.
- Filter soft-deleted rows with `where _haul_deleted is not true` (or the
  `_fivetran_deleted` under the `fivetran` preset).
- SQL is the destination's dialect: DuckDB today.

## Running

```
haul models list                        # dependency order, descriptions
haul models run                         # everything
haul models run --select org_overview   # only this one
```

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

Autumn customers are keyed by the Clerk organization id, which is what makes
the cross-source join exact.
