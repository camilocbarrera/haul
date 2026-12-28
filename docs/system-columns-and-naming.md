# System columns and naming

Both are presets applied at plan time. Neither is hardcoded anywhere else.

## System columns

| Role | `haul` (default) | `fivetran` | Type | Set when |
|---|---|---|---|---|
| synced | `_haul_synced` | `_fivetran_synced` | timestamp with time zone (UTC) | every row, every write, a soft delete included |
| deleted | `_haul_deleted` | `_fivetran_deleted` | boolean | a full read or a comparison of keys finds the row gone at the source |
| surrogate id | `_haul_id` | `_fivetran_id` | string, SHA-256 of the non-system values | only on tables without a primary key |
| index | `_haul_index` | `_fivetran_index` | integer | reserved for ordering updates on tables without a primary key once CDC lands; not written yet |

`Preset::Custom { prefix }` exists for anyone who wants their own. PostHog (`_ph_deleted`, `_ph_cdc_seq`) and Airbyte (`_ab_cdc_deleted_at`, timestamp-typed) use different semantics for the delete marker and are planned as presets once the CDC path lands.

Rules:

- Source columns that collide with a system column name are renamed with a `#` prefix, the usual rule for `xmin`, `ctid` and friends on Postgres destinations.
- The synced timestamp is taken once per run, not per batch, so every row of one run carries the same value.

## Naming

Two styles, chosen per source kind:

- **Database style** (Postgres, MySQL, ...): lowercase, characters outside `[a-z0-9_]` become `_`, capped at 127 characters. `_id` stays `_id`. `MyTable` becomes `mytable`.
- **Application style** (REST connectors): transliterate to ASCII, strip accents, split at letter/digit and lower/upper boundaries, lowercase, non-alphanumerics to `_`, runs of `_` collapsed, leading digit prefixed with `_`, capped at 127. `MyName123` becomes `my_name_123`, `firstName` becomes `first_name`.

Destination schema for a database source is `<connection name>_<source schema>`, so a `platform` connection's `public` schema lands as `platform_public`. For an application source it is the connection name.

`source` naming is also available: names pass through exactly as the source spells them, case included. It must be chosen before the first sync of a pipeline.
