# Metadata

What sources, tables and columns mean travels with the data: into warehouse
comments that SQL tools show, and into `_haul` catalog tables that agents can
query.

## Where it comes from

| Source kind | Tables | Columns | Semantics |
|---|---|---|---|
| Postgres | `COMMENT ON TABLE`, or the source's docs file | `COMMENT ON COLUMN`, or the source's docs file | enum values, single-column foreign keys |
| REST connectors | stream `description` in the manifest, or `<name>.docs.yaml` | `<name>.docs.yaml`, imported from the API's OpenAPI spec | `format`, `enum`, references from child tables to their parent |
| CSV files | the source's docs file, or a stream entry in haul.yaml | the source's docs file, or `columns:` in haul.yaml | |
| SQL models | `-- description:` | `-- column <name>: <text>` | |
| haul | | system columns (`_haul_synced`, ...) | |

The source itself is described by `description` on the source in haul.yaml,
else by the database's own comment or the manifest's `description`.

Layers win top down: haul.yaml, then the docs file (a connector's
`<name>.docs.yaml`, or the file a database or CSV source names with `docs:`),
then what the source says about itself.

```yaml
# haul.yaml
sources:
  platform:
    type: postgres
    url: ${env:PLATFORM_DATABASE_URL}
    description: The application database, with the API request log.

pipelines:
  platform_to_warehouse:
    source: platform
    destination: warehouse
    streams:
      public.requests:
        mode: incremental
        cursor: created_at
        description: One row per API call.
        columns:
          duration_ms: { description: Time to answer., unit: milliseconds }
          organization_clerk_id: { description: Clerk organization that made the call. }
```

A Postgres database needs no OpenAPI spec: whatever it documents with comments,
enum types and foreign keys is read at discovery. The rest goes in a docs file.

## A docs file for a database or CSV source

Descriptions written under each stream make haul.yaml long, and most of the
file stops being about what a pipeline does. A source can keep them in a file
of its own:

```yaml
# haul.yaml
sources:
  platform:
    type: postgres
    url: ${env:PLATFORM_DATABASE_URL}
    docs: docs/platform.docs.yaml      # relative to haul.yaml
```

```yaml
# docs/platform.docs.yaml
tables:
  public.requests:
    description: One row per API call.
    columns:
      duration_ms: { description: Time to answer., unit: milliseconds }
      organization_clerk_id: { description: Clerk organization that made the call. }
  public.users:
    columns:
      email: { format: email }
```

It has the shape of a connector's docs file: `tables:`, keyed by the name
stream patterns use (`schema.table` for a database, the bare name for CSV
files), each with `description` and `columns`. haul.yaml then holds what a
stream does: its mode, cursor, key, and which columns land
(`docs/columns.md`). A stream may still carry `description` and `columns`,
and they win over the file.

The file is read wherever the catalog is: `discover`, `plan` and `sync`. A
table it describes that the source does not have is a warning with the
closest name, since docs outlive renames. A file that is missing or does not
parse is an error that names it.

## Semantics

A small, closed set, so tools can act on it:

| Field | Values | Meaning |
|---|---|---|
| `pii` | `email`, `phone`, `name`, `address`, `ip_address`, `other` | personal data; an email, phone or IP `format` implies it |
| `unit` | `cents`, `milliseconds`, `seconds`, `bytes`, `percent` | what a number counts |
| `format` | `email`, `uri`, `uuid`, `date_time`, `date`, `ipv4`, `ipv6`, `phone` | the shape of a text value |
| `values` | list | every value the column can take |
| `references` | `schema.table.column` (databases), `table.column` (APIs) | the column this one points to; stored in destination names |

## Connector docs from OpenAPI

```
haul connector docs connectors/clerk.yaml --openapi https://raw.githubusercontent.com/clerk/openapi-specs/main/bapi/2026-05-12.yml
```

For each stream it finds the operation by method and path, walks the success
response down to the records, and writes descriptions, formats and allowed
values for every column haul lands, including flattened child tables and
derived columns. Blocked fields are left out. The result goes to
`connectors/clerk.docs.yaml`, next to the manifest:

```yaml
generated_from: Clerk Backend API 2026-05-12 (OpenAPI)
tables:
  user_email_addresses:
    columns:
      email_address: { pii: email }
      user_id:
        description: The users row this row belongs to.
        references: users.id
```

Edit the file freely. Running the import again keeps every entry edited by
hand unless `--overwrite` is passed. `haul connector validate` warns about docs
for tables the connector does not produce. Docs for a column that was empty in
every sampled record are kept and applied when the column lands.

## Where it lands

**Warehouse comments.** Tables and columns get `COMMENT ON` with the
description, plus the semantics a person should not miss:
`What the client sent. [pii: email; references platform_public.accounts.id]`.
Comments are written only when they differ from what the warehouse holds, in
the same transaction as the data.

**Catalog tables**, in the warehouse:

| Table | One row per | Holds |
|---|---|---|
| `_haul.sources` | source | description |
| `_haul.tables` | synced table or model | kind, pipeline, source, source table, description, primary key, and for models what they read (`reads`, a JSON array) and when they last ran (`built_at`); `append_only` when a key can repeat |
| `_haul.runs` | table synced, model built, data test or failed check for deleted rows, per run | status, rows, time and error (`docs/context.md`) |
| `_haul.columns` | column | position, destination and canonical type, source column and type, description, pii, unit, format, allowed values, `refers_to`, primary key and system flags |

Rows are rewritten only when a table's metadata fingerprint changes, so a
steady sync writes nothing to them. `built_at` is the exception: every model
build stamps it, because when a model last ran is what makes `haul status`
able to call it stale.

```sql
-- Every column holding personal data, and where it came from.
select schema_name, table_name, column_name, pii, source_column
from _haul.columns where pii is not null;
```

**Models** keep their comments across rebuilds: a model whose columns did not
change is reloaded in place, and only a changed shape replaces the table and
documents it again. A documented column the model does not return is reported
as a warning.

`haul status`, `haul search`, `haul describe` and `haul check` read all of
this back for agents and people; see `docs/context.md`.
