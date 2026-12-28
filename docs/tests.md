# Data tests

A data test is a SELECT that returns the rows breaking a rule. It passes when it
returns none.

```
haul test                               # everything
haul test -s org_overview               # the tests on one model
haul test -s source:clerk               # the tests on what a source lands
haul test --exclude nobody_joined_late  # all but one
```

It exits 1 when a test fails or cannot run, so a schedule or CI stops on it.

## What you get without writing anything

haul knows things about the tables it syncs and builds, and checks them:

| It knows | It checks | When broken |
|---|---|---|
| the primary key, or an incremental model's `unique_key` | `unique` over the key, `not_null` on each of its columns | fails |
| the values a column may hold (`values`) | `accepted_values` | warns |
| the column it refers to (`references`) | `relationships`, when both tables are synced | warns |

A broken key fails because merges rely on it. Values and references belong to the
source, which can add one any day, so those only warn. Left out:

- rows deleted at the source;
- `unique` on a table written with `append`, which repeats keys by design;
- list and JSON columns, whose documented values describe their members.

Values and references come from connector docs, database comments, a source's
`docs:` file or haul.yaml: see `docs/metadata.md`.

## In YAML, as dbt writes them

Tests you write need a `models:` section in haul.yaml, which says where the files
are and which destination they run in (`docs/models.md`). They go in any `.yml`
file under the models directory:

```yaml
version: 2

models:
  - name: org_overview
    description: One row per organization.
    columns:
      - name: org_id
        description: The Clerk organization id.
        data_tests:
          - unique
          - not_null
          - relationships:
              arguments: { to: ref('org_identity'), field: org_id }
      - name: plan
        data_tests:
          - accepted_values:
              arguments: { values: [free, pro] }
              config: { severity: warn }

sources:
  - name: clerk
    tables:
      - name: organizations
        columns:
          - name: id
            data_tests: [unique]
```

- `tests:` works in place of `data_tests:`, and arguments may sit directly under
  the test, without `arguments:`.
- `config:` takes `severity` (`error` or `warn`), `where` (a SQL condition on the
  rows to look at) and `enabled`. `tags`, `meta` and `store_failures` are
  accepted and change nothing. Any other setting is an error, because ignoring
  one such as `error_if` would change what passes.
- A model or source table is described in one place. Two entries for it are an
  error, as in dbt.
- `name:` gives a test its own name. Otherwise it is
  `<test>_<table>_<column>`.
- A test written here on a synced table replaces the one haul derives, so
  `enabled: false` switches a derived one off. A written test sees every row,
  deleted ones too, as it would in dbt; add `where: _haul_deleted is not true` to
  leave them out.
- Descriptions land on the model and its columns, like the ones in its own
  header, which win when both say something.

## In SQL

A `.sql` file under `tests/` is one test, named after the file:

```sql
-- tests/no_negative_invoices.sql
{{ config(severity='warn') }}
select * from {{ ref('invoices') }} where total < 0
```

`tests:` under `models:` in haul.yaml changes the directory.

## Your own tests, used by name

A `{% test %}` block defines a test to use in YAML on any column:

```sql
-- tests/generic/at_least.sql
{% test at_least(model, column_name, min=0) %}
select * from {{ model }} where {{ column_name }} < {{ min }}
{% endtest %}
```

```yaml
      - name: seats
        data_tests:
          - at_least:
              arguments: { min: 1 }
```

The body can use its parameters, `ref()` and `source()`. `{# comments #}` are
fine. A file with other template code, such as `{% if %}` or a macro, is reported
as a test that could not run.

## Reading the result

| Status | Means |
|---|---|
| `pass` | nothing breaks the rule |
| `warn` | something does, and the test only warns |
| `fail` | something does |
| `error` | the test could not run: a typo, a model that is not built |

A test that cannot run is reported next to the others and hides none of them.
`failures` counts rows, or groups of rows for `unique` and `accepted_values`, as
dbt does.

Each result that is not a pass carries `sql`, the query that returns the bad
rows. The report never carries the rows, which may hold personal data. When the
warehouse refuses a query its message is passed on as it is, and can quote a
value.

Every result is kept in `_haul.runs`. `haul history --failed` shows what went
wrong and when, and `haul history --kind test` shows the tests that passed too.

## Moving to or from dbt

The files are dbt's own, so they run in either. Differences to know:

- dbt finds source tables through a `schema:` on each source in YAML; haul reads
  that from haul.yaml. Keep `schema:` in the file and both are happy.
- A database table is `source('platform', 'public.users')` in haul and
  `source('platform', 'users')` in dbt.
- Packages such as `dbt_utils` are not read. A test from one is reported as
  `error`, with the file to define it in.
- The tests haul derives by itself exist only in haul. Write them in YAML to
  take them along.
