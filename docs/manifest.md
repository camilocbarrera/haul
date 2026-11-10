# REST connector manifests

A connector is one YAML file. `haul connector schema` prints the full JSON
Schema; this page is the short version plus the loop for writing one.

## The ones haul ships

`haul connector list` shows them. A source uses one by name, and the project
needs no file:

```yaml
sources:
  clerk:
    type: rest
    connector: clerk      # reads CLERK_SECRET_KEY
  pokeapi:
    type: rest
    connector: pokeapi    # an open API: no credentials at all
```

`pokeapi` is the one to try first: `examples/` syncs it and builds models over
it without an account anywhere.

They are compiled into the binary, so an installed haul already has them and a
release pins them. To change one, `haul connector eject clerk` writes it into
`connectors/` and the source points at `manifest:` from then on. Everything
below is how to write your own.

## The loop

```
haul connector validate connectors/<name>.yaml          # offline: structure, templates, keys, secrets
haul connector test connectors/<name>.yaml --http replay # offline: cassette -> scratch DuckDB -> report
export <NAME>_SECRET_KEY=...                            # never in the manifest, never in chat
haul connector test connectors/<name>.yaml --http record # live, writes the cassette (use a dev instance)
haul connector test connectors/<name>.yaml --http replay # deterministic from now on
```

Every error carries a JSON pointer into the manifest and a fix. A test report
lists per stream: rows, requests, pages, retries, parent calls, final cursor;
per table: rows and column types; expectation checks; and a schema snapshot
diff. A changed snapshot fails the test until accepted with
`--update-snapshot`.

## Shape

```yaml
version: 1
name: clerk                       # lowercase; default destination namespace
base_url: https://api.clerk.com/v1
auth: { type: bearer, token: "${secret:CLERK_SECRET_KEY}" }   # or api_key (header|query), basic
headers: { Clerk-API-Version: "2026-05-12" }

defaults:                         # every stream inherits these, and may override all but retry
  method: GET                     # or POST
  records: data                   # path to the record array: $, data, data.items
  paginator: { type: offset, limit_param: limit, offset_param: offset, page_size: 500 }
  rate_limit: { rps: 50, respect: [x-ratelimit-reset] }   # Retry-After is always honored; see below
  retry: { max_attempts: 6, on_status: [429, "500-599"], backoff: exponential }
  timestamps: { unit: epoch_ms, fields: ["*_at", expiration] }
  block: [private_metadata]       # removed before data leaves the extractor
  on_status: { "402": skip }      # skip | fail | retry

streams:
  users:
    path: /users
    params: { order_by: "-updated_at" }
    primary_key: id
    incremental: { mode: ordered_walk, cursor: updated_at }
    full_refresh_every: 24h       # periodic full read soft-deletes rows gone at the source
    flatten:
      email_addresses: { table: user_email_addresses, primary_key: id, parent_key: user_id }
```

## Paginators

| type | needs | stops when |
|---|---|---|
| `none` | nothing | after one request |
| `offset` | `limit_param`, `offset_param`, `page_size` | a page is shorter than `page_size`, or `total_path` is reached |
| `page` | `page_param`; optional `limit_param`, `page_size`, `start_page` | an empty page, a page shorter than `page_size` (when set), or `total_path` is reached |
| `cursor` | `cursor_param` and `cursor_path` (response) or `cursor_from_last` (last record field) | the cursor is null or empty, `has_more_path` is false, or the cursor repeats |
| `link_header` | optional `limit_param`, `page_size` | no `rel="next"` link |

`in: body` puts paginator parameters in the JSON body; `link_header` always
uses the query string. A stream-level `paginator` with only some fields, such
as `{ page_size: 100 }`, overrides those fields of the default.

`params` always go in the query string, for `POST` as well as `GET`; a `POST`
sends its `body` as JSON.

## Rate limits and retries

`rate_limit.rps` in `defaults` is one budget the streams share; a stream with
its own `rate_limit` gets a separate budget. `rate_limit.respect` (headers
that say when to try again) and `retry` apply to the whole connector and are
read from `defaults` only. `Retry-After` is always honored.

## Incremental

- `ordered_walk`: the endpoint returns records newest first by `cursor`.
  Reading stops at the first page containing records older than the saved
  cursor. Writes merge.
- `filter`: the endpoint filters by `cursor`. Put `"{incremental.start}"` and
  `"{incremental.end}"` in `params` or `body`. Optional `start` (first run),
  `window` (split long ranges; a range that would need more than 10,000
  windows is read as one), `lookback`, `format` (`epoch_s`, `epoch_ms`,
  `epoch_us`, `iso8601`, `date`; defaults to the stream's `timestamps.unit`).

`lookback` re-reads a margin behind the saved cursor for timestamp cursors;
integer and text cursors resume exactly where they stopped.

`write: replace` is rejected on incremental streams, because it would
soft-delete everything the increment did not read. Use `full_refresh_every`.

## Templates

`{parent.<path>}`, `{incremental.start}`, `{incremental.end}`, `{now}` in
`path`, `params`, `body`, and `headers` on `defaults` or a stream. Top-level
`headers` take only `${secret:NAME}` and `${env:NAME}`. A string that is exactly one template
keeps the value's JSON type; a template with no value drops its key.
`${secret:NAME}` and `${env:NAME}` resolve from the environment.

## Records to tables

Order: `derive` (copy nested values to top-level columns), then `block`, then
`flatten`. Top-level fields become columns; nested objects and arrays become
JSON columns unless flattened.

- `flatten` array: one child row per element, with `parent_key` columns holding
  the stream's primary key, and `index_column` for position.
- `flatten` map: one child row per key, the key in `key_column`.
- `parent`: another stream whose records drive this one, one call per parent
  record, `{parent.<field>}` available in templates.
- `block: [field.nested]` removes nested fields; `block: [<flatten field>.x]`
  removes `x` from that field's child rows.

Timestamps: numbers in `timestamps.fields` are epoch values in `unit`; RFC 3339
strings in those fields and in the incremental cursor are parsed. Types widen
across records and runs and never narrow.

## Docs

Each stream takes a one-line `description`. Column docs live next to the
manifest in `<name>.docs.yaml`, usually generated with `haul connector docs
<manifest> --openapi <spec>` and then edited by hand. See `docs/metadata.md`.

## Tests

```yaml
tests:
  cassette: tests/cassettes/clerk.json    # relative to the manifest
  limit: 1000                             # rows per stream in `connector test`
  redact: [email_address, first_name]     # hashed when recording
  expect:
    users: { min_records: 1, min_pages: 1, cursor_advances: true }
    api_keys: { min_parent_calls: 1 }
```

A child stream's requests and pages include the calls spent reading its
parents, so `min_pages` on a child counts those too. `waited_ms` in the test
report counts waits before retrying a status, not rate-limit pacing.

Cassettes never store request headers, so credentials never reach them; query
parameters that carry API keys are replaced with `REDACTED`. Record against a
development instance: redaction covers the fields you list, not every field
that could be personal.
