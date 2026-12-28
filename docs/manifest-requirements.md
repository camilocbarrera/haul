# Manifest requirements

Fourteen requirements extracted from Clerk and Autumn before the runtime was
written, and where each one landed. All are implemented and covered by tests in
`crates/haul-source-rest`.

| # | Requirement | Where |
|---|---|---|
| 1 | POST and RPC-style endpoints with JSON bodies merged over defaults | `method`, `body`; `extract.rs` |
| 2 | Cursor pagination in the request body | `paginator: { type: cursor, in: body }`; `paginate.rs` |
| 3 | Offset pagination that stops on a short page | `paginator: { type: offset }` |
| 4 | Ordered-walk incremental that stops at the saved cursor | `incremental: { mode: ordered_walk }` |
| 5 | Time-window incremental inside the body | `incremental: { mode: filter, window }` with `{incremental.start}` |
| 6 | Parent-child streams injecting parent fields | `parent`, `{parent.<path>}` |
| 7 | Flattening arrays and maps into child tables | `flatten` with `kind: array | map` |
| 8 | Derived columns from nested paths | `derive` |
| 9 | Per-stream rate limits, Retry-After, retryable 503 | `rate_limit`, `retry`; `http/client.rs` |
| 10 | Required static headers | `headers` |
| 11 | Blocking declared in the manifest | `block`, including child-row blocks |
| 12 | Timestamp typing hints | `timestamps: { unit, fields }` |
| 13 | Three write modes | `write: merge | replace | append` |
| 14 | Delete detection | `full_refresh_every` triggers a full read with soft deletes |

Requirement 14 changed shape during the build: instead of an id-set compare
mode, a periodic full read with `replace` soft-deletes whatever disappeared.
It is one generic engine behavior that also works for Postgres cursor tables,
which compare keys as well (`docs/sync-modes.md`).

Two of these, ordered-walk incremental and map flattening, do not exist in
Airbyte's manifest today.
