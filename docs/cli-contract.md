# CLI contract

Rules the `haul` binary never breaks. Agents depend on them, so they are frozen
once a command ships.

## Output

- JSON on stdout whenever stdout is not a terminal, or `--json` is passed. Every
  JSON document has an `ok` boolean at the top.
- Human output is for terminals only and may change. JSON shapes only gain
  fields.
- Logs go to stderr, controlled by `HAUL_LOG` (`warn` by default).

## Exit codes

| Code | Meaning |
|---|---|
| 0 | ok |
| 1 | error, or a failed stream or test |
| 2 | authentication failed or a secret is missing |
| 3 | validation or config error |
| 4 | confirmation required; the JSON carries `confirm_command` |

## Errors

Every error is `{ "ok": false, "error": { "code", "message", "fix", "next_actions" } }`.
Manifest problems also carry a JSON `pointer` into the manifest.

## Secrets

Config and manifests reference secrets as `${env:NAME}` or `${secret:NAME}`.
Values come from the shell environment first, then from `.env` next to the
config (or `--env-file`, also `HAUL_ENV_FILE`). Empty values count as unset.
They resolve only when the source that uses them is built, so a pipeline never
needs another source's credentials. `doctor` lists the names a `.env` defines,
never the values; `connector validate` says whether each secret is set and where
it comes from. Connection details print with passwords
replaced. No command accepts a secret as an argument. Cassettes never contain
request headers.

## Commands

```
haul doctor
haul discover <source> [--pattern glob]
haul plan <pipeline>
haul run <pipeline> [--limit N] [--dry-run] [--stream name ...]
haul run --schedule <name|cron> [--limit N] [--dry-run]
haul run --all [--limit N] [--dry-run]
haul schedule list
haul state get <pipeline>
haul state reset <pipeline> [--stream s] --confirm
haul models list
haul models run [--select model ...]
haul context search <words ...> [--limit N] [--destination d | --warehouse md:<db>|file]
haul context describe <table> [--destination d | --warehouse md:<db>|file]
haul context check <file.sql|-> [--destination d | --warehouse md:<db>|file]
haul mcp [--destination d | --warehouse md:<db>|file]
haul init [--connector <name> ...] [--force]
haul connector list
haul connector eject <name> [--into <dir>]
haul connector validate <manifest>
haul connector schema
haul connector docs <manifest> --openapi <file|url> [--overwrite]
haul connector test <manifest> [--http live|record|replay] [--cassette path] [--limit N] [--stream name ...] [--update-snapshot]
```

Global flags: `--config <path>` (also `HAUL_CONFIG`), `--env-file <path>` (also
`HAUL_ENV_FILE`), `--json`.

`run --limit N` and `run --dry-run` are previews: cursors are not advanced,
replace degrades to merge, and the report carries `state_saved: false`.

`plan`, `run` and `state` open the pipeline's destination, because state lives
there (`_haul.state`, see `docs/destinations.md`). `state get` reports it as
`location`.

`run --schedule` and `run --all` run several pipelines in config order, then
rebuild the models they made stale in one pass. One pipeline failing does not
stop the others, and only the models fed by pipelines that landed rebuild. When
every failure in a group shares an exit code the group exits with it, so a group
that failed only on credentials still exits 2; a mixed result exits 1.

`schedule list` prints the cadences haul.yaml declares, derived from the
`schedule:` on each pipeline, with what each one runs and when it next fires.
A host that runs haul on a timer reads it instead of being told twice. See
`docs/schedules.md`.

`context` commands open the warehouse read-only and write nothing, so a
read-only token works; `--warehouse` needs no haul.yaml. `context check` exits 1
when the query has an error finding. See `docs/context.md`.

`mcp` serves those same three answers as MCP tools over stdio, so stdout
carries protocol messages only. See `docs/mcp.md`.

`connector list` prints the connectors haul ships, which a source uses by name
(`connector: clerk`) with no file in the project. `connector eject` writes one
into the project for a change, and the source then points at `manifest:`.

`connector test` writes to `.haul/test/<connector>/` (wiped each run) and to
`<manifest dir>/tests/snapshots/<connector>.schema.json`.

## Coming

`auth set`, `connector new --from-openapi`, `connector eval`, `connector
publish`, `preview`, `jobs`, `mcp`, `skills install`, `api`.
