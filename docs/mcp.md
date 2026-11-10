# MCP

`haul mcp` serves search, describe and check as MCP tools over stdio, so an
agent working in a dashboard or an app reaches the warehouse's meaning as tools
rather than by shelling out. The tools carry the same names as the commands,
run the same logic, answer the same JSON, and open the same read-only
connection: nothing they expose can write.

```sh
haul mcp --warehouse md:warehouse --env-file .env.local
haul mcp                                  # in a haul project, the destination models run in
```

## Tools

| Tool | Takes | Answers |
|---|---|---|
| `search` | `query`, `limit` (default 8) | which tables and models answer a question, models first, with the columns that matched |
| `describe` | `table` | what one table is, what each column means, where it comes from, how fresh it is, what reads it |
| `check` | `sql` | whether one SELECT plans, reads models rather than raw tables, filters deleted rows, or touches personal data |

Every tool is marked read-only and closed-world. A tool that fails answers
with `isError` and the same `{ code, message, fix }` the CLI prints, so the
model reads the fix instead of guessing: a misspelled table comes back with the
name it probably meant.

On `initialize` the server sends instructions telling the model to search,
describe, then check before writing SQL, and to prefer models over the synced
tables they are built from.

## Registering it

With Claude Code, from the repo the agent works in:

```sh
claude mcp add haul -- haul mcp --warehouse md:warehouse --env-file .env.local
```

Any MCP client works the same way: the command is `haul mcp`, the transport is
stdio. A read-only MotherDuck token is enough. `--env-file` reads
`MOTHERDUCK_TOKEN` from a file the repo already has, so no token ends up in the
client's config.

## What it costs to keep open

The warehouse is opened once when the server starts, and the catalog is read
again when it is older than a minute, so a sync during a session shows up
without restarting the client. Queries are parsed and planned, never run.
