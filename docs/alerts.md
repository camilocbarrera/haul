# Alerts

haul says when a sync, a model or a data test breaks, and once more when it
works again. Add the address to post to, as a reference to a variable:

```yaml
alerts:
  url: ${secret:HAUL_ALERTS_URL}
```

```sh
# .env, never committed
HAUL_ALERTS_URL=https://hooks.slack.com/services/...
```

```sh
haul alerts test      # sends one message now
```

Run that once: an alert nobody receives is worse than none. `haul doctor` says
which host messages go to, and whether the variable is set.

## What arrives

```
haul: 2 broke, 1 fixed

Broke:
- app_to_warehouse / public.users: permission denied for table users
- test unique_app_public_users_id: found 3

Fixed:
- model analytics.org_overview

`haul history --failed` has the details.
```

One command sends one message at most, whatever it ran: the streams, the models
rebuilt after them, or the tests. `haul sync` (with `--schedule` and `--all`),
`haul build` and `haul test` send alerts. Previews (`--limit`, `--dry-run`)
never do, and neither does a mistake in what was typed, such as a selector that
matches nothing.

## When

A failure is news once. haul compares each run with how the same stream, model
or test ended last time, from `_haul.runs`, so an hourly sync that stays broken
for a day sends two messages, one when it breaks and one when it is fixed.

```yaml
alerts:
  url: ${secret:HAUL_ALERTS_URL}
  when: every         # a message for every run with a failure in it
```

| `when` | Sends |
|---|---|
| `change` (default) | when something breaks, and when it works again |
| `every` | the same, and every run where something is still failing |

A check for deleted rows that fails is told on its own, as
`app_to_warehouse / public.users, deletes`. The new rows landed and the run is
`ok`, but rows deleted at the source still count until a check works. See
[sync-modes.md](sync-modes.md#rows-deleted-at-the-source).

What was skipped says nothing: a model skipped because one before it failed
neither broke nor was fixed. A data test with `severity: warn` never alerts.

When the warehouse itself cannot be opened there is no history to compare with,
so every run says so until it opens again, and no message says that it did.

## Where

| The address is at | It gets |
|---|---|
| Slack (`hooks.slack.com`) | an incoming webhook's `text` |
| Discord (`discord.com`) | a webhook's `content`, cut at the 2,000 characters Discord takes |
| anywhere else | the JSON below |

```json
{
  "text": "haul: 1 broke\n\n...",
  "broke": [
    {
      "run_id": "20261227090000_1a2b3c4d",
      "kind": "sync",
      "pipeline": "app_to_warehouse",
      "stream": "public.users",
      "schema": "app_public",
      "table": "users",
      "status": "failed",
      "mode": "incremental",
      "started_at": "2026-12-27T09:00:00Z",
      "duration_ms": 412,
      "error_code": "extract",
      "error": "permission denied for table users"
    }
  ],
  "fixed": [],
  "still_failing": []
}
```

Each entry is a run as `haul history --json` prints it
([context.md](context.md#history)), without what is empty. Under `fixed` it is
the failure that ended. Anything
that takes a POST can receive it: a pager, an automation tool, a function of
your own. A service that wants its own format needs one of those in between.

## What to know

- **The address is a secret.** Whoever has it can post there, so haul.yaml takes
  a reference and refuses the address itself. haul prints its host and nothing
  more.
- **Messages carry error messages**, and a database can quote a value in one,
  such as the text it could not turn into a date. Send alerts where people may
  see that.
- **An alert never changes a run.** It goes out after the report, with 10 seconds
  to answer and two more tries when the receiver is busy or out of reach. When
  it cannot be sent, haul warns on stderr, and the exit code stays the run's own.
- **haul can only speak while it runs.** A timer that never fired, or a machine
  that went down mid-sync, sends nothing. `haul status` shows what is late, and a
  heartbeat monitor on the timer covers the rest.
