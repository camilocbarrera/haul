# Schedules

A pipeline says how often it runs, next to everything else it says about itself:

```yaml
pipelines:
  platform_to_warehouse:
    source: platform
    destination: warehouse
    schedule: hourly

  autumn_to_warehouse:
    source: autumn
    destination: warehouse
    schedule: "0 3 * * *"
```

`schedule:` takes a shorthand or a five-field cron expression. The shorthands are
`hourly`, `daily`, `weekly` and `monthly`, with or without a leading `@`. Everything else
is cron: minute, hour, day of month, month, day of week, with `*`, ranges, lists, steps,
and names for months and weekdays. A pipeline with no `schedule:` runs only when named.

**Times are UTC.** A schedule means the same instant on a laptop and on a deployed
worker, so the two never disagree about when an hour turned.

## Pipelines that share a cadence run together

Anything writing the same cron is one schedule:

```
$ haul schedule list
schedule    cron       next run (UTC)        pipelines                                 then models
hourly      0 * * * *  2026-09-17T15:00:00Z  platform_to_warehouse, clerk_to_warehouse  api_calls, team_orgs, org_profiles
daily-0300  0 3 * * *  2026-09-18T03:00:00Z  autumn_to_warehouse                        org_billing, org_profiles

run only when named: backfill_to_warehouse
```

You do not write that grouping, and you do not write the models column. haul works out
which models each group makes stale from the `{{ source() }}` and `{{ ref() }}` calls in
the model files, so the answer cannot drift from the models themselves.

A model reading both a fast source and a slow one appears under both schedules, as
`org_profiles` does above. That is what you want: it refreshes every hour with its fast
input, and once more after the slow input lands.

A schedule's name is the shorthand its cron matches, or a description of it
(`daily-0300`, `every-15m`, `hourly-30`). Two cadences that would describe themselves the
same way get a number, so a name always points at one schedule.

## Running one

```sh
haul sync --schedule hourly      # those pipelines in order, then their models, once
haul sync --schedule "0 3 * * *" # the same, named by the cron itself
haul sync --all                  # every pipeline, scheduled or not, then the models
haul sync platform_to_warehouse  # one pipeline, and the models it makes stale
```

A group runs its pipelines in config order. **One failing pipeline does not stop the
others**: a source that is down should not cost the rest of the group an hour of
freshness. The report says which ones landed and why the others did not, and only the
models fed by pipelines that actually landed rebuild.

```
$ haul sync --all
schedule all

pipeline           status         streams  read    written  took
platform_to_...    ok             3        250534  250534   2479 ms
autumn_to_war...   did not start  -        -       -        -

autumn_to_warehouse: connector autumn: variable AUTUMN_SECRET_KEY is not set
  fix: Add `AUTUMN_SECRET_KEY=...` to ./.env, or export it in the shell.

model                   status  rows  took
analytics.api_calls     ok      4821  120 ms
analytics.team_orgs     ok      12    8 ms
```

Models rebuild once per group run, not once per pipeline, so a model fed by two pipelines
in the same schedule is built a single time.

Exit codes follow the usual contract. When every pipeline in a group failed for the same
reason the group exits with that reason's code, so a run that failed only on credentials
still exits 2. A mixed result exits 1.

## Running haul on a timer

haul does not run itself. It tells a host what to run and when, and the host provides the
timer. `haul schedule list --json` is the contract:

```json
{
  "ok": true,
  "schedules": [
    {
      "name": "hourly",
      "cron": "0 * * * *",
      "pipelines": ["platform_to_warehouse", "clerk_to_warehouse"],
      "next_run_at": "2026-09-17T15:00:00+00:00",
      "models": ["api_calls", "team_orgs", "org_profiles"]
    }
  ],
  "unscheduled": ["backfill_to_warehouse"]
}
```

A host registers one timer per entry, firing `haul sync --schedule <name>`. Adding a
pipeline to haul.yaml, or changing how often one runs, changes what the host registers on
its next deploy, with nothing to keep in step by hand.

Nobody watches a timer, so give haul an address to post to when a run breaks: see
[alerts.md](alerts.md).

For plain cron, the same thing by hand:

```cron
0 * * * *  cd /srv/warehouse && haul sync --schedule hourly --json >> /var/log/haul.log 2>&1
0 3 * * *  cd /srv/warehouse && haul sync --schedule daily-0300 --json >> /var/log/haul.log 2>&1
```
