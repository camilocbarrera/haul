# Lineage

`haul lineage` answers one question for a warehouse: what feeds what, and how
each part is doing. It reads the `_haul` catalog through the same read-only
view `status` and `describe` use, so a read-only token works and `--warehouse`
needs no haul.yaml.

```sh
haul lineage --json                          # the whole graph, for an agent
haul lineage analytics.revenue_daily         # one table: what feeds it, what reads it
haul lineage --out lineage.html              # a page to open
haul lineage revenue_daily --out lineage.md  # a flowchart for a pull request
```

## The graph

One JSON document, the same whichever way it is written:

| Field | What it holds |
|---|---|
| `location` | Where the warehouse is. Never credentials |
| `generated_at` | When it was read (UTC) |
| `focus` | The table the graph was narrowed to, when it was |
| `counts` | `sources`, `tables`, `models`, and how many are `failing` or `stale` |
| `nodes` | Sources first, then tables and models in catalog order |
| `edges` | `{ from, to }`: `to` is fed by `from` |

A node has an `id` (`source:<name>` for a source, `schema.name` otherwise), a
`kind` and a `state`, and what `describe` knows about it: description,
pipeline, source, freshness, build time and columns with their semantics.

| `kind` | What it is |
|---|---|
| `source` | A source in haul.yaml. `source_kind` says what: `postgres`, `csv`, or a connector's name |
| `table` | A table a pipeline lands |
| `model` | A SQL model |
| `external` | Something a model reads that haul did not write, so it has no description |

| `state` | When |
|---|---|
| `ok` | A table that synced, or a model built since the last sync upstream |
| `stale` | A model built before a table it reads last synced. Fix: `haul build` |
| `failing` | A stream whose last run did not land, with the reason in `error`, and the source it comes from. Fix: `haul sync <pipeline>` |
| `unknown` | No sync or build on record |

With a table named, the graph keeps that table, everything that feeds it and
everything that reads it, directly or not: the blast radius of a change to it.
The name resolves as it does for `describe`, and `source:<name>` narrows to a
source.

## Written for a person

`--out <file>` writes a file instead of printing, and the extension picks what:

| Extension | What is written |
|---|---|
| `.md` | A heading, one line of counts, a Mermaid flowchart, and what is failing or stale with why |
| `.mmd` | The flowchart alone |
| `.html` | A page: the graph drawn left to right, search, a panel with each table's columns |
| `.json` | The document above |

The command then prints what it wrote (`written`, `format`, `counts`), so an
agent chains on it.

### On a pull request

GitHub draws Mermaid in a pull request, an issue and a README, so the `.md`
needs nothing else:

```sh
haul lineage analytics.revenue_daily --out lineage.md
gh pr comment --body-file lineage.md
```

Sources are cylinders, tables are boxes, models are rounded. A failing node is
red, a stale one amber, and the table the graph was narrowed to has a heavier
outline. Names are escaped, so a table's name cannot change the drawing.

### As a page

![The lineage page: sources on the left, the tables they land, the models built on them](../.github/assets/lineage.jpg)

`lineage.html` is one file with the graph inside it. It loads nothing from the
network, so it opens from disk, from a build artifact or from any static host,
and it can be put behind whatever sign-in a team already has. It carries table
and column names and their descriptions, never rows.

Click a node to light its whole path and read its columns; the failing and
stale counts light what each one reaches downstream; `/` searches tables and
columns; `Esc` clears. Ages are measured from `generated_at`, so a saved page
says how old the data was when it was written, not how old the file is.

![What a failing source reaches: its tables and every model downstream](../.github/assets/lineage-failing.jpg)

A source shows its own mark when haul.yaml says what it is (`postgres`, a
connector's name, a manifest named for its API) and a plain glyph otherwise.
The marks are from Simple Icons (CC0); each belongs to its owner.

## Changing the page

The page is a small React app in `web/lineage`, built into one file that the
binary embeds (`crates/haul-cli/assets/lineage.html`). The built file is
committed, so building haul needs no Node.

```sh
cd web/lineage
pnpm install --ignore-workspace
pnpm dev      # the page over a sample graph with every kind and state
pnpm build    # type-check, build, and copy the file to where haul embeds it
```

`scripts/check.sh` rebuilds it and fails when the committed file is not what
the source builds.
