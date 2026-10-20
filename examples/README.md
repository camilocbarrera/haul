# The example project

A haul project that runs with no credentials. It syncs an open API and two CSV
files into a local DuckDB file, then builds two SQL models over both.

```sh
haul doctor                  # the sources and the warehouse
haul sync --all --limit 60   # both pipelines: two files, and 60 Pokémon
haul build                   # materialize the models
haul status                  # what landed, what is stale
```

Drop `--limit` and the run takes about two and a half minutes: the whole
catalog is 1,351 Pokémon and one call each, and the models rebuild as part of
the run rather than needing `haul build` after it. `--limit` makes a run a
preview, so it lands rows without recording state or touching models.

Everything lands in `haul.duckdb` next to this file. Delete it to start over.

## What is here

| File | What it is |
|---|---|
| `haul.yaml` | Two sources, one destination, two pipelines, and where the models live |
| `data/trainers.csv` | A roster someone keeps by hand: text, an integer, a date and a boolean |
| `data/regions.csv` | A second file, so the folder is two tables |
| `models/pokemon_by_type.sql` | One row per type: how many Pokémon carry it, and how heavy they are |
| `models/trainer_picks.sql` | One row per trainer, joining the roster to the API and to the model above |

`trainer_picks` is the one worth reading. A file a team keeps by hand and a
public API join like any two tables once both have landed, and haul reads the
lineage back across both:

```sh
haul describe analytics.trainer_picks
```

```
analytics.trainer_picks  model  built 2026-09-21T01:39:31Z  fresh
reads  files.trainers, files.regions, pokeapi.pokemon, pokeapi.pokemon_types, analytics.pokemon_by_type
```

## Things worth trying

```sh
haul plan pokeapi_to_local             # what a sync would do, before it does it
haul discover files                    # the columns and types the files imply
haul build -s +trainer_picks           # that model and everything it reads
haul search "how heavy is a pokemon"   # which table answers a question
haul models compile -s trainer_picks   # the SQL it runs, with source() and ref() resolved
```

Add a row to `data/trainers.csv`, run `haul sync files_to_local`, and the
models that read the file rebuild on their own. Widen a column in the file and
the warehouse column widens with it rather than breaking.

## Making it yours

- Point `files.path` at a folder of your own CSVs (`docs/files.md`).
- Swap `pokeapi` for a connector that needs a key: `haul connector list` shows
  what ships, and `docs/manifest.md` is how to write one.
- Add a Postgres source: the block is in `haul.yaml`, commented out.
