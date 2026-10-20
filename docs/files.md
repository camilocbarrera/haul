# CSV files as a source

Data does not always come from a database or an API. It arrives as an export
someone emailed, a dump from a system with no API, or a reference table a team
keeps in a spreadsheet. A `csv` source reads those files as tables, with
nothing declared twice: the header row names the columns and the values decide
their types.

```yaml
# haul.yaml
sources:
  files:
    type: csv
    path: ./data                 # a file, a directory of them, or a glob
    description: Rosters this repo keeps by hand, as files.

pipelines:
  files_to_local:
    source: files
    destination: local
```

That is the whole configuration for the usual case. A relative `path` is
resolved against haul.yaml.

| Setting | Default | What it does |
|---|---|---|
| `path` | required | A `.csv` or `.tsv` file, a directory holding them, or a glob such as `data/2026-*.csv` |
| `delimiter` | from the extension | One character, or `tab`. A `.tsv` file is tab separated, everything else comma separated |
| `infer_rows` | the whole file | Rows read to decide the column types |
| `description` | — | What the source is, for `haul describe` and the catalog |

## Files and tables

One file is one table, named after the file: `data/trainers.csv` is the table
`trainers`, and the naming policy turns that into the destination name the way
it does for any source (`docs/system-columns-and-naming.md`). A directory
takes every `.csv` and `.tsv` directly inside it, not in subdirectories. Two
files that would become the same table, such as `orders.csv` and `orders.tsv`,
are an error rather than a race.

`haul doctor` lists what the path holds, which is the fastest way to see
whether it points where you think:

```
files              source:csv       ok
  2 files at ./data
  regions (./data/regions.csv, 188 bytes)
  trainers (./data/trainers.csv, 310 bytes)
```

## Types

Every value in a CSV file is text, so each column starts able to be anything
and loses the shapes its values do not fit. What survives is the column's
type; a column whose values disagree lands as text, which is the only type
that holds them all.

| Values look like | Column lands as |
|---|---|
| `true`, `FALSE` | boolean |
| `42`, `-7` | long |
| `19.99`, `1e3` | double |
| `2026-09-20` | date |
| `2026-09-20T14:02:11Z` | timestamp with time zone |
| `2026-09-20 14:02:11` | timestamp without one |
| `{"a":1}`, `[1,2]` | json |
| anything else, or nothing | text |

Two rules keep inference from losing data rather than from being clever:

- **Only ISO dates and timestamps are recognized.** `03/04/2026` is March or
  April depending on where it was written, and haul does not choose; it stays
  text.
- **Numbers that would lose meaning stay text.** `02134` is a zip code, not
  `2134`, so a leading zero keeps the column textual. `inf` and `NaN` are not
  numbers either.

An empty field is null and narrows nothing, so a column of numbers with gaps
is still a number column.

Inference reads the whole file by default, which also counts its rows exactly.
For a file large enough that a second pass costs real time, `infer_rows: 1000`
decides the types from the first thousand rows; a value further down that does
not fit lands as null, and haul warns with the column and how many values it
was.

## How files sync

A file states no primary key, so `mode: auto` reads the whole file every run
and writes it with `replace`: rows that are gone from the file are
soft-deleted, and rows are keyed by `_haul_id`, a hash of their values. This
is what you want for an export that is rewritten each time.

A file that only grows can sync incrementally. Name a key and a cursor, and
haul filters rows as it streams:

```yaml
    streams:
      events:
        mode: incremental
        cursor: occurred_at
        primary_key: [event_id]
```

Any date, timestamp or integer column can be the cursor. A row whose cursor is
empty waits for a full read rather than landing twice, so a file with gaps in
its cursor column is better off with `mode: auto`.

## What is not read

- Remote paths. A `csv` source reads local files, which is what keeps it
  testable offline; fetch the file first, or use a REST connector.
- Compressed files, Excel workbooks and Parquet.
- Headerless files. The first line names the columns; a header cell with no
  name becomes `column_2`, and a duplicate name is an error.
- Rows with more fields than the header names, which would drop data. They
  fail with the line number. A short row leaves its remaining columns null.

A byte order mark at the start of the file is not part of the first column's
name, so files exported from a spreadsheet work as they are.
