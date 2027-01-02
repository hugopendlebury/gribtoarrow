# Command line

The `gribtoarrow` command reads GRIB (or Zarr) and writes tables without any Python code. Every command that reads them takes the same
`--where KEY=VALUE[,VALUE...]` filter, and the output format follows the extension of `-o` (`.csv`, `.json`, `.parquet`,
`.arrow`), or can be set with `-f`. Without `-o` the output goes to stdout as CSV, or as an aligned table for `info`.

```console
$ gribtoarrow info tests/ecmwfaifs0h.grib --where variable=2t
$ gribtoarrow convert forecast.grib2 --where variable=2t,tp --where step=0,6 -o values.parquet
$ gribtoarrow points forecast.grib2 --locations stations.csv --nearest valid -o values.csv
$ gribtoarrow points forecast.grib2 --locations stations.csv --neighbours 4 --interpolate idw -f json
```

- `info` lists one row per field (variable, level, step, valid and reference time, member, grid) without decoding values.
- `convert` writes every grid point of every field, one row each.
- `points` writes the values at the locations of a CSV file (columns `lat` and `lon`, other columns are kept). It takes the
    same options as `with_locations`: `--nearest valid`, `--max-distance`, `--neighbours`, `--interpolate idw` or `bilinear`, `--local-time`, and
    `--height` to correct the 2 m temperature for the [height of the stations](heights.md).
- `mean` writes one value for each zone: the mean over the locations of a CSV file weighted by one of its columns, or over shapes by
    area (see [Weighted averages over places](weighted.md)): `--by`, `--weight`, `--statistic sum`, `--shapes`.
- `heights` adds a column with the height of the ground to a CSV file of locations (see [Heights of stations](heights.md)): `--offline`, `--map-dir`.
- `summary` prints what the files hold and what looks odd (see [Summary of a file](summary.md)): `--format json`, `--fail-on-warning`.
- `describe` prints the columns (name and type) of a command's output without the rows, so a script or an agent can read the
    schema first: `gribtoarrow describe convert`, or `gribtoarrow describe points forecast.grib2 --locations stations.csv`.

Three options keep output small and predictable. `--limit N` writes at most N rows (a note on stderr says how many were left
out). `--key paramId --key gridType` adds the values of eccodes keys as columns of `info`. `-f jsonl` writes one JSON record per
line. A `--where` that matches nothing prints a warning, or exits 4 with `--strict`.

Every output from GRIB or Zarr starts with a `file` column, so several inputs can be told apart. The same tool runs as `python -m gribtoarrow`.
The tests use local files. To download only some messages of a remote file, use `gribtoarrow.open(url, where=...)` from Python,
which selects byte ranges through the index.

## For scripts and agents

Every command can write JSON, and the data goes to stdout while notes, warnings and errors go to stderr, so the output can be parsed as it is.
A session that starts from an unknown file:

```console
$ gribtoarrow summary forecast.grib2 -f json                       # what is in it, and what looks odd
$ gribtoarrow info forecast.grib2 --limit 5 -f jsonl               # a few fields, headers only
$ gribtoarrow describe convert -f json                             # the columns to expect, without decoding
$ gribtoarrow --error-format json points forecast.grib2 --locations stations.csv --where variable=2t --strict -f jsonl
```

The last one gives one record per location and field:

```json
{"file": "forecast.grib2", "message_id": 0, "shortName": "2t", "step": 0, "level": 2, "name": "London", "lat": 51.5, "lon": -0.13, "distance": 8.306753961423357, "nearestlatitude": 51.5, "nearestlongitude": -0.25, "value": 286.2018127441406, ...}
```

- **Format:** `-f json` is one array, `-f jsonl` one record per line, which can be read as it arrives or cut with `head`. For many rows write Parquet
    (`-o values.parquet`): whole grids are millions of rows, far too many for JSON.
- **Size:** `--where` chooses the fields before anything is decoded. `--limit N` only limits what is written.
- **Warnings:** the `diagnostics` of `summary` each have a `severity`, a stable `code` such as `mixed_editions` or `duplicate_messages`, and a `message`.
- **Errors:** with `--error-format json`, **before** the command, an error is one JSON object on stderr. The message suggests a fix where it can:

    ```json
    {"error": {"code": "usage", "message": "--columns: unknown column 'levl'; did you mean 'level'?"}}
    ```

- **No match:** a `--where` that matches nothing is only a warning, with exit status 0. Add `--strict` to make it an error.

| Exit status | Meaning |
|---|---|
| 0 | success |
| 1 | another error, such as an output file that can't be written |
| 2 | bad usage: an unknown option, column or format |
| 3 | an input that is missing or can't be read |
| 4 | `--where` matched nothing, with `--strict` |
| 5 | `summary --fail-on-warning` found a warning |

## Coming from `grib_ls`

`info` does the job of ecCodes' `grib_ls`, and needs no separate ecCodes installation:

| ecCodes | gribtoarrow |
|---|---|
| `grib_ls FILE` | `gribtoarrow info FILE` |
| `grib_ls -p packingType,bitsPerValue FILE` | `gribtoarrow info FILE --key packingType --key bitsPerValue` |
| `grib_ls -w shortName=2t FILE` | `gribtoarrow info FILE --where shortName=2t` |
| `grib_ls -j FILE` | `gribtoarrow info FILE -f json` |

`--key` adds its columns to the usual ones, where `grib_ls -p` shows only the keys you name.
