# Command line

The `gribtoarrow` command reads GRIB (or Zarr) and writes tables without any Python code. Every command takes the same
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
    same options as `with_locations`: `--nearest valid`, `--max-distance`, `--neighbours`, `--interpolate idw` or `bilinear`, and `--local-time`.
- `summary` prints what the files hold and what looks odd (see [Summary of a file](summary.md)): `--format json`, `--fail-on-warning`.
- `describe` prints the columns (name and type) of a command's output without the rows, so a script or an agent can read the
    schema first: `gribtoarrow describe convert`, or `gribtoarrow describe points forecast.grib2 --locations stations.csv`.

Three options keep output small and predictable. `--limit N` writes at most N rows (a note on stderr says how many were left
out). `--key paramId --key gridType` adds the values of eccodes keys as columns of `info`. `-f jsonl` writes one JSON record per
line. A `--where` that matches nothing prints a warning, or exits 4 with `--strict`.

Exit status: 0 success, 1 another error (such as an output file that can't be written), 2 bad usage, 3 an input that
is missing or can't be read, 4 nothing matched with `--strict`, 5 `summary --fail-on-warning` found a warning. With `--error-format json` (given before the command) errors go to
stderr as `{"error": {"code": ..., "message": ...}}`.

Every output starts with a `file` column, so several inputs can be told apart. The same tool runs as `python -m gribtoarrow`.
The tests use local files. To download only some messages of a remote file, use `gribtoarrow.open(url, where=...)` from Python,
which selects byte ranges through the index.

## Coming from `grib_ls`

`info` does the job of ecCodes' `grib_ls`, and needs no separate ecCodes installation:

| ecCodes | gribtoarrow |
|---|---|
| `grib_ls FILE` | `gribtoarrow info FILE` |
| `grib_ls -p packingType,bitsPerValue FILE` | `gribtoarrow info FILE --key packingType --key bitsPerValue` |
| `grib_ls -w shortName=2t FILE` | `gribtoarrow info FILE --where shortName=2t` |
| `grib_ls -j FILE` | `gribtoarrow info FILE -f json` |

`--key` adds its columns to the usual ones, where `grib_ls -p` shows only the keys you name.
