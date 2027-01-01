# Summary of a file

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/docs/images/grib_summary_dark.png">
  <img alt="Terminal output of gribtoarrow summary tests/multi_version_multi_grids.grib: 12 messages, GRIB editions 1 and 2, centre ecmf; parameters 10u and tprate on the surface; reference time 2024-03-15, step 3 h, members 1 and 2; four regular_ll grids G1 to G4 with their sizes and lat/lon ranges; and three warnings in amber: mixed GRIB editions, four different grids, and four messages that repeat the identity of another." src="https://raw.githubusercontent.com/hugopendlebury/gribtoarrow/main/docs/images/grib_summary.png">
</picture>

Before reading values, see what a file holds. `repr` of a reader (what a notebook or the REPL shows) reads the headers only, no
values, and lists the parameters, levels, times and grids, followed by diagnostics about anything that is likely to surprise you:

```python
>>> import gribtoarrow
>>> gribtoarrow.open("tests/multi_version_multi_grids.grib")
GribReader('tests/multi_version_multi_grids.grib'): 12 messages, GRIB 1 (6), 2 (6), centre ecmf
Parameters:
  10u  10 metre U wind component (m s**-1; on surface; 6 msg)
  tprate  Total precipitation rate (kg m**-2 s**-1; on surface; 6 msg)
Levels:
  surface: 0
Times:
  reference time: 2024-03-15
  valid time: 2024-03-15 03:00
  steps h: 3
  members: 1, 2
Grids:
  G1: regular_ll 233 x 169, lat 72..30 (step 0.25), lon -13..45 (step 0.25), 3 msg, 10u
  G2: regular_ll 301 x 181, lat 55..10 (step 0.25), lon -130..-55 (step 0.25), 3 msg, 10u
  G3: regular_ll 233 x 169, lat 72..30 (step 0.25), lon 347..45 (step 0.25), 3 msg, tprate
  G4: regular_ll 301 x 181, lat 55..10 (step 0.25), lon 230..305 (step 0.25), 3 msg, tprate
Diagnostics:
  warning: messages of different GRIB editions (GRIB1: 6, GRIB2: 6); keys and names can differ between them
  warning: 4 different grids (G1: 10u; G2: 10u; G3: tprate; G4: tprate); their rows do not share coordinates
  warning: 4 message(s) repeat the identity of another (e.g. 10u level 0 step 3); the later ones may overwrite or double count
```

A `warning` is likely to make results wrong or surprising (mixed GRIB editions, several grids, duplicate messages, a rate next to
its accumulation, messages without a short name ...); a `note` is information (the same quantity under several names, an
accumulated parameter, uneven steps, several runs ...). The report follows `where`, and lists longer than 12 items are cut to
`a, b, c ... z (N)`; a file of more than 100,000 messages shows a one-line note until you ask for the summary yourself.

- `reader.summary()` (cached; it does not disturb an iteration in progress) or `gribtoarrow.summarize(path_or_reader)` returns a
    `Summary`: `print` it, or use `.parameters`, `.levels`, `.times`, `.grids`, `.diagnostics`, `.to_dict()` and `.to_tables()`
    (Arrow tables). `.format(max_items=30)` prints longer lists.
- The same report is available in a terminal, with `--format json` for scripts and `--fail-on-warning` to exit 5 when there is a
    warning (useful in a pipeline that checks its inputs):

```console
$ gribtoarrow summary tests/multi_version_multi_grids.grib
$ gribtoarrow summary forecast.grib2 --where variable=2t,tp -f json
$ gribtoarrow summary incoming/*.grib2 --fail-on-warning
```
