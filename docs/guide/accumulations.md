# Accumulations, time means and extremes

Precipitation, radiation and other accumulated fields cover a window of the run (`start_step` .. `step`; the `startStep` and
`step` columns), and producers choose different windows:

- ECMWF accumulates from the start of the run (`0-1, 0-2, ...`).
- GFS and GEFS accumulate in 6 hour buckets (`0-3, 0-6, 6-9, 6-12`), one file per step.
- HRRR has both run totals and hourly windows in one file.

`with_derived` adds the amount in each window to what a reader yields, whatever the source stores:

```python
import gribtoarrow as gta

reader = gta.open("gfs.t00z.pgrb2.0p25.f012").with_derived(gta.deaccumulated("tp"))
for field in reader:              # ... tp 6-12 (the file's message), then tp 9-12 (derived), ...
    print(field.variable, field.start_step, field.step, getattr(field, "derived", False))

reader.to_parquet("out/")         # the messages and the derived fields together, streamed

gta.open("ecmwf.grib2").with_derived(
    gta.deaccumulated("tp", interval=6),                       # 0-6, 6-12 ...
    gta.deaccumulated("tp", rate=True),                        # avg_tprate, kg m**-2 s**-1
    gta.averaged("tcc"),                                       # time-weighted means of avg fields
    gta.averaged("2t", interval=24, method="both"),            # daily avg_2t and midrange_2t (below)
    gta.combined_extremes("mx2t", interval=24),                # max of the max fields in each day
    original="drop",                                           # yield the derived fields in place of their inputs
).to_table()

hourly = gta.deaccumulate("ecmwf.grib2", "tp")                 # one table of the derived fields only
totals = gta.deaccumulate(["gfs.f003", "gfs.f006", "gfs.f009", "gfs.f012"], "tp", cumulative=True)
```

- **How it works.** When iteration starts, the reader reads the headers (by byte offset, decoding nothing) and plans
    each window as a sum of fields of the same variable, level, member, grid and run:
    - Within a bucket, each window minus the previous one is the amount between their ends: `value - lag(value)` on
        whole fields, which line up point by point.
    - The first window of a bucket is an amount already, and a window the file has (HRRR's `1-2`) is used directly.
- **Streaming.** Each derived field is yielded right after the message its window ends on. It decodes its inputs
    only when its data are asked for, through random access, so nothing is held between fields. `map`, `to_table` and
    `to_parquet` decode derived fields in parallel like any message, and locations, shapes and conversions apply.
- **One file per step.** A window needing a field this file lacks (GFS `f012` needs `6-9` from `f009`) looks in the
    same directory: GRIB files whose first message is of the same run and centre are scanned (their headers are cached),
    matched by metadata rather than file name. The files of other runs are ignored. `search="file"` keeps to this file;
    `search=[paths]` names the files to use.
- **Remote files (`from_url`).** The headers come from the index, so a window's other fields are found without
    downloading anything else:
    - The rest of the file's index is searched first: `where=` may select only the `6-12` bucket, and the `6-9` row
        of the same variable and level is fetched by range when needed.
    - `search=` names other URLs, or a pattern with `{step}` (`".../gfs.t00z.pgrb2.0p25.f{step:03d}"`) for one file
        per step. Only their indexes are read, and only the rows of the same run, variable, level and member are
        fetched. Steps that were not published are gaps.
    - NCEP `.idx` files give each field's window (`6-9 hour acc fcst`); with an ECMWF `.index` the rows of the same
        `param` are fetched and their windows read from the GRIB headers.

    ```python
    url = "https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.20261208/00/atmos/gfs.t00z.pgrb2.0p25.f012"
    reader = gta.GribReader.from_url(url, where={"variable": "APCP", "forecast": "6-12 hour acc fcst"})
    reader.with_derived(gta.deaccumulated("tp", interval=3), search=url.replace("f012", "f{step:03d}"))
    ```
- **Overlapping windows.** Files holding both run totals and buckets (HRRR, GFS 0.25°'s `0-12` next to `6-12`) are
    cut into the finest windows the fields give, each from the cheapest difference. Two fields with the same end count
    too: an HRRR file read alone gives its last hour (`5-6`), and `0-5` is `0-6` minus `5-6`. A window the source has
    whole (a run total for `cumulative=True`, a bucket for `interval=`) is used as it is rather than added up from
    shorter ones, whose packing errors would add up.
- **Gaps.** A difference is never taken across a missing step. A window which can't be computed raises when iteration
    starts, listing the missing windows; `on_gap="null"` yields it with null values and `on_gap="skip"` leaves it out.
    `deaccumulate([files])` also checks that the windows of all the files tile.
- **The derived fields:**
    - They have `derived = True`. Tables get a `derived` column (after `datetime`), and derived rows have a null
        `message_id`.
    - With `original="retain"` (the default), a window which is a message of the file (a GFS `0-3`) is yielded once, as
        the message.
    - They keep the `shortName` / `paramId` of the source, since the window says what they are, except rates (below).
        `short_name=`, `param_id=` and `units=` change them.
- **Rates.** `rate=True` divides each amount by its window. For the common accumulations it gives ecCodes'
    time-mean rate parameter, in that parameter's units: `tp` gives `avg_tprate` (235055) in kg m**-2 s**-1 (mm/s:
    a `tp` in m is x 1000), `ssrd` gives `avg_sdswrf` (235035) in W m**-2, `ewss` gives `avg_iews` in N m**-2. Their
    `stepType` is `avg`, as ecCodes has it.
    - **Which variables.** 43 accumulations: ECMWF water amounts in m (`tp`, `cp`, `lsp`, `sf`, `ro`, `e` ...), NCEP
        ones in kg m**-2 (`tp`, `acpcp`, `ncpcp` ...), energy in J m**-2 (`ssrd`, `strd`, `ssr`, `slhf`, `sshf`,
        `tisr` ...) and stresses. They are matched by `paramId`, which fixes the units, and listed in
        `gribtoarrow/_rates.py`. A test checks each name, unit and step type against the ecCodes the package is built
        with.
    - **Other variables** keep their name and give their units per hour (`X h**-1`).
    - **Names.** `short_name=` / `param_id=` / `units=` rename a rate but don't change its values.
    - `to_numpy_grid()`, `to_xarray()` and `to_geotiff()` work as for a message, laid out on the end field's grid. The
        window is in the attrs (`GRIB_startStep`, `GRIB_stepType`) and the GeoTIFF band tags, for messages too.
- **Missing points.** A point missing in any field of a window (a bitmap, e.g. a land / sea mask) is missing in the
    window, never the difference of two placeholders: `get_data()` and locations give null there, as for a message,
    and `to_numpy_grid()` gives NaN. A window whose fields all have the point stays
    known: with the point missing at step 4 only, `3-6` is `0-6` minus `0-3`. The `missing` setting replaces the nulls
    of the output only (`"file"` gives null: a window has no marker).
- **Negative amounts.** Packing noise makes small negative differences. With the default `clip_negative="auto"`
    these are set to 0 for variables which can't be negative (`tp`, `cp`, `sf`, `ssrd` ...), but not for fluxes such
    as `slhf`.
- **Means and extremes.** `averaged` works on `mean x window length`, so the GFS mean over 9-12 h is
    `(6 * avg(6-12) - 3 * avg(6-9)) / 3`. A max / min window can only be combined from the windows inside it, so
    `combined_extremes` needs `interval=` or `cumulative=True`.
- **Mean temperature (and other instantaneous variables).** `averaged` / `time_mean` give two kinds of mean;
    `method=` picks one or both:

    ```python
    daily = gta.time_mean("ecmwf.grib2", "2t", interval=24)                      # avg_2t: the time mean
    gfs = [f"gfs.t00z.pgrb2.0p25.f{step:03d}" for step in range(0, 25, 3)]
    daily = gta.time_mean(gfs, "2t", interval=24, method="midrange")              # midrange_2t: (max + min) / 2
    daily = gta.time_mean("ecmwf.grib2", "2t", interval=24, method="both")       # both, told apart by shortName
    ```

    - **`method="time"`** (the default) averages the instantaneous fields of a named variable (`2t` every hour) by
        the trapezoidal rule: each time between two steps counts the mean of their values, so uneven steps (hourly,
        then 3 hourly) weigh by the time they cover. The result is ecCodes' time-mean parameter where there is one
        (`2t` gives `avg_2t`, 228004; 23 variables, listed in `gribtoarrow/_means.py` and checked against ecCodes), in the
        same units, `stepType` `avg`. A window needs a field at its start and its end; a missing step inside it is
        bridged linearly.
    - **`method="midrange"`** gives `(max + min) / 2` of the variable's max and min fields over each window: for `2t`
        ECMWF `mx2t`, `mx2t3`, `mx2t6`, `mx2t24` with their `mn2t*`, and NCEP `tmax` / `tmin`. `extremes=("max name",
        "min name")` names them for another variable. Many climate records and degree-day calculations use this
        convention, and it is the only mean a source holding only max / min fields gives. It is not the time mean,
        though, and how far apart they are depends on the shape of the day's curve. It is named `midrange_<variable>`
        with a null `parameterId` (no ecCodes parameter is a midrange), `stepType` `midrange`.
    - **Days.** `interval=24` windows start at the run's start: UTC days for a 00 UTC run, not local days.
- **Degree days.** `degree_days("2t", kind="heating" | "cooling" | "both", base=18.0, base_units="degC" | "degF" | "K",
    method="time" | "midrange")` and `time_degree_days` / `time_degree_days_fields` turn each daily mean `T` into
    `max(0, base - T)` (heating) or `max(0, T - base)` (cooling), for every kind of source:

    ```python
    hdd = gta.time_degree_days("ecmwf.grib2", "2t", kind="heating")                             # hdd_2t, base 18 degC
    cdd = gta.time_degree_days(gfs, "2t", kind="cooling", base=65, base_units="degF", method="midrange")   # cdd_2t
    ```

    The windows must be exactly 24 hours (`interval=24` of hourly steps, the default), the mean is that of
    `method=` as above, and the source must be in K (a table or Parquet dataset has no units and is taken as K). The
    base is converted to K; `units` is `K day` (a K day is a degC day), or `degF day` for `base_units="degF"`, where the
    result is multiplied by 9/5. No ecCodes parameter is a degree day, so the fields are named `hdd_<variable>` /
    `cdd_<variable>` with a null `parameterId` and `stepType` `degree_days`. Degree days are per day: sum them for
    longer periods, as the `max(0, ...)` means the mean over a week does not give the week's degree days.
- **Zarr.** The other fields of a window are the same array at other lead times. When the store does not record where
    a window starts, `window="since_start"`, `"per_step"` or `"buckets:N"` says how it accumulates.
- **Tables.** `deaccumulate(table, "tp")` takes a `to_table()` result with the `startStep` column (several files
    concatenated is fine). Missing points are the nulls of the table, which `get_data()` and `to_table()` give
    under a bitmap. (A table you built yourself with a `missingValue` placeholder, e.g. 9999, has no bitmap to tell
    a placeholder from a value: make them null first.)
- **Parquet.** `deaccumulate("tp_dataset/", "tp")` (also `time_mean`, `time_extremes`) takes a file or directory
    written by `to_parquet`: any options, either layout (`normalized` gives `grid_id` / `point`: join `grid/` for the
    coordinates), and several `to_parquet` outputs under one directory (e.g. one per GFS step).
    - The fields are found from the row group statistics. Each window then reads only its fields' row groups (just
        values and coordinates for a field it subtracts), and a field is kept only until its last use: two at a time for
        a run total.
    - `deaccumulate` returns one table of every window, about as large as the dataset. To keep memory to a few
        fields, stream the windows with `deaccumulate_fields` (below).
    - As for tables, missing points are the nulls `to_parquet` wrote for points missing under a bitmap.
    - A DuckDB `lag()` version is in [Interoperability](../interoperability.md#recipes).
- **Streaming.** `deaccumulate_fields`, `time_mean_fields` and `time_extremes_fields` take the same arguments and
    yield one table per window, for sources whose result doesn't fit in memory:

    ```python
    import pyarrow.parquet as pq

    writer = None
    for table in gta.deaccumulate_fields("tp_dataset/", "tp"):       # or a reader, a list of files, a table
        writer = writer or pq.ParquetWriter("tp_hourly.parquet", table.schema)
        writer.write_table(table)
    writer.close()
    ```

    - **Memory.** Peak memory for 48 hourly windows of IFS 0.1° `tp`, written as above:

        | Source | Generator | Table function |
        |---|---|---|
        | Parquet | 2.4 GB | 8.6–8.9 GB (`pq.read_table` of the dataset alone: 7.4 GB) |
        | GRIB, 1 worker | 1.4 GB | |
        | GRIB, 4 workers | 2.8 GB | |

        With Parquet, a field is kept only until its last use (two at a time for a run total). With readers, what
        `map` decodes ahead (about `2 x max_workers` fields) is held.
    - **Errors.** A Parquet dataset or table is planned when the function is called, so a gap raises before anything
        is yielded. A step missing from a list of files is only known after the last file: it raises then, and the
        windows already yielded stay valid. With `on_gap="null"`, its null window comes last.
    - **Order.** Tables come in plan order (Parquet, table) or file order (readers).
- **Run totals labelled instantaneous.** For files that store run totals as instantaneous fields,
    `step_type="instant"` takes them as accumulated from the start of the run.
