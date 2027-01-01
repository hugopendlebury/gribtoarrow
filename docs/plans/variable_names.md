# One name for the same variable, whatever the source: design

Status: implemented (2027-01-01), issue #73, as `variable_names=` (`gribtoarrow/_variables.py`).

## 1. What the files say

Checked on the files of `tests/` and on the GFS and HRRR benchmark files (324 messages), with ecCodes 2.41.

- **The name is a value, not a column name.** Every table is long: the variable is in the `shortName` column. So this
  is about values; the names of the columns are the `names=` setting (`_names.py`).
- **ecCodes already unifies most names.** NCEP's APCP is read as `tp`. `APCP` itself is only seen in `.idx` files and
  in wgrib2's output. Names really differ between GRIB and Zarr (`2t`, `2m_temperature`, `t2m`), and between
  parameters ecCodes keeps apart (`msl` / `prmsl`, `lsp` / `ncpcp`, `cp` / `acpcp`).
- **The same name can have different units.** `tp` is paramId 228 in m from ECMWF and 228228 in kg m\*\*-2 from NCEP, a
  factor of 1000. `tcc` is 0 to 1 or 0 to 100. The tables had no units column.
- **`unknown` is a real name.** 29 of the 324 messages have no ecCodes name (paramId 0). They can't be told apart by
  `shortName`, but 28 of them have a NOAA name by discipline, category and number.

## 2. The mapping

Keyed by paramId, then by (centre, discipline, category, number) where ecCodes has none; never by name. 139
parameters and 23 unnamed ones. With it, 323 of the 324 messages have a NOAA name; the last, HRRR's 0-16-201, is not in
NOAA's table either.

| Convention | `2t` | `tp` | HRRR 0-1-29 |
|---|---|---|---|
| `eccodes` | `2t` | `tp` | (none) |
| `noaa` | `TMP` | `APCP` | `ASNOW` |
| `canonical` | `2m_temperature` | `total_precipitation` | `total_snowfall_depth` |

- **Canonical names are ERA5's** (Climate Data Store) where there is one: they are widely known, and ARCO ERA5 Zarr
  stores already use them. CF standard names don't work as names: `2t` and `t` are both `air_temperature`.
- **NOAA names drop the height**: `2t` and `t` are both `TMP`. The `level` and `typeOfLevel` columns tell them apart.
- **Lookalikes are left unmapped**: `ssrd` (J m\*\*-2) is not `DSWRF` (W m\*\*-2); `sde` is a depth of snow, ERA5's
  `snow_depth` is its water equivalent; NCEP's heat fluxes have the opposite sign to ECMWF's.

The table is written by hand and was checked against wgrib2's NCEP table, which is not copied: wgrib2's licence mixes
GPL and public domain.

## 3. Behaviour

A setting `variable_names`: `"off"` (default), `"eccodes"`, `"noaa"`, `"canonical"`, or a mapping of the user's. It is not
called `variables`, which already means the variables of a Zarr store or wide table to open. It resolves like the others: call, reader, `with settings(...)`, `set_defaults`, `GRIBTOARROW_VARIABLE_NAMES`.

```python
reader.to_table(variable_names="canonical")
```

| message_id | shortName | **variable** | **units** | parameterId | ... |
|---|---|---|---|---|---|
| 0 | tp | total_precipitation | m | 228 | |

- **Two new columns, `variable` and `units`; `shortName` is unchanged.** Wind, thermo, precipitation and windows find
  their fields by `shortName`, as does `TableReader` on an export, so replacing its values would break them. It also
  keeps the source's name. Both are dictionary encoded: one byte per row in memory, next to nothing in Parquet.
- **No values are converted.** `units` shows the difference instead of hiding it behind one name.
- **With `"off"` the schema does not change at all.**
- **Unmapped variables** keep their `shortName` in `variable`. One warning per export lists them.
- **A user's mapping** is `{228: "rain", "2t": "temp"}`: paramId or shortName to name. What it lacks keeps its
  `shortName`, without a warning.
- **Zarr** uses `GRIB_paramId` if the array has it, else ERA5 and cfgrib names (`2m_temperature`, `t2m`), with the units
  of the array. Short names alone (`t`, `d`) are not trusted.
- **Values changed by `with_conversions`** have null units: the conversion doesn't say what it converts to.
- **Derived fields** are named by their own parameter (`avg_tprate` is `mean_total_precipitation_rate`), or by the
  `short_name=` the user gave.
- **Functions which compute a new variable** (`wind`, `deaccumulate`, ...) leave the columns out of their result: they
  would describe the source. The columns are recognised by a mark in the Arrow field's metadata, so a user's own `units`
  column is kept; a query engine drops the mark.
- **`TableReader`** reads `units` back from an export, but only when names are asked for.

## 4. Later

- Converting units (`units="si"`).
- `where` and `from_url` accepting any convention, so that `where(variable="APCP")` works.

## 5. Decisions (1 January 2027)

1. New columns, `shortName` unchanged.
2. A `units` column with them, and no conversion.
3. ERA5's names for `canonical`.
4. Off by default.
