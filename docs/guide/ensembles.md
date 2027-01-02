# Ensemble statistics

`gribtoarrow.ensemble_statistics` combines the members of an ensemble into one row per point and time:

```python
import gribtoarrow as gta

reader = gta.open("gep*.t00z.pgrb2a.0p50.f024").with_locations(stations)      # a file for each GEFS member
gta.ensemble_statistics(reader, "2t", statistics=["mean", "std", "p90"], above=[303.15])
# ... the columns of to_table, then mean, std, p90, prob_above_303.15, members
```

It works the same for whole grids and with `with_shapes`.

!!! tip "Only the mean or the spread?"
    Weather centres publish those for some fields: `geavg` and `gespr` files for GEFS, `-ep` files for ECMWF's IFS and AIFS ensembles. They
    are one field to download instead of one for each member, and `gta.open` reads them like any other. `ensemble_statistics` is for the
    variables they leave out, percentiles, thresholds and periods of your own, a choice of members, and averages over regions.

| Argument | Gives |
|---|---|
| `statistics=["mean", "std", "min", "max"]` (the default) | `std` is the spread: the members are taken as the whole population. `ddof=1` takes them as a sample |
| `statistics=["median", "p90", "p2.5"]` | percentiles, interpolated linearly between the members |
| `above=`, `below=` | the fraction of the members strictly above / below a threshold, from 0 to 1, in the unit of the values |

- **`members`** is the number of members with a value at the point. An incomplete ensemble does not raise, so compare it with the number
    you expect.
- **The control** is the forecast from the unaltered starting conditions. It counts if it is labelled as a member, usually 0 (`gec00` of GEFS,
    the `cf` files of the AIFS ensemble). Leave it out with `reader.where(member=range(1, 31))`, or do not open its file.
- **Fields without a member** are left out: a deterministic run, a published ensemble mean, and the control of ECMWF's IFS, which the open
    data has in the `oper` files without a member number.

## Probability of precipitation

GRIB stores precipitation as accumulations. De-accumulate each member first, then combine them:

```python
reader = gta.open("gep*.f0*").with_derived(gta.deaccumulated("tp"), original="drop")
gta.ensemble_statistics(reader, statistics=(), above=[1, 10])                # prob_above_1, prob_above_10
```

## Zones and portfolios

Average over the places for each member first, then combine the members: see [The order matters](weighted.md#the-order-matters).

## Matching the published mean and spread

The centres count differently:

| | Control | Spread | Here |
|---|---|---|---|
| NOAA GEFS | left out | of a sample | `where(member=range(1, 31))` and `ddof=1` |
| ECMWF IFS and AIFS | counted | of the population | the defaults, with the control's file |

This was found by comparing with the files of 1 January 2027, 00 UTC. With these settings the mean and the spread of GEFS agree to about the
rounding of the files, and so does the mean of AIFS. Expect differences in:

- **Upper-air fields of IFS.** The members in the open data hold less fine detail than the published mean, so the two differ over steep
    terrain: by up to 7 K for the temperature at 850 hPa. The mean sea level pressure agrees to the rounding.
- **The spread of ECMWF** is larger than that of the members you download at a few points with sharp gradients (0.5 % of them for the
    mean sea level pressure), as it would be if it were computed on the grid of the model and interpolated afterwards.

## Tables and Parquet

The source may also be a table from `to_table` or files from `to_parquet`. Each row must say which member it is of. Values at locations
and in shapes always do, in `modelNo`; write whole grids with `identity_columns=True`. Values at locations or in shapes are read into
memory whole.

## Memory

Each field is decoded once and added to its statistics. Only percentiles keep the values of the members, 8 bytes each: 240 MB for 30
members of a field of a million points. That is held for each field until its last member is read. With a file for each member that means
all the fields you select, so select them with `variable=` and `where`, or take a few steps at a time.

`ensemble_statistics_fields` yields one table for each variable, level and time instead of a table of them all.
