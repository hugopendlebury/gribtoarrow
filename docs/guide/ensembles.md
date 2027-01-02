# Ensemble statistics

`gribtoarrow.ensemble_statistics` combines the members of an ensemble into one row per point and time:

```python
import gribtoarrow as gta

reader = gta.open("gep*.t00z.pgrb2a.0p50.f024").with_locations(stations)      # a file for each GEFS member
gta.ensemble_statistics(reader, "2t", statistics=["mean", "std", "p90"], above=[303.15])
# ... the columns of to_table, then mean, std, p90, prob_above_303.15, members
```

It works the same for whole grids and with `with_shapes`.

| Argument | Gives |
|---|---|
| `statistics=["mean", "std", "min", "max"]` (the default) | `std` is the spread: the members are taken as the whole population. `ddof=1` takes them as a sample |
| `statistics=["median", "p90", "p2.5"]` | percentiles, interpolated linearly between the members |
| `above=`, `below=` | the fraction of the members strictly above / below a threshold, from 0 to 1, in the unit of the values |

- **`members`** is the number of members with a value at the point. An incomplete ensemble does not raise, so compare it with the number
    you expect.
- **The control** counts as a member. Leave it out with `reader.where(member=range(1, 31))`.
- **Fields without a member**, such as a deterministic run or a published ensemble mean, are left out.

## Probability of precipitation

GRIB stores precipitation as accumulations. De-accumulate each member first, then combine them:

```python
reader = gta.open("gep*.f0*").with_derived(gta.deaccumulated("tp"), original="drop")
gta.ensemble_statistics(reader, statistics=(), above=[1, 10])                # prob_above_1, prob_above_10
```

## Tables and Parquet

The source may also be a table from `to_table` or files from `to_parquet`. Each row must say which member it is of. Values at locations
and in shapes always do, in `modelNo`; write whole grids with `identity_columns=True`. Values at locations or in shapes are read into
memory whole.

## Memory

Each field is decoded once and added to its statistics. Only percentiles keep the values of the members, 8 bytes each: 240 MB for 30
members of a field of a million points. That is held for each field until its last member is read. With a file for each member that means
all the fields you select, so select them with `variable=` and `where`, or take a few steps at a time.

`ensemble_statistics_fields` yields one table for each variable, level and time instead of a table of them all.
