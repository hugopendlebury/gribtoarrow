# Weighted averages over places

`gribtoarrow.weighted_mean` gives one value for a country, a price zone or a portfolio: the mean of a field over places, weighted by
population, installed MW or any other number you have. Demand follows the temperature where people live, and wind power the wind where
the turbines are, so the mean over the area of a country is often the wrong one.

```python
import gribtoarrow as gta

# zones.csv: lat, lon, zone, population
reader = gta.open("gfs.t00z.pgrb2.0p25.f024").with_locations("zones.csv")
gta.weighted_mean(reader, "2t", by="zone", weight="population")
# shortName, step, datetime ... zone, value, coverage
```

There is a row for each group and field. Fields (variables, levels, times, members) are never averaged together.

- **`by`** is a column of the locations, or several. Without it all the locations are one group. A location may be in several groups, as
    several rows of the file.
- **`weight`** is the column with the weights. One which is missing or negative is an error, and so is a group whose weights add up to 0.
- **`statistic="sum"`** adds up `value * weight`, or the values if there is no `weight`: for values which are amounts of each place, such as MW.

No population or capacity data is included.

## Coverage

`coverage` is the share of the weight which had a value, from 0 to 1. A location outside the grid, or at a masked point, is left out of the
mean and lowers it. A group without any value has a row with a null and a coverage of 0. Look at it before using the result, above all for a
sum, which is too low when places are missing:

```python
import pyarrow.compute as pc

result.filter(pc.field("coverage") > 0.95)
```

## Shapes: weighted by area

With `with_shapes` the weight is the area of the grid cells, and each shape is a group:

```python
reader = gta.open("forecast.grib2").with_shapes("countries.geojson", label="name", cells="fraction")
gta.weighted_mean(reader, "2t")
```

- **`by="region"`** puts shapes together by one of their properties (`with_shapes(..., properties=True)`). Where they overlap, points count twice.
- **Grids:** the area is known for regular, reduced Gaussian and rotated grids and for the usual projections (Lambert, polar
    stereographic, Mercator). For others, such as Zarr stores with 2-D coordinates, it is an error.
- **Coverage** is of the grid points in the shape. The part of a shape beyond the edge of a regional grid has none, so it does not lower it.
- **Means of several shapes** with a weight of their own: pass the result on.

    ```python
    means = gta.weighted_mean(reader, "2t", by=["shape_id", "region", "population"])
    gta.weighted_mean(means, by="region", weight="population")
    ```

## The order matters

Whatever is not linear comes **before** the average. Take heating degree days with a base of 18 °C, for two places of the same weight at
15 °C and 25 °C:

| | Degree days |
|---|---|
| of each place, then the mean | (3 + 0) / 2 = **1.5** |
| of the mean temperature, 20 °C | **0**, although half the people need heating |

```python
reader = gta.open("forecast.grib2").with_locations("zones.csv")
days = gta.time_degree_days(reader, "2t", base=18)                                          # at each place
gta.weighted_mean(days, by="zone", weight="population", locations="zones.csv")              # then the mean
```

The same goes for wind power, and for every threshold.

**For an ensemble** it is the zone's mean for each member first, then the statistics over the members. The percentiles of the places can't be
averaged: the 90th percentile of a zone is not the mean of those of its places, which are not all high in the same member.

```python
members = gta.open("gep*.t00z.pgrb2a.0p50.f024").with_locations("zones.csv")
zones = gta.weighted_mean(members, "2t", by="zone", weight="population")
gta.ensemble_statistics(zones, statistics=["p10", "median", "p90"])
```

`coverage` is then the lowest of the members.

## Tables and Parquet

The source may also be a table of values at locations or in shapes, or Parquet files of one. Two things are not in a table:

- **Locations outside the grid** have no row, so they can't lower the coverage. Pass the locations the table was made with as
    `locations=`, as above. A reader knows them.
- **The grid.** For shapes the points must be on a regular latitude / longitude grid, which is checked. For others use the reader, or a
    column of weights of your own.

## Command line

```console
$ gribtoarrow mean forecast.grib2 --where variable=2t --locations zones.csv --by zone --weight population
$ gribtoarrow mean forecast.grib2 --where variable=2t --shapes countries.geojson --label name --cells fraction
```

It takes the options of `points` too, such as `--nearest valid` and `--height`.
