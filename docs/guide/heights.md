# Heights of stations

A forecast at a station is the value of the nearest grid point, and that describes the ground **of the model**. A model gives each of its cells one
smoothed height, which in valleys and mountains can be hundreds of metres from the real one. The 2 m temperature is then wrong by several
degrees, and always in the same direction.

![Left: the monthly mean temperature at Sion, measured and as forecast by GFS, which is 4 to 8 degrees lower all year. Right: the error at Sion, at Sion after a correction for the height, and at Amsterdam; the last two stay within 2.5 degrees of 0](../images/station_heights.png#only-light)
![Left: the monthly mean temperature at Sion, measured and as forecast by GFS, which is 4 to 8 degrees lower all year. Right: the error at Sion, at Sion after a correction for the height, and at Amsterdam; the last two stay within 2.5 degrees of 0](../images/station_heights_dark.png#only-dark)

Sion lies at 482 m, and the ground of GFS there is at 1,519 m. The file is not wrong: it has the temperature 2 m above *that* ground. To
correct it takes two heights: that of the station, and that of the model.

## Adding the heights of the stations

Only the latitude and longitude are needed. The heights come from a free map of the world with a point every 90 m, the
[Copernicus DEM GLO-90](https://registry.opendata.aws/copernicus-dem/):

```console
$ pip install "gribtoarrow[geotiff]"
$ gribtoarrow heights stations.csv -o stations_with_heights.csv
```

The result is the same file with a column `elevation`, in metres. Look at it, correct it by hand if you know better, and use it from then
on: heights do not change, and nothing is downloaded when you read forecasts. From Python:

```python
import gribtoarrow as gta

stations = gta.add_heights("stations.csv")            # or a table, or a DataFrame
```

- **Heights you have are kept.** If the file has the column already, only the empty ones are looked up. `--column` gives it another name.
- **The map** is downloaded in files of 1° by 1°, about 4 MB each, only those which are needed. They are kept in your cache directory,
    or in `--map-dir`.
- **Without internet access,** copy those files to the machine, and `tileList.txt` with them, and run it with `--map-dir DIR --offline`.
- **A failed download is an error,** never a height of 0. Locations at sea, where the map has no land, get 0, and a note says how many.
- **How good it is:** for 216 airport weather stations the map was 2 m from the listed height in the median, and 32 m or less for 90 %. It is a map of the
    surface, so in a town it can have the height of the roofs.

## Correcting the temperature

Air is colder higher up, by 6.5 °C per km on average. The height of the ground of GFS is in its files, as `orog`:

```python
import polars as pl

reader = gta.open("gfs.t00z.pgrb2.0p25.f012").where(variable=["2t", "orog"]).with_locations(stations)
rows = pl.from_arrow(reader.to_table())
ground = rows.filter(pl.col("shortName") == "orog").select("name", model_height="value")
temperature = (
    rows.filter(pl.col("shortName") == "2t")
    .join(ground, on="name")
    .with_columns(corrected=pl.col("value") + 0.0065 * (pl.col("model_height") - pl.col("elevation")))
)
```

`name` stands for a column which identifies your stations. In the open data of ECMWF the height is the field `z` at the surface, in the `oper` file of step 0 only. It is
a geopotential: divide it by 9.80665 for metres.

## When it helps

The mean error of the 2 m temperature at 216 airport weather stations in the Alps, Colorado, Florida, the Netherlands and Denmark, before and after
this correction:

| Height of the model minus that of the station | GFS | ECMWF IFS |
|---|---|---|
| under 50 m | 1.6 → 1.6 °C | 1.4 → 1.4 °C |
| 50 to 200 m | 2.4 → 2.3 °C | 2.4 → 2.2 °C |
| 200 to 500 m | 2.8 → 2.3 °C | 3.0 → 2.3 °C |
| over 500 m | 4.3 → 2.6 °C | 4.9 → 2.8 °C |

- **In valleys** it helps most: there the ground of the model is too high, and the forecast too cold.
- **On passes and peaks,** where the ground of the model is too low, it hardly helped. There were only a few such stations.
- **It is an average.** On cold, still nights a valley can be colder than the slopes above it, and the correction then makes the forecast worse.
- **Other variables** need formulas of their own. Do not use this one for dewpoint or pressure.

The forecasts are the 00 UTC runs of every sixth day of 2026, 12 and 24 hours ahead, at 0.25°. The measurements are from NOAA's GHCN-Hourly.

## Passing the heights on

The licence of the map is free and allows it, and asks for this notice, which the command prints too:

> produced using Copernicus WorldDEM™-90 © DLR e.V. 2010-2014 and © Airbus Defence and Space GmbH 2014-2018 provided under COPERNICUS by the
> European Union and ESA; all rights reserved. The organisations in charge of the Copernicus programme by law or by delegation do not incur
> any liability for any use of the Copernicus WorldDEM™-90.
