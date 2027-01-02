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

Name the column with the heights, and the 2 m temperature is corrected. Air is colder higher up, by 6.5 °C per km on average:

```python
reader = gta.open("gfs.t00z.pgrb2.0p25.f012").with_locations(stations, height="elevation")
table = reader.where(variable="2t").to_table()
```

| name | value | uncorrected_value | height_difference |
|---|---|---|---|
| Sion | 282.3 | 275.5 | -1039 |
| Amsterdam | 282.8 | 282.8 | 7 |

`height_difference` is the height of the station minus that of the model, in metres, and `uncorrected_value` the temperature as forecast. Both are
null for other variables, which are not changed. `lapse_rate=` takes another rate, in °C per km.

**The height of the model** differs between models, and changes when a model is upgraded, so it is read from the model's own files and not
kept with your stations:

- **GFS and HRRR** have it in every file, as `orog`. There is nothing to give.
- **The open data of ECMWF** has it in the `oper` file of step 0 only, as the geopotential `z` at the surface. Give that file, or its URL, of
    which only this field is downloaded:

    ```python
    reader = gta.open("20261228000000-12h-oper-fc.grib2").with_locations(
        stations, height="elevation", model_height="20261228000000-0h-oper-fc.grib2"
    )
    ```

`model_height` must be of **the same model** at the same resolution. Another grid is an error, but GFS and ECMWF both have files on the
same 0.25° grid: the heights of one on the forecasts of the other are wrong without an error.

A station without a height, or a model without one, is an error too, so you never get an uncorrected temperature by accident. It works with
`neighbours` and `interpolate`, where the height of the model is that of the same grid points with the same weights, but not with
`nearest="valid"`. On the command line:

```console
$ gribtoarrow points forecast.grib2 --locations stations_with_heights.csv --height elevation --where variable=2t
```

If you compute the humidity or the heat index from the temperature and the dewpoint, use `uncorrected_value`: the dewpoint is not corrected, and the two belong
together.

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
- **It is an average, and winter days can be the exception.** Cold air can lie in a valley for days, as cold as the slopes above it, and the correction then makes
    the forecast worse. On 1 January 2026 at 12 UTC the mean error of GFS at the stations over 500 m off went from 1.5 to 5.0 °C. Over the year the
    correction helped at 105 of 120 forecast times:

    | GFS, stations over 500 m off | 00 UTC | 12 UTC |
    |---|---|---|
    | December to February | 4.3 → 2.7 °C | 3.1 → 3.2 °C |
    | March to May | 5.2 → 1.9 °C | 4.8 → 2.1 °C |
    | June to August | 5.3 → 2.2 °C | 3.7 → 2.0 °C |
    | September to November | 4.5 → 2.6 °C | 3.5 → 2.6 °C |

    These are only 10 stations, in the Alps and Colorado. If you have measurements, compare them with `value` and `uncorrected_value` at yours.
- **Other variables** need formulas of their own. Do not use this one for dewpoint or pressure.

The forecasts are the 00 UTC runs of every sixth day of 2026, 12 and 24 hours ahead, at 0.25°. The measurements are from NOAA's GHCN-Hourly.

## Passing the heights on

The licence of the map is free and allows it, and asks for this notice, which the command prints too:

> produced using Copernicus WorldDEM™-90 © DLR e.V. 2010-2014 and © Airbus Defence and Space GmbH 2014-2018 provided under COPERNICUS by the
> European Union and ESA; all rights reserved. The organisations in charge of the Copernicus programme by law or by delegation do not incur
> any liability for any use of the Copernicus WorldDEM™-90.
