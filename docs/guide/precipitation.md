# Precipitation type and snowfall

Producers encode the precipitation type in two ways. ECMWF has one code field, `ptype` (paramId 260015, codes of GRIB2
code table 4.201: 0 none, 1 rain, 3 freezing rain, 5 snow, 6 wet snow, 7 mixture of rain and snow, 8 ice pellets, 11
drizzle, 12 freezing drizzle). GFS, GEFS and HRRR have four flags, `crain`, `csnow`, `cfrzr` and `cicep`, which can be
time averages over the window (`0-3` in GEFS) and so fractions. `gribtoarrow.precip_type` gives both on the scale of
code table 4.201, pairing the flags as `wind` pairs u and v (same grid point, level, time, step and member):

```python
import gribtoarrow as gta

types = gta.precip_type(gta.open("gep01.t00z.pgrb2a.0p50.f003"))      # columns ... precip_type, precip_type_name
types = gta.precip_type(gta.open("ecmwf.grib2"))                      # from ptype
types = gta.precip_type(reader.with_locations(stations), threshold=0.3, mixture=True)
types = gta.precip_type(table)                                        # a to_table() result
for part in gta.precip_type_fields(reader):                           # one table per time, e.g. for Parquet
    ...
```

- **Flags to a type.** A flag is *set* where it is at least `threshold` (default 0.5: the type was there for at
    least half of the window). When several are set the most severe wins: freezing rain (3), then ice pellets (8), then
    snow (5), then rain (1); none set is 0, "No precipitation". A lower threshold lets the rarer, more severe types
    win, and a higher one gives more 0s. With `mixture=True`, rain and snow set together (and nothing more severe)
    give 7, "Mixture of rain and snow", instead of snow. Pass `None` for a flag the source does not have
    (`ice_pellets=None`); the others must be there for every time. A null or NaN flag gives a null type.
- **From a code field.** The code is rounded and kept, with its name; 255 (missing), null and NaN give null, and a
    code outside the table keeps its number with a null name. Name another variable with `code=` (ECMWF's "most
    severe in the last 3 hours" parameters have their own names). `encoding="auto"` picks `ptype` or the flags
    whichever the source has and raises if it has both; `"code"` and `"flags"` choose.
- **Only precipitation type.** The flags do not tell a dry point from missing precipitation, and the type is not
    masked by the amount of precipitation: join the de-accumulated `tp` of the same window to mask it.
- **Sources.** Readers (streamed with `precip_type_fields`: the memory is the unmatched flags, about three) and tables.
    For Parquet, `pq.read_table` it (or `to_table`) first.

Snowfall is a water equivalent: ECMWF `sf` is in m of water equivalent, accumulated from the start of the run, and NCEP
snowfall in kg m**-2 (1 kg m**-2 is 1 mm of water), in buckets. De-accumulate it as any accumulation, and
`snow_depth` multiplies the amount by a snow-to-liquid ratio, 10 by default:

```python
sf = gta.open("ecmwf.grib2").with_derived(gta.deaccumulated("sf", interval=1), original="drop")   # m, hourly
depth = gta.snow_depth(sf)                                    # new snow in m: water equivalent x 10
depth = gta.snow_depth(sf, ratio=15)                          # a fixed ratio
depth = gta.snow_depth(sf, ratio="temperature")               # from 2t at the end of each window (see below)
rate = gta.open("ecmwf.grib2").with_derived(gta.deaccumulated("sf", interval=1, rate=True))   # kg m**-2 s**-1
ratio = gta.snow_to_liquid_ratio(t2m_kelvin)                  # just the maths
```

- **Units.** `deaccumulated("sf")` gives the amounts in the units of the source, and `with_conversions` does not apply
    to derived fields, so `snow_depth` converts: it takes the units of a reader's field (`m of water equivalent`,
    `kg m**-2`), of a table's `parameterId` (144: m; 228144: kg m**-2), or `water_units="m" | "kg m**-2" | "mm"`. The
    result is always in metres of snow. `rate=True` gives ecCodes' time-mean rate in kg m**-2 s**-1; an amount in mm
    is the amount of kg m**-2 as it is, or `1000 x` an ECMWF one in m.
- **The ratio.** Fixed (`ratio=10.0`, the rule of thumb of 10 cm of snow per cm of water) or `ratio="temperature"`:
    `1000 / (67.92 + 51.25 * exp(T / 2.59))` with `T` the air temperature in degC, at most 0 (Hedstrom and Pomeroy
    1998, the density of fresh snow). That is 8.4 at 0 degC, 13.3 at -5, 14.5 at -10 and 14.7 below -20: wet snow is
    denser than cold snow, but wind, humidity and the temperature aloft matter too. The temperature field (`2t`, set
    `temperature=` for another, `temperature_units="degC"`) is paired with the snowfall by time, step and member (not
    level: a snowfall is at the surface and the temperature at 2 m) and is the one at the *end* of the window, so use
    short windows.
- **Depth of new snow.** `snow_depth` is the depth of the snow that fell in the window, not the snow cover (`sde`),
    which settles and melts. The column is `snow_depth`, in m, with the columns of `to_table`.
- **Not included.** Snowfall from total precipitation times the snow fraction of the type fields, where a source has
    no snowfall field, is not implemented: it needs the windows of `tp` and of the type to line up.
