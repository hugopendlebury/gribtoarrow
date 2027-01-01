# Humidity and temperature indices

`relative_humidity`, `dewpoint`, `wind_chill`, `heat_index`, `apparent_temperature`, `potential_temperature` and
`equivalent_potential_temperature` pair the fields they need as `wind` pairs u and v (same grid point, level, time, step
and member) and return one column, `relative_humidity` in %, or the variable's name in K, with the columns of `to_table`:

```python
import gribtoarrow as gta

rh = gta.relative_humidity(gta.open("ecmwf.grib2"))                        # from 2t and 2d
rh = gta.relative_humidity(reader, "t", specific_humidity="q")             # t and q on pressure levels
rh = gta.relative_humidity(reader, specific_humidity="2sh", pressure="sp") # 2 m q with the surface pressure
td = gta.dewpoint(gta.open("gep01.t00z.pgrb2a.0p50.f003"))                 # from 2t and 2r
td = gta.dewpoint(reader, "t", "r", phase="mixed")                         # pressure level r of ECMWF / NCEP
td = gta.dewpoint(reader, specific_humidity="q")                           # from q and the level's pressure
for part in gta.dewpoint_fields(reader, "t", "r", phase="mixed"):          # one table per level / time
    ...
es = gta.saturation_vapour_pressure(t_kelvin, phase="water")               # just the maths, in Pa
wc = gta.wind_chill(reader)                                                # from 2t, 10u and 10v
wc = gta.wind_chill(reader, wind_speed="10si")                             # from 2t and a wind speed field
hi = gta.heat_index(reader)                                                # from 2t and 2r
hi = gta.heat_index(reader, dewpoint="2d")                                 # from 2t and 2d
for part in gta.wind_chill_fields(reader): ...                             # one table per time / step / member
feels = gta.wind_chill_temperature(t_kelvin, speed_m_s)                    # the maths on arrays (K, m/s; K, %)
feels = gta.heat_index_temperature(t_kelvin, rh_percent)
at = gta.apparent_temperature(reader)                                      # Steadman, from 2t, 2r, 10u and 10v
at = gta.apparent_temperature(reader, method="nws", dewpoint="2d", wind_speed="10si")
theta = gta.potential_temperature(reader)                                  # from t and the level's pressure
theta = gta.potential_temperature(reader, "2t", pressure="sp")             # or a pressure field
theta_e = gta.equivalent_potential_temperature(reader, phase="mixed")      # from t and r (ECMWF / NCEP levels)
theta_e = gta.equivalent_potential_temperature(reader, specific_humidity="q")   # or dewpoint="d"
w = gta.mixing_ratio_from_specific_humidity(q)                             # arrays: kg/kg, and the inverse
q = gta.specific_humidity_from_mixing_ratio(w)
```

- **Formula.** The saturation vapour pressure is the IFS's (Tetens' form with Buck's coefficients, ECMWF IFS
    documentation Cy47r3 Part IV, 12.6.2): `611.21 * exp(a3 (T - 273.16) / (T - a4))` Pa, with `a3 = 17.502, a4 =
    32.19 K` over water and `22.587, -0.7 K` over ice. Against Murphy and Koop (2005) it is within 0.2 % over water
    from -20 to +40 degC (0.9 % for supercooled water at -40) and within 0.25 % over ice from -40 to 0 degC. `relative_humidity_from_dewpoint`, `dewpoint_from_relative_humidity` and
    `vapour_pressure_from_specific_humidity` are the maths on arrays.
- **Phase.** Relative humidity is relative to the saturation over water (`phase="water"`, the WMO definition and the
    default), over ice (`"ice"`) or of the IFS's mixed phase (`"mixed"`: water above 0 degC, ice below -23 degC, a
    quadratic blend between). ECMWF and NCEP compute their pressure level `r` with the mixed phase, so give
    `phase="mixed"` to turn it into a dewpoint. The dewpoint itself is always over water.
- **Specific humidity.** `specific_humidity="q"` uses `e = q p / (0.622 + 0.378 q)` (the IFS's `R_dry / R_vap`).
    `pressure="level"` (the default) takes the pressure from the level of `isobaricInhPa` / `isobaricInPa` fields
    (`pressure_units="hPa"` for a Zarr level coordinate with another name, e.g. ERA5's `level`). `pressure="sp"`
    takes it from a field, paired by time, step and member but not level, since `sp` is at the surface and `2sh` at 2 m.
- **Units.** Temperatures are in the units of a reader's fields (K for GRIB), or K for a table; `temperature_units=
    "degC"` changes it. Relative humidity is in %, specific humidity in kg kg**-1 and a pressure field in Pa (or
    `pressure_units="hPa"`).
- **Values.** Relative humidity is not clipped to 100: a dewpoint a little above the temperature (interpolated data)
    or saturation over ice gives more. A null or NaN input gives null, and so does a dewpoint of humidity 0 or less
    (slightly negative `q` occurs in model output).
- **Wind chill.** `wind_chill` is the JAG/TI index adopted by the NWS and Environment Canada in 2001 (Osczevski and
    Bluestein, 2005, *Bull. Amer. Meteor. Soc.* 86, 1453): `13.12 + 0.6215 T - 11.37 V^0.16 + 0.3965 T V^0.16`, with `T` in
    degC and `V` the 10 m wind in km/h (the formula assumes the wind at 10 m and the temperature at 2 m). It is defined
    only for `T <= 10 degC` and `V > 4.8 km/h`: the column is null elsewhere. The speed is `sqrt(u^2 + v^2)`, so a
    grid-relative wind needs no rotation; `wind_speed="10si"` takes a speed field instead (u and v are then not read). The
    temperature is paired with the wind by time, step and member, not level (2 m and 10 m, or `surface`).
- **Heat index.** `heat_index` is the NWS algorithm (Rothfusz, 1990, NWS SR 90-23, with the adjustments of
    <https://www.wpc.ncep.noaa.gov/html/heatindex_equation.shtml>), computed in degF: the simple formula `0.5 (T + 61 +
    1.2 (T - 68) + 0.094 RH)`, and where its mean with `T` is 80 degF or more, the Rothfusz regression, less `(13 - RH) / 4
    * sqrt((17 - |T - 95|) / 17)` for `RH < 13 %` and `80 <= T <= 112 degF`, plus `(RH - 85) / 10 * (87 - T) / 5` for
    `RH > 85 %` and `80 <= T <= 87 degF`. Unlike the wind chill it is never null for lack of a domain (below 80 degF the NWS
    uses the simple formula, which is close to the temperature), but it is meant for warm conditions: do not read it for
    cool weather. `dewpoint="2d"` gives the relative humidity from the dewpoint, over water, instead of reading `2r`.
- **Apparent temperature.** `method="steadman"` (the default) is Steadman's index (1994, *Aust. Meteor. Mag.* 43, 1-16) in
    the form of the Australian Bureau of Meteorology (shade, no radiation): `AT = Ta + 0.33 e - 0.70 ws - 4.00`, with `Ta`
    in degC, `ws` the 10 m wind in m/s and `e = RH / 100 * es(Ta)` the water vapour pressure in hPa. It is defined for every
    input. The BoM computes `es` as `6.105 exp(17.27 Ta / (237.7 + Ta))`; here it is the IFS's, which differs by less than
    0.5 % from -10 to +40 degC, at most 0.12 K in `AT`. `method="nws"` is the NWS / NDFD apparent temperature: the wind
    chill where `T <= 50 degF` and the wind is more than 3 mph, the heat index where `T >= 80 degF`, otherwise the air
    temperature (so the wind chill domain is that of `wind_chill`: 10 degC, 4.8 km/h; between 4.8 km/h and 3 mph the NWS
    gives the temperature). The temperature and humidity (2 m) are paired with the wind (10 m) by time, step and member, not
    level. `dewpoint="2d"` replaces the relative humidity (the humidity over water), `wind_speed="10si"` replaces u and v.
    The column is `apparent_temperature`, in K, null where an input is null or NaN. `apparent_temperature_from` is the maths on
    arrays. MetPy's `apparent_temperature` is the NWS one.
- **Mixing ratio.** `mixing_ratio_from_specific_humidity` (`w = q / (1 - q)`) and `specific_humidity_from_mixing_ratio`
    (`q = w / (1 + w)`) are array functions in kg/kg; null for null or NaN, and for `q >= 1` (or `w <= -1`), which is not
    physical. There is no table form: the equivalent potential temperature takes `specific_humidity=` directly.
- **Potential temperature.** `potential_temperature` is `T (100000 / p)^kappa` with `kappa = R_dry / cp_dry = 2/7`
    (the IFS's `cp_dry = 3.5 R_dry`) and a reference pressure of 1000 hPa. `pressure="level"` (the default) is the level of
    `isobaricInhPa` / `isobaricInPa` fields, or name a pressure field, e.g. `"sp"` with `"2t"` (paired without the level,
    as for the humidity). The column is `potential_temperature`, in K; null where the pressure is not positive.
- **Equivalent potential temperature.** `equivalent_potential_temperature` is Bolton's (1980, *Mon. Wea. Rev.* 108,
    1046-1053) equation 39, `T (1000 / p)^(0.2854 (1 - 0.28e-3 r)) exp((3.376 / T_L - 0.00254) r (1 + 0.81e-3 r))`, with `r`
    the mixing ratio in g/kg, `p` in hPa and the temperature of the lifting condensation level `T_L = 1 / (1 / (Td - 56) + ln(T /
    Td) / 800) + 56` (his equation 15). The humidity is one of the relative humidity (the default `"r"`, with `phase=`
    as for `dewpoint`), `dewpoint=` or `specific_humidity=`, all turned into a vapour pressure `e` and a dewpoint
    `Td` by the functions above, then `r = eps e / (p - e)`. Bolton's saturation vapour pressure is not used: the IFS's is,
    which changes the result by less than 0.1 K for realistic soundings compared with MetPy, which uses Bolton's own
    `es` and his equation 43 for the result; for hot saturated air at 500 hPa (300 K) it is 1 K. Bolton gives 0.3 K for
    the accuracy of equation 39. The column is `equivalent_potential_temperature`, in K; null where an input is null or the
    pressure is not above the vapour pressure. Dry air (a humidity of 0, or the slightly negative `q` of model output)
    gives equation 39 with a mixing ratio of 0, `T (1000 / p)^0.2854`.
- **Checked against MetPy** (dev only, not a dependency): the tests compare these functions with MetPy's when it is
    installed and skip without it. The differences are those of the saturation vapour pressure formulas: the dewpoint
    0.14 K, the relative humidity 0.2 % points, the equivalent potential temperature 0.07 K; the mixing ratio and the
    potential temperature agree to rounding, and so do the wind chill, the heat index (away from the 80 degF switch,
    where MetPy's differs by up to 0.7 K) and the NWS apparent temperature.
- **Not included.** The `reader.with_derived(...)` form of these variables, and the ecCodes `shortName` / `paramId` on
    the output, are to follow.
