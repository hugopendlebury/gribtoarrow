"""Build small GRIB2 fixtures of statistical (time window) fields for issue #23 (de-accumulation).

Every message is on the same 5 x 4 regular lat/lon grid (60N..57N, 0E..4E), run 2026-01-01 00 UTC, steps in hours.
The values come from known hourly series, so the tests can compute what de-accumulation must return:

  amount(t, p)      = ((3 t + 5 p) mod 7) / 2      kg m**-2 fallen in hour t (t-1 .. t), point p (0..19); some are 0
  cloud(t, p)       = (10 t + p) mod 100           % cloud cover during hour t
  temperature(t, p) = 270 + ((3 t + p) mod 11)     K, the maximum during hour t

A window a-b holds the sum of the amounts of hours a+1 .. b (accum), the mean of the cloud (avg), or the maximum of
the temperatures (max).

Outputs (written to tests/):
  windows_ecmwf_tp.grib2        ECMWF style: tp accumulated from the start of the run, 0-1 .. 0-12, in metres, written
                                in a shuffled step order, plus an instantaneous 2t that de-accumulation must ignore
  windows_gfs_f003.grib2 ...    GFS style, one file per step (f003, f006, f009, f012): tp, tcc (avg) and tmax (max) in
  windows_gfs_f012.grib2        6 hour buckets, i.e. windows 0-3, 0-6, 6-9, 6-12
  windows_hrrr.grib2            HRRR style: tp run totals 0-1, 0-2, 0-3 and the hourly windows 1-2, 2-3 in one file
  windows_gfs_06z_f009.grib2    the f009 file of the next run (06 UTC): a file of another run in the same directory,
                                which the search for missing windows must ignore
  windows_instant_totals.grib2  tp run totals at steps 1, 2, 3 stored as instantaneous fields (product definition
                                template 4.0), as some producers do
  windows_masked.grib2          ECMWF style tp 0-1 .. 0-6 with a bitmap: points 0 and 7 are missing at every step
                                (a land / sea mask), point 3 only at step 4

Means of 2 m temperature (run 2026-01-02 00 UTC, so that the files of the run above never take them as partners):

  sample(s, p)      = 270 + ((7 s + 3 p) mod 17) / 2     K, the instantaneous 2t at step s
  high(t, p)        = 275 + ((3 t + p) mod 11)            K, the maximum during hour t
  low(t, p)         = 265 + ((5 t + 2 p) mod 9)           K, the minimum during hour t

  windows_temperature_ecmwf.grib2  ECMWF style: 2t every hour to step 12, then every 3 hours to 24 (uneven steps),
                                   and mx2t3 / mn2t3 over 0-3 .. 21-24
  windows_temperature_gfs.grib2    NCEP style: 2t every 3 hours to 24, and tmax / tmin over 0-6 .. 18-24

Requires the ecCodes CLI tools (codes_info, grib_filter) on PATH. Run from the repository root:
  python scripts/make_window_fixtures.py
"""

import random
import subprocess
import tempfile
from pathlib import Path

TESTS = Path("tests")
POINTS = 20

GRID = """set Ni = 5; set Nj = 4;
set latitudeOfFirstGridPointInDegrees = 60; set latitudeOfLastGridPointInDegrees = 57;
set longitudeOfFirstGridPointInDegrees = 0; set longitudeOfLastGridPointInDegrees = 4;
set iDirectionIncrementInDegrees = 1; set jDirectionIncrementInDegrees = 1;
set dataDate = 20260101; set dataTime = 0;
"""

# (statistic code of GRIB2 table 4.10, parameter settings)
TP_ECMWF = (1, 'set centre = "ecmf"; set paramId = 228;')
TP_NCEP = (1, 'set centre = "kwbc"; set discipline = 0; set parameterCategory = 1; set parameterNumber = 8;')
TCC_NCEP = (0, 'set centre = "kwbc"; set discipline = 0; set parameterCategory = 6; set parameterNumber = 1;')
TMAX_NCEP = (
    2,
    'set centre = "kwbc"; set discipline = 0; set parameterCategory = 0; set parameterNumber = 4; '
    "set typeOfFirstFixedSurface = 103; set scaleFactorOfFirstFixedSurface = 0; set scaledValueOfFirstFixedSurface = 2;",
)


TMAX3_ECMWF = (2, 'set centre = "ecmf"; set paramId = 228026;')
TMIN3_ECMWF = (3, 'set centre = "ecmf"; set paramId = 228027;')
TMIN_NCEP = (
    3,
    'set centre = "kwbc"; set discipline = 0; set parameterCategory = 0; set parameterNumber = 5; '
    "set typeOfFirstFixedSurface = 103; set scaleFactorOfFirstFixedSurface = 0; set scaledValueOfFirstFixedSurface = 2;",
)
T2_ECMWF = 'set centre = "ecmf"; set paramId = 167;'
T2_NCEP = (
    'set centre = "kwbc"; set discipline = 0; set parameterCategory = 0; set parameterNumber = 0; '
    "set typeOfFirstFixedSurface = 103; set scaleFactorOfFirstFixedSurface = 0; set scaledValueOfFirstFixedSurface = 2;"
)
NEXT_DAY = "set dataDate = 20260102;\n"


def sample(s: int, p: int) -> float:
    return 270.0 + ((7 * s + 3 * p) % 17) / 2


def high(t: int, p: int) -> float:
    return 275.0 + ((3 * t + p) % 11)


def low(t: int, p: int) -> float:
    return 265.0 + ((5 * t + 2 * p) % 9)


def highest(a: int, b: int) -> list[float]:
    return [max(high(t, p) for t in range(a + 1, b + 1)) for p in range(POINTS)]


def lowest(a: int, b: int) -> list[float]:
    return [min(low(t, p) for t in range(a + 1, b + 1)) for p in range(POINTS)]


def amount(t: int, p: int) -> float:
    return ((3 * t + 5 * p) % 7) / 2


def cloud(t: int, p: int) -> float:
    return float((10 * t + p) % 100)


def temperature(t: int, p: int) -> float:
    return 270.0 + ((3 * t + p) % 11)


def accum(a: int, b: int, scale: float = 1.0) -> list[float]:
    return [sum(amount(t, p) for t in range(a + 1, b + 1)) * scale for p in range(POINTS)]


def avg(a: int, b: int) -> list[float]:
    return [sum(cloud(t, p) for t in range(a + 1, b + 1)) / (b - a) for p in range(POINTS)]


def maximum(a: int, b: int) -> list[float]:
    return [max(temperature(t, p) for t in range(a + 1, b + 1)) for p in range(POINTS)]


MISSING = 9999.0


def statistical(
    param: tuple[int, str], a: int, b: int, values: list[float], run: str = "", masked: frozenset[int] = frozenset()
) -> str:
    """A statistical field; the points in ``masked`` are missing (a bitmap, with missingValue 9999)."""
    statistic, settings = param
    if masked:
        values = [MISSING if p in masked else v for p, v in enumerate(values)]
        bitmap = f"set bitmapPresent = 1; set missingValue = {MISSING};"
    else:
        bitmap = "set bitmapPresent = 0;"
    return (
        GRID
        + run
        + "set productDefinitionTemplateNumber = 8;\n"
        + settings
        + "\n"
        + f"set typeOfStatisticalProcessing = {statistic};\n"
        + f'set stepUnits = 1; set stepRange = "{a}-{b}";\n'
        + f'set packingType = "grid_simple"; set bitsPerValue = 24; {bitmap}\n'
        + "set values = {"
        + ", ".join(repr(v) for v in values)
        + "};\nwrite;\n"
    )


def instant(step: int, settings: str, values: list[float], run: str = "") -> str:
    return (
        GRID
        + run
        + settings
        + "\nset productDefinitionTemplateNumber = 0;\n"
        + f"set stepUnits = 1; set forecastTime = {step};\n"
        + 'set packingType = "grid_simple"; set bitsPerValue = 24; set bitmapPresent = 0;\n'
        + "set values = {"
        + ", ".join(repr(v) for v in values)
        + "};\nwrite;\n"
    )


def write(name: str, rules: list[str]) -> None:
    sample = Path(subprocess.run(["codes_info", "-s"], check=True, capture_output=True, text=True).stdout.strip())
    with tempfile.TemporaryDirectory() as tmp:
        parts = []
        for i, rule in enumerate(rules):
            rule_file = Path(tmp) / f"rule{i}.txt"
            rule_file.write_text(rule)
            out = Path(tmp) / f"part{i}.grib2"
            subprocess.run(["grib_filter", "-o", str(out), str(rule_file), str(sample / "GRIB2.tmpl")], check=True)
            parts.append(out.read_bytes())
        (TESTS / name).write_bytes(b"".join(parts))
    print("wrote", TESTS / name)


def main() -> None:
    steps = list(range(1, 13))
    random.Random(23).shuffle(steps)
    ecmwf = [statistical(TP_ECMWF, 0, b, accum(0, b, 1e-3)) for b in steps]
    ecmwf.insert(4, instant(3, 'set centre = "ecmf"; set paramId = 167;', [temperature(3, p) for p in range(POINTS)]))
    write("windows_ecmwf_tp.grib2", ecmwf)

    for a, b in ((0, 3), (0, 6), (6, 9), (6, 12)):
        write(
            f"windows_gfs_f{b:03d}.grib2",
            [
                statistical(TP_NCEP, a, b, accum(a, b)),
                statistical(TCC_NCEP, a, b, avg(a, b)),
                statistical(TMAX_NCEP, a, b, maximum(a, b)),
            ],
        )

    write(
        "windows_gfs_06z_f009.grib2",
        [statistical(TP_NCEP, 6, 9, [100.0 + v for v in accum(6, 9)], run="set dataTime = 600;\n")],
    )

    hrrr = []
    for b in (1, 2, 3):
        hrrr.append(statistical(TP_NCEP, 0, b, accum(0, b)))
        if b > 1:
            hrrr.append(statistical(TP_NCEP, b - 1, b, accum(b - 1, b)))
    write("windows_hrrr.grib2", hrrr)

    write("windows_instant_totals.grib2", [instant(b, TP_NCEP[1], accum(0, b)) for b in (1, 2, 3)])

    write(
        "windows_masked.grib2",
        [
            statistical(TP_ECMWF, 0, b, accum(0, b, 1e-3), masked=frozenset({0, 7} | ({3} if b == 4 else set())))
            for b in range(1, 7)
        ],
    )


    samples = [instant(s, T2_ECMWF, [sample(s, p) for p in range(POINTS)], NEXT_DAY) for s in [*range(13), 15, 18, 21, 24]]
    extremes = [
        statistical(param, a, a + 3, values(a, a + 3), run=NEXT_DAY)
        for a in range(0, 24, 3)
        for param, values in ((TMAX3_ECMWF, highest), (TMIN3_ECMWF, lowest))
    ]
    write("windows_temperature_ecmwf.grib2", samples + extremes)

    samples = [instant(s, T2_NCEP, [sample(s, p) for p in range(POINTS)], NEXT_DAY) for s in range(0, 25, 3)]
    extremes = [
        statistical(param, a, a + 6, values(a, a + 6), run=NEXT_DAY)
        for a in range(0, 24, 6)
        for param, values in ((TMAX_NCEP, highest), (TMIN_NCEP, lowest))
    ]
    write("windows_temperature_gfs.grib2", samples + extremes)


if __name__ == "__main__":
    main()
