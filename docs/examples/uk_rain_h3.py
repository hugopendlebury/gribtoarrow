"""Does it rain more in the west of the UK? The README figures docs/images/uk_rain_h3*.png, made with H3 hexagons.

    pip install gribtoarrow duckdb matplotlib cartopy
    python docs/examples/uk_rain_h3.py [--cache DIR] [--month 2026-11]

The data is ECMWF's open IFS forecast on AWS (the public bucket ``ecmwf-forecasts``, no account): the 0.25 degree
00 UTC run of every day of the month, ``tp`` (total precipitation, metres) at step 24, i.e. the rain accumulated in the
first 24 hours. Only that one message (about 0.4 MB) of each very large file is downloaded, found with the ``.index``
file and a byte range request (``gribtoarrow.index`` and ``gribtoarrow._remote``), and cached under ``--cache``.

``with_h3`` reads every day at the centres of the same H3 hexagons (resolution 5, about 253 km2, the size that samples
the 0.25 degree grid without gaps), the days are stacked in DuckDB and averaged per hexagon with ``GROUP BY h3``,
and the hexagons are drawn from the boundaries DuckDB's ``h3`` extension gives. Needs the network (the bucket, the
DuckDB community extension, Natural Earth for the coastlines).

This is 24 hour *forecasts* of one month, a proxy for the weather, not an observed climatology.
"""

from __future__ import annotations

import argparse
import datetime as dt
import re
import tempfile
import time
from pathlib import Path

import cartopy.crs as ccrs
import cartopy.feature as cfeature
import cartopy.io.shapereader as shpreader
import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pyarrow as pa  # noqa: E402
from matplotlib.collections import PolyCollection  # noqa: E402

from gribtoarrow import GribReader, h3  # noqa: E402
from gribtoarrow._remote import RangeRequestError, fetch_ranges  # noqa: E402
from gribtoarrow.index import filter_index, read_index  # noqa: E402

BUCKET = "https://ecmwf-forecasts.s3.eu-central-1.amazonaws.com"
RESOLUTION = 5  # about 253 km2 a hexagon: 0.25 degrees is ~476 km2 at 52 N, so every cell has a centre in it
BOX = (-11.0, 49.5, 2.5, 61.0)  # west, south, east, north: the UK and Ireland
OUT = Path(__file__).resolve().parents[1] / "images"

THEMES = {
    "light": {
        "surface": "#ffffff",
        "ink": "#1f2328",
        "muted": "#59636e",
        "line": "#1f2328",
        "land": "#59636e",
        "accent": "#0550ae",
        "band": "#a5d6ff",
        "cmap": "Blues",
    },
    "dark": {
        "surface": "#0d1117",
        "ink": "#e6edf3",
        "muted": "#9198a1",
        "line": "#f0f6fc",
        "land": "#9198a1",
        "accent": "#79c0ff",
        "band": "#1f4e79",
        "cmap": "Blues_r",
    },
}


# ---------------------------------------------------------------------------------------------------------------------
# download: one message a day, by byte range, cached
# ---------------------------------------------------------------------------------------------------------------------


def retry(action, what: str, attempts: int = 8):
    """S3 answers 503 SlowDown when asked too fast: wait and try again. A 404 (day not there) is not retried."""
    for attempt in range(attempts):
        try:
            return action()
        except (RangeRequestError, OSError) as error:
            if "404" in str(error) or "403" in str(error) or attempt == attempts - 1:
                raise
            time.sleep(min(2.0 * 2**attempt, 60.0))
    raise AssertionError(what)


def fetch_day(day: dt.date, cache: Path) -> Path | None:
    """The cached GRIB file with the step 24 ``tp`` message of the 00 UTC run of ``day``, None if the day is missing."""
    path = cache / f"{day:%Y%m%d}_00z_tp_step24.grib2"
    if path.exists():
        return path
    base = f"{BUCKET}/{day:%Y%m%d}/00z/ifs/0p25/oper/{day:%Y%m%d}000000-24h-oper-fc"
    try:
        index = retry(lambda: read_index(base + ".index"), "index")
    except (RangeRequestError, OSError) as error:
        print(f"{day}: no index ({error})")
        return None
    row = filter_index(index, {"param": "tp", "levtype": "sfc"})
    if row.num_rows != 1:
        print(f"{day}: the index has {row.num_rows} tp messages, skipped")
        return None
    offset, length = row["offset"][0].as_py(), row["length"][0].as_py()
    data = retry(lambda: fetch_ranges(base + ".grib2", [(offset, length)]), "tp")
    path.write_bytes(data)
    return path


# ---------------------------------------------------------------------------------------------------------------------
# the analysis: with_h3 per day, GROUP BY h3 in DuckDB
# ---------------------------------------------------------------------------------------------------------------------


def land_shapes():
    """The UK and Ireland (Natural Earth 10 m) as shapely geometries."""
    path = shpreader.natural_earth("10m", "cultural", "admin_0_countries")
    wanted = {"GBR": "UK", "IRL": "Ireland"}
    found = {}
    for record in shpreader.Reader(path).records():
        code = record.attributes.get("ADM0_A3")
        if code in wanted:
            found[wanted[code]] = record.geometry
    return found


def stack_days(files: dict[dt.date, Path]) -> pa.Table:
    """One table: a row per (day, hexagon of the box) with the precipitation in mm, read with ``with_h3``."""
    west, south, east, north = BOX
    box = {
        "type": "Polygon",
        "coordinates": [
            [[west, south], [east, south], [east, north], [west, north], [west, south]]
        ],
    }
    cells = h3.cells_in_shapes(box, RESOLUTION)
    print(f"{cells.num_rows} hexagons of resolution {RESOLUTION} in the box")
    days = []
    for day, path in files.items():
        table = GribReader(str(path)).with_h3(cells["h3"]).to_table(names="v1")
        table = table.select(["h3", "value"]).append_column(
            "day", pa.array([day] * table.num_rows, pa.date32())
        )
        days.append(table)
    return pa.concat_tables(days)


def hexagon_means(days: pa.Table, land: pa.Table) -> pa.Table:
    """Mean mm / day per hexagon, with its centre, boundary and whether its centre is on land (UK / Ireland)."""
    con = duckdb.connect()
    con.execute("INSTALL h3 FROM community")
    con.execute("LOAD h3")
    con.register("days", days)
    con.register("land", land)
    means = con.sql(
        """
        SELECT d.h3,
               avg(d.value) * 1000.0 AS mm_per_day,
               count(*) AS days,
               h3_cell_to_lat(d.h3) AS lat,
               h3_cell_to_lng(d.h3) AS lon,
               h3_cell_to_boundary_wkt(d.h3) AS boundary,
               max(l.country) AS country
        FROM days d LEFT JOIN land l ON d.h3 = l.h3
        WHERE d.value IS NOT NULL
        GROUP BY d.h3
        ORDER BY d.h3
        """
    ).to_arrow_table()
    # the mixed resolution recipe: cells of different resolutions never match with =, so go to the coarser parent
    coarse = con.execute(
        "SELECT count(DISTINCT h3_cell_to_parent(h3, 4)) FROM days"
    ).fetchone()
    joined = con.execute(
        "SELECT count(*) FROM (SELECT DISTINCT h3 FROM days) a JOIN "
        "(SELECT DISTINCT h3_cell_to_parent(h3, 4) AS h3 FROM days) b ON a.h3 = b.h3"
    ).fetchone()
    print(
        f"{means.num_rows} hexagons at resolution 5, {coarse[0]} parents at resolution 4; "
        f"a join of the two resolutions on = matches {joined[0]} rows"
    )
    return means


def west_east(means: pa.Table) -> dict[str, float]:
    """Mean mm / day of the land hexagons of Great Britain west and east of its middle, and a per degree trend."""
    country = np.array(means["country"].to_pylist())
    lat = means["lat"].to_numpy()
    lon = means["lon"].to_numpy()
    mm = means["mm_per_day"].to_numpy()
    uk = (
        (country == "UK") & (lon > -6.0) & (lat < 55.9)
    )  # Great Britain without Northern Ireland and the north
    split = float(np.median(lon[uk]))
    west, east = uk & (lon < split), uk & (lon >= split)
    out = {
        "split_lon": split,
        "west_mean": float(mm[west].mean()),
        "east_mean": float(mm[east].mean()),
        "west_n": int(west.sum()),
        "east_n": int(east.sum()),
    }
    # the same, at similar latitudes only (the north is wetter, and the west of GB reaches further north)
    for name, selection in (("west", west), ("east", east)):
        band = selection & (lat >= 51.5) & (lat <= 54.5)
        out[f"{name}_mean_51_5_54_5"] = float(mm[band].mean())
    ireland = country == "Ireland"
    out["ireland_mean"] = float(mm[ireland].mean())
    out["slope_mm_per_degree_east"] = float(np.polyfit(lon[uk], mm[uk], 1)[0])
    return out


# ---------------------------------------------------------------------------------------------------------------------
# the figure
# ---------------------------------------------------------------------------------------------------------------------


def hexagons(means: pa.Table) -> np.ndarray:
    """The boundaries (n, 6, 2) as (lon, lat) from DuckDB's ``h3_cell_to_boundary_wkt``."""
    rings = []
    for wkt in means["boundary"].to_pylist():
        pairs = re.findall(r"(-?\d+\.?\d*(?:e-?\d+)?)\s+(-?\d+\.?\d*(?:e-?\d+)?)", wkt)
        rings.append([(float(x), float(y)) for x, y in pairs[:6]])
    return np.array(rings)


def draw(theme: str, means: pa.Table, stats: dict[str, float], caption: str) -> None:
    t = THEMES[theme]
    plt.rcParams.update(
        {"font.family": "DejaVu Sans", "font.size": 10, "text.color": t["ink"]}
    )
    fig = plt.figure(figsize=(13, 6.4), facecolor=t["surface"])
    west, south, east, north = BOX

    # left: the map
    # Mercator: the longitude / latitude box of the hexagons is a rectangle on the page
    ax = fig.add_axes([0.0, 0.1, 0.52, 0.84], projection=ccrs.Mercator())
    ax.set_facecolor(t["surface"])
    ax.set_extent([west, east, south, north], crs=ccrs.PlateCarree())
    mm = means["mm_per_day"].to_numpy()
    top = float(np.ceil(np.percentile(mm, 99) / 0.5) * 0.5)
    shapes = hexagons(means)
    collection = PolyCollection(
        shapes,
        array=np.clip(mm, 0, top),
        cmap=t["cmap"],
        clim=(0, top),
        edgecolors=t["surface"],
        linewidths=0.25,
        transform=ccrs.PlateCarree(),
        rasterized=True,
    )
    ax.add_collection(collection)
    ax.add_feature(
        cfeature.COASTLINE.with_scale("10m"), linewidth=0.8, edgecolor=t["line"]
    )
    ax.add_feature(
        cfeature.BORDERS.with_scale("10m"),
        linewidth=0.4,
        edgecolor=t["land"],
        linestyle=":",
    )
    ax.spines["geo"].set_edgecolor(t["surface"])
    cb = fig.colorbar(
        collection,
        ax=ax,
        orientation="horizontal",
        shrink=0.62,
        pad=0.02,
        aspect=32,
        extend="max",
    )
    cb.set_label("mean precipitation (mm / day)", color=t["ink"])
    cb.ax.tick_params(colors=t["muted"], labelsize=9)
    cb.outline.set_visible(False)
    ax.set_title(
        "Mean rain per H3 hexagon (resolution 5)",
        color=t["ink"],
        fontsize=12,
        loc="left",
        pad=8,
    )

    # right: land hexagons by degree of longitude, west to east
    uk_ireland = np.array([c is not None for c in means["country"].to_pylist()])
    lon = means["lon"].to_numpy()
    bx = fig.add_axes([0.57, 0.19, 0.41, 0.67])
    bx.set_facecolor(t["surface"])
    edges = np.arange(
        np.floor(lon[uk_ireland].min()), np.ceil(lon[uk_ireland].max()) + 1.0, 1.0
    )
    centres, mean, low, high, count = [], [], [], [], []
    for a, b in zip(edges[:-1], edges[1:]):
        inside = uk_ireland & (lon >= a) & (lon < b)
        if inside.sum() >= 5:
            centres.append((a + b) / 2)
            mean.append(mm[inside].mean())
            low.append(np.percentile(mm[inside], 10))
            high.append(np.percentile(mm[inside], 90))
            count.append(int(inside.sum()))
    bx.fill_between(
        centres,
        low,
        high,
        color=t["band"],
        alpha=0.8,
        linewidth=0,
        label="10th to 90th percentile of hexagons",
    )
    bx.plot(
        centres,
        mean,
        color=t["accent"],
        linewidth=2.2,
        marker="o",
        markersize=4.5,
        label="mean of land hexagons",
    )
    bx.set_xlim(edges[0], edges[-1])
    bx.set_ylim(0, None)
    bx.set_xlabel("longitude of the hexagon centre (west to east)", color=t["muted"])
    bx.set_ylabel("mm / day", color=t["muted"])
    bx.tick_params(colors=t["muted"], labelsize=9)
    bx.xaxis.set_major_formatter(
        lambda v, _: f"{abs(v):.0f}°{'W' if v < 0 else 'E' if v > 0 else ''}"
    )
    for side in ("top", "right"):
        bx.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        bx.spines[side].set_color(t["muted"])
    bx.grid(axis="y", color=t["muted"], alpha=0.25, linewidth=0.6)
    bx.legend(frameon=False, loc="upper right", fontsize=9, labelcolor=t["ink"])
    bx.text(
        0.98,
        0.58,
        f"Great Britain, land hexagons\nwest of {abs(stats['split_lon']):.1f}°W: {stats['west_mean']:.1f} mm / day\n"
        f"east of {abs(stats['split_lon']):.1f}°W: {stats['east_mean']:.1f} mm / day",
        transform=bx.transAxes,
        ha="right",
        va="top",
        fontsize=10,
        color=t["ink"],
        linespacing=1.5,
    )
    bx.set_title(
        "Land hexagons of the UK and Ireland by longitude",
        color=t["ink"],
        fontsize=12,
        loc="left",
        pad=8,
    )

    fig.text(
        0.015, 0.035, caption, color=t["muted"], fontsize=8.5, va="center", ha="left"
    )
    suffix = "" if theme == "light" else "_dark"
    fig.savefig(OUT / f"uk_rain_h3{suffix}.png", dpi=110, facecolor=t["surface"])
    plt.close(fig)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--cache",
        type=Path,
        default=Path(tempfile.gettempdir()) / "uk_rain_cache",
        help="where the downloaded messages are kept",
    )
    parser.add_argument("--month", default="2026-11", help="YYYY-MM, default 2026-11")
    args = parser.parse_args()
    args.cache.mkdir(parents=True, exist_ok=True)

    first = dt.date.fromisoformat(args.month + "-01")
    days = []
    day = first
    while day.month == first.month:
        days.append(day)
        day += dt.timedelta(days=1)
    files = {}
    for day in days:
        path = fetch_day(day, args.cache)
        if path is not None:
            files[day] = path
    if not files:
        raise SystemExit("no data found")
    print(f"{len(files)} of {len(days)} days: {min(files)} to {max(files)}")

    countries = land_shapes()
    land = []
    for name, geometry in countries.items():
        cells = h3.cells_in_shapes(geometry, RESOLUTION)
        land.append(
            pa.table({"h3": cells["h3"], "country": pa.array([name] * cells.num_rows)})
        )
    land_table = pa.concat_tables(land)

    stacked = stack_days(files)
    means = hexagon_means(stacked, land_table)
    stats = west_east(means)
    print(
        {
            key: round(value, 3) if isinstance(value, float) else value
            for key, value in stats.items()
        }
    )

    start, end = min(files), max(files)
    missing = len(days) - len(files)
    span = f"{start:%-d %b} to {end:%-d %b %Y}" + (
        f", {missing} days missing" if missing else ""
    )
    caption = (
        f"ECMWF IFS 0.25° open data (AWS), 00 UTC run, precipitation accumulated over the first 24 h, {span} ({len(files)} days). "
        f"One month of forecasts, a proxy for the weather and not an observed climatology."
    )
    for theme in THEMES:
        draw(theme, means, stats, caption)


if __name__ == "__main__":
    main()
