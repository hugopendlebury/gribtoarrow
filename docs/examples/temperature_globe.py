"""A rotating globe of 2 m temperature through a GFS forecast, as an animated GIF (the animation at the top of the README).

The pipeline is gribtoarrow from end to end:

1. ``GribReader.from_url`` downloads only the 2 m temperature message of each forecast hour from NOAA's open data on AWS
   (about 1 MB of a 500 MB file, found through the ``.idx`` next to it).
2. ``to_parquet(geometry="point")`` writes it as GeoParquet: the grid points as a GeoArrow ``geometry`` column.
3. GeoPandas reads that geometry and reprojects the points onto the globe (``to_crs``), turned a little every frame.

Run it with the plotting libraries alongside gribtoarrow::

    uv run --with geopandas --with cartopy --with matplotlib --with pillow \\
        python docs/examples/temperature_globe.py --out t2m_globe.gif

The downloads are kept in ``--cache`` (GeoParquet, one file per forecast hour), so a second run only renders.
"""

from __future__ import annotations

import argparse
import datetime
import io
import os
from concurrent.futures import ThreadPoolExecutor

import cartopy.crs as ccrs
import geopandas as gpd
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pyarrow.parquet as pq
from matplotlib.colors import TwoSlopeNorm
from PIL import Image

from gribtoarrow import GribReader

URL = "https://noaa-gfs-bdp-pds.s3.amazonaws.com/gfs.{day:%Y%m%d}/{hour:02d}/atmos/gfs.t{hour:02d}z.pgrb2.0p25.f{step:03d}"

BACKGROUND = "#0d1117"  # GitHub's dark canvas, so the GIF sits well in light and dark READMEs
INK = "#e6edf3"
QUIET = "#8b949e"


def fetch(run: datetime.datetime, steps: list[int], cache: str, workers: int = 8) -> list[str]:
    """GeoParquet file of 2 m temperature for every forecast step (downloaded once, then read from ``cache``)."""
    os.makedirs(cache, exist_ok=True)

    def one(step: int) -> str:
        path = os.path.join(cache, f"t2m_{run:%Y%m%d%H}_f{step:03d}.parquet")
        if not os.path.exists(path):
            url = URL.format(day=run, hour=run.hour, step=step)
            reader = GribReader.from_url(url, where=r":TMP:2 m above ground:")
            reader.to_parquet(path, single_file=True, geometry="point")
        return path

    with ThreadPoolExecutor(workers) as pool:
        return list(pool.map(one, steps))


def render(files: list[str], out: str, size: int = 480, turns: float = 1.0, frame_ms: int = 90) -> None:
    # the grid is the same at every step: its points (the GeoArrow geometry) are read once, the values per step
    grid = pq.read_table(files[0], columns=["geometry"])
    points = gpd.GeoDataFrame.from_arrow(grid).geometry
    values = [pq.read_table(f, columns=["Values"])["Values"].to_numpy() - 273.15 for f in files]
    times = [pq.read_table(f, columns=["datetime"])["datetime"][0].as_py() for f in files]
    run = times[0]

    # temperature has a meaningful midpoint, freezing: a diverging scale centred on 0 °C, clipped at -40 / +40 °C
    norm = TwoSlopeNorm(vmin=-40, vcenter=0, vmax=40)
    cmap = plt.get_cmap("RdBu_r")

    # layout in pixels: title band, the globe, then the colour bar and the footer
    dpi = 100
    top, globe, bottom = 62, size - 40, 78
    height = top + globe + bottom
    frames: list[Image.Image] = []
    for i, (value, when) in enumerate(zip(values, times)):
        # the globe turns westwards, like the sun's path, and tilts a little towards the north
        lon0 = 20 - 360 * turns * i / len(files)
        projection = ccrs.Orthographic(central_longitude=lon0, central_latitude=25)
        projected = points.to_crs(projection)
        x, y = projected.x.to_numpy(), projected.y.to_numpy()
        visible = np.isfinite(x) & np.isfinite(y)

        fig = plt.figure(figsize=(size / dpi, height / dpi), dpi=dpi, facecolor=BACKGROUND)
        ax = fig.add_axes(((size - globe) / 2 / size, bottom / height, globe / size, globe / height), projection=projection)
        ax.set_facecolor(BACKGROUND)
        ax.set_global()
        ax.scatter(
            x[visible], y[visible], c=value[visible], s=0.8, marker="s", linewidths=0,
            cmap=cmap, norm=norm, transform=projection, rasterized=True,
        )
        ax.coastlines(resolution="110m", color=INK, linewidth=0.45, alpha=0.7)
        ax.spines["geo"].set_edgecolor(QUIET)
        ax.spines["geo"].set_linewidth(0.6)

        fig.text(0.5, 1 - 12 / height, "2 m temperature", ha="center", va="top", color=INK, fontsize=14, fontweight="bold")
        hours = int((when - run).total_seconds() // 3600)
        fig.text(
            0.5, 1 - 36 / height, f"{when:%a %d %b %H:%M} UTC  ·  GFS forecast +{hours:d} h",
            ha="center", va="top", color=QUIET, fontsize=9.5, family="monospace",
        )

        cax = fig.add_axes((0.2, 50 / height, 0.6, 8 / height))
        bar = fig.colorbar(plt.cm.ScalarMappable(norm=norm, cmap=cmap), cax=cax, orientation="horizontal")
        bar.set_ticks([-40, -20, 0, 20, 40])
        bar.ax.tick_params(colors=QUIET, labelsize=8.5, length=0, pad=2)
        bar.outline.set_visible(False)
        fig.text(0.82, 54 / height, "°C", ha="left", va="center", color=QUIET, fontsize=8.5)
        fig.text(
            0.5, 10 / height, "GRIB  →  gribtoarrow  →  GeoArrow  →  GeoPandas",
            ha="center", va="bottom", color=QUIET, fontsize=8.5, family="monospace",
        )

        buffer = io.BytesIO()
        fig.savefig(buffer, format="png", dpi=dpi, facecolor=BACKGROUND)
        plt.close(fig)
        frames.append(Image.open(buffer).convert("RGB"))
        print(f"frame {i + 1}/{len(files)}", end="\r", flush=True)

    # one shared palette for every frame: no flicker, and a smaller file
    palette = frames[len(frames) // 2].quantize(colors=160, method=Image.Quantize.MEDIANCUT)
    gif = [f.quantize(palette=palette, dither=Image.Dither.NONE) for f in frames]
    gif[0].save(out, save_all=True, append_images=gif[1:], duration=frame_ms, loop=0, optimize=True)
    print(f"\nwrote {out} ({os.path.getsize(out) / 1e6:.1f} MB, {len(gif)} frames)")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("--run", default="2026-12-01T00", help="GFS run, YYYY-MM-DDTHH (00, 06, 12 or 18)")
    parser.add_argument("--hours", type=int, default=72, help="forecast hours to animate")
    parser.add_argument("--step", type=int, default=1, help="hours between frames")
    parser.add_argument("--cache", default="gfs_t2m_cache", help="directory for the downloaded GeoParquet files")
    parser.add_argument("--out", default="t2m_globe.gif")
    parser.add_argument("--size", type=int, default=480, help="width of the GIF in pixels")
    args = parser.parse_args()

    run = datetime.datetime.strptime(args.run, "%Y-%m-%dT%H")
    files = fetch(run, list(range(0, args.hours + 1, args.step)), args.cache)
    render(files, args.out, size=args.size)


if __name__ == "__main__":
    main()
