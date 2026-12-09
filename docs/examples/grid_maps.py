"""Maps drawn from GribMessage.to_numpy_grid(): the README figures docs/images/grid_maps*.png.

    pip install gribtoarrow matplotlib cartopy
    python docs/examples/grid_maps.py GFS_FILE HRRR_FILE

GFS_FILE is a GFS 0.25 degree file with 500 hPa geopotential height and 250 hPa u / v wind (the benchmark file
benchmarks/data/gfs_subset.grib2), HRRR_FILE a HRRR surface file (benchmarks/data/hrrr_f00.grib2).
"""

from __future__ import annotations

import sys
from pathlib import Path

import cartopy.crs as ccrs
import cartopy.feature as cfeature
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402

from gribtoarrow import GribReader  # noqa: E402

OUT = Path(__file__).resolve().parents[1] / "images"

THEMES = {
    "light": {"surface": "#ffffff", "ink": "#1f2328", "muted": "#59636e", "line": "#1f2328", "land": "#59636e"},
    "dark": {"surface": "#0d1117", "ink": "#e6edf3", "muted": "#9198a1", "line": "#f0f6fc", "land": "#9198a1"},
}


def first(path: str, short_name: str, level: int, step: int = 0):
    """The 2-D grid of the first message with this shortName, level and step."""
    for m in GribReader(path):
        if m.get_short_name() == short_name and m.try_get_key("level") == level and m.get_step() == step:
            return m.to_numpy_grid(), m
    raise LookupError(f"{short_name} at level {level}, step {step} is not in {path}")


def gfs_jet(path: str):
    (u, lat, lon), _ = first(path, "u", 250)
    (v, _, _), _ = first(path, "v", 250)
    (z, _, _), _ = first(path, "gh", 500)
    return lat, lon, np.hypot(u, v) * 1.94384, z / 10.0  # knots, decametres


def hrrr_t2m(path: str):
    grid, message = first(path, "2t", 2)
    return grid.lat, grid.lon, grid.values - 273.15, message


def draw(theme: str, gfs, hrrr) -> None:
    t = THEMES[theme]
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "text.color": t["ink"]})
    fig = plt.figure(figsize=(13, 5.2), facecolor=t["surface"])

    # Left: GFS, a regular 0.25 degree grid with 1-D axes. contourf / contour need the 2-D layout.
    lat, lon, speed, z500 = gfs
    north = lat >= 5  # the hemisphere in view
    lat, speed, z500 = lat[north], speed[north], z500[north]
    # close the seam at 180°: repeat the first column at lon + 360
    lon = np.append(lon, lon[0] + 360)
    speed = np.concatenate([speed, speed[:, :1]], axis=1)
    z500 = np.concatenate([z500, z500[:, :1]], axis=1)
    ax = fig.add_subplot(1, 2, 1, projection=ccrs.Orthographic(-40, 55))
    ax.set_facecolor(t["surface"])
    ax.set_global()
    levels = np.arange(50, 181, 10)
    cf = ax.contourf(lon, lat, speed, levels=levels, cmap="Blues" if theme == "light" else "Blues_r",
                     extend="max", transform=ccrs.PlateCarree())
    ax.contour(lon, lat, z500, levels=np.arange(480, 600, 6), colors=t["line"], linewidths=0.7,
               transform=ccrs.PlateCarree())
    ax.add_feature(cfeature.COASTLINE, linewidth=0.4, edgecolor=t["land"])
    ax.spines["geo"].set_edgecolor(t["muted"])
    cb = fig.colorbar(cf, ax=ax, orientation="horizontal", shrink=0.7, pad=0.03)
    cb.set_label("250 hPa wind speed (kt)", color=t["ink"])
    cb.ax.tick_params(colors=t["muted"], labelsize=8)
    cb.outline.set_visible(False)
    ax.set_title("GFS 0.25°: jet stream, 500 hPa height every 6 dam", color=t["ink"], fontsize=11, loc="left")

    # Right: HRRR, Lambert conformal with 2-D lat / lon. pcolormesh on the grid as it is.
    lat, lon, t2m, message = hrrr
    proj = ccrs.LambertConformal(
        central_longitude=message.try_get_key("LoVInDegrees") - 360,
        central_latitude=message.try_get_key("LaDInDegrees"),
        standard_parallels=(message.try_get_key("Latin1InDegrees"), message.try_get_key("Latin2InDegrees")),
    )
    ax = fig.add_subplot(1, 2, 2, projection=proj)
    ax.set_facecolor(t["surface"])
    ax.set_extent([-120, -74, 24.5, 50], crs=ccrs.PlateCarree())
    lim = 30
    pm = ax.pcolormesh(lon, lat, t2m, cmap="RdBu_r", vmin=-lim, vmax=lim, shading="nearest",
                       transform=ccrs.PlateCarree(), rasterized=True)
    ax.add_feature(cfeature.STATES, linewidth=0.3, edgecolor=t["land"])
    ax.add_feature(cfeature.COASTLINE, linewidth=0.5, edgecolor=t["land"])
    ax.spines["geo"].set_edgecolor(t["muted"])
    cb = fig.colorbar(pm, ax=ax, orientation="horizontal", shrink=0.7, pad=0.03, extend="both")
    cb.set_label("2 m temperature (°C)", color=t["ink"])
    cb.ax.tick_params(colors=t["muted"], labelsize=8)
    cb.outline.set_visible(False)
    ax.set_title("HRRR 3 km Lambert: 2 m temperature", color=t["ink"], fontsize=11, loc="left")

    fig.subplots_adjust(left=0.01, right=0.99, top=0.93, bottom=0.04, wspace=0.04)
    suffix = "" if theme == "light" else "_dark"
    fig.savefig(OUT / f"grid_maps{suffix}.png", dpi=110, facecolor=t["surface"])
    plt.close(fig)


if __name__ == "__main__":
    gfs = gfs_jet(sys.argv[1])
    hrrr = hrrr_t2m(sys.argv[2])
    for theme in THEMES:
        draw(theme, gfs, hrrr)
