"""The figure of docs/guide/heights.md: why the height of a station matters.

    pip install matplotlib
    python docs/examples/station_heights.py

The numbers are monthly means of GFS forecasts of the 2 m temperature (0.25 degrees, the nearest grid point, the 00 UTC
run of every sixth day of 2026, 12 and 24 hours ahead) and of the measurements of NOAA GHCN-Hourly at the same times.
"""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

OUT = Path(__file__).resolve().parents[1] / "images"
MONTHS = "JFMAMJJASOND"
SION_FORECAST = [-3.1, -0.2, 0.8, 6.1, 10.6, 16.4, 17.8, 16.2, 14.6, 8.1, 1.0, -0.4]
SION_MEASURED = [1.6, 5.6, 7.6, 12.8, 18.1, 21.5, 23.5, 22.1, 19.2, 12.4, 7.1, 4.0]
# forecast minus measured
SION_ERROR = [-4.7, -5.8, -6.8, -6.6, -7.5, -5.1, -5.8, -5.9, -4.6, -4.3, -6.1, -4.4]
SION_CORRECTED = [2.0, 1.0, 0.0, 0.1, -0.7, 1.6, 1.0, 0.8, 2.2, 2.4, 0.6, 2.3]  # 6.5 degrees C per km
AMSTERDAM_ERROR = [1.1, 0.1, 1.5, 0.5, -0.4, -0.4, 0.9, 0.4, -0.1, 0.6, 0.9, -0.1]

THEMES = {
    "light": {"surface": "#ffffff", "ink": "#1f2328", "muted": "#59636e", "grid": "#e4e7ea",
              "forecast": "#257de0", "measured": "#f47230", "corrected": "#00b894"},
    "dark": {"surface": "#0d1117", "ink": "#e6edf3", "muted": "#9198a1", "grid": "#262c34",
             "forecast": "#338ced", "measured": "#e76624", "corrected": "#00a888"},
}  # fmt: skip


def draw(theme: str) -> None:
    t = THEMES[theme]
    plt.rcParams.update({"font.size": 11, "text.color": t["ink"], "font.family": "DejaVu Sans"})
    fig, (left, right) = plt.subplots(1, 2, figsize=(13, 4.8), facecolor=t["surface"])
    x = range(12)
    panels = (
        (left, "Sion, in a Swiss valley: GFS is too cold all year", "2 m temperature, °C", (-5, 27),
         [(SION_MEASURED, "measured", "measured", 0), (SION_FORECAST, "forecast", "forecast", 0)]),
        (right, "The error: forecast minus measured", "°C", (-8.5, 4),
         [(SION_CORRECTED, "corrected", "Sion, corrected\nfor the height", 0.35),
          (AMSTERDAM_ERROR, "muted", "Amsterdam,\nat sea level", -0.75), (SION_ERROR, "forecast", "Sion", 0)]),
    )  # fmt: skip
    for ax, title, unit, limits, series in panels:
        ax.set_facecolor(t["surface"])
        ax.set_title(title, loc="left", fontsize=13, color=t["ink"], pad=24)
        ax.text(0, 1.03, unit, transform=ax.transAxes, color=t["muted"], fontsize=10)
        ax.grid(axis="y", color=t["grid"], linewidth=1)
        ax.set_axisbelow(True)
        ax.spines[:].set_visible(False)
        ax.tick_params(length=0, colors=t["muted"])
        ax.set_xticks(list(x), list(MONTHS))
        ax.set_xlim(-0.3, 14.6)
        ax.set_ylim(*limits)
        for values, color, label, shift in series:
            ax.plot(x, values, color=t[color], linewidth=2, solid_capstyle="round", solid_joinstyle="round")
            ax.plot(11, values[-1], "o", color=t[color], markersize=8, markeredgecolor=t["surface"], markeredgewidth=2)
            ax.text(11.4, values[-1] + shift, label, color=t["ink"], va="center", fontsize=10.5)
    right.axhline(0, color=t["muted"], linewidth=1, zorder=1)
    fig.subplots_adjust(left=0.035, right=0.995, top=0.84, bottom=0.07, wspace=0.08)
    fig.savefig(OUT / f"station_heights{'_dark' if theme == 'dark' else ''}.png", dpi=110, facecolor=t["surface"])
    plt.close(fig)


for name in THEMES:
    draw(name)
