"""Summary charts for the README: gribtoarrow vs xarray + cfgrib.

Every number below is copied from benchmarks/RESULTS.md (the section is named next to each block), so the charts can be
regenerated without re-running the benchmarks:

    benchmarks/.venv/bin/python benchmarks/charts_readme.py

Writes benchmarks/results/readme_*.png in a light and a dark (``*_dark.png``) variant.
"""

from __future__ import annotations

from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.lines import Line2D  # noqa: E402

OUT = Path(__file__).parent / "results"
FILES = ["GFS 0.25°", "HRRR Lambert", "Multi-grid\nGRIB1 + GRIB2", "Regular +\nLambert mixed"]

# --- data -------------------------------------------------------------------------------------------------------------
# "Metadata scan" table (run 2): wall s, one process
META = {"gribtoarrow": [0.58, 0.78, 0.84, 0.49], "xarray": [1.87, 18.98, 20.91, 111.0]}
# "Parallel decoding (1-8 workers)": best wall s of each tool, full decode -> Parquet and 100,000 locations -> Parquet.
# gribtoarrow: map, 8 threads writing part files (what to_parquet does). xarray: best of sequential / dask threads /
# dask processes (mixed: no-dask eager run from "xarray: chunks and memory", Dask did not help and needed 7-8.5 GB).
DECODE = {"gribtoarrow": [2.27, 2.71, 1.51, 2.30], "xarray": [4.07, 25.72, 25.22, 121.5]}
POINTS = {"gribtoarrow": [2.49, 2.50, 2.49, 1.30], "xarray": [10.06, 44.80, 35.85, 112.5]}
# "Timings" (run 2), one process: peak RSS MB, full decode -> Parquet and 100,000 locations -> Parquet
MEM_DECODE = {"gribtoarrow": [378, 633, 178, 451], "xarray": [485, 1581, 238, 5208]}
MEM_POINTS = {"gribtoarrow": [230, 388, 218, 333], "xarray": [1154, 1702, 745, 5310]}
# "Parallel decoding (1-8 workers)", HRRR full decode -> Parquet, wall s at 1 / 2 / 4 / 8 workers
WORKERS = [1, 2, 4, 8]
SCALING = {
    "gribtoarrow, a Parquet file per worker (to_parquet)": [10.58, 6.11, 3.57, 2.71],
    "gribtoarrow, one Parquet file": [9.25, 8.97, 9.10, 9.06],
    "xarray + cfgrib + Dask threads": [32.20, 35.11, 28.15, 25.72],
    "xarray + cfgrib + Dask processes": [33.63, 29.52, 27.53, 27.73],
}

# --- style (validated categorical slots 1 and 2: blue = gribtoarrow, orange = xarray) ----------------------------------
THEMES = {
    "light": dict(surface="#ffffff", text="#1f1f1f", muted="#5c5c5c", grid="#e6e6e6",
                  gribtoarrow="#257de0", xarray="#f47230"),
    "dark": dict(surface="#191919", text="#ededed", muted="#a8a8a8", grid="#333333",
                 gribtoarrow="#338ced", xarray="#e76624"),
}
LABEL = {"gribtoarrow": "gribtoarrow", "xarray": "xarray + cfgrib"}


def _style(ax, t, *, xgrid=True):
    ax.set_facecolor(t["surface"])
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(t["grid"])
    ax.tick_params(colors=t["muted"], length=0, labelsize=9)
    if xgrid:
        ax.xaxis.grid(True, color=t["grid"], linewidth=0.8)
    ax.set_axisbelow(True)


def _fmt_s(v: float) -> str:
    return f"{v:.0f} s" if v >= 20 else f"{v:.1f} s" if v >= 1 else f"{v:.2f} s"


def _fmt_mb(v: float) -> str:
    return f"{v / 1000:.1f} GB" if v >= 1000 else f"{v:.0f} MB"


def _paired_panel(ax, t, data, title, fmt, unit):
    """Horizontal bars, gribtoarrow above xarray for each file, values labelled at the bar end."""
    h = 0.36
    ys = range(len(FILES))
    top = max(max(v) for v in data.values())
    for k, (tool, offset) in enumerate((("gribtoarrow", -h / 2 - 0.02), ("xarray", h / 2 + 0.02))):
        for y, v in zip(ys, data[tool]):
            ax.barh(y + offset, v, height=h, color=t[tool], edgecolor=t["surface"], linewidth=1)
            ax.text(v + top * 0.015, y + offset, fmt(v), va="center", ha="left", fontsize=8.5,
                    color=t["text"], fontweight="bold" if tool == "gribtoarrow" else "normal")
    ax.set_yticks(list(ys), FILES, color=t["text"], fontsize=9)
    if not ax.yaxis_inverted():  # the y axis is shared between panels: invert it once
        ax.invert_yaxis()
    ax.set_xlim(0, top * 1.22)
    ax.set_xlabel(unit, color=t["muted"], fontsize=9)
    ax.set_title(title, color=t["text"], fontsize=10.5, loc="left", fontweight="bold")
    _style(ax, t)


def _legend(fig, t, y=0.0):
    handles = [Line2D([], [], color=t[k], linewidth=8, label=LABEL[k]) for k in ("gribtoarrow", "xarray")]
    fig.legend(handles=handles, loc="lower center", ncol=2, frameon=False, fontsize=9.5, labelcolor=t["text"],
               bbox_to_anchor=(0.5, y))


def chart_speedup(t, mode):
    groups = [("Open + read all metadata", META),
              ("Full decode -> Parquet", DECODE),
              ("100,000 locations -> Parquet", POINTS)]
    fig, axes = plt.subplots(1, 3, figsize=(12, 3.6), facecolor=t["surface"], sharey=True)
    for ax, (title, d) in zip(axes, groups):
        ratios = [x / g for g, x in zip(d["gribtoarrow"], d["xarray"])]
        for y, r in enumerate(ratios):
            ax.barh(y, r, height=0.55, color=t["gribtoarrow"], edgecolor=t["surface"], linewidth=1)
            ax.text(r * 1.08, y, f"{r:.0f}x" if r >= 10 else f"{r:.1f}x", va="center", ha="left", fontsize=10,
                    color=t["text"], fontweight="bold")
        ax.set_xscale("log")
        ax.set_xlim(1, 900)
        ax.set_xticks([1, 10, 100], ["1x", "10x", "100x"])
        ax.axvline(1, color=t["muted"], linewidth=1)
        ax.set_yticks(range(len(FILES)), FILES, color=t["text"], fontsize=9)
        if not ax.yaxis_inverted():  # the y axis is shared: invert it once
            ax.invert_yaxis()
        ax.set_title(title, color=t["text"], fontsize=10.5, loc="left", fontweight="bold")
        _style(ax, t)
    fig.suptitle("How many times faster gribtoarrow is than xarray + cfgrib (log scale)", color=t["text"],
                 fontsize=12, x=0.01, ha="left", fontweight="bold")
    fig.text(0.01, 0.005, "Wall time of the whole process (decode and locations: each tool's best of 1-8 workers), warm cache, "
             "Apple M2 Pro 10 cores, the same eccodes 2.41 for both. Source: benchmarks/RESULTS.md", color=t["muted"], fontsize=8)
    fig.tight_layout(rect=(0, 0.04, 1, 0.95))
    return fig


def chart_time(t, mode):
    fig, axes = plt.subplots(1, 3, figsize=(13, 4.2), facecolor=t["surface"], sharey=True)
    _paired_panel(axes[0], t, META, "Open + read all metadata", _fmt_s, "seconds (lower is better)")
    _paired_panel(axes[1], t, DECODE, "Full decode -> Parquet", _fmt_s, "seconds (lower is better)")
    _paired_panel(axes[2], t, POINTS, "100,000 locations -> Parquet", _fmt_s, "seconds (lower is better)")
    fig.suptitle("Wall time: gribtoarrow vs xarray + cfgrib (each tool's best of 1-8 workers for decode and locations)",
                 color=t["text"], fontsize=11.5, x=0.01, ha="left", fontweight="bold")
    _legend(fig, t)
    fig.tight_layout(rect=(0, 0.06, 1, 0.94))
    return fig


def chart_memory(t, mode):
    fig, axes = plt.subplots(1, 2, figsize=(11, 4.2), facecolor=t["surface"], sharey=True)
    _paired_panel(axes[0], t, MEM_DECODE, "Full decode -> Parquet", _fmt_mb, "peak memory, MB (lower is better)")
    _paired_panel(axes[1], t, MEM_POINTS, "100,000 locations -> Parquet", _fmt_mb, "peak memory, MB (lower is better)")
    fig.suptitle("Peak memory, one process: gribtoarrow vs xarray + cfgrib", color=t["text"], fontsize=11.5, x=0.01,
                 ha="left", fontweight="bold")
    _legend(fig, t)
    fig.tight_layout(rect=(0, 0.06, 1, 0.94))
    return fig


def chart_scaling(t, mode):
    fig, ax = plt.subplots(figsize=(8.5, 4.6), facecolor=t["surface"])
    styles = {
        "gribtoarrow, a Parquet file per worker (to_parquet)": (t["gribtoarrow"], "-", "o"),
        "gribtoarrow, one Parquet file": (t["gribtoarrow"], "--", "s"),
        "xarray + cfgrib + Dask threads": (t["xarray"], "-", "o"),
        "xarray + cfgrib + Dask processes": (t["xarray"], "--", "s"),
    }
    for name, ys in SCALING.items():
        color, ls, marker = styles[name]
        ax.plot(WORKERS, ys, color=color, linestyle=ls, linewidth=2, marker=marker, markersize=7,
                markeredgecolor=t["surface"], markeredgewidth=2, label=name)
        ax.text(8.25, ys[-1], _fmt_s(ys[-1]), va="center", ha="left", fontsize=9, color=t["text"],
                fontweight="bold" if name.startswith("gribtoarrow") else "normal")
    ax.set_xscale("log", base=2)
    ax.set_xticks(WORKERS, [str(w) for w in WORKERS])
    ax.set_xlim(0.9, 10)
    ax.set_ylim(0, 37)
    ax.set_xlabel("workers", color=t["muted"], fontsize=9)
    ax.set_ylabel("seconds (lower is better)", color=t["muted"], fontsize=9)
    ax.yaxis.grid(True, color=t["grid"], linewidth=0.8)
    _style(ax, t, xgrid=False)
    ax.set_title("HRRR full decode -> Parquet (26 messages, 50 M rows), by number of workers",
                 color=t["text"], fontsize=10.5, loc="left", fontweight="bold")
    ax.legend(frameon=False, fontsize=8.5, handlelength=4.5, labelcolor=t["text"], loc="center left", bbox_to_anchor=(0.02, 0.52))
    fig.tight_layout()
    return fig


def main() -> None:
    OUT.mkdir(exist_ok=True)
    for mode, t in THEMES.items():
        suffix = "" if mode == "light" else "_dark"
        for name, make in (("speedup", chart_speedup), ("time", chart_time), ("memory", chart_memory),
                           ("scaling", chart_scaling)):
            fig = make(t, mode)
            path = OUT / f"readme_{name}{suffix}.png"
            fig.savefig(path, dpi=150, facecolor=t["surface"])
            plt.close(fig)
            print(path)


if __name__ == "__main__":
    main()
