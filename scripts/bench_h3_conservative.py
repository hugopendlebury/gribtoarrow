"""Times the conservative H3 remapping (issue #44) on the global 0.25 degree grid of tests/ecmwfaifs0h.grib.

For each resolution: building the weights (cold, all threads), applying them to one message (warm), the number of
weights and the memory they take. Prints a markdown table (for the README).

    uv run python scripts/bench_h3_conservative.py
"""

from __future__ import annotations

import statistics
import time
from pathlib import Path

import gribtoarrow
from gribtoarrow import _core

FILE = Path(__file__).resolve().parent.parent / "tests" / "ecmwfaifs0h.grib"
RESOLUTIONS = (3, 4, 5)
APPLY_RUNS = 5


def main() -> None:
    message = next(iter(gribtoarrow.GribReader(str(FILE))))
    data = message.get_data(names="legacy", longitudes="file")
    lat = data.column("Latitudes").combine_chunks()
    lon = data.column("Longitudes").combine_chunks()
    values = data.column("Values").combine_chunks()
    nj, ni = 721, 1440
    print(f"{FILE.name}: {nj} x {ni} = {nj * ni:,} cells\n")
    print("| H3 resolution | hexagons | weights | memory | build (cold) | apply (per message) |")
    print("|---|---|---|---|---|---|")
    for resolution in RESOLUTIONS:
        start = time.perf_counter()
        weights = _core.h3_conservative_weights(lat, lon, nj, ni, resolution)
        build = time.perf_counter() - start
        runs = []
        for _ in range(APPLY_RUNS):
            start = time.perf_counter()
            weights.apply(values)
            runs.append(time.perf_counter() - start)
        print(
            f"| {resolution} | {weights.num_hexagons:,} | {weights.num_weights:,} | {weights.nbytes / 1e6:.0f} MB | "
            f"{build:.1f} s | {statistics.median(runs) * 1000:.0f} ms |"
        )


if __name__ == "__main__":
    main()
