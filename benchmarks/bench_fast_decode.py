"""What the simple packing decoder (src/fastdecode.cpp) saves: the same work with it on and off, in one process.

    python benchmarks/bench_fast_decode.py FILE...

`get_data` reads the whole grid of every message, `locations` the values nearest 1,000 points. Times are the best of
`--repeat` passes over the file, one thread, alternating on and off.
"""
import argparse
import random
import time
from pathlib import Path

import pyarrow as pa

from gribtoarrow import GribReader, _core


def whole_grid(path):
    for message in GribReader(path):
        message._core.getData()


def make_locations(path):
    rng = random.Random(1)
    table = pa.table({
        "lat": [rng.uniform(25, 50) for _ in range(1000)],
        "lon": [rng.uniform(-120, -75) for _ in range(1000)],
    })
    reader = GribReader(path).with_locations(table)

    def run(_path):
        # the nearest point lookups are cached in the reader by the first pass
        for message in reader:
            message.get_data_with_locations()

    return run


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("files", nargs="+")
    parser.add_argument("--repeat", type=int, default=7)
    args = parser.parse_args()
    print("| file | scenario | decoded by it | off (ms) | on (ms) | speed-up |\n|---|---|---:|---:|---:|---:|")
    for path in args.files:
        messages = sum(1 for _ in GribReader(path))
        for name, run in (("get_data", whole_grid), ("locations", make_locations(path))):
            run(path)
            best = {}
            for _ in range(args.repeat):
                for on in (False, True):
                    _core._setFastDecode(on)
                    before, start = _core._fastDecodeCount(), time.perf_counter()
                    run(path)
                    best[on] = min(best.get(on, 1e9), time.perf_counter() - start)
                    decoded = _core._fastDecodeCount() - before
            print(f"| {Path(path).name} | {name} | {decoded} of {messages} | {best[False] * 1e3:.1f} | "
                  f"{best[True] * 1e3:.1f} | {best[False] / best[True]:.2f}x |", flush=True)


if __name__ == "__main__":
    main()
