#!/usr/bin/env python3
"""Does eccodes-python release the GIL, and does it scale across threads?  (RESULTS.md, parallel section)

1. heartbeat: a pure-Python thread counts loop iterations while the main thread calls codes_get_values repeatedly;
   if the GIL were held during the C call the heartbeat would stall (compare with the idle heartbeat rate).
2. scaling: T threads, each with its OWN handle for the same message (codes_new_from_message on the raw bytes),
   decode `values` R times; wall time vs threads.
Also prints which libeccodes is loaded and whether it was built with GRIB_PTHREADS."""
from __future__ import annotations

import json
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from common import DATASETS, loaded_eccodes_libs, setup_eccodes_env  # noqa: E402

setup_eccodes_env()
import eccodes as ec  # noqa: E402


def main():
    path = DATASETS["gfs"]["path"]
    with open(path, "rb") as f:
        h = ec.codes_grib_new_from_file(f)
        raw = ec.codes_get_message(h)
        ec.codes_release(h)
    out = dict(libeccodes=loaded_eccodes_libs(), api_version=ec.codes_get_api_version(), message_bytes=len(raw))

    # 1. heartbeat
    def beat(stop, box):
        n = 0
        while not stop.is_set():
            n += 1
        box.append(n)
    res = {}
    for label, work in (("idle", lambda: time.sleep(2.0)),
                        ("during_codes_get_values", None)):
        stop, box = threading.Event(), []
        th = threading.Thread(target=beat, args=(stop, box))
        th.start()
        t0 = time.perf_counter()
        if work:
            work()
        else:
            hh = ec.codes_new_from_message(raw)
            while time.perf_counter() - t0 < 2.0:
                ec.codes_get_values(hh)
            ec.codes_release(hh)
        stop.set()
        th.join()
        res[label] = box[0] / (time.perf_counter() - t0)
    out["heartbeat_iterations_per_s"] = res
    out["heartbeat_ratio"] = res["during_codes_get_values"] / res["idle"]

    # 2. scaling (fixed total work: 64 decodes split over T threads)
    total = 64

    def job(k):
        hh = ec.codes_new_from_message(raw)
        try:
            for _ in range(k):
                ec.codes_get_values(hh)
        finally:
            ec.codes_release(hh)
    scal = {}
    for T in (1, 2, 4, 8):
        t0 = time.perf_counter()
        with ThreadPoolExecutor(T) as ex:
            list(ex.map(job, [total // T] * T))
        scal[T] = time.perf_counter() - t0
    out["decode_64x_wall_s_by_threads"] = scal
    out["speedup"] = {T: scal[1] / v for T, v in scal.items()}
    print(json.dumps(out, indent=1))


if __name__ == "__main__":
    main()
