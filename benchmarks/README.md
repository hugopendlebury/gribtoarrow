# gribtoarrow benchmarks

Compares **gribtoarrow** (this repository) with **eccodes-python** (low level `codes_*` API) and
**xarray + cfgrib** on NOAA GFS 0.25 deg and HRRR data, plus derived multi-grid / mixed-edition files, and checks
that all three tools return *equivalent* results message by message and grid point by grid point.
Results and analysis: [RESULTS.md](RESULTS.md).

## Layout

| file | purpose |
|---|---|
| `pyproject.toml` | separate uv project (gribtoarrow as a path dependency + eccodes, cfgrib, xarray, pandas, polars, scipy, psutil, matplotlib). A separate project, not a dependency group, so the benchmark-only packages and their lock file never touch the library's own `pyproject.toml` / `uv.lock`, and the benchmark venv can be rebuilt independently. |
| `fetch_data.py` | downloads GFS (idx + HTTP Range, pinned date/cycle) and HRRR, writes `data/manifest.json` with sha256 |
| `make_derived.py` | builds `multi_grid_mixed.grib2` and `mixed_types.grib` (regional crops, 0.5 deg, GRIB1 conversions) |
| `run.py` | one configuration (tool, scenario, dataset, N), each repetition in a fresh subprocess |
| `matrix.py` | runs the whole matrix, writes `results/<timestamp>.json` |
| `verify.py` | the equivalence checks (JSON per scenario in `results/verify_*.json`) |
| `probe.py` | small targeted probes used in the "Issues found" section |
| `run_parallel.py`, `tool_parallel.py`, `tool_parallel_xr.py`, `verify_parallel.py`, `report_parallel.py` | the parallel benchmark (1/2/4/8 workers, all three tools) and the xarray chunk experiments, see [Parallel benchmark](#parallel-benchmark) |
| `probe_gil.py`, `probe_xarray_memory.py` | does eccodes-python release the GIL / where does cfgrib's memory go |
| `report.py` | markdown tables (`results/tables.md`) and PNG charts |
| `results/run1/` | run 1 (gribtoarrow `main` before the fixes): raw JSON, verify and probe output; `results/` itself holds run 2 (fixed build) |
| `tool_gribtoarrow.py`, `tool_eccodes.py`, `tool_xarray.py` | the three implementations of every scenario |

## Reproduce

```bash
# 0. libeccodes 2.41 prefix (any prefix built with scripts/build_eccodes.sh <prefix> works)
export PREFIX=/path/to/eccodes-prefix

# 1. build gribtoarrow + the benchmark environment (benchmarks/.venv)
CMAKE_PREFIX_PATH=$PREFIX uv sync --project benchmarks

#    To benchmark a different gribtoarrow checkout (e.g. a fix branch) without touching the lock file, reinstall it
#    into the benchmark venv (uv.lock keeps pointing at the relative path ".."):
#      CMAKE_PREFIX_PATH=$PREFIX uv pip install --python benchmarks/.venv/bin/python \
#          --reinstall-package gribtoarrow /path/to/gribtoarrow-checkout
#    and record its commit in the results:  export GTA_COMMIT=$(git -C /path/to/checkout rev-parse HEAD)

# 2. make eccodes-python / cfgrib load the SAME libeccodes as gribtoarrow
export ECCODES_DIR=$PREFIX            # run.py also sets ECCODES_PYTHON_USE_FINDLIBS=1
PY=benchmarks/.venv/bin/python

# 3. data (~260 MB download) and derived files; none of it is committed (benchmarks/data is git ignored)
$PY benchmarks/fetch_data.py
$PY benchmarks/make_derived.py

# 4. one configuration ...
$PY benchmarks/run.py --dataset gfs --scenario points --n 1000 --tool gribtoarrow
# ... or the matrix (about 1.5 h on an M2 Pro, dominated by eccodes' nearest search on 100k locations)
$PY benchmarks/matrix.py                  # run 1 plan (the first, pre-fix run)
$PY benchmarks/matrix.py --plan run2      # run 2 plan: everything gribtoarrow does + eccodes/xarray where feasible

# 5. equivalence checks, charts, tables
$PY benchmarks/verify.py --all
$PY benchmarks/probe.py
$PY benchmarks/report.py results/<run2>.json --carry=results/20261206-021045.json   # rows missing from run 2 come from run 1 (dagger)
```

ALWAYS export `ECCODES_DIR` before running anything: without it eccodes-python/cfgrib load the system libeccodes
(2.32.1 on the benchmark machine) and the comparison is no longer "same library" (the scripts print a warning).

Run the scripts as scripts (`python benchmarks/run.py`), not with `-m` from the repo root: the repository root contains the
source package `gribtoarrow/` (without the compiled module), which would shadow the build installed in the venv.

Datasets: `gfs`, `hrrr`, `multi` (multi-grid, mixed edition), `mixed` (regular_ll + Lambert in one file).
Scenarios: `metadata`, `decode`, `points`, `filtered`, `cache`. Tools: `gribtoarrow`, `eccodes`, `eccodes_reuse`
(points/cache only), `xarray`.

## Methodology

* Every timed run is a fresh Python process; the parent takes wall time, CPU time and peak RSS from `wait4()`'s rusage
  (bytes on macOS, KB on Linux, normalised). 1 warm-up + 3 timed runs, median (min-max) reported. A configuration whose
  warm-up already takes longer than 120 s is not repeated (the warm-up is the single measurement, flagged `single`).
* All numbers are **warm cache** (the files are in the OS page cache after the first read). No cold-cache run was done
  (`purge` needs sudo).
* Output goes to Parquet with identical settings for every tool (zstd level 3, one row group per message).
* Same libeccodes for everybody: gribtoarrow links the prefix (rpath); eccodes-python is pinned to `eccodes==2.41.0` and
  pointed at the prefix with `ECCODES_PYTHON_USE_FINDLIBS=1` + `ECCODES_DIR`; cfgrib uses eccodes-python. Each result JSON
  records the libeccodes files actually mapped into the worker (`lsof`).
* cfgrib is opened with `open_datasets`, `values_dtype=float64`, `indexpath=""`.
* Missing values: values equal to `missingValue` are null only where the message has a bitmap (`bitmapPresent=1`), for
  gribtoarrow (current main) and the eccodes tool alike; cfgrib yields NaN.
  `verify.py` aligns null / NaN.
* Locations: seeded; GFS includes antimeridian, pole and 0-meridian seam points and negative longitudes; HRRR points are
  inside the domain; multi-grid sets contain UK-only, US-only, neither and on/near-edge points.
* Naive eccodes nearest search costs about 6 ms per location per message on a GFS message and 315 ms on an HRRR message
  (it scans the grid); those configurations are capped with `--max-messages` (and extrapolated, flagged) or skipped.

## Parallel benchmark

Compares 1, 2, 4 and 8 workers for gribtoarrow (`GribReader.map`), eccodes-python (process pool, threads) and xarray + cfgrib +
dask (threads, `distributed` processes); results and method in the "Parallel decoding (1-8 workers)" section of
[RESULTS.md](RESULTS.md). It needs `dask[distributed]` (in `pyproject.toml`) and the same `ECCODES_DIR` setup as above, ideally
a libeccodes built with threads (`scripts/build_eccodes.sh`), which is required for eccodes-python threads to be safe.

```bash
PY=benchmarks/.venv/bin/python
# one configuration: tool = seq_gta gta_map gta_parts | seq_ecc ecc_proc ecc_thr | seq_xr xr_thr xr_dist
$PY benchmarks/run_parallel.py run --tool gta_parts --scenario decode --dataset hrrr --workers 4 --verify
# a whole cell of the matrix (scenario = decode | points (N = 100,000), dataset = gfs | hrrr | multi | mixed), writes
# results/parallel/<dataset>_<scenario>.json; every output is checked against the same tool's sequential output and deleted
$PY benchmarks/run_parallel.py matrix --dataset gfs --scenario decode [--ecc-variants kdtree,reuse] [--skip seq_xr,xr_thr,xr_dist]
# xarray chunk experiments: --variant eager | auto (chunks={}) | permsg | info | dataframe, --sched sync | threads | dist
$PY benchmarks/run_parallel.py xrc --scenario decode --dataset gfs --variant permsg --sched threads --workers 8
$PY benchmarks/probe_gil.py; $PY benchmarks/probe_xarray_memory.py --dataset hrrr --trace
$PY benchmarks/report_parallel.py        # results/parallel/tables.md and results/parallel_speedup.png
```

Each run is a fresh process tree; the parent samples the RSS of the whole tree every 50 ms (peak = max of the sum over the
process and all its descendants), takes user+sys CPU from `wait4`, and kills the tree above 12 GB. Outputs go to
`benchmarks/data/out/` (up to ~800 MB per decode run; keep a few GB free).
