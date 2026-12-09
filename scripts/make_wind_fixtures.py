"""Build small grid-relative 10 m wind GRIB2 test fixtures.

For issue #22 (rotating grid-relative winds to earth-relative). Each source
message in tests/ is turned into four messages that share its grid:

  pair A, step 0: 10u (u = 10.0 everywhere), 10v (v = 0.0 everywhere)
  pair B, step 1: 10u, 10v with pseudo-random values in [-20, 20)

All messages carry uvRelativeToGrid = 1. Pair B values are drawn from
random.Random(22), u for all points first, then v. They are packed with
grid_simple at 24 bits so decoded values match the written ones closely.

Outputs (written to tests/):
  wind_lambert_grid_relative.grib2
  wind_polar_stereo_grid_relative.grib2
  wind_rotated_ll_grid_relative.grib2

Requires the ecCodes CLI tools (grib_copy, grib_filter, grib_get) on PATH.
Run from the repository root:  python scripts/make_wind_fixtures.py
"""

import random
import subprocess
import tempfile
from pathlib import Path

TESTS = Path("tests")

# (source file, 1-based message number, output file)
SOURCES = [
    ("lambert_small.grib2", 1, "wind_lambert_grid_relative.grib2"),
    ("other_grids_small.grib2", 1, "wind_polar_stereo_grid_relative.grib2"),
    ("other_grids_small.grib2", 3, "wind_rotated_ll_grid_relative.grib2"),
]

UV_RELATIVE_TO_GRID = 8  # bit in resolutionAndComponentFlags


def run(args, **kwargs):
    return subprocess.run(args, check=True, capture_output=True, text=True, **kwargs)


def get_key(path, key):
    return run(["grib_get", "-p", key, str(path)]).stdout.strip()


def get_values(path):
    """Decoded values of a single-message file, via grib_get_data (lat lon value rows)."""
    out = run(["grib_get_data", str(path)]).stdout.splitlines()
    return [float(line.split()[-1]) for line in out[1:] if line.strip()]


def message_rule(short, number, flags, forecast_time, values):
    """grib_filter rule text producing one 10u or 10v message."""
    lines = [
        "set discipline = 0;",
        "set parameterCategory = 2;",
        f"set parameterNumber = {number};",
        "set typeOfFirstFixedSurface = 103;",
        "set scaleFactorOfFirstFixedSurface = 0;",
        "set scaledValueOfFirstFixedSurface = 10;",
        f"set resolutionAndComponentFlags = {flags};",
        f"set forecastTime = {forecast_time};",
        'set packingType = "grid_simple";',
        "set bitsPerValue = 24;",
        "set bitmapPresent = 0;",
    ]
    if values is not None:
        lines.append("set values = {" + ", ".join(repr(v) for v in values) + "};")
    lines.append("write;")
    return "\n".join(lines) + "\n"


def value_order(tmp, base, n, name):
    """Storage index that grib_get_data reads for each point, found by writing 0..n-1.

    On some grids (the polar stereographic source) the order that ecCodes writes
    values in is not the order it reads them back in. Probing once per grid lets
    the values be stored so that point k decodes to the k-th generated value.
    """
    probe = tmp / f"probe_{name}.grib2"
    rule = tmp / f"probe_{name}.filter"
    rule.write_text(message_rule("probe", 2, UV_RELATIVE_TO_GRID, 0, [float(i) for i in range(n)]))
    run(["grib_filter", "-o", str(probe), str(rule), str(base)])
    order = [int(round(x)) for x in get_values(probe)]
    if sorted(order) != list(range(n)):
        raise SystemExit(f"{name}: value order probe is not a permutation")
    return order


def store(values, order):
    """Arrange values so that point k of the decoded grid holds values[k]."""
    stored = [0.0] * len(values)
    for k, storage_index in enumerate(order):
        stored[storage_index] = values[k]
    return stored


def build_one(tmp, base, name, rule_text, out):
    rule = tmp / f"{name}.filter"
    rule.write_text(rule_text)
    run(["grib_filter", "-o", str(out), str(rule), str(base)])
    return out


def build_source(tmp, src, count, out_name):
    base = tmp / f"base_{count}_{out_name}"
    run(["grib_copy", "-w", f"count={count}", str(TESTS / src), str(base)])
    n = int(get_key(base, "numberOfValues"))
    flags = int(get_key(base, "resolutionAndComponentFlags")) | UV_RELATIVE_TO_GRID

    order = value_order(tmp, base, n, out_name)

    rng = random.Random(22)
    u_b = [rng.uniform(-20, 20) for _ in range(n)]
    v_b = [rng.uniform(-20, 20) for _ in range(n)]

    specs = [
        ("A_u", message_rule("10u", 2, flags, 0, store([10.0] * n, order))),
        ("A_v", message_rule("10v", 3, flags, 0, store([0.0] * n, order))),
        ("B_u", message_rule("10u", 2, flags, 1, store(u_b, order))),
        ("B_v", message_rule("10v", 3, flags, 1, store(v_b, order))),
    ]
    parts = []
    for name, text in specs:
        parts.append(build_one(tmp, base, f"{out_name}_{name}", text, tmp / f"{out_name}_{name}.grib2"))

    final = TESTS / out_name
    with open(final, "wb") as fh:
        for part in parts:
            fh.write(part.read_bytes())

    # Verify pair B decodes to the generated values (grid_simple, 24 bits).
    tol = 1e-4
    for idx, expected in ((2, u_b), (3, v_b)):
        decoded = get_values(final_message(tmp, final, idx))
        worst = max(abs(a - b) for a, b in zip(decoded, expected))
        if len(decoded) != n or worst > tol:
            raise SystemExit(f"{out_name} message {idx + 1}: max error {worst} (n={len(decoded)})")
        print(f"  message {idx + 1}: {len(decoded)} values, max abs error {worst:.2e}")
    return final


def final_message(tmp, final, index):
    """Extract message number index+1 (1-based) of final into a temp file."""
    out = tmp / f"check_{index}_{final.name}"
    run(["grib_copy", "-w", f"count={index + 1}", str(final), str(out)])
    return out


def main():
    for src, count, out_name in SOURCES:
        with tempfile.TemporaryDirectory() as tmpdir:
            print(f"{out_name} (from {src} message {count})")
            out = build_source(Path(tmpdir), src, count, out_name)
            print(f"  wrote {out} ({out.stat().st_size} bytes)")


if __name__ == "__main__":
    main()
