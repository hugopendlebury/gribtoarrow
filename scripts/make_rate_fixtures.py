"""Writes tests/rate_parameters.grib2: one GRIB2 message per parameter of gribtoarrow._rates.RATES and
gribtoarrow._means (the time means of instantaneous variables, and the ECMWF max / min variables of a midrange).

For each accumulation the file holds a message encoded with its paramId and one with the paramId of its time-mean
rate, so tests/test_rates.py can check, with the ecCodes the package is built with, that each paramId has the
shortName and units the mapping says (ecCodes renames parameters between versions: 235055 was ``mtpr`` in 2.32 and is
``avg_tprate`` in 2.41).

Each message is a copy of a real accumulated ``tp`` field of the window fixtures with ``paramId`` set (ecCodes then
writes the discipline, category, number and statistical processing): an ECMWF one, or an NCEP one for the
parameters in kg m**-2 as NCEP encodes them. Their run is 2000-01-01, not that of the window fixtures.

Requires the ecCodes CLI tools (grib_copy, grib_set) on PATH, with a grib_set that knows every parameter (ecCodes 2.32
does not know the 235xxx time means: point GRIB_SET at the grib_set of a newer ecCodes, such as the version the
package is built with). Run from the repository root:

    GRIB_SET=/path/to/grib_set uv run python scripts/make_rate_fixtures.py
"""

from __future__ import annotations

import os
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from gribtoarrow._means import MEANS  # noqa: E402
from gribtoarrow._rates import RATES  # noqa: E402

GRIB_SET = os.environ.get("GRIB_SET", "grib_set")

#: ECMWF max / min 2 m temperature (mx2t, mn2t, mx2t6, mn2t6, mx2t24, mn2t24, mx2t3, mn2t3); NCEP tmax / tmin are
#: checked on the GEFS file, ecCodes won't encode them from a paramId
EXTREMES = (201, 202, 121, 122, 51, 52, 228026, 228027)


def main() -> None:
    out = ROOT / "tests" / "rate_parameters.grib2"
    with tempfile.TemporaryDirectory() as tmp:
        ecmwf, ncep = Path(tmp) / "ecmwf.grib2", Path(tmp) / "ncep.grib2"
        subprocess.run(["grib_copy", "-w", "count=1", str(ROOT / "tests" / "windows_ecmwf_tp.grib2"), str(ecmwf)], check=True)
        subprocess.run(["grib_copy", "-w", "shortName=tp", str(ROOT / "tests" / "windows_gfs_f012.grib2"), str(ncep)], check=True)
        wanted: dict[int, Path] = {}
        for param_id, rate in RATES.items():
            template = ncep if rate.source_units == "kg m**-2" else ecmwf
            wanted.setdefault(param_id, template)
            wanted.setdefault(rate.param_id, template)
        for param_id, mean in MEANS.items():
            wanted.setdefault(param_id, ecmwf)
            wanted.setdefault(mean.param_id, ecmwf)
        for param_id in EXTREMES:
            wanted.setdefault(param_id, ecmwf)
        parts = []
        for i, (param_id, template) in enumerate(wanted.items()):
            part = Path(tmp) / f"{i:03d}.grib2"
            # another run (2000-01-01), so the derived field tests searching tests/ don't take these as partners
            keys = f"paramId={param_id},dataDate=20000101"
            subprocess.run([GRIB_SET, "-s", keys, str(template), str(part)], check=True)
            parts.append(part.read_bytes())
    out.write_bytes(b"".join(parts))
    print(f"wrote {out} ({len(parts)} messages)")


if __name__ == "__main__":
    main()
