"""Check that pyarrow can use a timezone database directory (the one in gribtoarrow/_tzdata by default).

Run on Windows, where pyarrow reads the IANA source files itself. Elsewhere pyarrow uses the operating system's
database and ignores the path, so the check only proves the conversions work. Usage: python scripts/check_tzdata.py [dir]
"""

import datetime as dt
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc

path = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[1] / "gribtoarrow" / "_tzdata"
assert (path / "version").is_file() and (path / "windowsZones.xml").is_file(), f"{path} is not a tzdata directory"
if sys.platform == "win32":  # elsewhere Arrow uses the OS database and refuses a path
    pa.set_timezone_db_path(str(path))

# (zone, UTC instant, expected local wall time): winter / summer offsets, a half hour zone and a southern hemisphere zone
cases = [
    ("Europe/London", dt.datetime(2025, 1, 15, 12, 0), dt.datetime(2025, 1, 15, 12, 0)),
    ("Europe/London", dt.datetime(2025, 7, 15, 12, 0), dt.datetime(2025, 7, 15, 13, 0)),
    ("America/New_York", dt.datetime(2025, 7, 15, 12, 0), dt.datetime(2025, 7, 15, 8, 0)),
    ("Asia/Kolkata", dt.datetime(2025, 1, 15, 12, 0), dt.datetime(2025, 1, 15, 17, 30)),
    ("Australia/Sydney", dt.datetime(2025, 1, 15, 12, 0), dt.datetime(2025, 1, 15, 23, 0)),
]
for zone, utc, expected in cases:
    arr = pa.array([utc], pa.timestamp("us", tz="UTC")).cast(pa.timestamp("us", tz=zone))
    got = pc.call_function("local_timestamp", [arr])[0].as_py()
    assert got == expected, f"{zone}: {utc} UTC gave {got}, expected {expected}"
print(f"tzdata {(path / 'version').read_text().strip()} in {path}: {len(cases)} conversions ok")
