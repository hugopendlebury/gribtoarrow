"""Derived fields: de-accumulated precipitation next to the messages of a reader, streamed.

Run from the repository root: python pythonApi/example_deaccumulate.py
"""

import gribtoarrow as gta

# ECMWF: tp accumulated from the start of the run (0-1, 0-2 ... 0-12), in metres
reader = gta.open("tests/windows_ecmwf_tp.grib2").with_derived(gta.deaccumulated("tp"))
for field in reader:
    kind = "derived" if getattr(field, "derived", False) else "message"
    print(f"{kind:8} {field.variable} {field.start_step:>2}-{field.step:<2}")

# 6 hour sums, in place of the run totals, as a table
six_hourly = gta.open("tests/windows_ecmwf_tp.grib2").with_derived(
    gta.deaccumulated("tp", interval=6), original="drop"
).to_table()
print(six_hourly.group_by(["startStep", "step", "derived"]).aggregate([("Values", "max")]))

# GFS: 6 hour buckets, one file per step. f012 holds 6-12; 9-12 needs 6-9 from f009, found in the same directory
gfs = gta.open("tests/windows_gfs_f012.grib2").with_derived(
    gta.deaccumulated("tp"), gta.averaged("tcc"), original="drop", search=["tests/windows_gfs_f009.grib2"]
)
for field in gfs:
    print(field.variable, field.step_type, f"{field.start_step}-{field.step}", getattr(field, "derived", False))

# the derived fields of several files collected into one table
files = [f"tests/windows_gfs_f{step:03d}.grib2" for step in (12, 3, 9, 6)]
print(gta.deaccumulate(files, "tp").group_by(["startStep", "step"]).aggregate([("Values", "mean")]).sort_by("step"))
