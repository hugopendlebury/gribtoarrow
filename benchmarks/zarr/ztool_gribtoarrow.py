"""gribtoarrow (ZarrReader) implementations of the Zarr benchmark scenarios."""
from __future__ import annotations

import datetime as dt

import numpy as np
import pyarrow as pa

from zbench_common import (SCENARIOS, START, hours_range, parquet_writer, point_set, save_field, save_points,
                           source_url)


def _stats(reader) -> dict:
    s = reader.store.stats
    return dict(requests=s.requests, bytes=s.bytes, not_found=s.not_found)


def run(tool, scenario, source, hours, out, t):
    from gribtoarrow import ZarrReader
    sc = SCENARIOS[scenario]
    stop = START + dt.timedelta(hours=hours)  # where(valid_time=slice) is half open: start <= t < stop
    url = source_url(source)
    with t.phase("open"):
        # gribtoarrow_lowmem: a 32 MiB chunk cache instead of the default 512 MiB (points never reuse a chunk)
        extra = dict(cache_bytes=32 * 2**20) if tool == "gribtoarrow_lowmem" else {}
        reader = ZarrReader(url, variables=list(sc["variables"]), **extra)
    if sc["kind"] == "field":
        with t.phase("read"):
            field = next(iter(reader.where(valid_time=START)))
            table = field.get_data()
        values = table.column("Values").combine_chunks().to_numpy(zero_copy_only=False)
        save_field(out, values)
        return dict(net=_stats(reader), rows=table.num_rows)
    if sc["kind"] == "shapes":
        return _shapes(reader, sc, stop, out, t)
    if sc["kind"] == "parquet":
        return _parquet(tool, reader, sc, hours, stop, out, t)
    lat, lon = point_set(sc["points"])
    points = pa.table({"lat": lat, "lon": lon})
    with t.phase("read"):
        table = reader.extract_points(points, valid_time=slice(START, stop))
    with t.phase("canonical"):  # reshaping the long table into an array (not part of what the tool does natively)
        values, nlat, nlon = _canonical(table, len(lat), hours, lat, lon)
    save_points(out, values, nlat, nlon)
    return dict(net=_stats(reader), rows=table.num_rows, partial=reader.cache_info())


def _canonical(table, npoints, hours, lat, lon):
    n = table.num_rows
    blocks = n // npoints
    assert blocks * npoints == n
    when = np.asarray(table.column("datetime").to_numpy(zero_copy_only=False)).astype("datetime64[us]")
    hour = ((when - np.datetime64(START, "us")) // np.timedelta64(1, "h")).astype(np.int64)
    col = table.column("level")
    level = col.to_numpy(zero_copy_only=False) if col.null_count == 0 else np.zeros(n)
    values = table.column("value").to_numpy(zero_copy_only=False).astype(np.float32).reshape(blocks, npoints)
    assert np.array_equal(table.column("lat").to_numpy()[:npoints], lat)
    assert np.array_equal(table.column("lon").to_numpy()[:npoints], lon)
    nlat = table.column("nearestlatitude").to_numpy()[:npoints]
    nlon = table.column("nearestlongitude").to_numpy()[:npoints]
    h, lv = hour.reshape(blocks, npoints), np.asarray(level).reshape(blocks, npoints)
    assert (h == h[:, :1]).all() and (lv == lv[:, :1]).all()
    h, lv = h[:, 0], lv[:, 0]
    assert len(np.unique(h)) == hours, (len(np.unique(h)), hours)
    levels = np.unique(lv)
    if table.column("level").null_count == n:
        out = np.full((hours, npoints), np.nan, np.float32)
        out[h] = values
        return out, nlat, nlon
    out = np.full((hours, len(levels), npoints), np.nan, np.float32)
    out[h, np.searchsorted(levels, lv)] = values
    return out, nlat, nlon


def _parquet(tool, reader, sc, hours, stop, out, t):
    if tool == "gribtoarrow_parquet":
        with t.phase("read_write"):
            result = reader.where(valid_time=slice(START, stop)).to_parquet(out, max_workers=4)
        return dict(net=_stats(reader), rows=int(result.rows), fields=int(result.messages))
    rows = fields = 0
    writer = None
    if tool == "gribtoarrow_map":  # decode on 8 threads (map), one serial writer
        def build(field):
            data = field.get_data()
            n = data.num_rows
            return field.variable, field.valid_time, pa.table({
                "shortName": pa.repeat(pa.scalar(field.variable, pa.string()), n),
                "datetime": pa.repeat(pa.scalar(field.valid_time, pa.timestamp("us")), n),
                "Latitudes": data.column("Latitudes"), "Longitudes": data.column("Longitudes"),
                "Values": data.column("Values")})
        for _, _, table in reader.where(valid_time=slice(START, stop)).map(build, max_workers=8):
            with t.phase("write"):
                if writer is None:
                    writer = parquet_writer(out, table.schema)
                writer.write_table(table, row_group_size=table.num_rows)
            rows += table.num_rows
            fields += 1
        writer.close()
        return dict(net=_stats(reader), rows=rows, fields=fields)
    # one row group per field, fields in (variable, hour) order, like every other tool
    selected = reader.where(valid_time=slice(START, stop))
    for field in selected:
        with t.phase("read"):
            data = field.get_data()
        with t.phase("write"):
            n = data.num_rows
            when = field.valid_time
            table = pa.table({
                "shortName": pa.repeat(pa.scalar(field.variable, pa.string()), n),
                "datetime": pa.repeat(pa.scalar(when, pa.timestamp("us")), n),
                "Latitudes": data.column("Latitudes"), "Longitudes": data.column("Longitudes"),
                "Values": data.column("Values"),
            })
            if writer is None:
                writer = parquet_writer(out, table.schema)
            writer.write_table(table, row_group_size=n)
        rows += n
        fields += 1
    writer.close()
    return dict(net=_stats(reader), rows=rows, fields=fields)


def _shapes(reader, sc, stop, out, t):
    from shapes_common import COLUMNS, LABEL, ensure_shapes, write_long
    path = ensure_shapes()[sc["shapes"]]
    with t.phase("read"):  # reads the GeoJSON, plans and fetches only the chunks touching a shape, decodes
        table = reader.extract_shapes(str(path), label=LABEL, if_empty="skip", valid_time=slice(START, stop))
    with t.phase("write"):
        write_long(out, table.select(COLUMNS))
    return dict(net=_stats(reader), rows=table.num_rows, partial=reader.cache_info())
