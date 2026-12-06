"""Regenerate the Zarr array fixtures used by tests/test_zarr_core.py.

Run it once in a scratch environment (zarr, numcodecs and numpy are NOT project dependencies):

    uv venv /tmp/zarr-fixtures && uv pip install --python /tmp/zarr-fixtures/bin/python "zarr>=3" numcodecs numpy
    /tmp/zarr-fixtures/bin/python tests/data/zarr/make_array_fixtures.py

Outputs under tests/data/zarr/arrays/:
    <name>/       one small array written by zarr-python (v2: .zarray + chunk files, v3: zarr.json + c/...)
    <name>.bin    the whole array as read back by zarr-python: C order, little-endian, float16 widened to float32,
                  bool as uint8 (what gribtoarrow's decode_chunk returns), fill values included
    manifest.json name -> {zarr_format, shape, chunks, dtype, out_dtype, note}
"""

import json
import shutil
import zlib
from pathlib import Path

import numcodecs
import numpy as np
from zarr.codecs import (
    BloscCodec,
    BytesCodec,
    Crc32cCodec,
    GzipCodec,
    ShardingCodec,
    TransposeCodec,
    ZstdCodec,
)
from zarr.storage import LocalStore

import zarr

OUT = Path(__file__).resolve().parent / "arrays"
manifest: dict[str, dict] = {}


def make_data(name, dtype, shape):
    rng = np.random.default_rng(zlib.crc32(name.encode()))
    dt = np.dtype(dtype)
    if dt.kind == "f":
        return (rng.standard_normal(shape) * 50 + 280).astype(dt)
    if dt.kind == "b":
        return rng.integers(0, 2, shape).astype(dt)
    info = np.iinfo(dt)
    return rng.integers(max(info.min, -1000), min(info.max, 1000), shape).astype(dt)


def build(name, *, v, shape, chunks, dtype, fill=None, drop=(), note="", **kw):
    """Create an array; `drop` is a list of index tuples (slices) set to the fill value so the chunk is never stored."""
    path = OUT / name
    data = make_data(name, dtype, shape)
    fv = kw.pop("fill_value", 0 if fill is None else fill)
    for sl in drop:
        data[sl] = fv
    arr = zarr.create_array(
        LocalStore(str(path)), shape=shape, chunks=chunks, dtype=dtype, zarr_format=v, fill_value=fv, **kw
    )
    arr[...] = data
    back = zarr.open_array(LocalStore(str(path)), mode="r")[...]
    assert back.shape == tuple(shape)
    out = back
    out_dtype = out.dtype.newbyteorder("<")
    if out.dtype.kind == "f" and out.dtype.itemsize == 2:
        out_dtype = np.dtype("<f4")
    if out.dtype.kind == "b":
        out_dtype = np.dtype("u1")
    out = np.ascontiguousarray(out.astype(out_dtype))
    (OUT / f"{name}.bin").write_bytes(out.tobytes(order="C"))
    manifest[name] = {
        "zarr_format": v,
        "shape": list(shape),
        "chunks": list(chunks),
        "dtype": str(np.dtype(dtype)),
        "out_dtype": out_dtype.name,
        "note": note,
    }


def main():
    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True)
    S = (7, 10)
    C = (4, 6)  # edge chunks on both axes
    blosc2 = numcodecs.Blosc

    # ---- Zarr v2 -----------------------------------------------------------------------------------------------
    build("v2_blosc_lz4_f4", v=2, shape=S, chunks=C, dtype="<f4", fill=float("nan"),
          compressors=blosc2("lz4", 5, blosc2.SHUFFLE), note="ERA5 style, NaN fill")
    build("v2_blosc_zstd_i2", v=2, shape=S, chunks=C, dtype="<i2", fill=-9999,
          compressors=blosc2("zstd", 3, blosc2.SHUFFLE), note="int16, fill -9999")
    build("v2_blosc_bitshuffle_f8", v=2, shape=S, chunks=C, dtype="<f8", compressors=blosc2("blosclz", 5, blosc2.BITSHUFFLE))
    build("v2_blosc_noshuffle_u1", v=2, shape=S, chunks=C, dtype="|u1", compressors=blosc2("lz4", 5, blosc2.NOSHUFFLE))
    build("v2_zstd_f4", v=2, shape=S, chunks=C, dtype="<f4", compressors=numcodecs.Zstd(3))
    build("v2_zlib_f4", v=2, shape=S, chunks=C, dtype="<f4", compressors=numcodecs.Zlib(5))
    build("v2_gzip_u2", v=2, shape=S, chunks=C, dtype="<u2", compressors=numcodecs.GZip(5))
    build("v2_none_f4", v=2, shape=S, chunks=C, dtype="<f4", compressors=None)
    build("v2_be_f4", v=2, shape=S, chunks=C, dtype=">f4", compressors=numcodecs.Zlib(5), note="big-endian")
    build("v2_be_i2", v=2, shape=S, chunks=C, dtype=">i2", compressors=blosc2("lz4", 5, blosc2.SHUFFLE), note="big-endian + blosc")
    build("v2_be_f8", v=2, shape=S, chunks=C, dtype=">f8", compressors=None)
    build("v2_f2", v=2, shape=S, chunks=C, dtype="<f2", fill=float("nan"), compressors=numcodecs.Zlib(5), note="float16")
    build("v2_bool", v=2, shape=S, chunks=C, dtype="|b1", compressors=numcodecs.Zlib(5))
    build("v2_i8_u8", v=2, shape=S, chunks=C, dtype="<i8", compressors=numcodecs.Zstd(1))
    build("v2_F_blosc_f4", v=2, shape=S, chunks=C, dtype="<f4", order="F", compressors=blosc2("lz4", 5, blosc2.SHUFFLE),
          note="Fortran order chunks")
    build("v2_F_3d_none_i2", v=2, shape=(5, 6, 7), chunks=(3, 4, 4), dtype="<i2", order="F", compressors=None)
    build("v2_shuffle_filter_zlib_f4", v=2, shape=S, chunks=C, dtype="<f4", filters=[numcodecs.Shuffle(4)],
          compressors=numcodecs.Zlib(5), note="numcodecs shuffle filter")
    build("v2_missing_chunk_nan", v=2, shape=S, chunks=C, dtype="<f4", fill=float("nan"), drop=[(slice(0, 4), slice(6, 10))],
          compressors=blosc2("lz4", 5, blosc2.SHUFFLE), note="chunk (0,1) never stored")
    build("v2_missing_chunk_hrrr_fill", v=2, shape=S, chunks=C, dtype="<f4", fill=-9999.0, drop=[(slice(4, 7), slice(0, 6))],
          compressors=blosc2("lz4", 5, blosc2.SHUFFLE), note="chunk (1,0) never stored, fill -9999")
    build("v2_nested_sep", v=2, shape=S, chunks=C, dtype="<f4", compressors=numcodecs.Zlib(1),
          chunk_key_encoding={"name": "v2", "separator": "/"}, note="dimension_separator /")
    build("v2_scalar_chunks_1d", v=2, shape=(11,), chunks=(11,), dtype="<f4", compressors=blosc2("lz4", 5, blosc2.SHUFFLE))
    build("v2_blosc_multiblock", v=2, shape=(50, 50), chunks=(50, 50), dtype="<f4",
          compressors=blosc2("zstd", 3, blosc2.SHUFFLE, blocksize=2048), note="5 blocks of 2048 B, last one partial")
    build("v2_blosc_memcpy", v=2, shape=(50, 50), chunks=(50, 50), dtype="<f4",
          compressors=blosc2("lz4", 0, blosc2.NOSHUFFLE), note="clevel 0: memcpyed blosc chunk")
    build("v2_blosc_multiblock_i2", v=2, shape=(60, 70), chunks=(60, 70), dtype="<i2",
          compressors=blosc2("zstd", 3, blosc2.SHUFFLE, blocksize=2048), note="int16 multi-block zstd")

    # ---- Zarr v3 -----------------------------------------------------------------------------------------------
    build("v3_bytes_f4", v=3, shape=S, chunks=C, dtype="<f4", fill=float("nan"), compressors=None, note="bytes only")
    build("v3_blosc_zstd_f4", v=3, shape=S, chunks=C, dtype="<f4", compressors=[BloscCodec(cname="zstd", clevel=3, shuffle="shuffle")])
    build("v3_blosc_lz4_bitshuffle_f8", v=3, shape=S, chunks=C, dtype="<f8",
          compressors=[BloscCodec(cname="lz4", clevel=5, shuffle="bitshuffle")])
    build("v3_zstd_f8", v=3, shape=S, chunks=C, dtype="<f8", compressors=[ZstdCodec(level=0)], note="level 0, checksum off")
    build("v3_zstd_checksum_i2", v=3, shape=S, chunks=C, dtype="<i2", compressors=[ZstdCodec(level=3, checksum=True)])
    build("v3_gzip_i2", v=3, shape=S, chunks=C, dtype="<i2", compressors=[GzipCodec(level=4)])
    build("v3_crc32c_f4", v=3, shape=S, chunks=C, dtype="<f4", compressors=[Crc32cCodec()], note="bytes + crc32c")
    build("v3_blosc_crc32c_f4", v=3, shape=S, chunks=C, dtype="<f4",
          compressors=[BloscCodec(cname="lz4", clevel=5, shuffle="shuffle"), Crc32cCodec()])
    build("v3_transpose_f4", v=3, shape=(5, 6, 7), chunks=(3, 4, 4), dtype="<f4", filters=[TransposeCodec(order=(2, 0, 1))],
          compressors=[GzipCodec(level=1)])
    build("v3_big_endian_f4", v=3, shape=S, chunks=C, dtype="<f4", serializer=BytesCodec(endian="big"),
          compressors=[ZstdCodec(level=1)], note="bytes codec endian=big")
    build("v3_f2", v=3, shape=S, chunks=C, dtype="float16", compressors=[GzipCodec(level=1)])
    build("v3_u1", v=3, shape=S, chunks=C, dtype="uint8", compressors=[BloscCodec(cname="lz4", clevel=5, shuffle="shuffle")])
    build("v3_bool", v=3, shape=S, chunks=C, dtype="bool", compressors=[GzipCodec(level=1)])
    build("v3_i8", v=3, shape=S, chunks=C, dtype="int64", compressors=[ZstdCodec(level=1)], fill=-1)
    build("v3_missing_chunk", v=3, shape=S, chunks=C, dtype="<f4", fill=float("nan"), drop=[(slice(0, 4), slice(0, 6))],
          compressors=[GzipCodec(level=1)], note="chunk (0,0) never stored")
    build("v3_keyenc_v2_dot", v=3, shape=S, chunks=C, dtype="<f4", compressors=[GzipCodec(level=1)],
          chunk_key_encoding={"name": "v2", "separator": "."}, note="chunk_key_encoding v2, separator .")
    build("v3_keyenc_default_dot", v=3, shape=S, chunks=C, dtype="<f4", compressors=[GzipCodec(level=1)],
          chunk_key_encoding={"name": "default", "separator": "."}, note="chunk_key_encoding default, separator .")
    build("v3_blosc_multiblock", v=3, shape=(50, 50), chunks=(50, 50), dtype="<f4",
          compressors=[BloscCodec(cname="zstd", clevel=3, shuffle="shuffle", blocksize=2048)], note="5 blocks, last partial")
    build("v3_dimension_names", v=3, shape=S, chunks=C, dtype="<f4", compressors=None, dimension_names=("lat", "lon"))

    # sharding: shard (8, 12), inner (4, 6)
    sh_shape, sh_shard, sh_inner = (10, 14), (8, 12), (4, 6)
    for loc in ("end", "start"):
        name = f"v3_sharded_{loc}"
        build(name, v=3, shape=sh_shape, chunks=sh_shard, dtype="<f4", fill=float("nan"),
              serializer=ShardingCodec(chunk_shape=sh_inner, codecs=[BytesCodec(), BloscCodec(cname="zstd", clevel=3, shuffle="shuffle", blocksize=4096)],
                                       index_location=loc),
              compressors=None, note=f"sharded, inner bytes+blosc, index at {loc}")
    build("v3_sharded_empty_inner", v=3, shape=(8, 12), chunks=(8, 12), dtype="<i2", fill=0,
          drop=[(slice(4, 8), slice(0, 6)), (slice(0, 4), slice(6, 12))],
          serializer=ShardingCodec(chunk_shape=sh_inner, codecs=[BytesCodec(), GzipCodec(level=1)]),
          compressors=None, note="2 of 4 inner chunks empty (offset = nbytes = 2^64-1)")
    build("v3_sharded_crc_inner", v=3, shape=(8, 12), chunks=(8, 12), dtype="<f4",
          serializer=ShardingCodec(chunk_shape=sh_inner, codecs=[BytesCodec(), BloscCodec(cname="lz4", clevel=5, shuffle="shuffle"), Crc32cCodec()]),
          compressors=None, note="inner chunks bytes+blosc+crc32c")
    build("v3_sharded_3d", v=3, shape=(4, 6, 8), chunks=(4, 6, 8), dtype="<f4",
          serializer=ShardingCodec(chunk_shape=(2, 3, 4), codecs=[BytesCodec(), ZstdCodec(level=1)]),
          compressors=None, note="3-D shard, 8 inner chunks")

    (OUT / "manifest.json").write_text(json.dumps(manifest, indent=1, sort_keys=True))
    total = sum(f.stat().st_size for f in OUT.rglob("*") if f.is_file())
    print(f"{len(manifest)} arrays, {total / 1024:.0f} KiB")


if __name__ == "__main__":
    main()
