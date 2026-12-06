"""Create tiny fixtures for the library evaluation (run in a scratch venv; outputs not committed).

usage: make_fixtures.py OUTDIR
  OUTDIR/v2_blosc.zarr   : Zarr v2, float32 [48, 73, 144], chunks [1,73,144], blosc lz4 clevel5 byte-shuffle (ARCO-like)
  OUTDIR/v3_sharded.zarr : Zarr v3, float32 [48, 73, 144], shards [24,73,144], inner chunks [1,73,144],
                           codecs bytes + zstd, index crc32c
  OUTDIR/expected.npy    : the data
"""
import sys
import numpy as np
import zarr
from numcodecs import Blosc

out = sys.argv[1]
rng = np.random.default_rng(0)
lat = np.linspace(90, -90, 73, dtype="f4")[None, :, None]
data = (250 + 40 * np.cos(np.deg2rad(lat)) + rng.normal(0, 3, (48, 73, 144))).astype("f4")
np.save(f"{out}/expected.npy", data)

z2 = zarr.create_array(f"{out}/v2_blosc.zarr", overwrite=True, zarr_format=2, shape=data.shape,
                     chunks=(1, 73, 144), dtype="f4", fill_value=float("nan"),
                     compressors=Blosc(cname="lz4", clevel=5, shuffle=Blosc.SHUFFLE))
z2[:] = data

z3 = zarr.create_array(f"{out}/v3_sharded.zarr", overwrite=True, zarr_format=3, shape=data.shape,
                     chunks=(1, 73, 144), shards=(24, 73, 144), dtype="f4", fill_value=float("nan"),
                     compressors=zarr.codecs.ZstdCodec(level=3))
z3[:] = data
print("ok")
