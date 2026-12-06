#!/usr/bin/env python3
"""T0.1: survey public weather Zarr stores (Zarr v2 and v3) from metadata only.

For each store this reads consolidated metadata over HTTPS (v2 `.zmetadata`, v3 root `zarr.json`), falling back to
per-node metadata and bucket listings when nothing is consolidated. For up to MAX_HEADER_ARRAYS blosc-compressed
arrays it reads ONE chunk header with HTTP Range requests: the 16-byte blosc header plus its block-offset table.
Chunk data is never downloaded. Sharded v3 arrays are handled by reading the shard index (one suffix range), then the
header of the first inner chunk.

Standard library only (urllib, json, concurrent.futures). Writes benchmarks/zarr/results/stores.json.gz and prints a
summary table and the codec union to stdout.

    python benchmarks/zarr/survey_stores.py [--workers N] [--out PATH]
"""

from __future__ import annotations

import argparse
import collections
import concurrent.futures as cf
import datetime as dt
import gzip
import json
import math
import pathlib
import struct
import sys
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from typing import Any

TIMEOUT_S = 30
DEFAULT_WORKERS = 6
MAX_HEADER_ARRAYS = 3
MAX_RANGE_BYTES = 64 * 1024
USER_AGENT = "zarr-store-survey/1.0"
DEFAULT_OUT = pathlib.Path(__file__).resolve().parent / "results" / "stores.json.gz"

# Public stores to survey. `group` is only used for grouping in the output.
STORES: list[dict[str, str]] = [
    # ARCO-ERA5 (Google), `ar/`: the first two are the 0.25-degree and 1.5-degree analysis stores.
    {
        "url": "gs://gcp-public-data-arco-era5/ar/full_37-1h-0p25deg-chunk-1.zarr-v3",
        "group": "ARCO-ERA5 ar",
    },
    {
        "url": "gs://gcp-public-data-arco-era5/ar/1959-2022-6h-1440x721.zarr",
        "group": "ARCO-ERA5 ar",
    },
    {
        "url": "gs://gcp-public-data-arco-era5/ar/1959-2022-full_37-6h-0p25deg-chunk-1.zarr-v2",
        "group": "ARCO-ERA5 ar",
    },
    {
        "url": "gs://gcp-public-data-arco-era5/ar/model-level-1h-0p25deg.zarr-v2",
        "group": "ARCO-ERA5 ar",
    },
    # ARCO-ERA5, `co/`: single-level and model-level collections.
    {
        "url": "gs://gcp-public-data-arco-era5/co/single-level-reanalysis.zarr",
        "group": "ARCO-ERA5 co",
    },
    {
        "url": "gs://gcp-public-data-arco-era5/co/single-level-forecast.zarr",
        "group": "ARCO-ERA5 co",
    },
    {
        "url": "gs://gcp-public-data-arco-era5/co/model-level-wind.zarr",
        "group": "ARCO-ERA5 co",
    },
    # WeatherBench2 (Google): ERA5, HRES, IFS ENS, ERA5 forecasts.
    {
        "url": "gs://weatherbench2/datasets/era5/1959-2022-6h-1440x721.zarr",
        "group": "WeatherBench2",
    },
    {
        "url": "gs://weatherbench2/datasets/era5/1959-2022-6h-64x32_equiangular_conservative.zarr",
        "group": "WeatherBench2",
    },
    {
        "url": "gs://weatherbench2/datasets/hres/2016-2022-0012-1440x721.zarr",
        "group": "WeatherBench2",
    },
    {
        "url": "gs://weatherbench2/datasets/ifs_ens/2018-2022-1440x721.zarr",
        "group": "WeatherBench2",
    },
    {
        "url": "gs://weatherbench2/datasets/era5-forecasts/2020-1440x721.zarr",
        "group": "WeatherBench2",
    },
    # NOAA HRRR Zarr on AWS: one surface (sfc) and one pressure-level (prs) analysis store for a fixed run.
    {"url": "s3://hrrrzarr/sfc/20260101/20260101_00z_anl.zarr", "group": "NOAA HRRR"},
    {"url": "s3://hrrrzarr/sfc/20260101/20260101_00z_fcst.zarr", "group": "NOAA HRRR"},
    {"url": "s3://hrrrzarr/prs/20260101/20260101_00z_anl.zarr", "group": "NOAA HRRR"},
    # Dynamical.org (Zarr v3, sharded): ECMWF IFS ENS, plus GFS and GEFS for comparison.
    {
        "url": "https://data.dynamical.org/ecmwf/ifs-ens/forecast-15-day-0-25-degree/latest.zarr",
        "group": "Dynamical.org",
    },
    {
        "url": "https://data.dynamical.org/noaa/gfs/forecast/latest.zarr",
        "group": "Dynamical.org",
    },
    {
        "url": "https://data.dynamical.org/noaa/gefs/forecast-35-day/latest.zarr",
        "group": "Dynamical.org",
    },
]

# Bucket prefixes listed (names only) to record which stores exist beside the chosen ones.
INVENTORY_ROOTS: list[str] = [
    "gs://gcp-public-data-arco-era5/ar/",
    "gs://gcp-public-data-arco-era5/co/",
    "gs://weatherbench2/datasets/",
    "s3://hrrrzarr/",
    "s3://hrrrzarr/sfc/20260101/",
]

BLOSC_CNAMES = {0: "blosclz", 1: "lz4", 2: "snappy", 3: "zlib", 4: "zstd"}
BLOSC_FLAG_BYTESHUFFLE = 0x1
BLOSC_FLAG_MEMCPYED = 0x2
BLOSC_FLAG_BITSHUFFLE = 0x4
SHUFFLE_NAMES = {0: "noshuffle", 1: "byteshuffle", 2: "bitshuffle"}
S3_NS = "{http://s3.amazonaws.com/doc/2006-03-01/}"
COORD_NAMES = {"latitude": "lat", "lat": "lat", "longitude": "lon", "lon": "lon"}


class AuthRequired(Exception):
    """Raised on HTTP 401/403: the store exists but needs credentials."""


class ChunkMissing(Exception):
    """Raised when a chunk object answers 404 (never written, or outside the written time range)."""


# --------------------------------------------------------------------------------------------------------------------
# HTTP helpers


def http_get(
    url: str,
    *,
    start: int | None = None,
    end: int | None = None,
    suffix: int | None = None,
) -> bytes | None:
    """GET `url`. Returns None on 404. Ranges are capped at MAX_RANGE_BYTES; a server that ignores a range request
    is treated as an error unless the bytes it returns are exactly the ones asked for (a prefix from offset 0)."""
    headers = {"User-Agent": USER_AGENT}
    ranged = start is not None or suffix is not None
    if start is not None:
        if end is None or end < start or end - start + 1 > MAX_RANGE_BYTES:
            raise ValueError(f"refusing range {start}-{end}")
        headers["Range"] = f"bytes={start}-{end}"
    elif suffix is not None:
        if suffix > MAX_RANGE_BYTES:
            raise ValueError(f"refusing suffix range {suffix}")
        headers["Range"] = f"bytes=-{suffix}"
    req = urllib.request.Request(url, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT_S) as resp:
            if not ranged:
                return resp.read()
            if resp.status == 206:
                want = (end - start + 1) if start is not None else suffix
                return resp.read(want)
            if resp.status == 200 and suffix is None and start == 0:
                return resp.read(
                    end + 1
                )  # server ignored Range but the prefix is what we asked for
            raise RuntimeError(f"range request answered with HTTP {resp.status}")
    except urllib.error.HTTPError as exc:
        if exc.code == 404:
            return None
        if exc.code in (401, 403):
            raise AuthRequired(f"HTTP {exc.code} for {url}") from exc
        raise


def get_json(url: str) -> Any | None:
    body = http_get(url)
    return None if body is None else json.loads(body)


def list_children(https_base: str) -> list[str] | None:
    """Immediate child 'directory' names under a store URL, via the GCS JSON API or the S3 XML listing API."""
    parts = urllib.parse.urlsplit(https_base)
    names: list[str] = []
    if parts.netloc == "storage.googleapis.com":
        bucket, _, rest = parts.path.lstrip("/").partition("/")
        prefix = rest.rstrip("/") + "/" if rest else ""
        token = None
        for _ in range(50):
            query = {"prefix": prefix, "delimiter": "/"}
            if token:
                query["pageToken"] = token
            url = (
                f"https://storage.googleapis.com/storage/v1/b/{bucket}/o?"
                + urllib.parse.urlencode(query)
            )
            data = get_json(url)
            if data is None:
                return None
            names += [p[len(prefix) :].rstrip("/") for p in data.get("prefixes", [])]
            token = data.get("nextPageToken")
            if not token:
                break
    elif parts.netloc.endswith(".s3.amazonaws.com"):
        prefix = (
            parts.path.lstrip("/").rstrip("/") + "/" if parts.path.strip("/") else ""
        )
        token = None
        for _ in range(50):
            query = {"list-type": "2", "prefix": prefix, "delimiter": "/"}
            if token:
                query["continuation-token"] = token
            body = http_get(f"https://{parts.netloc}/?" + urllib.parse.urlencode(query))
            if body is None:
                return None
            root = ET.fromstring(body)
            for cp in root.iter(f"{S3_NS}CommonPrefixes"):
                text = cp.findtext(f"{S3_NS}Prefix") or ""
                names.append(text[len(prefix) :].rstrip("/"))
            token_el = root.find(f"{S3_NS}NextContinuationToken")
            token = token_el.text if token_el is not None else None
            if not token:
                break
    else:
        return None
    return sorted(n for n in names if n)


def store_base(url: str) -> str:
    """gs://bucket/path -> https://storage.googleapis.com/bucket/path; s3://bucket/path -> virtual-hosted HTTPS."""
    if url.startswith("gs://"):
        bucket, _, path = url[len("gs://") :].partition("/")
        return f"https://storage.googleapis.com/{bucket}/{path}".rstrip("/")
    if url.startswith("s3://"):
        bucket, _, path = url[len("s3://") :].partition("/")
        return f"https://{bucket}.s3.amazonaws.com/{path}".rstrip("/")
    if url.startswith(("https://", "http://")):
        return url.rstrip("/")
    raise ValueError(f"unsupported URL: {url}")


# --------------------------------------------------------------------------------------------------------------------
# Codec normalisation


def codec_label(name: str, cfg: dict[str, Any]) -> str:
    """Short, comparable label for a codec or filter, used in the codec union."""
    if name == "blosc":
        shuffle = cfg.get("shuffle")
        if isinstance(shuffle, int):
            shuffle = SHUFFLE_NAMES.get(shuffle, str(shuffle))
        return f"blosc(cname={cfg.get('cname')},clevel={cfg.get('clevel')},shuffle={shuffle})"
    if name == "zstd":
        return f"zstd(level={cfg.get('level')})"
    if name in ("gzip", "zlib"):
        return f"{name}(level={cfg.get('level')})"
    if name == "bytes":
        return f"bytes(endian={cfg.get('endian')})"
    if name == "transpose":
        return f"transpose(order={cfg.get('order')})"
    if name in ("crc32c", "sharding_indexed"):
        return name
    if cfg:
        return f"{name}({json.dumps(cfg, sort_keys=True, separators=(',', ':'))})"
    return name


def flatten_v3_codecs(
    chain: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, Any] | None]:
    """Flatten a v3 codec chain. Sharding inner and index codecs are included with their roles so that the
    codec union covers everything the reader must decode. Returns (codecs, sharding config or None)."""
    out: list[dict[str, Any]] = []
    sharding: dict[str, Any] | None = None
    for codec in chain:
        name = codec["name"]
        cfg = codec.get("configuration") or {}
        out.append({"role": "codec", "name": name, "config": cfg})
        if name == "sharding_indexed":
            inner, _ = flatten_v3_codecs(cfg.get("codecs", []))
            index, _ = flatten_v3_codecs(cfg.get("index_codecs", []))
            for c in inner:
                c["role"] = "inner"
            for c in index:
                c["role"] = "index"
            out.extend(inner)
            out.extend(index)
            sharding = {
                "shard_shape": None,  # filled in by the caller from chunk_grid
                "inner_chunk_shape": cfg.get("chunk_shape"),
                "index_location": cfg.get("index_location", "end"),
                "inner_codecs": [c["name"] for c in inner],
                "index_codecs": [c["name"] for c in index],
            }
    return out, sharding


def chain_summary(codecs: list[dict[str, Any]], sharded: bool) -> str:
    """Human-readable chain, e.g. 'bytes > blosc(...)'. Inner codecs of a shard are shown inside brackets."""
    outer = [
        codec_label(c["name"], c["config"])
        for c in codecs
        if c["role"] in ("codec", "compressor", "filter")
    ]
    inner = [
        codec_label(c["name"], c["config"]) for c in codecs if c["role"] == "inner"
    ]
    index = [
        codec_label(c["name"], c["config"]) for c in codecs if c["role"] == "index"
    ]
    text = " > ".join(outer) if outer else "(none)"
    if sharded:
        text += f" [inner: {' > '.join(inner)}; index: {' > '.join(index) or '-'}]"
    return text


# --------------------------------------------------------------------------------------------------------------------
# Array normalisation (v2 and v3 map to one record shape)


def coord_kind(name: str, attrs: dict[str, Any]) -> str | None:
    lname = name.rsplit("/", 1)[
        -1
    ].lower()  # HRRR nests arrays in groups: match on the leaf name
    std = attrs.get("standard_name", "")
    if lname in COORD_NAMES:
        return COORD_NAMES[lname]
    if std == "latitude":
        return "lat"
    if std == "longitude":
        return "lon"
    if std == "projection_x_coordinate" or lname == "x":
        return "x"
    if std == "projection_y_coordinate" or lname == "y":
        return "y"
    if lname == "time" or std == "time":
        return "time"
    return None


KEPT_ATTRS = (
    "units",
    "calendar",
    "standard_name",
    "long_name",
    "scale_factor",
    "add_offset",
    "grid_mapping",
)


def pick_attrs(attrs: dict[str, Any]) -> dict[str, Any]:
    return {k: attrs[k] for k in KEPT_ATTRS if k in attrs}


def norm_v2_array(
    name: str, zarray: dict[str, Any], zattrs: dict[str, Any]
) -> dict[str, Any]:
    codecs: list[dict[str, Any]] = []
    for f in zarray.get("filters") or []:
        codecs.append(
            {
                "role": "filter",
                "name": f["id"],
                "config": {k: v for k, v in f.items() if k != "id"},
            }
        )
    comp = zarray.get("compressor")
    if comp:
        codecs.append(
            {
                "role": "compressor",
                "name": comp["id"],
                "config": {k: v for k, v in comp.items() if k != "id"},
            }
        )
    if zarray.get("order") == "F":
        codecs.append({"role": "order", "name": "F-order", "config": {}})
    return {
        "name": name,
        "zarr_format": 2,
        "shape": zarray["shape"],
        "chunks": zarray["chunks"],
        "shard_shape": None,
        "inner_chunk_shape": None,
        "sharded": False,
        "dtype": zarray["dtype"],
        "fill_value": zarray.get("fill_value"),
        "dims": zattrs.get("_ARRAY_DIMENSIONS"),
        "chunk_sep": zarray.get("dimension_separator", "."),
        "chunk_style": "v2",
        "codecs": codecs,
        "attrs": pick_attrs(zattrs),
        "coord_kind": coord_kind(name, zattrs),
    }


def norm_v3_array(name: str, meta: dict[str, Any]) -> dict[str, Any]:
    cg = meta["chunk_grid"]
    if cg.get("name") != "regular":
        raise ValueError(f"unsupported chunk_grid {cg.get('name')!r}")
    chunk_shape = cg["configuration"]["chunk_shape"]
    codecs, sharding = flatten_v3_codecs(meta.get("codecs", []))
    shard_shape = None
    inner_shape = None
    if sharding:
        shard_shape = chunk_shape
        inner_shape = sharding["inner_chunk_shape"]
        sharding["shard_shape"] = shard_shape
    enc = meta.get("chunk_key_encoding") or {"name": "default"}
    style = enc.get("name", "default")
    sep = (enc.get("configuration") or {}).get(
        "separator", "/" if style == "default" else "."
    )
    attrs = meta.get("attributes") or {}
    return {
        "name": name,
        "zarr_format": 3,
        "shape": meta["shape"],
        "chunks": chunk_shape,
        "shard_shape": shard_shape,
        "inner_chunk_shape": inner_shape,
        "sharded": sharding is not None,
        "sharding": sharding,
        "dtype": meta["data_type"],
        "fill_value": meta.get("fill_value"),
        "dims": meta.get("dimension_names"),
        "chunk_sep": sep,
        "chunk_style": style,
        "codecs": codecs,
        "attrs": pick_attrs(attrs),
        "coord_kind": coord_kind(name, attrs),
    }


def chunk_relpath(arr: dict[str, Any], index: list[int]) -> str:
    body = arr["chunk_sep"].join(str(i) for i in index)
    if arr["zarr_format"] == 3 and arr["chunk_style"] == "default":
        return "c" + arr["chunk_sep"] + body
    return body


def _blosc_cfg(arr: dict[str, Any]) -> dict[str, Any] | None:
    for c in arr["codecs"]:
        if c["name"] == "blosc" and c["role"] in ("compressor", "codec", "inner"):
            return c["config"]
    return None


# --------------------------------------------------------------------------------------------------------------------
# Blosc header parsing (c-blosc1 frame, as used by Zarr v2 and v3 `blosc` codecs)


def parse_blosc_header(raw16: bytes) -> dict[str, Any]:
    if len(raw16) != 16:
        raise ValueError(f"short blosc header: {len(raw16)} bytes")
    version, _version_lz, flags, typesize, nbytes, blocksize, cbytes = struct.unpack(
        "<BBBBIII", raw16
    )
    fmt = (flags >> 5) & 0x7
    memcpyed = bool(flags & BLOSC_FLAG_MEMCPYED)
    if flags & BLOSC_FLAG_BITSHUFFLE:
        shuffle = "bitshuffle"
    elif flags & BLOSC_FLAG_BYTESHUFFLE:
        shuffle = "byteshuffle"
    else:
        shuffle = "noshuffle"
    nblocks = math.ceil(nbytes / blocksize) if blocksize else 0
    return {
        "blosc_version": version,
        "cname_from_header": BLOSC_CNAMES.get(fmt, f"unknown({fmt})"),
        "shuffle_from_header": shuffle,
        "typesize": typesize,
        "nbytes_uncompressed": nbytes,
        "cbytes_compressed": cbytes,
        "block_size_bytes": blocksize,
        "blocks_per_chunk": nblocks,
        "memcpyed": memcpyed,
        "header_plus_table_bytes": 16 if memcpyed else 16 + 4 * nblocks,
    }


def probe_blosc_chunk(url: str, base_offset: int = 0) -> dict[str, Any]:
    """Read the 16-byte blosc header at `base_offset`, then its block-offset table, then summarise the block sizes.
    Offsets in the table are relative to the start of the chunk."""
    raw = http_get(url, start=base_offset, end=base_offset + 15)
    if raw is None:
        raise ChunkMissing(url)
    info = parse_blosc_header(raw)
    if info["memcpyed"] or info["blocks_per_chunk"] == 0:
        info["block_cbytes_min"] = info["block_cbytes_max"] = None
        return info
    n = info["blocks_per_chunk"]
    table_len = 4 * n
    if table_len > MAX_RANGE_BYTES:
        raise ValueError(f"block table of {table_len} bytes exceeds the header budget")
    raw = (
        http_get(url, start=base_offset + 16, end=base_offset + 16 + table_len - 1)
        or b""
    )
    if len(raw) != table_len:
        raise ValueError(f"block table: got {len(raw)} of {table_len} bytes")
    starts = list(struct.unpack(f"<{n}I", raw))
    ends = starts[1:] + [info["cbytes_compressed"]]
    sizes = [e - s for s, e in zip(starts, ends)]
    info["block_cbytes_min"] = min(sizes)
    info["block_cbytes_max"] = max(sizes)
    return info


def probe_array_header(base: str, arr: dict[str, Any]) -> dict[str, Any]:
    """Blosc header for ONE chunk (the origin chunk) of `arr`; for sharded arrays, the first inner chunk."""
    origin = [0] * len(arr["shape"])
    if not arr["sharded"]:
        # A 404 means the chunk was never written or is all fill (Zarr omits those), and many ERA5 variables start
        # well after index 0. Try the first few indices along axis 0, then a few spread across the axis.
        grid0 = math.ceil(arr["shape"][0] / arr["chunks"][0]) if arr["chunks"][0] else 1
        candidates = sorted(
            {
                k
                for k in list(range(6))
                + [grid0 // 4, grid0 // 2, 3 * grid0 // 4, grid0 - 1]
                if 0 <= k < grid0
            },
            key=lambda k: (k >= 6, k),
        )
        for k in candidates:
            idx = [k] + origin[1:]
            url = f"{base}/{arr['name']}/{chunk_relpath(arr, idx)}"
            try:
                return {"chunk_url": url, "chunk_index": idx, **probe_blosc_chunk(url)}
            except ChunkMissing:
                continue
        raise ChunkMissing(
            f"no present chunk among {len(candidates)} probed indices along axis 0 (404: absent or all fill)"
        )
    shard_url = f"{base}/{arr['name']}/{chunk_relpath(arr, origin)}"
    shard_shape, inner = arr["shard_shape"], arr["inner_chunk_shape"]
    n_inner = math.prod(math.ceil(s / i) for s, i in zip(shard_shape, inner))
    index_len = 16 * n_inner + 4  # (offset, nbytes) pairs of u64, then crc32c
    if arr["sharding"]["index_location"] == "end":
        raw = http_get(shard_url, suffix=index_len) or b""
    else:
        raw = http_get(shard_url, start=0, end=index_len - 1) or b""
    if len(raw) < 16:
        raise ValueError("shard index not returned")
    offset, nbytes = struct.unpack_from("<QQ", raw, 0)
    missing = (1 << 64) - 1
    if offset == missing or nbytes == 0:
        raise ValueError("first inner chunk is missing in the shard index")
    result = probe_blosc_chunk(shard_url, base_offset=offset)
    return {
        "chunk_url": shard_url,
        "inner_chunk_offset": offset,
        "inner_chunk_nbytes": nbytes,
        "shard_index_entries": n_inner,
        **result,
    }


# --------------------------------------------------------------------------------------------------------------------
# Store discovery


def load_store(url: str) -> dict[str, Any]:
    """Read all array metadata for one store. Returns a record; errors are stored, never raised."""
    rec: dict[str, Any] = {
        "url": url,
        "https": store_base(url),
        "zarr_format": None,
        "consolidated": False,
        "auth": "anonymous",
        "error": None,
        "arrays": [],
        "groups": [],
    }
    base = rec["https"]
    try:
        root_v3 = get_json(f"{base}/zarr.json")
        if root_v3 is not None and root_v3.get("zarr_format") == 3:
            _load_v3(base, root_v3, rec)
        else:
            _load_v2(base, rec)
    except AuthRequired as exc:
        rec["auth"] = "requires auth"
        rec["error"] = str(exc)
    except Exception as exc:  # noqa: BLE001 - the survey must continue past any store
        rec["error"] = f"{type(exc).__name__}: {exc}"
    return rec


def _load_v3(base: str, root: dict[str, Any], rec: dict[str, Any]) -> None:
    rec["zarr_format"] = 3
    consolidated = root.get("consolidated_metadata") or {}
    if consolidated.get("kind") == "inline" or consolidated.get("metadata"):
        rec["consolidated"] = True
        nodes = consolidated.get("metadata", {})
        for name, meta in nodes.items():
            if meta.get("node_type") == "array":
                rec["arrays"].append(norm_v3_array(name, meta))
            else:
                rec["groups"].append(name)
        return
    children = list_children(base)
    if children is None:
        raise RuntimeError("no consolidated metadata and no listing available")
    for name in children:
        meta = get_json(f"{base}/{name}/zarr.json")
        if meta is None:
            rec["groups"].append(name)
        elif meta.get("node_type") == "array":
            rec["arrays"].append(norm_v3_array(name, meta))
        else:
            rec["groups"].append(name)


def _load_v2(base: str, rec: dict[str, Any]) -> None:
    rec["zarr_format"] = 2
    zmeta = get_json(f"{base}/.zmetadata")
    if zmeta is not None:
        rec["consolidated"] = True
        meta = zmeta["metadata"]
        names = sorted({k[: -len("/.zarray")] for k in meta if k.endswith("/.zarray")})
        for name in names:
            rec["arrays"].append(
                norm_v2_array(
                    name, meta[f"{name}/.zarray"], meta.get(f"{name}/.zattrs", {})
                )
            )
        rec["groups"] = sorted(
            {k[: -len("/.zgroup")] for k in meta if k.endswith("/.zgroup")}
        )
        return
    if get_json(f"{base}/.zgroup") is None:
        raise RuntimeError("no .zmetadata, .zgroup or zarr.json at store root")
    children = list_children(base)
    if children is None:
        raise RuntimeError("no consolidated metadata and no listing available")
    for name in children:
        zarray = get_json(f"{base}/{name}/.zarray")
        if zarray is None:
            rec["groups"].append(name)
            continue
        zattrs = get_json(f"{base}/{name}/.zattrs") or {}
        rec["arrays"].append(norm_v2_array(name, zarray, zattrs))


# --------------------------------------------------------------------------------------------------------------------
# Per-store probes, summaries and the codec union


def sample_headers(rec: dict[str, Any]) -> None:
    """Attach blosc header probes to up to MAX_HEADER_ARRAYS arrays (one per distinct dtype/chunk signature)."""
    base = rec["https"]
    seen: set[tuple] = set()
    chosen: list[dict[str, Any]] = []
    for arr in sorted(rec["arrays"], key=lambda a: a["name"]):
        if (
            len(arr["shape"]) < 2
            or arr["coord_kind"] is not None
            or _blosc_cfg(arr) is None
        ):
            continue
        sig = (arr["dtype"], tuple(arr["chunks"]), arr["sharded"])
        if sig in seen:
            continue
        seen.add(sig)
        chosen.append(arr)
        if len(chosen) == MAX_HEADER_ARRAYS:
            break
    for arr in chosen:
        try:
            arr["blosc_header"] = probe_array_header(base, arr)
        except AuthRequired:
            arr["blosc_header"] = {"error": "requires auth"}
        except Exception as exc:  # noqa: BLE001
            arr["blosc_header"] = {"error": f"{type(exc).__name__}: {exc}"}
    for arr in rec["arrays"]:
        arr.setdefault("blosc_header", None)
        arr["codec_chain"] = chain_summary(arr["codecs"], arr["sharded"])


def summarise(rec: dict[str, Any]) -> dict[str, Any]:
    arrays = rec["arrays"]
    data = [a for a in arrays if len(a["shape"]) >= 2 and a["coord_kind"] is None]
    chunk_counts = collections.Counter(
        (
            tuple(a["chunks"]),
            tuple(a["shard_shape"] or []),
            tuple(a["inner_chunk_shape"] or []),
        )
        for a in data
    )
    chains = collections.Counter(a["codec_chain"] for a in arrays)
    lat_ndim = sorted({len(a["shape"]) for a in arrays if a["coord_kind"] == "lat"})
    lon_ndim = sorted({len(a["shape"]) for a in arrays if a["coord_kind"] == "lon"})
    proj = any(a["coord_kind"] in ("x", "y") for a in arrays)
    times = [a for a in arrays if a["coord_kind"] == "time"]
    headers = [
        a["blosc_header"]
        for a in arrays
        if a.get("blosc_header") and "error" not in a["blosc_header"]
    ]
    header_errors = [
        a["blosc_header"]["error"]
        for a in arrays
        if a.get("blosc_header") and "error" in a["blosc_header"]
    ]
    blocks = sorted({(h["block_size_bytes"], h["blocks_per_chunk"]) for h in headers})
    dtypes = collections.Counter(a["dtype"] for a in arrays)
    return {
        "n_arrays": len(arrays),
        "n_data_arrays": len(data),
        "n_groups": len(rec["groups"]),
        "dtypes": dict(dtypes),
        "typical_chunks": [
            {
                "chunks": list(k[0]),
                "shard_shape": list(k[1]) or None,
                "inner_chunk_shape": list(k[2]) or None,
                "arrays": v,
            }
            for k, v in chunk_counts.most_common(3)
        ],
        "sharded": any(a["sharded"] for a in arrays),
        "codec_chains": chains.most_common(4),
        "lat_ndim": lat_ndim,
        "lon_ndim": lon_ndim,
        "projected_xy": proj,
        "time": (
            {
                "units": times[0]["attrs"].get("units"),
                "calendar": times[0]["attrs"].get("calendar"),
                "dtype": times[0]["dtype"],
            }
            if times
            else None
        ),
        "blosc_block_sizes": [
            {"block_size_bytes": b, "blocks_per_chunk": n} for b, n in blocks
        ],
        "blosc_cnames": sorted({h["cname_from_header"] for h in headers}),
        "blosc_shuffles": sorted({h["shuffle_from_header"] for h in headers}),
        "header_errors": header_errors,
    }


def codec_union(stores: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Every codec/filter (incl. shard inner and index codecs) across all arrays, with array and store counts."""
    entries: dict[str, dict[str, Any]] = {}
    for rec in stores:
        for arr in rec["arrays"]:
            for c in arr["codecs"]:
                label = codec_label(c["name"], c["config"])
                key = f"{c['role']}:{label}"
                e = entries.setdefault(
                    key,
                    {
                        "role": c["role"],
                        "codec": label,
                        "name": c["name"],
                        "arrays": 0,
                        "stores": set(),
                        "zarr_format": set(),
                    },
                )
                e["arrays"] += 1
                e["stores"].add(rec["url"])
                e["zarr_format"].add(arr["zarr_format"])
    out = []
    for e in sorted(entries.values(), key=lambda x: (-x["arrays"], x["codec"])):
        out.append(
            {
                "role": e["role"],
                "codec": e["codec"],
                "name": e["name"],
                "arrays": e["arrays"],
                "stores": len(e["stores"]),
                "zarr_format": sorted(e["zarr_format"]),
            }
        )
    return out


def inventory() -> dict[str, Any]:
    out: dict[str, Any] = {}
    for root in INVENTORY_ROOTS:
        try:
            names = list_children(store_base(root))
            out[root] = names if names is not None else "no listing"
        except Exception as exc:  # noqa: BLE001
            out[root] = f"error: {type(exc).__name__}: {exc}"
    return out


def run_store(entry: dict[str, str]) -> dict[str, Any]:
    rec = load_store(entry["url"])
    rec["group"] = entry["group"]
    if rec["error"] is None and not rec["arrays"]:
        rec["error"] = "no arrays: the store holds group metadata only"
    if rec["error"] is None and rec["arrays"]:
        sample_headers(rec)
    else:
        for arr in rec["arrays"]:
            arr.setdefault("blosc_header", None)
            arr["codec_chain"] = chain_summary(arr["codecs"], arr["sharded"])
    rec["summary"] = summarise(rec) if rec["arrays"] else {}
    return rec


def _jsonable(obj: Any) -> Any:
    if isinstance(obj, float) and not math.isfinite(obj):
        return str(obj)
    if isinstance(obj, dict):
        return {k: _jsonable(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_jsonable(v) for v in obj]
    if isinstance(obj, set):
        return sorted(obj)
    return obj


def _ndim_label(ndims: list[int]) -> str:
    return "+".join(f"{n}-D" for n in ndims) or "none"


def print_report(stores: list[dict[str, Any]], union: list[dict[str, Any]]) -> None:
    print(
        f"{'store':<78} {'fmt':<5} {'auth':<8} {'#arr':>5} {'sharded':<7} {'lat/lon':<10} {'blosc block (B x n)':<26}"
    )
    for rec in stores:
        s = rec.get("summary") or {}
        fmts = sorted({a["zarr_format"] for a in rec["arrays"]}) or [rec["zarr_format"]]
        coords = "-"
        if s:
            coords = f"{_ndim_label(s['lat_ndim'])}/{_ndim_label(s['lon_ndim'])}" + (
                "+xy" if s["projected_xy"] else ""
            )
        blocks = "; ".join(
            f"{b['block_size_bytes']}x{b['blocks_per_chunk']}"
            for b in s.get("blosc_block_sizes", [])
        )
        err = f"  ERROR: {rec['error']}" if rec["error"] else ""
        print(
            f"{rec['url'][:78]:<78} {','.join(map(str, fmts)):<5} {rec['auth']:<8} {len(rec['arrays']):>5} "
            f"{'yes' if s.get('sharded') else 'no':<7} {coords:<10} {blocks:<26}{err}"
        )
    print("\nCodec union (role, codec, arrays, stores):")
    for u in union:
        print(
            f"  {u['role']:<10} {u['codec']:<70} {u['arrays']:>5} {u['stores']:>4}  v{','.join(map(str, u['zarr_format']))}"
        )


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--workers", type=int, default=DEFAULT_WORKERS)
    parser.add_argument("--out", type=pathlib.Path, default=DEFAULT_OUT)
    args = parser.parse_args()

    started = dt.datetime.now(dt.timezone.utc)
    with cf.ThreadPoolExecutor(max_workers=args.workers) as pool:
        stores = list(pool.map(run_store, STORES))
    union = codec_union(stores)
    inv = inventory()
    payload = {
        "generated_at": started.isoformat(timespec="seconds"),
        "timeout_s": TIMEOUT_S,
        "max_header_arrays_per_store": MAX_HEADER_ARRAYS,
        "max_range_bytes": MAX_RANGE_BYTES,
        "stores": stores,
        "codec_union": union,
        "inventory": inv,
    }
    args.out.parent.mkdir(parents=True, exist_ok=True)
    args.out.write_bytes(gzip.compress((json.dumps(_jsonable(payload), separators=(",", ":")) + "\n").encode(), mtime=0))
    print_report(stores, union)
    print(f"\nwrote {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
