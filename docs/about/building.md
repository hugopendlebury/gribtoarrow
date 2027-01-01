# Building from source

The build uses scikit-build-core, CMake, nanobind and the vendored nanoarrow (`third_party/nanoarrow`). Neither Arrow C++
nor pyarrow is needed to build. You need:

- A C++17 compiler.
- CMake >= 3.26.
- An eccodes install: `brew install eccodes`, `apt-get install libeccodes-dev`, or build one with
    `scripts/build_eccodes.sh <prefix>` and point CMake at it with `CMAKE_PREFIX_PATH=<prefix>` or `ECCODES_ROOT=<prefix>`.
    eccodes >= 2.41 is recommended; older versions have a GRIB1 nearest-point bug on negative longitude grids.
- Static zstd and c-blosc2 for the native Zarr codecs (`GRIBTOARROW_WITH_ZARR`, ON by default): build them with
    `scripts/build_zarr_deps.sh <prefix>` (into the same prefix as eccodes is fine) and add the prefix to `CMAKE_PREFIX_PATH`
    (`:`-separated in the environment variable). zlib comes from the system. Pass `-DGRIBTOARROW_WITH_ZARR=OFF` to skip them.

Then:

    uv sync            # builds the extension into .venv and installs the dev/test dependencies
    uv run pytest      # runs the test suite
    uv build           # builds an sdist and a wheel into dist/ (the wheel is not relocatable on its own)

If eccodes is installed somewhere unusual, pass its prefix, e.g. `CMAKE_PREFIX_PATH=/usr/local uv sync`.

To build with AddressSanitizer and UBSan (the CMake option `GRIBTOARROW_SANITIZE`), run
`uv sync --config-setting=cmake.define.GRIBTOARROW_SANITIZE=ON`.
The CMake option `GRIBTOARROW_TSAN` builds with ThreadSanitizer instead (the two cannot be combined). Run Python with the
sanitizer runtime preloaded (`DYLD_INSERT_LIBRARIES` on macOS, `LD_PRELOAD` on Linux) to use either build.

The code is in two parts:

- **The compiled core, `gribtoarrow._core`** (`src/`): everything that needs eccodes. It builds the Arrow data with nanoarrow and
    exposes it through the PyCapsule protocol.
- **The Python layer** (`gribtoarrow/_reader.py`): the public `GribReader` / `GribMessage`. It uses pyarrow's Python API to read
    CSVs, cast types, apply conversions and assemble the tables.

## Release wheels

Relocatable wheels are built with [cibuildwheel](https://cibuildwheel.pypa.io). The configuration is in `pyproject.toml` and
the GitHub Actions workflow is `.github/workflows/wheels.yml`. `scripts/build_eccodes.sh` builds eccodes and libaec, which
auditwheel (Linux), delocate (macOS) or delvewheel (Windows) vendor into the wheel; `scripts/build_zarr_deps.sh` builds static zstd and c-blosc2, which are linked into the extension. Pushing a `v*` tag publishes to PyPI with trusted publishing.

    uvx cibuildwheel --platform linux      # needs docker
    uvx cibuildwheel --platform macos
    uvx cibuildwheel --platform windows    # run from an x64 Native Tools prompt, with Git Bash and python on PATH
