#!/usr/bin/env bash
# Build libaec and eccodes (shared libraries, definitions embedded via MEMFS) into the prefix given as $1.
# Works on manylinux_2_28 (AlmaLinux 8), macOS and Windows (MSVC, from Git Bash; needs bash, python, cmake and a Visual Studio
# toolchain on PATH). On Windows the DLLs are installed in <prefix>/bin and the import libraries in <prefix>/lib.
# Usage: scripts/build_eccodes.sh <prefix>
set -euo pipefail

PREFIX="${1:?usage: $0 <install-prefix>}"
mkdir -p "$PREFIX"
PREFIX="$(cd "$PREFIX" && pwd)"
case "$(uname -s)" in
  MINGW*|MSYS*|CYGWIN*)
    WINDOWS=1
    PREFIX="$(cygpath -m "$PREFIX")" # C:/... : native cmake does not understand /c/...
    # eccodes does not configure with a multi config generator (Visual Studio), so use Ninja. That needs the MSVC
    # environment (cl.exe on PATH): run from a "x64 Native Tools" prompt or ilammy/msvc-dev-cmd in CI.
    command -v cl >/dev/null 2>&1 || { echo "cl.exe not found: set up the MSVC environment first" >&2; exit 1; }
    export CMAKE_GENERATOR=Ninja
    ;;
  *) WINDOWS=0 ;;
esac

LIBAEC_VERSION=1.1.4
LIBAEC_URL="https://github.com/MathisRosenhauer/libaec/releases/download/v${LIBAEC_VERSION}/libaec-${LIBAEC_VERSION}.tar.gz"
LIBAEC_SHA256=1b9f3b913d9111469a83820ab62bb6a9f3ec7a5f9b6d681761776aecbc7fefbe

ECCODES_VERSION=2.41.0
# From GitHub: ECMWF's own download (confluence.ecmwf.int) answers 403 to CI machines. The GitHub archive is the same
# release without the bundled ecbuild (ECMWF's CMake macros), so that is fetched too, in the version eccodes asks for.
ECCODES_URL="https://github.com/ecmwf/eccodes/archive/refs/tags/${ECCODES_VERSION}.tar.gz"
ECCODES_SHA256=62e3fb8c2e261bdb26468c216bedaa81942ca44ebcc9a664f09606eed1024f22

ECBUILD_VERSION=3.8.5
ECBUILD_URL="https://github.com/ecmwf/ecbuild/archive/refs/tags/${ECBUILD_VERSION}.tar.gz"
ECBUILD_SHA256=aa0c44cab0fffec4c0b3542e91ebcc736b3d41b68a068d30c023ec0df5f93425

if ! command -v cmake >/dev/null 2>&1; then
  if command -v dnf >/dev/null 2>&1; then
    dnf install -y cmake
  else
    echo "cmake is required" >&2
    exit 1
  fi
fi

# eccodes' MEMFS generation needs a python3 executable (no Python libraries).
# (python.exe is the name on Windows; the python3.exe there is often a Microsoft Store stub.)
if [ "$WINDOWS" = 1 ]; then
  command -v python >/dev/null 2>&1 || { echo "python is required" >&2; exit 1; }
elif ! command -v python3 >/dev/null 2>&1; then
  if command -v dnf >/dev/null 2>&1; then
    dnf install -y python3
  else
    echo "python3 is required" >&2
    exit 1
  fi
fi

if command -v sha256sum >/dev/null 2>&1; then
  sha256() { sha256sum "$1" | cut -d' ' -f1; }
else
  sha256() { shasum -a 256 "$1" | cut -d' ' -f1; }
fi

WORK="$(mktemp -d)"
# C:/... for native cmake. (tar would read "C:" as a host name, so archives are fed to it through stdin.)
[ "$WINDOWS" = 1 ] && WORK="$(cygpath -m "$WORK")"
trap 'rm -rf "$WORK"' EXIT
JOBS="$( (nproc 2>/dev/null || sysctl -n hw.ncpu 2>/dev/null || echo 2) )"
# --config is ignored by single config generators (Makefiles, Ninja) and picks Release for Visual Studio.
BUILD=(--config Release)

fetch() { # url sha256 dest
  curl -fsSL --retry 3 -o "$3" "$1"
  local got
  got="$(sha256 "$3")"
  if [ "$got" != "$2" ]; then
    echo "sha256 mismatch for $1: expected $2 got $got" >&2
    exit 1
  fi
}

unpack() { # archive dest
  mkdir "$2"
  if [ "$WINDOWS" = 1 ]; then
    # Git Bash makes a copy in place of a symbolic link, which fails if the target is not there yet. So: files first, links last.
    tar -tvz < "$1" | sed -n 's/^l.* \([^ ]*\) -> .*$/\1/p' > "$1.links"
    tar -xz -C "$2" --strip-components=1 --exclude-from="$1.links" < "$1"
    # (Not those of the tests, which are not built: one in ecbuild points at its own parent, an endless copy.)
    grep -v '^[^/]*/tests/' "$1.links" > "$1.copies" || true
    if [ -s "$1.copies" ]; then
      tar -xz -C "$2" --strip-components=1 -T "$1.copies" < "$1"
    fi
  else
    tar -xz -C "$2" --strip-components=1 < "$1"
  fi
}

EXTRA=()
if [ "$(uname -s)" = "Darwin" ] && [ -n "${MACOSX_DEPLOYMENT_TARGET:-}" ]; then
  EXTRA+=("-DCMAKE_OSX_DEPLOYMENT_TARGET=${MACOSX_DEPLOYMENT_TARGET}")
fi
if [ -n "${CMAKE_OSX_ARCHITECTURES:-}" ]; then
  EXTRA+=("-DCMAKE_OSX_ARCHITECTURES=${CMAKE_OSX_ARCHITECTURES}")
fi

# ---- libaec -----------------------------------------------------------------
fetch "$LIBAEC_URL" "$LIBAEC_SHA256" "$WORK/libaec.tar.gz"
unpack "$WORK/libaec.tar.gz" "$WORK/libaec-src"
cmake -S "$WORK/libaec-src" -B "$WORK/libaec-build" \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$PREFIX" -DCMAKE_INSTALL_LIBDIR=lib \
  -DBUILD_SHARED_LIBS=ON -DBUILD_TESTING=OFF ${EXTRA[@]+"${EXTRA[@]}"}
cmake --build "$WORK/libaec-build" "${BUILD[@]}" -j "$JOBS"
cmake --install "$WORK/libaec-build" "${BUILD[@]}"

# ---- eccodes ----------------------------------------------------------------
# ENABLE_ECCODES_THREADS (default OFF) makes eccodes guard its global state (context, definition / accessor
# caches, handle bookkeeping) with pthread mutexes. Without it concurrent use of separate handles from several
# threads is a data race, and gribtoarrow's parallel decoding (GribReader.map / to_table) relies on it.
# MSVC has no pthreads, so on Windows the same locking is done with OpenMP nest locks (ENABLE_ECCODES_OMP_THREADS,
# which eccodes supports with MSVC /openmp; its runtime, vcomp140.dll, is vendored into the wheel by delvewheel).
if [ "$WINDOWS" = 1 ]; then
  THREADS=(-DENABLE_ECCODES_THREADS=OFF -DENABLE_ECCODES_OMP_THREADS=ON)
else
  THREADS=(-DENABLE_ECCODES_THREADS=ON)
fi
# JPG (openjpeg) is OFF: only affects JPEG2000-packed GRIB; CCSDS/AEC (via libaec) and simple/complex packing are supported.
fetch "$ECCODES_URL" "$ECCODES_SHA256" "$WORK/eccodes.tar.gz"
unpack "$WORK/eccodes.tar.gz" "$WORK/eccodes-src"
# eccodes looks for ecbuild in ../ecbuild
fetch "$ECBUILD_URL" "$ECBUILD_SHA256" "$WORK/ecbuild.tar.gz"
unpack "$WORK/ecbuild.tar.gz" "$WORK/ecbuild"
cmake -S "$WORK/eccodes-src" -B "$WORK/eccodes-build" \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$PREFIX" -DCMAKE_INSTALL_LIBDIR=lib \
  -DCMAKE_PREFIX_PATH="$PREFIX" \
  -DBUILD_SHARED_LIBS=ON \
  -DENABLE_MEMFS=ON \
  -DENABLE_FORTRAN=OFF -DENABLE_NETCDF=OFF -DENABLE_JPG=OFF -DENABLE_PYTHON=OFF \
  -DENABLE_AEC=ON \
  ${THREADS[@]} \
  -DENABLE_EXAMPLES=OFF -DENABLE_BUILD_TOOLS=OFF -DENABLE_TESTS=OFF \
  ${EXTRA[@]+"${EXTRA[@]}"}
cmake --build "$WORK/eccodes-build" "${BUILD[@]}" -j "$JOBS"
cmake --install "$WORK/eccodes-build" "${BUILD[@]}"

echo "eccodes ${ECCODES_VERSION} and libaec ${LIBAEC_VERSION} installed in $PREFIX"
