#!/usr/bin/env bash
# Build the native Zarr dependencies as static, position-independent libraries into the prefix given as $1:
#   zstd (v2/v3 zstd codec and blosc's zstd), c-blosc2 (blosc v1/v2 chunks, block-level getitem).
# zlib (v2 zlib, v3/v2 gzip) is NOT built on Linux / macOS: the system zlib is linked (manylinux_2_28 and the macOS SDK both
# have it). Windows has no system zlib, so a static zlib is built there too (MSVC, from Git Bash).
# Same prefix as scripts/build_eccodes.sh is fine (they install disjoint files). Usage: scripts/build_zarr_deps.sh <prefix>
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

ZLIB_VERSION=1.3.1
ZLIB_URL="https://github.com/madler/zlib/releases/download/v${ZLIB_VERSION}/zlib-${ZLIB_VERSION}.tar.gz"
ZLIB_SHA256=9a93b2b7dfdac77ceba5a558a580e74667dd6fede4585b91eefb60f03b72df23

ZSTD_VERSION=1.5.7
ZSTD_URL="https://github.com/facebook/zstd/releases/download/v${ZSTD_VERSION}/zstd-${ZSTD_VERSION}.tar.gz"
ZSTD_SHA256=eb33e51f49a15e023950cd7825ca74a4a2b43db8354825ac24fc1b7ee09e6fa3

BLOSC2_VERSION=3.9.0
BLOSC2_URL="https://github.com/Blosc/c-blosc2/archive/refs/tags/v${BLOSC2_VERSION}.tar.gz"
BLOSC2_SHA256=82c5d37ec947ef6616b542960cbebcf7adec709ab145d98aa306537f82259cbc

if ! command -v cmake >/dev/null 2>&1; then
  if command -v dnf >/dev/null 2>&1; then
    dnf install -y cmake
  else
    echo "cmake is required" >&2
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

EXTRA=()
if [ "$(uname -s)" = "Darwin" ] && [ -n "${MACOSX_DEPLOYMENT_TARGET:-}" ]; then
  EXTRA+=("-DCMAKE_OSX_DEPLOYMENT_TARGET=${MACOSX_DEPLOYMENT_TARGET}")
fi
if [ -n "${CMAKE_OSX_ARCHITECTURES:-}" ]; then
  EXTRA+=("-DCMAKE_OSX_ARCHITECTURES=${CMAKE_OSX_ARCHITECTURES}")
fi

# ---- zlib (Windows only, static) -------------------------------------------------------------
if [ "$WINDOWS" = 1 ]; then
  fetch "$ZLIB_URL" "$ZLIB_SHA256" "$WORK/zlib.tar.gz"
  mkdir "$WORK/zlib-src" && tar -xz -C "$WORK/zlib-src" --strip-components=1 < "$WORK/zlib.tar.gz"
  cmake -S "$WORK/zlib-src" -B "$WORK/zlib-build" \
    -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$PREFIX" -DCMAKE_INSTALL_LIBDIR=lib \
    -DCMAKE_POSITION_INDEPENDENT_CODE=ON
  cmake --build "$WORK/zlib-build" "${BUILD[@]}" -j "$JOBS"
  cmake --install "$WORK/zlib-build" "${BUILD[@]}"
  # zlib's CMake always builds the DLL too. Drop it (and its import library, zlib.lib) so FindZLIB can only
  # pick zlibstatic.lib and the wheel does not depend on a zlib DLL.
  rm -f "$PREFIX/lib/zlib.lib" "$PREFIX/bin/zlib.dll" "$PREFIX/bin/zlib1.dll"
fi

# ---- zstd (static, PIC) -----------------------------------------------------
fetch "$ZSTD_URL" "$ZSTD_SHA256" "$WORK/zstd.tar.gz"
mkdir "$WORK/zstd-src" && # (the cli-tests hold symlinks that tar cannot create on Windows, and are not needed)
tar -xz -C "$WORK/zstd-src" --strip-components=1 --exclude='*cli-tests*' < "$WORK/zstd.tar.gz"
cmake -S "$WORK/zstd-src/build/cmake" -B "$WORK/zstd-build" \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$PREFIX" -DCMAKE_INSTALL_LIBDIR=lib \
  -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
  -DZSTD_BUILD_STATIC=ON -DZSTD_BUILD_SHARED=OFF \
  -DZSTD_BUILD_PROGRAMS=OFF -DZSTD_BUILD_TESTS=OFF -DZSTD_BUILD_CONTRIB=OFF \
  ${EXTRA[@]+"${EXTRA[@]}"}
cmake --build "$WORK/zstd-build" "${BUILD[@]}" -j "$JOBS"
cmake --install "$WORK/zstd-build" "${BUILD[@]}"

# ---- c-blosc2 (static, PIC, our zstd, no zlib inside, bundled lz4) -------------------------
fetch "$BLOSC2_URL" "$BLOSC2_SHA256" "$WORK/blosc2.tar.gz"
mkdir "$WORK/blosc2-src" && tar -xz -C "$WORK/blosc2-src" --strip-components=1 < "$WORK/blosc2.tar.gz"
cmake -S "$WORK/blosc2-src" -B "$WORK/blosc2-build" \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$PREFIX" -DCMAKE_INSTALL_LIBDIR=lib \
  -DCMAKE_PREFIX_PATH="$PREFIX" -DCMAKE_POSITION_INDEPENDENT_CODE=ON \
  -DBUILD_SHARED=OFF -DBUILD_STATIC=ON \
  -DBUILD_TESTS=OFF -DBUILD_BENCHMARKS=OFF -DBUILD_EXAMPLES=OFF -DBUILD_FUZZERS=OFF -DBUILD_PLUGINS=OFF \
  -DPREFER_EXTERNAL_ZSTD=ON -DDEACTIVATE_ZLIB=ON \
  ${EXTRA[@]+"${EXTRA[@]}"}
cmake --build "$WORK/blosc2-build" "${BUILD[@]}" -j "$JOBS"
cmake --install "$WORK/blosc2-build" "${BUILD[@]}"

echo "zstd ${ZSTD_VERSION} and c-blosc2 ${BLOSC2_VERSION} (static) installed in $PREFIX"
