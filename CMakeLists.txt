cmake_minimum_required(VERSION 3.26)
project(gribtoarrow LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

option(GRIBTOARROW_SANITIZE "Build with AddressSanitizer and UndefinedBehaviorSanitizer" OFF)
option(GRIBTOARROW_WITH_ZARR "Build the native Zarr codec support (c-blosc2, zstd, zlib, nlohmann/json)" ON)
option(GRIBTOARROW_TSAN "Build with ThreadSanitizer (exclusive with GRIBTOARROW_SANITIZE)" OFF)

# SKBUILD_SABI_COMPONENT is "Development.SABIModule" when scikit-build-core builds an abi3 wheel
# (wheel.py-api = "cp312" and running on CPython >= 3.12), and empty otherwise.
find_package(Python 3.10 REQUIRED COMPONENTS Interpreter Development.Module ${SKBUILD_SABI_COMPONENT})

execute_process(
  COMMAND "${Python_EXECUTABLE}" -m nanobind --cmake_dir
  OUTPUT_VARIABLE nanobind_ROOT
  OUTPUT_STRIP_TRAILING_WHITESPACE)
find_package(nanobind CONFIG REQUIRED)

# No Arrow C++ and no pyarrow at build time: Arrow data is produced with the vendored nanoarrow
# (third_party/nanoarrow) through the Arrow C data interface.

# ---------------------------------------------------------------------------
# eccodes
# ---------------------------------------------------------------------------
if(DEFINED ENV{ECCODES_ROOT} AND NOT ECCODES_ROOT)
  set(ECCODES_ROOT "$ENV{ECCODES_ROOT}")
endif()
if(ECCODES_ROOT)
  list(PREPEND CMAKE_PREFIX_PATH "${ECCODES_ROOT}")
endif()

find_package(eccodes CONFIG QUIET)
if(TARGET eccodes)
  set(GTA_ECCODES_TARGET eccodes)
  message(STATUS "Found eccodes via CMake config (${eccodes_DIR})")
else()
  find_library(ECCODES_LIBRARY NAMES eccodes HINTS ${ECCODES_ROOT} PATH_SUFFIXES lib lib64)
  find_path(ECCODES_INCLUDE_DIR NAMES eccodes.h HINTS ${ECCODES_ROOT} PATH_SUFFIXES include)
  if(NOT ECCODES_LIBRARY OR NOT ECCODES_INCLUDE_DIR)
    message(FATAL_ERROR
      "eccodes not found. Install it (brew install eccodes / apt-get install libeccodes-dev) "
      "or build it with scripts/build_eccodes.sh and set ECCODES_ROOT / CMAKE_PREFIX_PATH.")
  endif()
  add_library(gta_eccodes UNKNOWN IMPORTED)
  set_target_properties(gta_eccodes PROPERTIES
    IMPORTED_LOCATION "${ECCODES_LIBRARY}"
    INTERFACE_INCLUDE_DIRECTORIES "${ECCODES_INCLUDE_DIR}")
  set(GTA_ECCODES_TARGET gta_eccodes)
  message(STATUS "Found eccodes: ${ECCODES_LIBRARY}")
endif()

# ---------------------------------------------------------------------------
# Zarr codecs: c-blosc2 + zstd (static, from scripts/build_zarr_deps.sh) and the system zlib
# ---------------------------------------------------------------------------
if(GRIBTOARROW_WITH_ZARR)
  if(DEFINED ENV{ZARR_DEPS_ROOT} AND NOT ZARR_DEPS_ROOT)
    set(ZARR_DEPS_ROOT "$ENV{ZARR_DEPS_ROOT}")
  endif()
  if(ZARR_DEPS_ROOT)
    list(PREPEND CMAKE_PREFIX_PATH "${ZARR_DEPS_ROOT}")
  endif()
  # Only the static archives are accepted (never a system shared libzstd / libblosc2), so the wheel does not
  # depend on, or have to vendor, extra shared libraries. Looked up directly instead of through the installed
  # Blosc2 CMake config, which would also demand lz4/zlib-ng/zstd config packages.
  find_library(GTA_BLOSC2_LIBRARY NAMES libblosc2.a libblosc2.lib blosc2-static.lib HINTS ${ZARR_DEPS_ROOT} PATH_SUFFIXES lib lib64)
  find_library(GTA_ZSTD_LIBRARY NAMES libzstd.a zstd_static.lib HINTS ${ZARR_DEPS_ROOT} PATH_SUFFIXES lib lib64)
  find_path(GTA_BLOSC2_INCLUDE_DIR NAMES blosc2.h HINTS ${ZARR_DEPS_ROOT} PATH_SUFFIXES include)
  find_path(GTA_ZSTD_INCLUDE_DIR NAMES zstd.h HINTS ${ZARR_DEPS_ROOT} PATH_SUFFIXES include)
  if(NOT GTA_BLOSC2_LIBRARY OR NOT GTA_ZSTD_LIBRARY OR NOT GTA_BLOSC2_INCLUDE_DIR OR NOT GTA_ZSTD_INCLUDE_DIR)
    message(FATAL_ERROR
      "Static c-blosc2 and/or zstd not found (libblosc2.a: '${GTA_BLOSC2_LIBRARY}', libzstd.a: '${GTA_ZSTD_LIBRARY}'). "
      "Build them with scripts/build_zarr_deps.sh <prefix> and add <prefix> to CMAKE_PREFIX_PATH "
      "(or set ZARR_DEPS_ROOT), or configure with -DGRIBTOARROW_WITH_ZARR=OFF.")
  endif()
  if(WIN32)
    # No system zlib: the static one built by scripts/build_zarr_deps.sh (never a zlib DLL).
    set(ZLIB_USE_STATIC_LIBS ON)
  endif()
  find_package(ZLIB REQUIRED)
  find_package(Threads REQUIRED)
  message(STATUS "Zarr codecs: ${GTA_BLOSC2_LIBRARY}, ${GTA_ZSTD_LIBRARY}, zlib ${ZLIB_LIBRARIES}")
endif()

# ---------------------------------------------------------------------------
# extension module gribtoarrow._core
# ---------------------------------------------------------------------------
# The C core of H3 (third_party/h3, Apache-2.0, plain C99), built into the extension. Its symbols are prefixed
# (H3_PREFIX), so they can not clash with another H3 (h3-py) in the same process. H3_HAVE_VLA / H3_HAVE_ALLOCA are not
# defined: the code then uses malloc only, which MSVC needs.
file(GLOB GTA_H3_SOURCES CONFIGURE_DEPENDS third_party/h3/lib/*.c)

# STABLE_ABI builds a single cp312-abi3 module on Python >= 3.12 (ignored on older versions)
nanobind_add_module(_core STABLE_ABI NB_STATIC
  src/module.cpp
  src/polygons.cpp
  src/arrowdata.cpp
  src/fastdecode.cpp
  src/gribmessage.cpp
  src/gribreader.cpp
  src/gridarea.cpp
  src/h3bind.cpp
  src/h3remap.cpp
  third_party/nanoarrow/nanoarrow.c
  ${GTA_H3_SOURCES})

target_include_directories(_core PRIVATE src third_party/nanoarrow/include)
# the H3 headers have generic names (bbox.h, algos.h ...): visible to the H3 sources and the binding only
set_source_files_properties(${GTA_H3_SOURCES} src/h3bind.cpp src/h3remap.cpp PROPERTIES
  INCLUDE_DIRECTORIES "${CMAKE_CURRENT_SOURCE_DIR}/third_party/h3/include"
  COMPILE_DEFINITIONS "H3_PREFIX=gta_h3_")
# cell indexes must not depend on the compiler's fused multiply-add choices (clang enables FMA on arm64)
if(NOT MSVC)
  set_source_files_properties(${GTA_H3_SOURCES} PROPERTIES COMPILE_OPTIONS "-ffp-contract=off")
endif()

# src/polygons.hpp must give the same bits as the pure Python reference (gribtoarrow/shapes.py), so floating point
# contraction (FMA, which clang enables by default on arm64) is off for the one source that includes it,
# src/polygons.cpp. No other source (module.cpp, with NearestIndex, included) is affected.
if(NOT MSVC)
  set_source_files_properties(src/polygons.cpp PROPERTIES COMPILE_OPTIONS "-ffp-contract=off")
endif()
# The same for src/fastdecode.cpp, which must give the same bits as ecCodes.
if(NOT MSVC)
  set_source_files_properties(src/fastdecode.cpp PROPERTIES COMPILE_OPTIONS "-ffp-contract=off")
endif()
target_link_libraries(_core PRIVATE ${GTA_ECCODES_TARGET})

if(MSVC)
  # /utf-8: sources and string literals are UTF-8. /bigobj: large template heavy translation units.
  # NOMINMAX / _USE_MATH_DEFINES keep <windows.h> and <cmath> from clashing with std::min / max and M_PI users.
  target_compile_options(_core PRIVATE /utf-8 /bigobj /permissive-)
  target_compile_definitions(_core PRIVATE NOMINMAX _USE_MATH_DEFINES _CRT_SECURE_NO_WARNINGS)
endif()

if(GRIBTOARROW_WITH_ZARR)
  target_sources(_core PRIVATE src/zarr/codecs.cpp src/zarr/meta.cpp src/zarr/decode.cpp
    src/zarr/blosc_partial.cpp src/zarr/bindings.cpp)
  target_compile_definitions(_core PRIVATE GRIBTOARROW_WITH_ZARR=1)
  # nlohmann/json is a vendored single header (third_party/nlohmann/include/nlohmann/json.hpp)
  target_include_directories(_core PRIVATE
    third_party/nlohmann/include "${GTA_BLOSC2_INCLUDE_DIR}" "${GTA_ZSTD_INCLUDE_DIR}")
  target_link_libraries(_core PRIVATE
    "${GTA_BLOSC2_LIBRARY}" "${GTA_ZSTD_LIBRARY}" ZLIB::ZLIB Threads::Threads ${CMAKE_DL_LIBS})
  if(UNIX AND NOT APPLE)
    # Keep the statically linked blosc2/zstd symbols private to _core.so, so they cannot interpose on (or be
    # interposed by) the zstd / blosc copies of other extensions in the same process (pyarrow, numcodecs, ...).
    target_link_options(_core PRIVATE -Wl,--exclude-libs,ALL)
  endif()
endif()

if(GRIBTOARROW_SANITIZE)
  target_compile_options(_core PRIVATE -fsanitize=address,undefined -fno-omit-frame-pointer -g)
  target_link_options(_core PRIVATE -fsanitize=address,undefined)
endif()

if(GRIBTOARROW_TSAN)
  target_compile_options(_core PRIVATE -fsanitize=thread -fno-omit-frame-pointer -g)
  target_link_options(_core PRIVATE -fsanitize=thread)
endif()

# Installed layout: site-packages/gribtoarrow/_core*.so. Do not embed build-tree paths;
# auditwheel/delocate vendor eccodes/libaec into the wheel.
set_target_properties(_core PROPERTIES
  SKIP_BUILD_RPATH ON
  BUILD_WITH_INSTALL_RPATH ON)
if(APPLE)
  set(_rpath "@loader_path")
else()
  set(_rpath "$ORIGIN")
endif()
# Local (non-wheel) builds: also let the extension find the eccodes it was linked against.
# Repair tools (auditwheel/delocate) replace this with the vendored copy in release wheels.
get_target_property(_ecc_loc ${GTA_ECCODES_TARGET} IMPORTED_LOCATION)
if(NOT _ecc_loc)
  get_target_property(_ecc_loc ${GTA_ECCODES_TARGET} IMPORTED_LOCATION_RELEASE)
endif()
if(_ecc_loc)
  get_filename_component(_ecc_dir "${_ecc_loc}" DIRECTORY)
  # Listed first: delocate searches default dirs (/usr/local/lib) before later rpath entries.
  list(PREPEND _rpath "${_ecc_dir}")
endif()
set_target_properties(_core PROPERTIES INSTALL_RPATH "${_rpath}")

install(TARGETS _core LIBRARY DESTINATION gribtoarrow)
