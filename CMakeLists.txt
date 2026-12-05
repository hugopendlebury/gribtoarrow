cmake_minimum_required(VERSION 3.26)
project(gribtoarrow LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

option(GRIBTOARROW_SANITIZE "Build with AddressSanitizer and UndefinedBehaviorSanitizer" OFF)

find_package(Python REQUIRED COMPONENTS Interpreter Development.Module)
find_package(pybind11 CONFIG REQUIRED)

# ---------------------------------------------------------------------------
# pyarrow: headers and shared libraries come from the installed pyarrow wheel
# ---------------------------------------------------------------------------
execute_process(
  COMMAND "${Python_EXECUTABLE}" -c
          "import pyarrow; print(pyarrow.get_include()); print(pyarrow.get_library_dirs()[0])"
  OUTPUT_VARIABLE _pyarrow_out
  RESULT_VARIABLE _pyarrow_rc
  ERROR_VARIABLE _pyarrow_err
  OUTPUT_STRIP_TRAILING_WHITESPACE)
if(NOT _pyarrow_rc EQUAL 0)
  message(FATAL_ERROR "Could not import pyarrow with ${Python_EXECUTABLE}: ${_pyarrow_err}")
endif()
string(REPLACE "\n" ";" _pyarrow_out "${_pyarrow_out}")
list(GET _pyarrow_out 0 PYARROW_INCLUDE_DIR)
list(GET _pyarrow_out 1 PYARROW_LIB_DIR)
message(STATUS "pyarrow include dir: ${PYARROW_INCLUDE_DIR}")
message(STATUS "pyarrow library dir: ${PYARROW_LIB_DIR}")

# Locate the versioned library file (e.g. libarrow.so.2000 / libarrow.2000.dylib).
# The unversioned development symlinks are not shipped in recent wheels.
function(gta_find_pyarrow_lib name)
  if(APPLE)
    file(GLOB _cands "${PYARROW_LIB_DIR}/lib${name}.[0-9]*.dylib")
  else()
    file(GLOB _cands "${PYARROW_LIB_DIR}/lib${name}.so.[0-9]*")
  endif()
  if(NOT _cands)
    message(FATAL_ERROR "Could not find lib${name} in ${PYARROW_LIB_DIR}")
  endif()
  # Pick the SONAME-style name (libfoo.so.2000) rather than libfoo.so.2000.0.0
  set(_best "")
  foreach(_c IN LISTS _cands)
    if(NOT _best)
      set(_best "${_c}")
    else()
      string(LENGTH "${_c}" _lc)
      string(LENGTH "${_best}" _lb)
      if(_lc LESS _lb)
        set(_best "${_c}")
      endif()
    endif()
  endforeach()
  add_library(pyarrow::${name} SHARED IMPORTED)
  set_target_properties(pyarrow::${name} PROPERTIES IMPORTED_LOCATION "${_best}")
  message(STATUS "pyarrow lib ${name}: ${_best}")
endfunction()

foreach(_lib arrow arrow_python arrow_dataset arrow_acero)
  gta_find_pyarrow_lib(${_lib})
endforeach()
# libarrow_compute only exists from Arrow 21; pyarrow 20 has compute built into libarrow.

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
# extension module
# ---------------------------------------------------------------------------
pybind11_add_module(gribtoarrow
  pythonApi/grib_to_arrow.cpp
  src/arrowutils.cpp
  src/converter.cpp
  src/gribhelpers.cpp
  src/griblocationdata.cpp
  src/gribmessage.cpp
  src/gribreader.cpp
  src/gridarea.cpp)

target_include_directories(gribtoarrow PRIVATE src "${PYARROW_INCLUDE_DIR}")
target_link_libraries(gribtoarrow PRIVATE
  pyarrow::arrow_python pyarrow::arrow_dataset pyarrow::arrow_acero pyarrow::arrow
  ${GTA_ECCODES_TARGET})

# Arrow headers deprecate some APIs we still use
target_compile_options(gribtoarrow PRIVATE -Wno-deprecated-declarations)

if(GRIBTOARROW_SANITIZE)
  target_compile_options(gribtoarrow PRIVATE -fsanitize=address,undefined -fno-omit-frame-pointer -g)
  target_link_options(gribtoarrow PRIVATE -fsanitize=address,undefined)
endif()

# Installed layout: site-packages/gribtoarrow/gribtoarrow*.so next to site-packages/pyarrow/.
# Do not embed build-tree paths; auditwheel/delocate vendor eccodes/libaec into the wheel.
set_target_properties(gribtoarrow PROPERTIES
  SKIP_BUILD_RPATH ON
  BUILD_WITH_INSTALL_RPATH ON)
if(APPLE)
  set(_rpath "@loader_path/../pyarrow;@loader_path")
else()
  set(_rpath "$ORIGIN/../pyarrow;$ORIGIN")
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
set_target_properties(gribtoarrow PROPERTIES INSTALL_RPATH "${_rpath}")

install(TARGETS gribtoarrow DESTINATION gribtoarrow)
