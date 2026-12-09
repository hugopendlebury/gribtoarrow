// Python bindings of the vendored H3 library (third_party/h3), vectorised over Arrow arrays: latlng_to_cell,
// cell_to_latlng and polygon_to_cells. H3 is plain C99, compiled into the extension with the symbol prefix gta_h3_
// (see CMakeLists.txt). Cells are uint64 Arrow arrays; a null (or NaN) input, or one H3 rejects, gives a null output.
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include <nanobind/nanobind.h>
#include <nanobind/stl/shared_ptr.h>
#include <nanobind/stl/string.h>

#include "arrowdata.hpp"
#include "arrowimport.hpp"
#include "exceptions/invalidschemaexception.hpp"
#include "h3api.h"

namespace nb = nanobind;
using namespace nb::literals;

namespace {

constexpr double kDegToRad = 3.14159265358979323846264338327950288 / 180.0;
constexpr double kRadToDeg = 180.0 / 3.14159265358979323846264338327950288;

// A packed validity bitmap (1 = valid) of `n` rows, all valid; `nullCount` is kept up to date by `setNull`
struct Validity {
    std::shared_ptr<std::vector<uint8_t>> bits;
    int64_t nullCount = 0;
    explicit Validity(size_t n) : bits(std::make_shared<std::vector<uint8_t>>((n + 7) / 8, 0xFF)) {}
    void setNull(size_t i) {
        uint8_t& byte = (*bits)[i >> 3];
        const uint8_t mask = static_cast<uint8_t>(1u << (i & 7));
        if (byte & mask) {
            byte = static_cast<uint8_t>(byte & ~mask);
            ++nullCount;
        }
    }
    std::shared_ptr<std::vector<uint8_t>> take() { return nullCount > 0 ? bits : nullptr; }
};

void checkResolution(int resolution) {
    if (resolution < 0 || resolution > 15) {
        throw InvalidSchemaException("H3 resolution must be between 0 and 15, got " + std::to_string(resolution));
    }
}

// Reads a uint64 Arrow array (e.g. pyarrow.uint64()) into a vector; `valid[i]` is false where the value is null.
std::vector<uint64_t> importUInt64s(nb::handle obj, const char* what, std::vector<uint8_t>& valid) {
    if (!nb::hasattr(obj, "__arrow_c_array__")) {
        throw InvalidSchemaException(std::string(what) + " must be an Arrow uint64 array (it has no __arrow_c_array__)");
    }
    nb::tuple capsules = nb::cast<nb::tuple>(obj.attr("__arrow_c_array__")());
    auto* schema = static_cast<ArrowSchema*>(PyCapsule_GetPointer(capsules[0].ptr(), "arrow_schema"));
    auto* array = static_cast<ArrowArray*>(PyCapsule_GetPointer(capsules[1].ptr(), "arrow_array"));
    if (schema == nullptr || array == nullptr) {
        throw nb::python_error();
    }
    ArrowError error;
    error.message[0] = '\0';
    ArrowArrayView view;
    ArrowArrayViewInitFromType(&view, NANOARROW_TYPE_UNINITIALIZED);
    struct ViewGuard {
        ArrowArrayView* v;
        ~ViewGuard() { ArrowArrayViewReset(v); }
    } guard{&view};
    if (ArrowArrayViewInitFromSchema(&view, schema, &error) != NANOARROW_OK ||
        ArrowArrayViewSetArray(&view, array, &error) != NANOARROW_OK) {
        throw ArrowGenericException(std::string("Unable to import ") + what + ": " + error.message);
    }
    if (view.storage_type != NANOARROW_TYPE_UINT64) {
        throw InvalidSchemaException(std::string(what) + " must be uint64");
    }
    std::vector<uint64_t> result(static_cast<size_t>(view.length));
    valid.assign(result.size(), 1);
    for (int64_t i = 0; i < view.length; ++i) {
        if (ArrowArrayViewIsNull(&view, i)) {
            valid[i] = 0;
        } else {
            result[i] = ArrowArrayViewGetUIntUnsafe(&view, i);
        }
    }
    return result;
}

std::shared_ptr<std::vector<uint8_t>> rawBytes(const void* p, size_t bytes) {
    auto out = std::make_shared<std::vector<uint8_t>>(bytes);
    if (bytes > 0) {
        std::memcpy(out->data(), p, bytes);
    }
    return out;
}

// The vertices (radians) of the ring [lo, hi) of x / y (degrees)
std::vector<LatLng> ring(const std::vector<double>& x, const std::vector<double>& y, int64_t lo, int64_t hi) {
    std::vector<LatLng> verts(static_cast<size_t>(hi - lo));
    for (int64_t i = lo; i < hi; ++i) {
        verts[static_cast<size_t>(i - lo)] = LatLng{y[static_cast<size_t>(i)] * kDegToRad,
                                                    x[static_cast<size_t>(i)] * kDegToRad};
    }
    return verts;
}

}  // namespace

void bind_h3(nb::module_& m)
{
    m.def("h3_version", []() {
        return std::to_string(H3_VERSION_MAJOR) + "." + std::to_string(H3_VERSION_MINOR) + "." +
               std::to_string(H3_VERSION_PATCH);
    }, "The version of the vendored H3 C library.");

    m.def("h3_hex_area_km2", [](int resolution) {
        checkResolution(resolution);
        double area = 0.0;
        if (gta_h3_getHexagonAreaAvgKm2(resolution, &area) != E_SUCCESS) {
            throw InvalidSchemaException("no H3 hexagon area for resolution " + std::to_string(resolution));
        }
        return area;
    }, "resolution"_a, "The average area of an H3 hexagon of the resolution, in km2 (pentagons excluded).");

    m.def("h3_latlng_to_cell", [](nb::object lats, nb::object lons, int resolution) {
        checkResolution(resolution);
        auto vlats = importDoubles(lats, "lat");
        auto vlons = importDoubles(lons, "lon");
        if (vlats.size() != vlons.size()) {
            throw InvalidSchemaException("lat and lon must have the same length");
        }
        const size_t n = vlats.size();
        auto cells = std::make_shared<std::vector<uint64_t>>(n, 0);
        Validity validity(n);
        {
            nb::gil_scoped_release release;
            for (size_t i = 0; i < n; ++i) {
                if (!std::isfinite(vlats[i]) || !std::isfinite(vlons[i]) || std::fabs(vlats[i]) > 90.0) {
                    validity.setNull(i);
                    continue;
                }
                const LatLng point{vlats[i] * kDegToRad, vlons[i] * kDegToRad};
                H3Index cell = 0;
                if (gta_h3_latLngToCell(&point, resolution, &cell) != E_SUCCESS) {
                    validity.setNull(i);
                } else {
                    (*cells)[i] = cell;
                }
            }
        }
        auto data = std::make_shared<ArrowData>(static_cast<int64_t>(n));
        data->addRaw("h3", NANOARROW_TYPE_UINT64, rawBytes(cells->data(), n * sizeof(uint64_t)), validity.take(),
                     validity.nullCount);
        return data;
    }, "lats"_a, "lons"_a, "resolution"_a,
    "The H3 cell (uint64, column h3) of every latitude / longitude in degrees; null for a null, NaN or invalid one.");

    m.def("h3_string_to_cell", [](nb::object strings) {
        if (!nb::hasattr(strings, "__arrow_c_array__")) {
            throw InvalidSchemaException("strings must be an Arrow string array (it has no __arrow_c_array__)");
        }
        nb::tuple capsules = nb::cast<nb::tuple>(strings.attr("__arrow_c_array__")());
        auto* schema = static_cast<ArrowSchema*>(PyCapsule_GetPointer(capsules[0].ptr(), "arrow_schema"));
        auto* array = static_cast<ArrowArray*>(PyCapsule_GetPointer(capsules[1].ptr(), "arrow_array"));
        if (schema == nullptr || array == nullptr) {
            throw nb::python_error();
        }
        ArrowError error;
        error.message[0] = '\0';
        ArrowArrayView view;
        ArrowArrayViewInitFromType(&view, NANOARROW_TYPE_UNINITIALIZED);
        struct ViewGuard {
            ArrowArrayView* v;
            ~ViewGuard() { ArrowArrayViewReset(v); }
        } guard{&view};
        if (ArrowArrayViewInitFromSchema(&view, schema, &error) != NANOARROW_OK ||
            ArrowArrayViewSetArray(&view, array, &error) != NANOARROW_OK) {
            throw ArrowGenericException(std::string("Unable to import strings: ") + error.message);
        }
        if (view.storage_type != NANOARROW_TYPE_STRING && view.storage_type != NANOARROW_TYPE_LARGE_STRING) {
            throw InvalidSchemaException("strings must be a string array");
        }
        const size_t n = static_cast<size_t>(view.length);
        auto cells = std::make_shared<std::vector<uint64_t>>(n, 0);
        Validity validity(n);
        for (size_t i = 0; i < n; ++i) {
            if (ArrowArrayViewIsNull(&view, static_cast<int64_t>(i))) {
                validity.setNull(i);
                continue;
            }
            const ArrowStringView text = ArrowArrayViewGetStringUnsafe(&view, static_cast<int64_t>(i));
            const std::string copy(text.data, static_cast<size_t>(text.size_bytes));
            H3Index cell = 0;
            if (copy.empty() || gta_h3_stringToH3(copy.c_str(), &cell) != E_SUCCESS || !gta_h3_isValidCell(cell)) {
                validity.setNull(i);
            } else {
                (*cells)[i] = cell;
            }
        }
        auto data = std::make_shared<ArrowData>(static_cast<int64_t>(n));
        data->addRaw("h3", NANOARROW_TYPE_UINT64, rawBytes(cells->data(), n * sizeof(uint64_t)), validity.take(),
                     validity.nullCount);
        return data;
    }, "strings"_a, "The H3 cells (uint64, column h3) of hexadecimal strings; null for a null string or one that is not a valid cell.");

    m.def("h3_cell_to_latlng", [](nb::object cells) {
        std::vector<uint8_t> valid;
        auto vcells = importUInt64s(cells, "cells", valid);
        const size_t n = vcells.size();
        auto lat = std::make_shared<std::vector<double>>(n, 0.0);
        auto lon = std::make_shared<std::vector<double>>(n, 0.0);
        Validity validity(n);
        {
            nb::gil_scoped_release release;
            for (size_t i = 0; i < n; ++i) {
                LatLng centre;
                if (!valid[i] || !gta_h3_isValidCell(vcells[i]) || gta_h3_cellToLatLng(vcells[i], &centre) != E_SUCCESS) {
                    validity.setNull(i);
                    continue;
                }
                (*lat)[i] = centre.lat * kRadToDeg;
                (*lon)[i] = centre.lng * kRadToDeg;
            }
        }
        auto data = std::make_shared<ArrowData>(static_cast<int64_t>(n));
        auto bits = validity.take();
        data->addRaw("latitude", NANOARROW_TYPE_DOUBLE, rawBytes(lat->data(), n * sizeof(double)), bits,
                     validity.nullCount);
        data->addRaw("longitude", NANOARROW_TYPE_DOUBLE, rawBytes(lon->data(), n * sizeof(double)), bits,
                     validity.nullCount);
        return data;
    }, "cells"_a, "The centre (columns latitude, longitude, degrees) of every H3 cell; null for a null or invalid cell.");

    m.def("h3_polygon_to_cells", [](nb::object x, nb::object y, nb::object ringOffsets, nb::object partOffsets,
                                     nb::object shapeOffsets, int resolution, int containment) {
        checkResolution(resolution);
        if (containment < 0 || containment > 2) {
            throw InvalidSchemaException("containment must be 0 (centre), 1 (full) or 2 (overlapping)");
        }
        auto vx = importDoubles(x, "x");
        auto vy = importDoubles(y, "y");
        auto rings = importInt64s(ringOffsets, "ring_offsets");
        auto parts = importInt64s(partOffsets, "part_offsets");
        auto shapes = importInt64s(shapeOffsets, "shape_offsets");
        if (vx.size() != vy.size() || rings.empty() || parts.empty() || shapes.empty() ||
            rings.back() != static_cast<int64_t>(vx.size()) || parts.back() != static_cast<int64_t>(rings.size()) - 1 ||
            shapes.back() != static_cast<int64_t>(parts.size()) - 1) {
            throw InvalidSchemaException("x, y and the three offsets arrays do not describe a consistent MultiPolygon layout");
        }
        std::vector<uint32_t> ids;
        std::vector<uint64_t> found;
        std::string failure;
        {
            nb::gil_scoped_release release;
            const uint32_t flags = static_cast<uint32_t>(containment);
            std::vector<H3Index> cells;
            for (size_t s = 0; s + 1 < shapes.size() && failure.empty(); ++s) {
                cells.clear();
                for (int64_t p = shapes[s]; p < shapes[s + 1] && failure.empty(); ++p) {
                    const int64_t firstRing = parts[static_cast<size_t>(p)];
                    const int64_t endRing = parts[static_cast<size_t>(p) + 1];
                    if (endRing <= firstRing) {
                        continue;
                    }
                    std::vector<LatLng> outer = ring(vx, vy, rings[static_cast<size_t>(firstRing)],
                                                     rings[static_cast<size_t>(firstRing) + 1]);
                    std::vector<std::vector<LatLng>> holeVerts;
                    for (int64_t r = firstRing + 1; r < endRing; ++r) {
                        holeVerts.push_back(ring(vx, vy, rings[static_cast<size_t>(r)], rings[static_cast<size_t>(r) + 1]));
                    }
                    std::vector<GeoLoop> holes(holeVerts.size());
                    for (size_t h = 0; h < holeVerts.size(); ++h) {
                        holes[h] = GeoLoop{static_cast<int>(holeVerts[h].size()), holeVerts[h].data()};
                    }
                    GeoPolygon polygon;
                    polygon.geoloop = GeoLoop{static_cast<int>(outer.size()), outer.data()};
                    polygon.numHoles = static_cast<int>(holes.size());
                    polygon.holes = holes.empty() ? nullptr : holes.data();
                    int64_t size = 0;
                    H3Error err = gta_h3_maxPolygonToCellsSizeExperimental(&polygon, resolution, flags, &size);
                    if (err != E_SUCCESS) {
                        failure = gta_h3_describeH3Error(err);
                        break;
                    }
                    std::vector<H3Index> out(static_cast<size_t>(size), 0);
                    err = gta_h3_polygonToCellsExperimental(&polygon, resolution, flags, size, out.data());
                    if (err != E_SUCCESS) {
                        failure = gta_h3_describeH3Error(err);
                        break;
                    }
                    for (H3Index c : out) {
                        if (c != 0) {
                            cells.push_back(c);
                        }
                    }
                }
                // the parts of a shape may share cells: every cell once per shape, sorted
                std::sort(cells.begin(), cells.end());
                cells.erase(std::unique(cells.begin(), cells.end()), cells.end());
                for (H3Index c : cells) {
                    ids.push_back(static_cast<uint32_t>(s));
                    found.push_back(c);
                }
            }
        }
        if (!failure.empty()) {
            throw InvalidSchemaException("H3 polygon_to_cells failed: " + failure);
        }
        const size_t n = ids.size();
        auto data = std::make_shared<ArrowData>(static_cast<int64_t>(n));
        data->addRaw("shape_id", NANOARROW_TYPE_UINT32, rawBytes(ids.data(), n * sizeof(uint32_t)));
        data->addRaw("h3", NANOARROW_TYPE_UINT64, rawBytes(found.data(), n * sizeof(uint64_t)));
        return data;
    }, "x"_a, "y"_a, "ring_offsets"_a, "part_offsets"_a, "shape_offsets"_a, "resolution"_a, "containment"_a = 0,
    "The H3 cells of the shapes in GeoArrow's MultiPolygon layout (as PolygonSet): columns shape_id (uint32) and h3 "
    "(uint64), sorted by shape then cell, every cell once per shape. containment 0: the cell centre is inside, "
    "1: the cell is fully inside, 2: the cell overlaps the shape.");
}
