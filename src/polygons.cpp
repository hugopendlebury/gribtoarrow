// Python bindings of PolygonSet (src/polygons.hpp) and the cell bounds (src/cellbounds.hpp). This is its own
// translation unit because polygons.hpp must be compiled with -ffp-contract=off (see CMakeLists.txt) so that its
// results are bit identical to the pure Python reference, without changing the code generation of module.cpp.
#include <cstdint>
#include <cstring>
#include <memory>
#include <stdexcept>
#include <vector>

#include <nanobind/nanobind.h>
#include <nanobind/stl/shared_ptr.h>

#include "arrowdata.hpp"
#include "arrowimport.hpp"
#include "cellbounds.hpp"
#include "exceptions/invalidschemaexception.hpp"
#include "polygons.hpp"
#include "shapeselect.hpp"

namespace nb = nanobind;
using namespace nb::literals;

std::shared_ptr<const PolygonSet> polygonSetFromPython(nb::handle shapes) {
    return nb::cast<std::shared_ptr<const PolygonSet>>(shapes);
}

namespace {

// shape_id (uint32), point_index (int64) and fraction (float32, or float64 when `exact`) columns
std::shared_ptr<ArrowData> cellData(std::vector<uint32_t>&& shapeIds, std::vector<int64_t>&& pointIndex,
                                    std::vector<double>&& fractions, bool exact) {
    const size_t count = shapeIds.size();
    auto data = std::make_shared<ArrowData>(static_cast<int64_t>(count));
    auto ids = std::make_shared<std::vector<uint8_t>>(count * sizeof(uint32_t));
    auto fr = std::make_shared<std::vector<uint8_t>>(count * (exact ? sizeof(double) : sizeof(float)));
    if (count > 0) {
        std::memcpy(ids->data(), shapeIds.data(), ids->size());
        if (exact) {
            std::memcpy(fr->data(), fractions.data(), fr->size());
        } else {
            std::vector<float> narrow(fractions.begin(), fractions.end());
            std::memcpy(fr->data(), narrow.data(), fr->size());
        }
    }
    data->addRaw("shape_id", NANOARROW_TYPE_UINT32, std::move(ids));
    data->addInt64s("point_index", std::make_shared<std::vector<int64_t>>(std::move(pointIndex)));
    data->addRaw("fraction", exact ? NANOARROW_TYPE_DOUBLE : NANOARROW_TYPE_FLOAT, std::move(fr));
    return data;
}

}  // namespace

void bind_polygons(nb::module_& m)
{
    nb::class_<PolygonSet>(m, "PolygonSet", R"EOL(
            Point in polygon test for shapes in GeoArrow's native MultiPolygon layout (docs/plans/shapes.md
            sections 3 and 4). `x` / `y` are float64 Arrow arrays, the three offsets arrays int64 Arrow arrays.
            `contains` and `contains_regular` return the columns shape_id (uint32) and point_index (int64),
            sorted by shape then point. Both are bit identical to gribtoarrow.shapes._reference_contains.
        )EOL")
        .def("__init__", [](PolygonSet* self, nb::object x, nb::object y, nb::object ringOffsets,
                            nb::object partOffsets, nb::object shapeOffsets) {
                auto vx = importDoubles(x, "x");
                auto vy = importDoubles(y, "y");
                auto rings = importInt64s(ringOffsets, "ring_offsets");
                auto parts = importInt64s(partOffsets, "part_offsets");
                auto shapes = importInt64s(shapeOffsets, "shape_offsets");
                try {
                    nb::gil_scoped_release release;
                    new (self) PolygonSet(std::move(vx), std::move(vy), std::move(rings), std::move(parts),
                                          std::move(shapes));
                } catch (const std::invalid_argument& e) {
                    throw InvalidSchemaException(e.what());
                }
            }, "x"_a, "y"_a, "ring_offsets"_a, "part_offsets"_a, "shape_offsets"_a)
        .def("__len__", &PolygonSet::numShapes)
        .def("contains", [](const PolygonSet& set, nb::object lats, nb::object lons) {
                auto vlats = importDoubles(lats, "lats");
                auto vlons = importDoubles(lons, "lons");
                if (vlats.size() != vlons.size()) {
                    throw InvalidSchemaException("lats and lons must have the same length");
                }
                std::vector<uint32_t> ids;
                std::vector<int64_t> index;
                {
                    nb::gil_scoped_release release;
                    set.contains(vlats.data(), vlons.data(), vlats.size(), ids, index);
                }
                return membershipData(std::move(ids), std::move(index));
            }, "lats"_a, "lons"_a)
        .def("contains_regular", [](const PolygonSet& set, nb::object latAxis, nb::object lonAxis, bool latMajor) {
                auto vlats = importDoubles(latAxis, "lat_axis");
                auto vlons = importDoubles(lonAxis, "lon_axis");
                std::vector<uint32_t> ids;
                std::vector<int64_t> index;
                {
                    nb::gil_scoped_release release;
                    set.containsRegular(vlats.data(), vlats.size(), vlons.data(), vlons.size(), latMajor, ids, index);
                }
                return membershipData(std::move(ids), std::move(index));
            }, "lat_axis"_a, "lon_axis"_a, "lat_major"_a = true)
        .def("cells_regular", [](const PolygonSet& set, nb::object latAxis, nb::object lonAxis, bool latMajor, bool exact) {
                auto vlats = importDoubles(latAxis, "lat_axis");
                auto vlons = importDoubles(lonAxis, "lon_axis");
                std::vector<uint32_t> ids;
                std::vector<int64_t> index;
                std::vector<double> fractions;
                try {
                    nb::gil_scoped_release release;
                    set.cellsRegular(vlats.data(), vlats.size(), vlons.data(), vlons.size(), latMajor, ids, index,
                                     fractions);
                } catch (const std::invalid_argument& e) {
                    throw InvalidSchemaException(e.what());
                }
                return cellData(std::move(ids), std::move(index), std::move(fractions), exact);
            }, "lat_axis"_a, "lon_axis"_a, "lat_major"_a = true, "exact"_a = false)
        .def("cells_grid", [](const PolygonSet& set, nb::object lats, nb::object lons, size_t nj, size_t ni, bool exact) {
                auto vlats = importDoubles(lats, "lats");
                auto vlons = importDoubles(lons, "lons");
                if (vlats.size() != vlons.size() || vlats.size() != nj * ni) {
                    throw InvalidSchemaException("lats and lons must have nj * ni values");
                }
                std::vector<uint32_t> ids;
                std::vector<int64_t> index;
                std::vector<double> fractions;
                try {
                    nb::gil_scoped_release release;
                    std::vector<double> cornerLat, cornerLon;
                    cellbounds::curvilinearCorners(vlats.data(), vlons.data(), nj, ni, cornerLat, cornerLon);
                    set.cellsGrid(cornerLat.data(), cornerLon.data(), nj, ni, ids, index, fractions);
                } catch (const std::invalid_argument& e) {
                    throw InvalidSchemaException(e.what());
                }
                return cellData(std::move(ids), std::move(index), std::move(fractions), exact);
            }, "lats"_a, "lons"_a, "nj"_a, "ni"_a, "exact"_a = false);

    // The cell bounds, for tests and users who want them: the n + 1 edges of an axis, and the
    // (nj + 1) x (ni + 1) corners of a 2-D layout of centres (columns lat and lon, C order).
    m.def("cell_edges", [](nb::object axis, bool isLatitude) {
            auto v = importDoubles(axis, "axis");
            try {
                auto edges = std::make_shared<std::vector<double>>(cellbounds::axisEdges(v.data(), v.size(), isLatitude));
                auto data = std::make_shared<ArrowData>(static_cast<int64_t>(edges->size()));
                data->addDoubles("edge", edges);
                return data;
            } catch (const std::invalid_argument& e) {
                throw InvalidSchemaException(e.what());
            }
        }, "axis"_a, "is_latitude"_a);
    m.def("cell_corners", [](nb::object lats, nb::object lons, size_t nj, size_t ni) {
            auto vlats = importDoubles(lats, "lats");
            auto vlons = importDoubles(lons, "lons");
            if (vlats.size() != vlons.size() || vlats.size() != nj * ni) {
                throw InvalidSchemaException("lats and lons must have nj * ni values");
            }
            try {
                auto cornerLat = std::make_shared<std::vector<double>>();
                auto cornerLon = std::make_shared<std::vector<double>>();
                cellbounds::curvilinearCorners(vlats.data(), vlons.data(), nj, ni, *cornerLat, *cornerLon);
                auto data = std::make_shared<ArrowData>(static_cast<int64_t>(cornerLat->size()));
                data->addDoubles("latitude", cornerLat);
                data->addDoubles("longitude", cornerLon);
                return data;
            } catch (const std::invalid_argument& e) {
                throw InvalidSchemaException(e.what());
            }
        }, "lats"_a, "lons"_a, "nj"_a, "ni"_a);
}

namespace shapeselect {

size_t shapeCount(const PolygonSet& shapes) {
    return shapes.numShapes();
}

void selectRegular(const PolygonSet& shapes, const double* lats, size_t nlat, const double* lons, size_t nlon,
                   Cells cells, Membership& out) {
    if (cells == Cells::Centre) {
        shapes.containsRegular(lats, nlat, lons, nlon, true, out.shapeIds, out.pointIndex);
    } else {
        shapes.cellsRegular(lats, nlat, lons, nlon, true, out.shapeIds, out.pointIndex, out.fractions);
    }
}

void selectPoints(const PolygonSet& shapes, const double* lats, const double* lons, size_t n, Cells cells, size_t nj,
                  size_t ni, Membership& out) {
    if (cells == Cells::Centre) {
        shapes.contains(lats, lons, n, out.shapeIds, out.pointIndex);
        return;
    }
    if (nj == 0 || ni == 0 || nj * ni != n) {
        throw std::invalid_argument(cellbounds::kStructuredGridError);
    }
    std::vector<double> cornerLat, cornerLon;
    cellbounds::curvilinearCorners(lats, lons, nj, ni, cornerLat, cornerLon);
    shapes.cellsGrid(cornerLat.data(), cornerLon.data(), nj, ni, out.shapeIds, out.pointIndex, out.fractions);
}

}  // namespace shapeselect
