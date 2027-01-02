// The gribtoarrow._core extension module: everything that needs eccodes. Arrow data crosses the
// boundary through the Arrow C Data / C Stream interfaces (PyCapsule protocol), built with nanoarrow,
// so no Arrow C++ (or pyarrow) library is linked.
#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <numeric>
#include <optional>
#include <string>
#include <tuple>
#include <vector>

#include <nanobind/nanobind.h>
#include <nanobind/stl/optional.h>
#include <nanobind/stl/string.h>
#include <nanobind/stl/unique_ptr.h>
#include <nanobind/stl/shared_ptr.h>
#include <nanobind/stl/tuple.h>
#include <nanobind/stl/vector.h>

#include <cstring>
#include <stdexcept>
#include "nanoarrow/nanoarrow.h"

#ifdef GRIBTOARROW_WITH_ZARR
#include <stdexcept>
#include "zarr/codecs.hpp"
void bind_zarr(nanobind::module_& m);
#endif

void bind_polygons(nanobind::module_& m);
void bind_h3(nanobind::module_& m);
void bind_h3remap(nanobind::module_& m);
class PolygonSet;
// the PolygonSet behind a python _core.PolygonSet, which the returned pointer keeps alive (polygons.cpp)
std::shared_ptr<const PolygonSet> polygonSetFromPython(nanobind::handle shapes);

#include "arrowdata.hpp"
#include "arrowimport.hpp"
#include "ensemble.hpp"
#include "fastdecode.hpp"
#include "gribmessage.hpp"
#include "gribreader.hpp"
#include "nearestindex.hpp"
#include "bilinear.hpp"
#include "candidates.hpp"
#include "exceptions/nosuchgribfileexception.hpp"
#include "exceptions/nosuchlocationsfileexception.hpp"
#include "exceptions/arrowtablereadercreationexception.hpp"
#include "exceptions/arrowgenericexception.hpp"
#include "exceptions/invalidcsvexception.hpp"
#include "exceptions/invalidschemaexception.hpp"
#include "exceptions/gribexception.hpp"
#include "exceptions/memoryallocationexception.hpp"
#include "exceptions/codesgetdoublevaluesasarrayexception.hpp"

namespace nb = nanobind;
using namespace nb::literals;

namespace {

// PyCapsule destructors. Consumers move the struct out (setting release to NULL), in which case
// there is nothing left to release.
void releaseSchemaCapsule(void* ptr) noexcept {
    auto* schema = static_cast<ArrowSchema*>(ptr);
    if (schema->release != nullptr) {
        schema->release(schema);
    }
    delete schema;
}

void releaseArrayCapsule(void* ptr) noexcept {
    auto* array = static_cast<ArrowArray*>(ptr);
    if (array->release != nullptr) {
        array->release(array);
    }
    delete array;
}

void releaseStreamCapsule(void* ptr) noexcept {
    auto* stream = static_cast<ArrowArrayStream*>(ptr);
    if (stream->release != nullptr) {
        stream->release(stream);
    }
    delete stream;
}

nb::object schemaCapsule(const ArrowData& data) {
    auto schema = std::make_unique<ArrowSchema>();
    data.exportSchema(schema.get());
    return nb::capsule(schema.release(), "arrow_schema", &releaseSchemaCapsule);
}

nb::object arrayCapsule(const ArrowData& data) {
    auto array = std::make_unique<ArrowArray>();
    data.exportArray(array.get());
    return nb::capsule(array.release(), "arrow_array", &releaseArrayCapsule);
}

nb::object streamCapsule(const ArrowData& data) {
    auto stream = std::make_unique<ArrowArrayStream>();
    data.exportStream(stream.get());
    return nb::capsule(stream.release(), "arrow_array_stream", &releaseStreamCapsule);
}

}

NB_MODULE(_core, m)
{
    nb::exception<InvalidCSVException>(m, "InvalidCSVException");
    nb::exception<NoSuchGribFileException>(m, "NoSuchGribFileException");
    nb::exception<NoSuchLocationsFileException>(m, "NoSuchLocationsFileException");
    nb::exception<UnableToCreateArrowTableReaderException>(m, "UnableToCreateArrowTableReaderException");
    nb::exception<ArrowGenericException>(m, "ArrowGenericException");
    nb::exception<InvalidSchemaException>(m, "InvalidSchemaException");
    nb::exception<GribException>(m, "GribException");
    nb::exception<MemoryAllocationException>(m, "MemoryAllocationException");
    nb::exception<CodesGetDoubleValuesAsArrayException>(m, "CodesGetDoubleValuesAsArrayException");

    nb::class_<ArrowData>(m, "ArrowData", R"EOL(
            An immutable Arrow struct array (one record batch) which implements the Arrow PyCapsule
            protocol: __arrow_c_stream__, __arrow_c_array__ and __arrow_c_schema__.
            Pass it to pyarrow.table(), polars.from_arrow(), duckdb etc.
        )EOL")
        .def_prop_ro("num_rows", &ArrowData::numRows)
        .def("__len__", &ArrowData::numRows)
        .def("__arrow_c_schema__", [](const ArrowData& d) { return schemaCapsule(d); })
        .def("__arrow_c_array__", [](const ArrowData& d, nb::object /*requested_schema*/) {
                return nb::make_tuple(schemaCapsule(d), arrayCapsule(d));
            }, "requested_schema"_a = nb::none())
        .def("__arrow_c_stream__", [](const ArrowData& d, nb::object /*requested_schema*/) {
                return streamCapsule(d);
            }, "requested_schema"_a = nb::none());

    // Test hooks: 0 = auto (only the values at the points, if our decoder takes the message, else 2),
    // 1 = codes_get_double_elements, 2 = full decode and gather
    m.def("_setValueExtractionMode", [](int mode) {
            setValueExtractionMode(mode == 1 ? ValueExtractionMode::Elements
                                   : mode == 2 ? ValueExtractionMode::FullDecode : ValueExtractionMode::Auto);
        }, "mode"_a);
    // Test hooks of our own decoder: on / off (all decoding by eccodes), and how many messages it decoded
    m.def("_setFastDecode", &setFastDecodeEnabled, "enabled"_a);
    m.def("_fastDecodeCount", &fastDecodeCount);
    // Test hook: whether the decoder takes a message of `points` values, without ecCodes (which can crash on a damaged one)
    m.def("_fastDecodes", [](nb::bytes message, size_t points) -> bool {
        std::vector<double> values(points);
        return fastdecode::decodeSimple(reinterpret_cast<const uint8_t*>(message.c_str()), message.size(), 9999.0,
                                        values.data(), values.size());
    }, "message"_a, "points"_a);
    // The same for the values at some points: None if it does not take the message
    m.def("_decodeAt", [](nb::bytes message, size_t points, std::vector<int> indexes) -> std::optional<std::vector<double>> {
        std::vector<uint32_t> order(indexes.size());
        std::iota(order.begin(), order.end(), uint32_t(0));
        std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) { return indexes[a] < indexes[b]; });
        std::vector<double> values(indexes.size());
        if (!fastdecode::decodeAt(reinterpret_cast<const uint8_t*>(message.c_str()), message.size(), 9999.0, indexes.data(),
                                  order.data(), indexes.size(), values.data(), points)) {
            return std::nullopt;
        }
        return values;
    }, "message"_a, "points"_a, "indexes"_a);
    m.def("_setNearestRepack", &setNearestRepackEnabled, "enabled"_a);
    // Test hook: 0 = k-d tree (auto), 1 = eccodes nearest search for grids without a bounding box
    m.def("_setNonRegularNearestMode", &setNonRegularNearestMode, "mode"_a);

    nb::class_<EnsembleAccumulator>(m, "EnsembleAccumulator", "Statistics at each point over fields added one at a time.")
        .def(nb::init<size_t, std::vector<double>, std::vector<double>, bool>(), "points"_a, "above"_a, "below"_a, "keep"_a)
        .def("__len__", &EnsembleAccumulator::size)
        .def("add", [](EnsembleAccumulator& a, nb::object values) {
                auto imported = importDoubles(values, "values");
                nb::gil_scoped_release release;
                a.add(std::move(imported));
            }, "values"_a)
        .def("result", &EnsembleAccumulator::result, "percentiles"_a, "ddof"_a, nb::call_guard<nb::gil_scoped_release>());

    nb::class_<NearestIndex>(m, "NearestIndex", R"EOL(
            Exact nearest point search over a set of grid points given by their latitudes and longitudes
            (degrees; any grid, including curvilinear 2-D ones flattened to 1-D). Points with a NaN / null
            coordinate or |lat| > 90 are never returned. Distances are great circle distances in km (the
            spherical law of cosines, as eccodes reports them) on a sphere of the given radius. Ties are
            broken by the lowest point index. `max_distance` (km) is the in-domain test: if the nearest
            point is farther away the index is -1 (the distance is still reported).
        )EOL")
        .def("__init__", [](NearestIndex* self, nb::object lats, nb::object lons, double radius,
                            std::optional<double> maxDistance) {
                auto vlats = importDoubles(lats, "lats");
                auto vlons = importDoubles(lons, "lons");
                if (vlats.size() != vlons.size()) {
                    throw InvalidSchemaException("lats and lons must have the same length");
                }
                nb::gil_scoped_release release;
                new (self) NearestIndex(vlats.data(), vlons.data(), vlats.size(), radius,
                                        maxDistance.value_or(std::numeric_limits<double>::infinity()));
            }, "lats"_a, "lons"_a, "radius"_a = 6371.229, "max_distance"_a = nb::none())
        .def("__len__", &NearestIndex::size)
        .def_prop_ro("radius", &NearestIndex::radiusKm)
        .def_prop_ro("max_distance", [](const NearestIndex& n) -> std::optional<double> {
                return std::isinf(n.maxDistanceKm()) ? std::nullopt : std::optional<double>(n.maxDistanceKm());
            })
        .def("query", [](const NearestIndex& n, double lat, double lon) {
                NearestIndex::Result r;
                {
                    nb::gil_scoped_release release;
                    r = n.query(lat, lon);
                }
                return nb::make_tuple(r.index, r.distance);
            }, "lat"_a, "lon"_a)
        .def("query_many", [](const NearestIndex& n, nb::object lats, nb::object lons) {
                auto qlats = importDoubles(lats, "lats");
                auto qlons = importDoubles(lons, "lons");
                if (qlats.size() != qlons.size()) {
                    throw InvalidSchemaException("lats and lons must have the same length");
                }
                const size_t count = qlats.size();
                auto index = std::make_shared<std::vector<int64_t>>(count);
                auto distance = std::make_shared<std::vector<double>>(count);
                {
                    nb::gil_scoped_release release;
                    for (size_t i = 0; i < count; ++i) {
                        const auto r = n.query(qlats[i], qlons[i]);
                        (*index)[i] = r.index;
                        (*distance)[i] = r.distance;
                    }
                }
                auto data = std::make_shared<ArrowData>(static_cast<int64_t>(count));
                data->addInt64s("index", index);
                data->addDoubles("distance", distance);
                return data;
            }, "lats"_a, "lons"_a)
        .def("query_k", [](const NearestIndex& n, nb::object lats, nb::object lons, size_t k,
                           std::optional<double> maxDistance) {
                auto qlats = importDoubles(lats, "lats");
                auto qlons = importDoubles(lons, "lons");
                if (qlats.size() != qlons.size()) {
                    throw InvalidSchemaException("lats and lons must have the same length");
                }
                const double limit = maxDistance.value_or(n.maxDistanceKm());
                auto query = std::make_shared<std::vector<int64_t>>();
                auto rank = std::make_shared<std::vector<int64_t>>();
                auto index = std::make_shared<std::vector<int64_t>>();
                auto distance = std::make_shared<std::vector<double>>();
                {
                    nb::gil_scoped_release release;
                    std::vector<std::pair<int64_t, double>> found;
                    for (size_t i = 0; i < qlats.size(); ++i) {
                        found.clear();
                        n.queryK(qlats[i], qlons[i], k, limit, found);
                        for (size_t r = 0; r < found.size(); ++r) {
                            query->push_back(static_cast<int64_t>(i));
                            rank->push_back(static_cast<int64_t>(r));
                            index->push_back(found[r].first);
                            distance->push_back(found[r].second);
                        }
                    }
                }
                auto data = std::make_shared<ArrowData>(static_cast<int64_t>(query->size()));
                data->addInt64s("query", query);
                data->addInt64s("rank", rank);
                data->addInt64s("index", index);
                data->addDoubles("distance", distance);
                return data;
            }, "lats"_a, "lons"_a, "k"_a, "max_distance"_a = nb::none(), R"EOL(
            The k nearest points to each query within `max_distance` km (default: the index's own), nearest first
            (same distance and tie break as `query`). A table of one row per neighbour found: `query` (position of
            the query), `rank` (0 is the nearest), `index` and `distance` (km).
        )EOL");

    // Internal: the per field choice among candidate points, shared with the GRIB reader (see candidates.hpp).
    // The candidates are rows sorted by `query` (the location, as float64), each with its distance, coordinates and
    // value (NaN for a missing value). Returns the row_index (location), distance, nearestlatitude, nearestlongitude,
    // value and (if neighbours > 1 and not idw) rank columns.
    m.def("_selectCandidates", [](size_t locations, nb::object query, nb::object distance, nb::object lat,
                                  nb::object lon, nb::object values, size_t neighbours, bool valid, bool idw,
                                  nb::object weights) {
            auto q = importDoubles(query, "query");
            auto d = importDoubles(distance, "distance");
            auto la = importDoubles(lat, "lat");
            auto lo = importDoubles(lon, "lon");
            auto v = importDoubles(values, "values");
            if (d.size() != q.size() || la.size() != q.size() || lo.size() != q.size() || v.size() != q.size()) {
                throw InvalidSchemaException("the candidate columns must have the same length");
            }
            const bool weighted = !weights.is_none();
            const auto w = weighted ? importDoubles(weights, "weights") : std::vector<double>();
            if (weighted && w.size() != q.size()) {
                throw InvalidSchemaException("the candidate columns must have the same length");
            }
            // (data() of an empty vector may be null, which would mean no weights)
            const double none = 0.0;
            const double* weight = !weighted ? nullptr : w.empty() ? &none : w.data();
            std::shared_ptr<ArrowData> data;
            {
                nb::gil_scoped_release release;
                std::vector<int64_t> offsets(locations + 1, 0);
                for (double x : q) {
                    ++offsets[static_cast<size_t>(x) + 1];
                }
                for (size_t i = 0; i < locations; ++i) {
                    offsets[i + 1] += offsets[i];
                }
                std::vector<int32_t> idx(q.size());
                for (size_t i = 0; i < idx.size(); ++i) {
                    idx[i] = static_cast<int32_t>(i);
                }
                auto selection = selectCandidates(locations, offsets.data(), idx.data(), d.data(), la.data(),
                                                  lo.data(), v.data(), std::nan(""), neighbours, valid, idw, weight);
                data = selectionToArrow(std::move(selection), nullptr, neighbours > 1 && !idw && !weighted);
            }
            return data;
        }, "locations"_a, "query"_a, "distance"_a, "lat"_a, "lon"_a, "values"_a, "neighbours"_a, "valid"_a, "idw"_a,
        "weights"_a = nb::none());

    // Internal: the grid points and weights of a bilinear interpolation (see bilinear.hpp). The grid points are in rows of
    // constant latitude, else ValueError. A table of one row per point: `query`, `index`, `distance` (km) and `weight`.
    m.def("_bilinearPoints", [](nb::object gridLats, nb::object gridLons, double radiusKm, nb::object lats,
                                nb::object lons) {
            auto glats = importDoubles(gridLats, "grid lats");
            auto glons = importDoubles(gridLons, "grid lons");
            auto qlats = importDoubles(lats, "lats");
            auto qlons = importDoubles(lons, "lons");
            if (glats.size() != glons.size() || qlats.size() != qlons.size()) {
                throw InvalidSchemaException("lats and lons must have the same length");
            }
            auto query = std::make_shared<std::vector<int64_t>>();
            auto index = std::make_shared<std::vector<int64_t>>();
            auto distance = std::make_shared<std::vector<double>>();
            auto weight = std::make_shared<std::vector<double>>();
            {
                nb::gil_scoped_release release;
                BilinearGrid grid(glats.data(), glons.data(), glats.size(), radiusKm);
                std::vector<BilinearGrid::Point> corners;
                for (size_t i = 0; i < qlats.size(); ++i) {
                    corners.clear();
                    grid.query(qlats[i], qlons[i], corners);
                    for (const auto& corner : corners) {
                        query->push_back(static_cast<int64_t>(i));
                        index->push_back(corner.index);
                        distance->push_back(corner.distance);
                        weight->push_back(corner.weight);
                    }
                }
            }
            auto data = std::make_shared<ArrowData>(static_cast<int64_t>(query->size()));
            data->addInt64s("query", query);
            data->addInt64s("index", index);
            data->addDoubles("distance", distance);
            data->addDoubles("weight", weight);
            return data;
        }, "grid_lats"_a, "grid_lons"_a, "radius"_a, "lats"_a, "lons"_a);

    bind_polygons(m);
    bind_h3(m);
    bind_h3remap(m);

    nb::class_<GribReader>(m, "GribReader")
        .def("__init__", [](GribReader* self, const std::string& path) {
                new (self) GribReader(path);
            }, "filepath"_a, nb::call_guard<nb::gil_scoped_release>())
        // Reads from an in-memory copy of any object supporting the buffer protocol (bytes, bytearray, memoryview ...)
        .def("__init__", [](GribReader* self, nb::object data) {
                Py_buffer view;
                if (PyObject_GetBuffer(data.ptr(), &view, PyBUF_SIMPLE) != 0) {
                    throw nb::python_error();
                }
                try {
                    // the constructor copies the bytes so the buffer is released straight away
                    new (self) GribReader(static_cast<const unsigned char*>(view.buf), static_cast<size_t>(view.len));
                } catch (...) {
                    PyBuffer_Release(&view);
                    throw;
                }
                PyBuffer_Release(&view);
            }, "data"_a)
        .def("setLocations", [](GribReader& r, nb::object lats, nb::object lons) {
                auto inlats = importDoubles(lats, "lat");
                auto inlons = importDoubles(lons, "lon");
                if (inlats.size() != inlons.size()) {
                    throw InvalidSchemaException("lat and lon must have the same length");
                }
                r.setLocations(std::move(inlats), std::move(inlons));
            }, "lat"_a, "lon"_a)
        .def("withEnabledStationFiltering", &GribReader::withEnabledStationFiltering, "enableFiltering"_a)
        .def("setLocationOptions", [](GribReader& r, bool valid, std::optional<double> maxDistance, size_t neighbours,
                                      bool idw, bool bilinear) {
                GribReader::LocationOptions options;
                options.valid = valid;
                options.maxDistanceKm = maxDistance.value_or(std::numeric_limits<double>::infinity());
                options.neighbours = neighbours;
                options.idw = idw;
                options.bilinear = bilinear;
                r.setLocationOptions(options);
            }, "valid"_a, "max_distance"_a, "neighbours"_a, "idw"_a, "bilinear"_a = false)
        .def("hasLocations", &GribReader::hasLocations)
        .def("setShapes", [](GribReader& r, nb::object shapes, bool nearestIfEmpty, int cells,
                             nb::object representativeLats, nb::object representativeLons) {
                auto options = std::make_shared<shapeselect::ShapeOptions>();
                options->shapes = polygonSetFromPython(shapes);
                options->cells = static_cast<shapeselect::Cells>(cells);
                options->nearestIfEmpty = nearestIfEmpty;
                options->representativeLatitudes = importDoubles(representativeLats, "lat");
                options->representativeLongitudes = importDoubles(representativeLons, "lon");
                if (options->representativeLatitudes.size() != options->representativeLongitudes.size()) {
                    throw InvalidSchemaException("lat and lon must have the same length");
                }
                r.setShapes(std::move(options));
            }, "shapes"_a, "nearest_if_empty"_a, "cells"_a, "representative_lats"_a, "representative_lons"_a)
        .def("hasShapes", &GribReader::hasShapes)
        .def("configureLike", &GribReader::configureLike, "other"_a)
        .def("startIteration", [](GribReader& r) {
                nb::gil_scoped_release release;
                r.startIteration();
            })
        .def("next", [](GribReader& r) {
                std::unique_ptr<GribMessage> message;
                {
                    nb::gil_scoped_release release;
                    message = r.next();
                }
                // Python owns the message, keep_alive keeps the reader (which the message points back to) alive
                return message;
            }, nb::keep_alive<0, 1>())
        .def("messageAt", [](GribReader& r, long offset, long messageId) {
                std::unique_ptr<GribMessage> message;
                {
                    nb::gil_scoped_release release;
                    message = r.messageAt(offset, messageId);
                }
                return message;
            }, "offset"_a, "message_id"_a, nb::keep_alive<0, 1>())
        .def("closeFile", &GribReader::closeFile)
        .def("getFilePath", &GribReader::getFilePath)
        // Number of grids in the nearest point cache
        .def("locationCacheSize", &GribReader::locationCacheSize);

    nb::class_<GribMessage>(m, "GribMessage")
        .def("getCodesHandleAddress", &GribMessage::getCodesHandleAddress)
        .def("getObjectAddress", &GribMessage::getObjectAddress)
        .def("getParameterId", &GribMessage::getParameterId, nb::call_guard<nb::gil_scoped_release>())
        .def("getGribMessageId", &GribMessage::getGribMessageId, nb::call_guard<nb::gil_scoped_release>())
        .def("getModelNumber", &GribMessage::getModelNumber, nb::call_guard<nb::gil_scoped_release>())
        .def("getStep", &GribMessage::getStep, nb::call_guard<nb::gil_scoped_release>())
        .def("getStepUnits", &GribMessage::getStepUnits, nb::call_guard<nb::gil_scoped_release>())
        .def("getStepRange", &GribMessage::getStepRange, nb::call_guard<nb::gil_scoped_release>())
        .def("getStartStep", &GribMessage::getStartStep, nb::call_guard<nb::gil_scoped_release>())
        .def("getStepType", &GribMessage::getStepType, nb::call_guard<nb::gil_scoped_release>())
        .def("getShortName", &GribMessage::getShortName, nb::call_guard<nb::gil_scoped_release>())
        .def("getDate", &GribMessage::getDate, nb::call_guard<nb::gil_scoped_release>())
        .def("getDataType", &GribMessage::getDataType, nb::call_guard<nb::gil_scoped_release>())
        .def("getTime", &GribMessage::getTime, nb::call_guard<nb::gil_scoped_release>())
        .def("getDateNumeric", &GribMessage::getDateNumeric, nb::call_guard<nb::gil_scoped_release>())
        .def("getTimeNumeric", &GribMessage::getTimeNumeric, nb::call_guard<nb::gil_scoped_release>())
        .def("getChronoDateMicros", &GribMessage::getChronoDateMicros, nb::call_guard<nb::gil_scoped_release>())
        .def("getObsDateMicros", &GribMessage::getObsDateMicros, nb::call_guard<nb::gil_scoped_release>())
        .def("getLatitudeOfFirstPoint", &GribMessage::getLatitudeOfFirstPoint, nb::call_guard<nb::gil_scoped_release>())
        .def("getLongitudeOfFirstPoint", &GribMessage::getLongitudeOfFirstPoint, nb::call_guard<nb::gil_scoped_release>())
        .def("getLatitudeOfLastPoint", &GribMessage::getLatitudeOfLastPoint, nb::call_guard<nb::gil_scoped_release>())
        .def("getLongitudeOfLastPoint", &GribMessage::getLongitudeOfLastPoint, nb::call_guard<nb::gil_scoped_release>())
        .def("getGridDefinitionTemplateNumber", &GribMessage::getGridDefinitionTemplateNumber, nb::call_guard<nb::gil_scoped_release>())
        .def("getData", &GribMessage::getData, nb::call_guard<nb::gil_scoped_release>())
        .def("getLocationValues", [](GribMessage& msg) {
                std::pair<long, std::shared_ptr<ArrowData>> result;
                {
                    nb::gil_scoped_release release;
                    result = msg.getLocationValues();
                }
                return nb::make_tuple(result.first, result.second);
            })
        .def("iScansNegatively", &GribMessage::iScansNegatively, nb::call_guard<nb::gil_scoped_release>())
        .def("jScansPositively", &GribMessage::jScansPositively, nb::call_guard<nb::gil_scoped_release>())
        .def("getEditionNumber", &GribMessage::getEditionNumber, nb::call_guard<nb::gil_scoped_release>())
        .def("getNumericParameterOrDefault", &GribMessage::getNumericParameterOrDefault,
                "parameterName"_a, "defaultValue"_a = -9999, nb::call_guard<nb::gil_scoped_release>())
        .def("getDoubleParameterOrDefault", &GribMessage::getDoubleParameterOrDefault,
                "parameterName"_a, "defaultValue"_a = std::nan(""), nb::call_guard<nb::gil_scoped_release>())
        .def("getStringParameterOrDefault", &GribMessage::getStringParameterOrDefault,
                "parameterName"_a, "defaultValue"_a = "", nb::call_guard<nb::gil_scoped_release>())
        .def("tryGetKey", [](GribMessage& msg, const std::string& parameterName) -> nb::object {
                std::variant<long, std::string, double, std::nullptr_t> result;
                {
                    nb::gil_scoped_release release;
                    result = msg.tryGetKey(parameterName);
                }
                if (auto* l = std::get_if<long>(&result)) {
                    return nb::int_(*l);
                }
                if (auto* s = std::get_if<std::string>(&result)) {
                    return nb::str(s->c_str(), s->size());
                }
                if (auto* d = std::get_if<double>(&result)) {
                    return nb::float_(*d);
                }
                return nb::none();
            }, "parameterName"_a);
#ifdef GRIBTOARROW_WITH_ZARR
    // Private native self-tests / building blocks for the Zarr reader (see src/zarr/codecs.hpp).
    // The normalised longitudes of the grid whose longitudes column (exported by getData) starts at `address` and
    // has `length` values, computed once per grid and shared; None if no live grid owns that column.
    m.def("_setGridGeometryBudget", &setGridGeometryBudget, "bytes"_a);
    m.def("_gridGeometryBudget", &gridGeometryBudget);
    m.def("_gridNormalisedLongitudes", [](uintptr_t address, size_t length) -> std::shared_ptr<ArrowData> {
            auto lons = normalisedGridLongitudes(reinterpret_cast<const void*>(address), length);
            if (!lons) {
                return nullptr;
            }
            auto data = std::make_shared<ArrowData>(static_cast<int64_t>(length));
            data->addDoubles("Longitudes", std::move(lons));
            return data;
        }, "address"_a, "length"_a, nb::call_guard<nb::gil_scoped_release>());

    // For each (address, length, width): whether the buffer is one value of `width` bytes, repeated. The caller keeps the
    // buffers alive. One call for all columns of a table, so that threads do not queue for the GIL (_parquet_groups.py).
    m.def("_repeatedValues", [](const std::vector<std::tuple<uintptr_t, size_t, size_t>>& buffers) -> std::vector<bool> {
        std::vector<bool> repeated;
        nb::gil_scoped_release release;
        for (const auto& [address, length, width] : buffers) {
            const auto* bytes = reinterpret_cast<const uint8_t*>(address);
            repeated.push_back(length <= width || std::memcmp(bytes, bytes + width, length - width) == 0);
        }
        return repeated;
    }, "buffers"_a);
    m.def("_crc32c", [](nb::bytes data) -> uint32_t {
            return gta::zarr::crc32c(reinterpret_cast<const uint8_t*>(data.c_str()), data.size());
        }, "data"_a);
    m.def("_zarr_selftest", [](nb::bytes chunk, int typesize, int start, int n) -> nb::bytes {
            const auto* src = reinterpret_cast<const uint8_t*>(chunk.c_str());
            const size_t size = chunk.size();
            std::vector<uint8_t> out;
            try {
                if (gta::zarr::blosc_typesize(src, size) != typesize) {
                    throw std::runtime_error("blosc: typesize does not match the chunk header");
                }
                nb::gil_scoped_release release;
                out = gta::zarr::blosc_getitem(src, size, start, n);
            } catch (const std::exception& e) {
                throw nb::value_error(e.what());
            }
            return nb::bytes(reinterpret_cast<const char*>(out.data()), out.size());
        }, "chunk"_a, "typesize"_a, "start"_a, "n"_a);
    m.def("_zarr_decompress", [](nb::bytes data, const std::string& codec, size_t size_hint) -> nb::bytes {
            const auto* src = reinterpret_cast<const uint8_t*>(data.c_str());
            const size_t size = data.size();
            std::vector<uint8_t> out;
            try {
                nb::gil_scoped_release release;
                if (codec == "blosc") out = gta::zarr::blosc_decompress(src, size);
                else if (codec == "zstd") out = gta::zarr::zstd_decompress(src, size, size_hint);
                else if (codec == "zlib" || codec == "gzip") out = gta::zarr::zlib_decompress(src, size);
                else throw std::invalid_argument("unknown codec: " + codec);
            } catch (const std::invalid_argument& e) {
                throw nb::value_error(e.what());
            } catch (const std::exception& e) {
                throw nb::value_error(e.what());
            }
            return nb::bytes(reinterpret_cast<const char*>(out.data()), out.size());
        }, "data"_a, "codec"_a, "size_hint"_a = 0);
    bind_zarr(m);
#endif
}
