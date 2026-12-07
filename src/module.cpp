// The gribtoarrow._core extension module: everything that needs eccodes. Arrow data crosses the
// boundary through the Arrow C Data / C Stream interfaces (PyCapsule protocol), built with nanoarrow,
// so no Arrow C++ (or pyarrow) library is linked.
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include <nanobind/nanobind.h>
#include <nanobind/stl/optional.h>
#include <nanobind/stl/string.h>
#include <nanobind/stl/unique_ptr.h>
#include <nanobind/stl/shared_ptr.h>

#include <cstring>
#include <stdexcept>
#include "polygons.hpp"
#include "nanoarrow/nanoarrow.h"

#ifdef GRIBTOARROW_WITH_ZARR
#include <stdexcept>
#include "zarr/codecs.hpp"
void bind_zarr(nanobind::module_& m);
#endif

#include "arrowdata.hpp"
#include "gribmessage.hpp"
#include "gribreader.hpp"
#include "nearestindex.hpp"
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

// Reads a float64 Arrow array exposing __arrow_c_array__ (e.g. a pyarrow Array) into a vector.
// Nulls become NaN.
std::vector<double> importDoubles(nb::handle obj, const char* what) {
    if (!nb::hasattr(obj, "__arrow_c_array__")) {
        // numpy float64 arrays (or anything else with a contiguous float64 buffer)
        Py_buffer view;
        if (PyObject_GetBuffer(obj.ptr(), &view, PyBUF_C_CONTIGUOUS | PyBUF_FORMAT) != 0) {
            PyErr_Clear();
            throw InvalidSchemaException(std::string(what) +
                                         " must be an Arrow array (it has no __arrow_c_array__) or a float64 buffer");
        }
        struct BufGuard {
            Py_buffer* v;
            ~BufGuard() { PyBuffer_Release(v); }
        } bufGuard{&view};
        if (view.format == nullptr || std::string(view.format) != "d" || view.itemsize != sizeof(double)) {
            throw InvalidSchemaException(std::string(what) + " must be float64");
        }
        const auto* p = static_cast<const double*>(view.buf);
        return std::vector<double>(p, p + view.len / static_cast<Py_ssize_t>(sizeof(double)));
    }
    nb::tuple capsules = nb::cast<nb::tuple>(obj.attr("__arrow_c_array__")());
    if (capsules.size() != 2) {
        throw InvalidSchemaException(std::string("Unexpected result from __arrow_c_array__ for ") + what);
    }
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
    if (view.storage_type != NANOARROW_TYPE_DOUBLE) {
        throw InvalidSchemaException(std::string(what) + " must be float64");
    }

    std::vector<double> result(static_cast<size_t>(view.length));
    for (int64_t i = 0; i < view.length; ++i) {
        result[i] = ArrowArrayViewIsNull(&view, i) ? std::nan("") : ArrowArrayViewGetDoubleUnsafe(&view, i);
    }
    return result;
}


// Reads an integer Arrow array exposing __arrow_c_array__ (e.g. a pyarrow int64 Array) into a vector. Nulls are errors.
std::vector<int64_t> importInt64s(nb::handle obj, const char* what) {
    if (!nb::hasattr(obj, "__arrow_c_array__")) {
        throw InvalidSchemaException(std::string(what) + " must be an Arrow int64 array (it has no __arrow_c_array__)");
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
    if (view.storage_type != NANOARROW_TYPE_INT64) {
        throw InvalidSchemaException(std::string(what) + " must be int64");
    }
    std::vector<int64_t> result(static_cast<size_t>(view.length));
    for (int64_t i = 0; i < view.length; ++i) {
        if (ArrowArrayViewIsNull(&view, i)) {
            throw InvalidSchemaException(std::string(what) + " must not contain nulls");
        }
        result[i] = ArrowArrayViewGetIntUnsafe(&view, i);
    }
    return result;
}

// shape_id (uint32) and point_index (int64) columns of the memberships
std::shared_ptr<ArrowData> membershipData(std::vector<uint32_t>&& shapeIds, std::vector<int64_t>&& pointIndex) {
    const size_t count = shapeIds.size();
    auto data = std::make_shared<ArrowData>(static_cast<int64_t>(count));
    auto ids = std::make_shared<std::vector<uint8_t>>(count * sizeof(uint32_t));
    if (count > 0) {
        std::memcpy(ids->data(), shapeIds.data(), ids->size());
    }
    data->addRaw("shape_id", NANOARROW_TYPE_UINT32, std::move(ids));
    data->addInt64s("point_index", std::make_shared<std::vector<int64_t>>(std::move(pointIndex)));
    return data;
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

    // Test hooks: 0 = auto, 1 = codes_get_double_elements, 2 = full decode and gather
    m.def("_setValueExtractionMode", [](int mode) {
            setValueExtractionMode(mode == 1 ? ValueExtractionMode::Elements
                                   : mode == 2 ? ValueExtractionMode::FullDecode : ValueExtractionMode::Auto);
        }, "mode"_a);
    m.def("_setNearestRepack", &setNearestRepackEnabled, "enabled"_a);
    // Test hook: 0 = k-d tree (auto), 1 = eccodes nearest search for grids without a bounding box
    m.def("_setNonRegularNearestMode", &setNonRegularNearestMode, "mode"_a);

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
            }, "lats"_a, "lons"_a);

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
            }, "lat_axis"_a, "lon_axis"_a, "lat_major"_a = true);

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
        .def("withRepeatableIterator", &GribReader::withRepeatableIterator, "repeatable"_a)
        .def("hasLocations", &GribReader::hasLocations)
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
