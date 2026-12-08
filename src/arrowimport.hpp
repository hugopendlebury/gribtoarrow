#pragma once

// Helpers shared by the nanobind translation units (module.cpp, polygons.cpp): reading Arrow / buffer inputs
// into vectors, and the shape_id / point_index result tables.
#include <cmath>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include <nanobind/nanobind.h>

#include "arrowdata.hpp"
#include "nanoarrow/nanoarrow.h"
#include "exceptions/arrowgenericexception.hpp"
#include "exceptions/invalidschemaexception.hpp"

namespace nb = nanobind;

// Reads a float64 Arrow array exposing __arrow_c_array__ (e.g. a pyarrow Array) into a vector.
// Nulls become NaN.
inline std::vector<double> importDoubles(nb::handle obj, const char* what) {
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
inline std::vector<int64_t> importInt64s(nb::handle obj, const char* what) {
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
inline std::shared_ptr<ArrowData> membershipData(std::vector<uint32_t>&& shapeIds, std::vector<int64_t>&& pointIndex) {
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
