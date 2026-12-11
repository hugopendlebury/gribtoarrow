#pragma once

// Helpers shared by the H3 bindings (h3bind.cpp, h3remap.cpp). Include after h3api.h.
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>
#include <vector>

#include <nanobind/nanobind.h>

#include "arrowimport.hpp"
#include "exceptions/invalidschemaexception.hpp"
#include "h3api.h"

namespace h3util {

namespace nb = nanobind;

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

inline void checkResolution(int resolution) {
    if (resolution < 0 || resolution > 15) {
        throw InvalidSchemaException("H3 resolution must be between 0 and 15, got " + std::to_string(resolution));
    }
}

// Reads a uint64 Arrow array (e.g. pyarrow.uint64()) into a vector; `valid[i]` is false where the value is null.
inline std::vector<uint64_t> importUInt64s(nb::handle obj, const char* what, std::vector<uint8_t>& valid) {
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

inline std::shared_ptr<std::vector<uint8_t>> rawBytes(const void* p, size_t bytes) {
    auto out = std::make_shared<std::vector<uint8_t>>(bytes);
    if (bytes > 0) {
        std::memcpy(out->data(), p, bytes);
    }
    return out;
}


}  // namespace h3util
