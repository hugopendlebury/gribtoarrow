#pragma once

#include <cstdint>
#include <memory>
#include <string>
#include <vector>
#include "nanoarrow/nanoarrow.h"

// One fixed width column whose buffers are owned by shared_ptrs. Exporting it through the
// Arrow C Data Interface is zero copy: the exported buffers keep the owners alive.
struct ArrowColumn
{
    std::string name;
    ArrowType type;                              // NANOARROW_TYPE_DOUBLE or NANOARROW_TYPE_INT64
    std::shared_ptr<const void> owner;           // keeps `data` alive
    const void* data = nullptr;
    std::shared_ptr<std::vector<uint8_t>> validity;  // packed bitmap (1 = valid) or null if there are no nulls
    int64_t nullCount = 0;
};

// An immutable struct array (a one batch table) built with nanoarrow. It can be exported any number
// of times as an Arrow C array / schema / stream (PyCapsule protocol).
class ArrowData
{
    public:
        explicit ArrowData(int64_t length) : length(length) {}

        int64_t numRows() const { return length; }

        void addDoubles(std::string name, std::shared_ptr<std::vector<double>> values);
        void addInt64s(std::string name, std::shared_ptr<std::vector<int64_t>> values);
        // `values[i]` is null where it equals `missingValue`
        void addDoublesWithMissing(std::string name, std::shared_ptr<std::vector<double>> values, double missingValue);
        // A fixed width column of any numeric `type` (INT8..UINT64, FLOAT, DOUBLE) from raw native-endian bytes
        // (`bytes->size()` must be `numRows() * element size`). `validity` is an optional packed bitmap (1 = valid)
        // with `nullCount` zero bits.
        void addRaw(std::string name, ArrowType type, std::shared_ptr<std::vector<uint8_t>> bytes,
                    std::shared_ptr<std::vector<uint8_t>> validity = nullptr, int64_t nullCount = 0);

        // The following all throw ArrowGenericException on failure. `out` must be uninitialised.
        void exportSchema(struct ArrowSchema* out) const;
        void exportArray(struct ArrowArray* out) const;
        void exportStream(struct ArrowArrayStream* out) const;

    private:
        int64_t length;
        std::vector<ArrowColumn> columns;
};
