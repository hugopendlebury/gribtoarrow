#include "arrowdata.hpp"
#include <cstring>
#include <sstream>
#include "exceptions/arrowgenericexception.hpp"

namespace {

    void check(ArrowErrorCode code, const ArrowError& error, const char* what) {
        if (code != NANOARROW_OK) {
            std::ostringstream oss;
            oss << "Error creating arrow " << what << " (code " << code << "): " << error.message;
            throw ArrowGenericException(oss.str());
        }
    }

    // Called by nanoarrow when an exported buffer is released: drops our reference on the owner.
    void releaseOwner(struct ArrowBufferAllocator* allocator, uint8_t*, int64_t) {
        delete static_cast<std::shared_ptr<const void>*>(allocator->private_data);
    }

    // Points `buffer` at memory owned by `owner` without copying
    void adoptBuffer(struct ArrowBuffer* buffer, std::shared_ptr<const void> owner, const void* data, int64_t sizeBytes) {
        if (sizeBytes == 0) {
            return;  // leave nanoarrow's empty buffer alone
        }
        buffer->allocator = ArrowBufferDeallocator(&releaseOwner, new std::shared_ptr<const void>(std::move(owner)));
        buffer->data = const_cast<uint8_t*>(static_cast<const uint8_t*>(data));
        buffer->size_bytes = sizeBytes;
        buffer->capacity_bytes = sizeBytes;
    }

    size_t elementSize(ArrowType type) {
        switch (type) {
            case NANOARROW_TYPE_INT8:
            case NANOARROW_TYPE_UINT8: return 1;
            case NANOARROW_TYPE_INT16:
            case NANOARROW_TYPE_UINT16: return 2;
            case NANOARROW_TYPE_INT32:
            case NANOARROW_TYPE_UINT32:
            case NANOARROW_TYPE_FLOAT: return 4;
            default: return 8;  // INT64, UINT64, DOUBLE
        }
    }

    // Owns a half built array until it is handed over
    struct ArrayGuard {
        struct ArrowArray array;
        bool armed = true;
        ArrayGuard() { array.release = nullptr; }
        ~ArrayGuard() { if (armed && array.release) array.release(&array); }
    };

    struct SchemaGuard {
        struct ArrowSchema schema;
        bool armed = true;
        SchemaGuard() { schema.release = nullptr; }
        ~SchemaGuard() { if (armed && schema.release) schema.release(&schema); }
    };
}

void ArrowData::addDoubles(std::string name, std::shared_ptr<std::vector<double>> values) {
    ArrowColumn column;
    column.name = std::move(name);
    column.type = NANOARROW_TYPE_DOUBLE;
    column.data = values->data();
    column.owner = std::move(values);
    columns.push_back(std::move(column));
}

void ArrowData::addInt64s(std::string name, std::shared_ptr<std::vector<int64_t>> values) {
    ArrowColumn column;
    column.name = std::move(name);
    column.type = NANOARROW_TYPE_INT64;
    column.data = values->data();
    column.owner = std::move(values);
    columns.push_back(std::move(column));
}

void ArrowData::addDoublesWithMissing(std::string name, std::shared_ptr<std::vector<double>> values, double missingValue) {
    const size_t n = values->size();
    auto validity = std::make_shared<std::vector<uint8_t>>((n + 7) / 8, 0);
    int64_t nulls = 0;
    for (size_t i = 0; i < n; ++i) {
        if ((*values)[i] != missingValue) {
            (*validity)[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        } else {
            ++nulls;
        }
    }
    ArrowColumn column;
    column.name = std::move(name);
    column.type = NANOARROW_TYPE_DOUBLE;
    column.data = values->data();
    column.owner = std::move(values);
    column.nullCount = nulls;
    if (nulls > 0) {
        column.validity = std::move(validity);
    }
    columns.push_back(std::move(column));
}

void ArrowData::addRaw(std::string name, ArrowType type, std::shared_ptr<std::vector<uint8_t>> bytes,
                       std::shared_ptr<std::vector<uint8_t>> validity, int64_t nullCount) {
    if (bytes->size() != static_cast<size_t>(length) * elementSize(type)) {
        throw ArrowGenericException("addRaw: buffer size does not match the number of rows");
    }
    ArrowColumn column;
    column.name = std::move(name);
    column.type = type;
    column.data = bytes->data();
    column.owner = std::move(bytes);
    column.nullCount = nullCount;
    if (nullCount > 0) {
        column.validity = std::move(validity);
    }
    columns.push_back(std::move(column));
}

void ArrowData::exportSchema(struct ArrowSchema* out) const {
    SchemaGuard guard;
    ArrowSchemaInit(&guard.schema);
    check(ArrowSchemaSetTypeStruct(&guard.schema, static_cast<int64_t>(columns.size())), ArrowError{}, "schema");
    for (size_t i = 0; i < columns.size(); ++i) {
        struct ArrowSchema* child = guard.schema.children[i];
        check(ArrowSchemaSetType(child, columns[i].type), ArrowError{}, "schema type");
        check(ArrowSchemaSetName(child, columns[i].name.c_str()), ArrowError{}, "schema name");
    }
    ArrowSchemaMove(&guard.schema, out);
    guard.armed = false;
}

void ArrowData::exportArray(struct ArrowArray* out) const {
    ArrayGuard guard;
    struct ArrowError error;
    error.message[0] = '\0';

    check(ArrowArrayInitFromType(&guard.array, NANOARROW_TYPE_STRUCT), error, "array");
    check(ArrowArrayAllocateChildren(&guard.array, static_cast<int64_t>(columns.size())), error, "children");

    for (size_t i = 0; i < columns.size(); ++i) {
        const ArrowColumn& column = columns[i];
        struct ArrowArray* child = guard.array.children[i];
        check(ArrowArrayInitFromType(child, column.type), error, "child array");

        if (column.validity) {
            adoptBuffer(ArrowArrayBuffer(child, 0), column.validity, column.validity->data(),
                        static_cast<int64_t>(column.validity->size()));
        }
        adoptBuffer(ArrowArrayBuffer(child, 1), column.owner, column.data,
                    length * static_cast<int64_t>(elementSize(column.type)));
        child->length = length;
        child->null_count = column.nullCount;
        check(ArrowArrayFinishBuildingDefault(child, &error), error, "child array");
    }

    guard.array.length = length;
    guard.array.null_count = 0;
    check(ArrowArrayFinishBuildingDefault(&guard.array, &error), error, "array");
    ArrowArrayMove(&guard.array, out);
    guard.armed = false;
}

void ArrowData::exportStream(struct ArrowArrayStream* out) const {
    SchemaGuard schema;
    exportSchema(&schema.schema);
    ArrayGuard array;
    exportArray(&array.array);

    struct ArrowError error;
    error.message[0] = '\0';
    // The stream takes ownership of the schema (and of the array once set)
    check(ArrowBasicArrayStreamInit(out, &schema.schema, 1), error, "stream");
    schema.armed = false;
    ArrowBasicArrayStreamSetArray(out, 0, &array.array);
    array.armed = false;
}
