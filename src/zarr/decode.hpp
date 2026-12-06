// Decoding of whole chunks / shards through a codec chain, shard indexes, and conversion to output columns.
// Plain C++ (no Python): errors are reported as std::runtime_error.
#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

#include "zarr/meta.hpp"

namespace gta::zarr {

// Decode one stored chunk (or whole shard) to native-endian elements in C order (`chunk_elements * dtype.size`
// bytes). `data == nullptr` means the chunk is missing: all fill value.
std::vector<uint8_t> decode_chunk_raw(const ArrayMeta& meta, const uint8_t* data, size_t size);

// Decode one inner chunk of a sharded array through the inner codec chain (native-endian, C order,
// `prod(inner_chunks)` elements). Throws if the array is not sharded.
std::vector<uint8_t> decode_inner_chunk_raw(const ArrayMeta& meta, const uint8_t* data, size_t size);

// Where the shard index lives: `offset` is from the start of the shard, or negative (-length) for a suffix of the
// shard when the shard size is unknown. Throws if the array is not sharded.
struct ByteRange {
    int64_t offset;
    int64_t length;
};
ByteRange shard_index_range(const ArrayMeta& meta, std::optional<int64_t> shard_nbytes);

struct ShardIndex {
    std::vector<int64_t> grid;       // inner chunks per shard along each dimension
    std::vector<int64_t> offsets;    // C order over `grid`; -1 for an empty (never written) inner chunk
    std::vector<int64_t> nbytes;     // same; -1 for empty
};
// Decode and verify (crc32c) an encoded shard index.
ShardIndex parse_shard_index(const ArrayMeta& meta, const uint8_t* data, size_t size);

// Output column: native-endian values (float16 widened to float32, bool as uint8) and an optional validity bitmap.
struct OutColumn {
    char kind = 'f';
    int size = 4;
    int64_t length = 0;
    std::vector<uint8_t> values;
    std::vector<uint8_t> validity;  // packed bitmap (1 = valid); empty when there are no nulls
    int64_t null_count = 0;
};
// `raw`: native elements of `meta.dtype`. With `mask_fill`, elements equal to the fill value (NaN-aware) are null.
OutColumn make_column(const ArrayMeta& meta, std::vector<uint8_t>&& raw, bool mask_fill);

// Swap the byte order of `count` elements of `size` bytes in place.
void byteswap_inplace(uint8_t* data, size_t count, int size);

}  // namespace gta::zarr
