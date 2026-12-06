// Block level partial decoding of blosc (v1 header) chunks: from the header, work out which byte ranges hold the
// blocks that contain some items, and decode just those items from the fetched ranges.
// Plain C++ (no Python): malformed input is reported as std::runtime_error.
#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <vector>

#include "zarr/decode.hpp"
#include "zarr/meta.hpp"

namespace gta::zarr {

struct BloscHeader {
    int typesize = 0;
    int64_t nbytes = 0;     // decoded size
    int64_t blocksize = 0;
    int64_t cbytes = 0;     // encoded size
    uint8_t flags = 0;
    bool memcpyed = false;  // incompressible chunk stored raw after the 16 byte header
    bool extended = false;  // blosc2 (32 byte) header: not supported for partial decoding
    int64_t nblocks = 0;
    int64_t header_length = 0;  // 16 + 4 * nblocks (16 when memcpyed)
};

// Parse the first 16 bytes. Throws when the buffer is shorter or the header is inconsistent.
BloscHeader parse_blosc_header(const uint8_t* p, size_t n);

// Bytes of header (including the block offset table) needed to plan. Needs `n >= 16`.
int64_t blosc_header_length(const uint8_t* p, size_t n);

// Byte ranges (offset from the start of the blosc chunk, length), sorted by offset, of the blocks containing the
// given items (or of the item bytes themselves for a memcpyed chunk). `header` must hold the whole header including
// the offset table. Returns nullopt when partial decoding is not possible (the array's codec chain is not
// [bytes, blosc(, crc32c)], blosc2 header, or the blosc typesize differs from the element size).
std::optional<std::vector<ByteRange>> blosc_plan(const ArrayMeta& meta, const uint8_t* header, size_t header_size,
                                                  const std::vector<int64_t>& items);

// Fraction of the chunk's blocks (of its bytes when memcpyed) that `items` touch; -1 when not possible.
double blosc_blocks_fraction(const ArrayMeta& meta, const uint8_t* header, size_t header_size,
                             const std::vector<int64_t>& items);

struct Piece {
    int64_t offset;  // offset in the blosc chunk
    const uint8_t* data;
    size_t size;
};

// Decode the items (indexes into the flat C-order inner chunk; any order, duplicates allowed) from `pieces`, which
// must cover every range returned by `blosc_plan`. Returns native-endian elements of `meta.dtype` in the order of
// `items`. Throws when the plan is not possible or bytes are missing.
std::vector<uint8_t> blosc_decode_items(const ArrayMeta& meta, const uint8_t* header, size_t header_size,
                                        std::vector<Piece> pieces, const std::vector<int64_t>& items);

}  // namespace gta::zarr
