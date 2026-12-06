// Native codec primitives for the Zarr reader: blosc (c-blosc2, v1 and v2 chunks), zstd, zlib / gzip and crc32c.
// Plain C++ (no Python): errors are reported as std::runtime_error.
#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

namespace gta::zarr {

// CRC-32C (Castagnoli), as used by the Zarr v3 crc32c codec. crc32c("123456789") == 0xE3069283.
uint32_t crc32c(const uint8_t* data, size_t size);

// Whole-buffer decompression. Throws std::runtime_error on malformed input.
std::vector<uint8_t> blosc_decompress(const uint8_t* src, size_t size);
// zstd frame; `size_hint` is used only when the frame does not record its content size (0 = grow as needed).
std::vector<uint8_t> zstd_decompress(const uint8_t* src, size_t size, size_t size_hint);
// zlib or gzip stream (auto-detected from the header).
std::vector<uint8_t> zlib_decompress(const uint8_t* src, size_t size);

// Decode items [start, start + nitems) (item = typesize bytes from the chunk header) of a blosc chunk. `src` may
// be a sparse buffer of the full compressed size (`size` bytes) in which only the header, the block offset table
// and the blocks covering the requested items are populated. Returns the decoded bytes.
std::vector<uint8_t> blosc_getitem(const uint8_t* src, size_t size, int start, int nitems);

// Same, into a caller buffer of `dest_size` bytes. Returns the number of bytes written (negative on error).
int blosc_getitem_into(const uint8_t* src, size_t size, int start, int nitems, uint8_t* dest, size_t dest_size);

// typesize recorded in a blosc chunk header (byte 3), or -1 if the buffer is too short.
int blosc_typesize(const uint8_t* src, size_t size);

}  // namespace gta::zarr
