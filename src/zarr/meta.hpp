// Zarr array metadata (v2 `.zarray` and v3 `zarr.json`) and the codec chain it describes.
// Plain C++ (no Python): errors are reported as std::runtime_error. Little-endian hosts only.
#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

namespace gta::zarr {

// Element type of an array (the stored byte order is a property of the `bytes` codec / v2 dtype, not of this).
struct DType {
    char kind = 'f';  // 'f' float, 'i' signed int, 'u' unsigned int, 'b' bool
    int size = 4;     // bytes per element
    // numpy style name: "float32", "int16", "uint8", "bool", ...
    std::string name() const;
};

// Fill value, stored as one native-endian element plus a float view for NaN-aware comparisons.
struct FillValue {
    bool is_null = true;             // no fill value in the metadata (null): reads as zero
    std::array<uint8_t, 8> bytes{};  // one native element (`DType::size` bytes), zero when null
    double as_double = 0.0;          // for 'f' kinds (NaN allowed); also set for ints (may lose precision)
    int64_t as_int = 0;              // for 'i' / 'b'
    uint64_t as_uint = 0;            // for 'u'
};

enum class CodecKind { Transpose, Bytes, Blosc, Zstd, Gzip, Zlib, Crc32c, ShuffleFilter, Sharding };

struct Chain;

struct Codec {
    CodecKind kind = CodecKind::Bytes;
    std::vector<int> order;   // Transpose: out axis i = in axis order[i]
    bool big_endian = false;  // Bytes
    int elementsize = 0;      // ShuffleFilter (v2 numcodecs): 0 = array element size
    // Sharding
    std::vector<int64_t> inner_shape;
    std::shared_ptr<Chain> inner;        // codecs of each inner chunk
    std::shared_ptr<Chain> index_chain;  // codecs of the shard index
    bool index_at_end = true;
    std::string description;
};

// Codecs in encode order (array -> array*, one array -> bytes, bytes -> bytes*), as in the Zarr v3 spec.
struct Chain {
    std::vector<Codec> codecs;
    std::string describe() const;
};

struct ArrayMeta {
    int zarr_format = 3;
    std::vector<int64_t> shape;
    std::vector<int64_t> chunks;  // the stored chunk shape (the shard shape when sharded)
    DType dtype;
    FillValue fill;
    char order = 'C';  // v2 only; v3 is always 'C' (use the transpose codec)
    std::optional<std::vector<std::optional<std::string>>> dimension_names;
    bool key_v3_default = false;  // v3 "default" key encoding: "c" + sep + coords
    std::string separator = ".";
    Chain chain;
    bool sharded = false;
    std::vector<int64_t> inner_chunks;  // when sharded (top level)

    static ArrayMeta from_json(const std::string& json, int zarr_format);

    int64_t chunk_elements() const;
    std::vector<int64_t> chunk_grid_shape() const;  // ceil(shape / chunks)
    std::string chunk_key(const std::vector<int64_t>& coords) const;
    // The chain of the chunk that blosc partial decoding applies to (the inner chain of a sharded array, else the
    // array chain), or nullptr when it is not exactly [bytes, blosc(, crc32c)].
    const Chain* blosc_partial_chain() const;
    // Shape of the chunk that `blosc_partial_chain` decodes (inner chunk shape when sharded).
    const std::vector<int64_t>& partial_chunk_shape() const { return sharded ? inner_chunks : chunks; }
};

// Number of elements of `shape` (1 for the empty shape).
int64_t shape_size(const std::vector<int64_t>& shape);

// float16 <-> float32 helpers (IEEE 754 binary16).
float half_to_float(uint16_t h);
uint16_t float_to_half(float f);

}  // namespace gta::zarr
