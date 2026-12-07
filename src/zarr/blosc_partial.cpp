#include "zarr/blosc_partial.hpp"

#include <algorithm>
#include <cstring>
#include <numeric>
#include <stdexcept>
#include <string>

#include "zarr/codecs.hpp"

namespace gta::zarr {

namespace {

[[noreturn]] void fail(const std::string& msg) { throw std::runtime_error("blosc: " + msg); }

uint32_t rd32(const uint8_t* p) {
    return static_cast<uint32_t>(p[0]) | (static_cast<uint32_t>(p[1]) << 8) | (static_cast<uint32_t>(p[2]) << 16) |
           (static_cast<uint32_t>(p[3]) << 24);
}

void wr32(uint8_t* p, uint32_t v) {
    for (int i = 0; i < 4; i++) p[i] = static_cast<uint8_t>(v >> (8 * i));
}

constexpr int64_t kHeader = 16;

struct Prepared {
    BloscHeader h;
    std::vector<int64_t> start;  // per block
    std::vector<int64_t> end;    // per block (next larger start, or cbytes)
};

// nullopt: partial decoding not possible for this array / chunk.
std::optional<Prepared> prepare(const ArrayMeta& meta, const uint8_t* header, size_t hsize) {
    if (meta.blosc_partial_chain() == nullptr) return std::nullopt;
    Prepared p;
    p.h = parse_blosc_header(header, hsize);
    if (p.h.extended || p.h.typesize != meta.dtype.size) return std::nullopt;
    if (p.h.nbytes != shape_size(meta.partial_chunk_shape()) * meta.dtype.size) {
        fail("chunk has " + std::to_string(p.h.nbytes) + " decoded bytes, expected " +
             std::to_string(shape_size(meta.partial_chunk_shape()) * meta.dtype.size));
    }
    if (p.h.memcpyed) return p;
    if (p.h.blocksize % p.h.typesize != 0) return std::nullopt;
    if (static_cast<int64_t>(hsize) < p.h.header_length) {
        fail("header too short: need " + std::to_string(p.h.header_length) + " bytes, got " + std::to_string(hsize));
    }
    p.start.resize(static_cast<size_t>(p.h.nblocks));
    for (int64_t b = 0; b < p.h.nblocks; b++) {
        p.start[b] = static_cast<int64_t>(rd32(header + kHeader + 4 * b));
        if (p.start[b] < p.h.header_length || p.start[b] >= p.h.cbytes) fail("block offset outside the chunk");
    }
    // The offset table is not guaranteed to be increasing (multi-threaded compressors): sort to find block ends.
    std::vector<int64_t> order(p.start.size());
    std::iota(order.begin(), order.end(), 0);
    std::sort(order.begin(), order.end(), [&](int64_t a, int64_t b) { return p.start[a] < p.start[b]; });
    p.end.resize(p.start.size());
    for (size_t k = 0; k < order.size(); k++) {
        p.end[order[k]] = k + 1 < order.size() ? p.start[order[k + 1]] : p.h.cbytes;
        if (p.end[order[k]] <= p.start[order[k]]) fail("duplicate block offsets");
    }
    return p;
}

void check_items(const Prepared& p, const std::vector<int64_t>& items) {
    const int64_t n = p.h.nbytes / p.h.typesize;
    for (int64_t i : items) {
        if (i < 0 || i >= n) fail("item index " + std::to_string(i) + " is outside the chunk (" + std::to_string(n) + " items)");
    }
}

std::vector<int64_t> needed_blocks(const Prepared& p, const std::vector<int64_t>& items) {
    std::vector<int64_t> blocks;
    blocks.reserve(items.size());
    for (int64_t i : items) blocks.push_back(i * p.h.typesize / p.h.blocksize);
    std::sort(blocks.begin(), blocks.end());
    blocks.erase(std::unique(blocks.begin(), blocks.end()), blocks.end());
    return blocks;
}

std::vector<ByteRange> memcpy_ranges(const Prepared& p, const std::vector<int64_t>& items) {
    std::vector<int64_t> sorted = items;
    std::sort(sorted.begin(), sorted.end());
    sorted.erase(std::unique(sorted.begin(), sorted.end()), sorted.end());
    std::vector<ByteRange> out;
    for (int64_t i : sorted) {
        const int64_t off = kHeader + i * p.h.typesize;
        if (!out.empty() && out.back().offset + out.back().length == off) out.back().length += p.h.typesize;
        else out.push_back({off, p.h.typesize});
    }
    return out;
}

const uint8_t* find_bytes(const std::vector<Piece>& pieces, int64_t off, int64_t len) {
    // pieces are sorted by offset; the last piece starting at or before `off` is the only candidate
    auto it = std::upper_bound(pieces.begin(), pieces.end(), off, [](int64_t v, const Piece& q) { return v < q.offset; });
    if (it != pieces.begin()) {
        --it;
        if (off + len <= it->offset + static_cast<int64_t>(it->size)) return it->data + (off - it->offset);
    }
    // overlapping pieces: fall back to a scan
    for (const auto& q : pieces) {
        if (q.offset <= off && off + len <= q.offset + static_cast<int64_t>(q.size)) return q.data + (off - q.offset);
    }
    fail("missing bytes " + std::to_string(off) + "+" + std::to_string(len) + " of the chunk");
}

}  // namespace

BloscHeader parse_blosc_header(const uint8_t* p, size_t n) {
    if (n < static_cast<size_t>(kHeader)) fail("header needs at least 16 bytes");
    BloscHeader h;
    h.flags = p[2];
    h.typesize = p[3];
    h.nbytes = rd32(p + 4);
    h.blocksize = rd32(p + 8);
    h.cbytes = rd32(p + 12);
    h.memcpyed = (h.flags & 0x2) != 0;
    // blosc2 marks its 32 byte extended header by setting both the shuffle and the bitshuffle flags
    h.extended = (h.flags & 0x5) == 0x5;
    if (h.typesize <= 0) fail("invalid typesize in the chunk header");
    if (h.extended) {
        h.header_length = 32;
        return h;
    }
    if (h.memcpyed) {
        h.header_length = kHeader;
        if (h.cbytes != h.nbytes + kHeader) fail("inconsistent memcpyed chunk header");
        return h;
    }
    if (h.blocksize <= 0 && h.nbytes > 0) fail("invalid blocksize in the chunk header");
    h.nblocks = h.nbytes == 0 ? 0 : (h.nbytes + h.blocksize - 1) / h.blocksize;
    h.header_length = kHeader + 4 * h.nblocks;
    if (h.cbytes < h.header_length) fail("invalid cbytes in the chunk header");
    return h;
}

int64_t blosc_header_length(const uint8_t* p, size_t n) { return parse_blosc_header(p, n).header_length; }

std::optional<std::vector<ByteRange>> blosc_plan(const ArrayMeta& meta, const uint8_t* header, size_t header_size,
                                                  const std::vector<int64_t>& items) {
    auto p = prepare(meta, header, header_size);
    if (!p) return std::nullopt;
    check_items(*p, items);
    if (p->h.memcpyed) return memcpy_ranges(*p, items);
    std::vector<ByteRange> out;
    for (int64_t b : needed_blocks(*p, items)) out.push_back({p->start[b], p->end[b] - p->start[b]});
    std::sort(out.begin(), out.end(), [](const ByteRange& a, const ByteRange& b) { return a.offset < b.offset; });
    return out;
}

double blosc_blocks_fraction(const ArrayMeta& meta, const uint8_t* header, size_t header_size,
                             const std::vector<int64_t>& items) {
    auto p = prepare(meta, header, header_size);
    if (!p) return -1.0;
    check_items(*p, items);
    if (p->h.memcpyed) {
        int64_t bytes = 0;
        for (const auto& r : memcpy_ranges(*p, items)) bytes += r.length;
        return p->h.nbytes ? static_cast<double>(bytes) / static_cast<double>(p->h.nbytes) : 0.0;
    }
    if (p->h.nblocks == 0) return 0.0;
    return static_cast<double>(needed_blocks(*p, items).size()) / static_cast<double>(p->h.nblocks);
}

std::vector<uint8_t> blosc_decode_items(const ArrayMeta& meta, const uint8_t* header, size_t header_size,
                                        std::vector<Piece> pieces, const std::vector<int64_t>& items) {
    auto p = prepare(meta, header, header_size);
    if (!p) fail("partial decoding is not possible for this array or chunk");
    check_items(*p, items);
    const size_t ts = static_cast<size_t>(p->h.typesize);
    std::vector<uint8_t> out(items.size() * ts);
    std::sort(pieces.begin(), pieces.end(), [](const Piece& a, const Piece& b) { return a.offset < b.offset; });

    if (p->h.memcpyed) {
        for (size_t k = 0; k < items.size(); k++) {
            std::memcpy(out.data() + k * ts, find_bytes(pieces, kHeader + items[k] * p->h.typesize, p->h.typesize), ts);
        }
    } else {
        // The pieces may be the whole chunk (one piece from offset 0 covering `cbytes`): then it is a valid blosc chunk
        // as it is and only the blocks holding the items get decompressed, with no copy.
        // Otherwise: a compacted chunk, header, a rewritten offset table, and only the needed blocks, packed.
        std::vector<uint8_t> compact;
        const uint8_t* base;
        size_t base_size;
        if (pieces.size() == 1 && pieces[0].offset == 0 && static_cast<int64_t>(pieces[0].size) >= p->h.cbytes) {
            base = pieces[0].data;
            base_size = static_cast<size_t>(p->h.cbytes);
        } else {
            const std::vector<int64_t> blocks = needed_blocks(*p, items);
            compact.resize(static_cast<size_t>(p->h.header_length));
            std::memcpy(compact.data(), header, static_cast<size_t>(kHeader));
            std::vector<int64_t> newstart(static_cast<size_t>(p->h.nblocks), p->h.header_length);
            for (int64_t b : blocks) {
                const int64_t len = p->end[b] - p->start[b];
                const uint8_t* src = find_bytes(pieces, p->start[b], len);
                newstart[b] = static_cast<int64_t>(compact.size());
                compact.insert(compact.end(), src, src + len);
            }
            for (int64_t b = 0; b < p->h.nblocks; b++) wr32(compact.data() + kHeader + 4 * b, static_cast<uint32_t>(newstart[b]));
            wr32(compact.data() + 12, static_cast<uint32_t>(compact.size()));
            base = compact.data();
            base_size = compact.size();
        }

        // Items sorted by index, so each block is decompressed once.
        std::vector<size_t> pos(items.size());
        std::iota(pos.begin(), pos.end(), size_t{0});
        std::sort(pos.begin(), pos.end(), [&](size_t a, size_t b) { return items[a] < items[b]; });
        const int64_t items_per_block = p->h.blocksize / p->h.typesize;
        std::vector<uint8_t> tmp;
        for (size_t g = 0; g < pos.size();) {
            const int64_t block = items[pos[g]] / items_per_block;
            size_t e = g;
            while (e < pos.size() && items[pos[e]] / items_per_block == block) e++;
            const int64_t lo = items[pos[g]], hi = items[pos[e - 1]];
            tmp.resize(static_cast<size_t>(hi - lo + 1) * ts);
            const int rc = blosc_getitem_into(base, base_size, static_cast<int>(lo), static_cast<int>(hi - lo + 1),
                                              tmp.data(), tmp.size());
            if (rc < 0 || static_cast<size_t>(rc) != tmp.size()) fail("getitem failed (code " + std::to_string(rc) + ")");
            for (size_t k = g; k < e; k++) {
                std::memcpy(out.data() + pos[k] * ts, tmp.data() + static_cast<size_t>(items[pos[k]] - lo) * ts, ts);
            }
            g = e;
        }
    }
    const Chain* c = meta.blosc_partial_chain();
    if (c->codecs[0].big_endian) byteswap_inplace(out.data(), items.size(), meta.dtype.size);
    return out;
}

}  // namespace gta::zarr
