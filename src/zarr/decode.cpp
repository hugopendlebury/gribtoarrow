#include "zarr/decode.hpp"

#include <array>
#include <cmath>
#include <optional>
#include <type_traits>
#include <utility>
#include <cstring>
#include <stdexcept>
#include <string>

#include "zarr/codecs.hpp"

namespace gta::zarr {

namespace {

[[noreturn]] void fail(const std::string& msg) { throw std::runtime_error("zarr: " + msg); }

// A buffer that is either a view of caller memory or owns its bytes.
struct Buf {
    const uint8_t* p = nullptr;
    size_t n = 0;
    std::vector<uint8_t> own;
    void set(std::vector<uint8_t>&& v) {
        own = std::move(v);
        p = own.data();
        n = own.size();
    }
};

void fill_elements(uint8_t* dst, int64_t count, const FillValue& fill, int size) {
    if (fill.is_null) {
        std::memset(dst, 0, static_cast<size_t>(count) * size);
        return;
    }
    for (int64_t i = 0; i < count; i++) std::memcpy(dst + i * size, fill.bytes.data(), static_cast<size_t>(size));
}

template <size_t ES>
void untranspose_t(const uint8_t* src, uint8_t* dst, const std::vector<int64_t>& shape,
                   const std::vector<int64_t>& sstride, size_t es_runtime) {
    const size_t es = ES ? ES : es_runtime;
    const size_t nd = shape.size();
    const int64_t last = shape[nd - 1];
    const int64_t lstr = sstride[nd - 1];
    std::vector<int64_t> idx(nd, 0);
    int64_t rows = 1;
    for (size_t d = 0; d + 1 < nd; d++) rows *= shape[d];
    int64_t off = 0;
    for (int64_t r = 0; r < rows; r++) {
        for (int64_t j = 0; j < last; j++) {
            if (ES) std::memcpy(dst, src + (off + j * lstr) * ES, ES);
            else std::memcpy(dst, src + (off + j * lstr) * es, es);
            dst += es;
        }
        for (size_t d = nd - 1; d-- > 0;) {
            off += sstride[d];
            if (++idx[d] < shape[d]) break;
            off -= sstride[d] * shape[d];
            idx[d] = 0;
        }
    }
}

// `tshape` is the shape of the C-ordered source; the result has shape[order[i]] = tshape[i], C ordered.
std::vector<uint8_t> untranspose(const uint8_t* src, size_t nbytes, const std::vector<int64_t>& tshape,
                                 const std::vector<int>& order, size_t es) {
    const size_t nd = tshape.size();
    std::vector<uint8_t> out(nbytes);
    if (nd == 0 || nbytes == 0) {
        std::memcpy(out.data(), src, nbytes);
        return out;
    }
    std::vector<int64_t> tstride(nd, 1);
    for (size_t i = nd - 1; i-- > 0;) tstride[i] = tstride[i + 1] * tshape[i + 1];
    std::vector<int64_t> shape(nd), sstride(nd);
    for (size_t i = 0; i < nd; i++) {
        shape[order[i]] = tshape[i];
        sstride[order[i]] = tstride[i];
    }
    switch (es) {
        case 1: untranspose_t<1>(src, out.data(), shape, sstride, es); break;
        case 2: untranspose_t<2>(src, out.data(), shape, sstride, es); break;
        case 4: untranspose_t<4>(src, out.data(), shape, sstride, es); break;
        case 8: untranspose_t<8>(src, out.data(), shape, sstride, es); break;
        default: untranspose_t<0>(src, out.data(), shape, sstride, es); break;
    }
    return out;
}

// Copy the C-ordered block `src` (shape `sshape`) into `dst` (shape `dshape`) at `origin`.
void copy_block(uint8_t* dst, const std::vector<int64_t>& dshape, const std::vector<int64_t>& origin,
                const uint8_t* src, const std::vector<int64_t>& sshape, size_t es) {
    const size_t nd = dshape.size();
    if (nd == 0) {
        std::memcpy(dst, src, es);
        return;
    }
    std::vector<int64_t> dstride(nd, 1);
    for (size_t i = nd - 1; i-- > 0;) dstride[i] = dstride[i + 1] * dshape[i + 1];
    int64_t rows = 1;
    for (size_t d = 0; d + 1 < nd; d++) rows *= sshape[d];
    const size_t rowbytes = static_cast<size_t>(sshape[nd - 1]) * es;
    std::vector<int64_t> idx(nd, 0);
    for (int64_t r = 0; r < rows; r++) {
        int64_t off = origin[nd - 1];
        for (size_t d = 0; d + 1 < nd; d++) off += (origin[d] + idx[d]) * dstride[d];
        std::memcpy(dst + off * static_cast<int64_t>(es), src, rowbytes);
        src += rowbytes;
        for (size_t d = nd - 1; d-- > 0;) {
            if (++idx[d] < sshape[d]) break;
            idx[d] = 0;
        }
    }
}

void unshuffle(const uint8_t* src, size_t n, size_t es, std::vector<uint8_t>& out) {
    out.assign(src, src + n);
    if (es <= 1) return;
    const size_t items = n / es;
    for (size_t i = 0; i < items; i++)
        for (size_t j = 0; j < es; j++) out[i * es + j] = src[j * items + i];
}

std::vector<uint8_t> decode_chain(const Chain& chain, const uint8_t* data, size_t size,
                                  const std::vector<int64_t>& shape, const DType& dt, const FillValue& fill);

// Encoded size of a shard index for `nchunks` inner chunks, which must be fixed (bytes + optional crc32c only).
size_t index_nbytes(const Chain& chain, int64_t nchunks) {
    size_t n = static_cast<size_t>(nchunks) * 16;
    for (const auto& c : chain.codecs) {
        if (c.kind == CodecKind::Crc32c) n += 4;
        else if (c.kind != CodecKind::Bytes) fail("shard index codecs other than bytes and crc32c are not supported");
    }
    return n;
}

constexpr uint64_t kEmpty = ~uint64_t(0);

ShardIndex decode_index(const Codec& sh, const std::vector<int64_t>& shape, const uint8_t* data, size_t size) {
    ShardIndex idx;
    int64_t nchunks = 1;
    for (size_t d = 0; d < shape.size(); d++) {
        idx.grid.push_back(shape[d] / sh.inner_shape[d]);
        nchunks *= idx.grid.back();
    }
    std::vector<int64_t> ishape = idx.grid;
    ishape.push_back(2);
    DType u64;
    u64.kind = 'u';
    u64.size = 8;
    FillValue nofill;
    const std::vector<uint8_t> raw = decode_chain(*sh.index_chain, data, size, ishape, u64, nofill);
    if (raw.size() != static_cast<size_t>(nchunks) * 16) fail("shard index has the wrong size");
    idx.offsets.resize(nchunks);
    idx.nbytes.resize(nchunks);
    for (int64_t i = 0; i < nchunks; i++) {
        uint64_t off, nb;
        std::memcpy(&off, raw.data() + i * 16, 8);
        std::memcpy(&nb, raw.data() + i * 16 + 8, 8);
        if (off == kEmpty && nb == kEmpty) {
            idx.offsets[i] = -1;
            idx.nbytes[i] = -1;
        } else {
            if (off > static_cast<uint64_t>(INT64_MAX) || nb > static_cast<uint64_t>(INT64_MAX)) fail("invalid shard index entry");
            idx.offsets[i] = static_cast<int64_t>(off);
            idx.nbytes[i] = static_cast<int64_t>(nb);
        }
    }
    return idx;
}

std::vector<uint8_t> decode_shard(const Codec& sh, const uint8_t* data, size_t size, const std::vector<int64_t>& shape,
                                  const DType& dt, const FillValue& fill) {
    const size_t es = static_cast<size_t>(dt.size);
    int64_t nchunks = 1;
    for (size_t d = 0; d < shape.size(); d++) nchunks *= shape[d] / sh.inner_shape[d];
    const size_t ilen = index_nbytes(*sh.index_chain, nchunks);
    if (size < ilen) fail("shard is smaller than its index");
    const uint8_t* ip = sh.index_at_end ? data + size - ilen : data;
    const ShardIndex idx = decode_index(sh, shape, ip, ilen);
    std::vector<uint8_t> out(static_cast<size_t>(shape_size(shape)) * es);
    fill_elements(out.data(), shape_size(shape), fill, dt.size);
    const size_t nd = shape.size();
    std::vector<int64_t> coord(nd, 0), origin(nd);
    for (int64_t k = 0; k < nchunks; k++) {
        if (idx.offsets[k] >= 0) {
            const uint64_t off = static_cast<uint64_t>(idx.offsets[k]), nb = static_cast<uint64_t>(idx.nbytes[k]);
            if (off + nb > size) fail("shard index entry points outside the shard");
            std::vector<uint8_t> inner = decode_chain(*sh.inner, data + off, nb, sh.inner_shape, dt, fill);
            for (size_t d = 0; d < nd; d++) origin[d] = coord[d] * sh.inner_shape[d];
            copy_block(out.data(), shape, origin, inner.data(), sh.inner_shape, es);
        }
        for (size_t d = nd; d-- > 0;) {
            if (++coord[d] < idx.grid[d]) break;
            coord[d] = 0;
        }
    }
    return out;
}

std::vector<uint8_t> decode_chain(const Chain& chain, const uint8_t* data, size_t size,
                                  const std::vector<int64_t>& shape, const DType& dt, const FillValue& fill) {
    const auto& cs = chain.codecs;
    size_t ab = 0;
    while (ab < cs.size() && cs[ab].kind != CodecKind::Bytes && cs[ab].kind != CodecKind::Sharding) ab++;
    if (ab == cs.size()) fail("codec chain has no array->bytes codec");
    const size_t es = static_cast<size_t>(dt.size);
    const size_t expected = static_cast<size_t>(shape_size(shape)) * es;

    Buf buf;
    buf.p = data;
    buf.n = size;
    for (size_t i = cs.size(); i-- > ab + 1;) {
        const Codec& c = cs[i];
        switch (c.kind) {
            case CodecKind::Blosc: buf.set(blosc_decompress(buf.p, buf.n)); break;
            case CodecKind::Zstd: buf.set(zstd_decompress(buf.p, buf.n, expected)); break;
            case CodecKind::Gzip:
            case CodecKind::Zlib: buf.set(zlib_decompress(buf.p, buf.n)); break;
            case CodecKind::Crc32c: {
                if (buf.n < 4) fail("crc32c: chunk is shorter than its checksum");
                uint32_t stored;
                std::memcpy(&stored, buf.p + buf.n - 4, 4);
                if (crc32c(buf.p, buf.n - 4) != stored) fail("crc32c checksum mismatch (corrupt chunk)");
                buf.n -= 4;
                break;
            }
            case CodecKind::ShuffleFilter: {
                std::vector<uint8_t> tmp;
                unshuffle(buf.p, buf.n, static_cast<size_t>(c.elementsize > 0 ? c.elementsize : dt.size), tmp);
                buf.set(std::move(tmp));
                break;
            }
            default: fail("unexpected codec " + c.description + " after the array->bytes codec");
        }
    }

    // shapes before each leading array->array codec
    std::vector<std::vector<int64_t>> shapes{shape};
    for (size_t i = 0; i < ab; i++) {
        std::vector<int64_t> t(shape.size());
        for (size_t k = 0; k < t.size(); k++) t[k] = shapes.back()[cs[i].order[k]];
        shapes.push_back(std::move(t));
    }

    std::vector<uint8_t> out;
    if (cs[ab].kind == CodecKind::Bytes) {
        if (buf.n != static_cast<size_t>(shape_size(shapes.back())) * es) {
            fail("decoded chunk has " + std::to_string(buf.n) + " bytes, expected " +
                 std::to_string(shape_size(shapes.back()) * static_cast<int64_t>(es)));
        }
        if (buf.own.empty() || buf.p != buf.own.data()) out.assign(buf.p, buf.p + buf.n);
        else {
            out = std::move(buf.own);
            out.resize(buf.n);
        }
        if (cs[ab].big_endian) byteswap_inplace(out.data(), buf.n / es, dt.size);
    } else {
        out = decode_shard(cs[ab], buf.p, buf.n, shapes.back(), dt, fill);
    }
    for (size_t i = ab; i-- > 0;) {
        out = untranspose(out.data(), out.size(), shapes[i + 1], cs[i].order, es);
    }
    return out;
}

const Codec& sharding_codec(const ArrayMeta& meta) {
    if (!meta.sharded) fail("the array is not sharded");
    return meta.chain.codecs.front();
}

}  // namespace

void byteswap_inplace(uint8_t* data, size_t count, int size) {
    if (size <= 1) return;
    for (size_t i = 0; i < count; i++) {
        uint8_t* p = data + i * static_cast<size_t>(size);
        for (int a = 0, b = size - 1; a < b; a++, b--) std::swap(p[a], p[b]);
    }
}

std::vector<uint8_t> decode_chunk_raw(const ArrayMeta& meta, const uint8_t* data, size_t size) {
    if (data == nullptr) {
        std::vector<uint8_t> out(static_cast<size_t>(meta.chunk_elements()) * meta.dtype.size);
        fill_elements(out.data(), meta.chunk_elements(), meta.fill, meta.dtype.size);
        return out;
    }
    return decode_chain(meta.chain, data, size, meta.chunks, meta.dtype, meta.fill);
}

std::vector<uint8_t> decode_inner_chunk_raw(const ArrayMeta& meta, const uint8_t* data, size_t size) {
    const Codec& sh = sharding_codec(meta);
    if (data == nullptr) {
        std::vector<uint8_t> out(static_cast<size_t>(shape_size(sh.inner_shape)) * meta.dtype.size);
        fill_elements(out.data(), shape_size(sh.inner_shape), meta.fill, meta.dtype.size);
        return out;
    }
    return decode_chain(*sh.inner, data, size, sh.inner_shape, meta.dtype, meta.fill);
}

ByteRange shard_index_range(const ArrayMeta& meta, std::optional<int64_t> shard_nbytes) {
    const Codec& sh = sharding_codec(meta);
    int64_t nchunks = 1;
    for (size_t d = 0; d < meta.chunks.size(); d++) nchunks *= meta.chunks[d] / sh.inner_shape[d];
    const int64_t len = static_cast<int64_t>(index_nbytes(*sh.index_chain, nchunks));
    if (!sh.index_at_end) return {0, len};
    if (!shard_nbytes) return {-len, len};
    if (*shard_nbytes < len) fail("shard is smaller than its index");
    return {*shard_nbytes - len, len};
}

ShardIndex parse_shard_index(const ArrayMeta& meta, const uint8_t* data, size_t size) {
    const Codec& sh = sharding_codec(meta);
    return decode_index(sh, meta.chunks, data, size);
}

namespace {

template <typename T>
void mask_equal(const uint8_t* raw, int64_t n, const uint8_t* fillbytes, OutColumn& out) {
    T fv;
    std::memcpy(&fv, fillbytes, sizeof(T));
    const T* v = reinterpret_cast<const T*>(raw);
    out.validity.assign(static_cast<size_t>((n + 7) / 8), 0);
    int64_t nulls = 0;
    for (int64_t i = 0; i < n; i++) {
        bool match;
        T x;
        std::memcpy(&x, v + i, sizeof(T));
        if constexpr (std::is_floating_point_v<T>) match = std::isnan(fv) ? std::isnan(x) : x == fv;
        else match = x == fv;
        if (match) nulls++;
        else out.validity[static_cast<size_t>(i >> 3)] |= static_cast<uint8_t>(1u << (i & 7));
    }
    out.null_count = nulls;
    if (nulls == 0) out.validity.clear();
}

}  // namespace

OutColumn make_column(const ArrayMeta& meta, std::vector<uint8_t>&& raw, bool mask_fill) {
    OutColumn out;
    const DType& dt = meta.dtype;
    out.kind = dt.kind == 'b' ? 'u' : dt.kind;
    out.size = dt.size;
    out.length = static_cast<int64_t>(raw.size() / static_cast<size_t>(dt.size));
    std::array<uint8_t, 8> fillb = meta.fill.bytes;
    if (dt.kind == 'f' && dt.size == 2) {
        out.size = 4;
        out.values.resize(static_cast<size_t>(out.length) * 4);
        for (int64_t i = 0; i < out.length; i++) {
            uint16_t h;
            std::memcpy(&h, raw.data() + i * 2, 2);
            const float f = half_to_float(h);
            std::memcpy(out.values.data() + i * 4, &f, 4);
        }
        const float ff = half_to_float(static_cast<uint16_t>(fillb[0] | (fillb[1] << 8)));
        std::memset(fillb.data(), 0, 8);
        std::memcpy(fillb.data(), &ff, 4);
    } else {
        out.values = std::move(raw);
    }
    if (mask_fill && !meta.fill.is_null && out.length > 0) {
        const uint8_t* v = out.values.data();
        if (out.kind == 'f') {
            if (out.size == 4) mask_equal<float>(v, out.length, fillb.data(), out);
            else mask_equal<double>(v, out.length, fillb.data(), out);
        } else if (out.kind == 'i') {
            if (out.size == 1) mask_equal<int8_t>(v, out.length, fillb.data(), out);
            else if (out.size == 2) mask_equal<int16_t>(v, out.length, fillb.data(), out);
            else if (out.size == 4) mask_equal<int32_t>(v, out.length, fillb.data(), out);
            else mask_equal<int64_t>(v, out.length, fillb.data(), out);
        } else {
            if (out.size == 1) mask_equal<uint8_t>(v, out.length, fillb.data(), out);
            else if (out.size == 2) mask_equal<uint16_t>(v, out.length, fillb.data(), out);
            else if (out.size == 4) mask_equal<uint32_t>(v, out.length, fillb.data(), out);
            else mask_equal<uint64_t>(v, out.length, fillb.data(), out);
        }
    }
    return out;
}

}  // namespace gta::zarr
