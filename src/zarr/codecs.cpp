#include "zarr/codecs.hpp"

#include <array>
#include <mutex>
#include <stdexcept>
#include <string>

#include <blosc2.h>
#include <zlib.h>
#include <zstd.h>

namespace gta::zarr {

namespace {

std::array<uint32_t, 256> make_crc32c_table() {
    std::array<uint32_t, 256> t{};
    for (uint32_t i = 0; i < 256; i++) {
        uint32_t c = i;
        for (int k = 0; k < 8; k++) c = (c >> 1) ^ (0x82F63B78u & (0u - (c & 1u)));
        t[i] = c;
    }
    return t;
}

void ensure_blosc_initialized() {
    static std::once_flag flag;
    std::call_once(flag, [] { blosc2_init(); });
}

// One decompression context per thread: blosc2_decompress / blosc2_getitem go through a process-wide context
// guarded by a mutex, which would serialise the (GIL-free) worker threads.
struct ThreadDctx {
    blosc2_context* ctx = nullptr;
    ~ThreadDctx() { if (ctx) blosc2_free_ctx(ctx); }
};

blosc2_context* thread_dctx() {
    ensure_blosc_initialized();
    static thread_local ThreadDctx holder;
    if (!holder.ctx) {
        blosc2_dparams dp = BLOSC2_DPARAMS_DEFAULTS;
        dp.nthreads = 1;
        holder.ctx = blosc2_create_dctx(dp);
        if (!holder.ctx) throw std::runtime_error("blosc: could not create a decompression context");
    }
    return holder.ctx;
}

}  // namespace

uint32_t crc32c(const uint8_t* data, size_t size) {
    static const std::array<uint32_t, 256> table = make_crc32c_table();
    uint32_t c = 0xFFFFFFFFu;
    for (size_t i = 0; i < size; i++) c = table[(c ^ data[i]) & 0xFFu] ^ (c >> 8);
    return c ^ 0xFFFFFFFFu;
}

int blosc_getitem_into(const uint8_t* src, size_t size, int start, int nitems, uint8_t* dest, size_t dest_size) {
    return blosc2_getitem_ctx(thread_dctx(), src, static_cast<int32_t>(size), start, nitems, dest,
                              static_cast<int32_t>(dest_size));
}

int blosc_typesize(const uint8_t* src, size_t size) {
    return size > 3 ? static_cast<int>(src[3]) : -1;
}

std::vector<uint8_t> blosc_decompress(const uint8_t* src, size_t size) {
    ensure_blosc_initialized();
    int32_t nbytes = 0, cbytes = 0, blocksize = 0;
    if (size < BLOSC_MIN_HEADER_LENGTH ||
        blosc2_cbuffer_sizes(src, &nbytes, &cbytes, &blocksize) < 0 || nbytes < 0) {
        throw std::runtime_error("blosc: invalid chunk header");
    }
    std::vector<uint8_t> out(static_cast<size_t>(nbytes));
    int rc = blosc2_decompress_ctx(thread_dctx(), src, static_cast<int32_t>(size), out.data(), nbytes);
    if (rc < 0 || rc != nbytes) throw std::runtime_error("blosc: decompression failed (code " + std::to_string(rc) + ")");
    return out;
}

std::vector<uint8_t> blosc_getitem(const uint8_t* src, size_t size, int start, int nitems) {
    ensure_blosc_initialized();
    int32_t nbytes = 0, cbytes = 0, blocksize = 0;
    if (size < BLOSC_MIN_HEADER_LENGTH ||
        blosc2_cbuffer_sizes(src, &nbytes, &cbytes, &blocksize) < 0 || nbytes < 0) {
        throw std::runtime_error("blosc: invalid chunk header");
    }
    const int typesize = blosc_typesize(src, size);
    if (typesize <= 0 || start < 0 || nitems < 0 ||
        (static_cast<int64_t>(start) + nitems) * typesize > nbytes) {
        throw std::runtime_error("blosc: item range outside the chunk");
    }
    std::vector<uint8_t> out(static_cast<size_t>(nitems) * typesize);
    if (nitems == 0) return out;
    int rc = blosc2_getitem_ctx(thread_dctx(), src, static_cast<int32_t>(size), start, nitems, out.data(),
                                static_cast<int32_t>(out.size()));
    if (rc < 0 || static_cast<size_t>(rc) != out.size()) {
        throw std::runtime_error("blosc: getitem failed (code " + std::to_string(rc) + ")");
    }
    return out;
}

std::vector<uint8_t> zstd_decompress(const uint8_t* src, size_t size, size_t size_hint) {
    unsigned long long frame = ZSTD_getFrameContentSize(src, size);
    if (frame == ZSTD_CONTENTSIZE_ERROR) throw std::runtime_error("zstd: not a zstd frame");
    if (frame != ZSTD_CONTENTSIZE_UNKNOWN) {
        std::vector<uint8_t> out(static_cast<size_t>(frame));
        size_t rc = ZSTD_decompress(out.data(), out.size(), src, size);
        if (ZSTD_isError(rc) || rc != out.size()) {
            throw std::runtime_error(std::string("zstd: ") + ZSTD_getErrorName(rc));
        }
        return out;
    }
    // Unknown content size: stream until the frame ends.
    std::vector<uint8_t> out;
    out.reserve(size_hint ? size_hint : size * 4);
    ZSTD_DCtx* ctx = ZSTD_createDCtx();
    ZSTD_inBuffer in{src, size, 0};
    std::vector<uint8_t> tmp(1 << 16);
    size_t ret = 1;
    while (ret != 0) {
        ZSTD_outBuffer ob{tmp.data(), tmp.size(), 0};
        ret = ZSTD_decompressStream(ctx, &ob, &in);
        if (ZSTD_isError(ret)) {
            std::string msg = ZSTD_getErrorName(ret);
            ZSTD_freeDCtx(ctx);
            throw std::runtime_error("zstd: " + msg);
        }
        out.insert(out.end(), tmp.begin(), tmp.begin() + ob.pos);
        if (ret != 0 && in.pos == in.size && ob.pos == 0) {
            ZSTD_freeDCtx(ctx);
            throw std::runtime_error("zstd: truncated frame");
        }
    }
    ZSTD_freeDCtx(ctx);
    return out;
}

std::vector<uint8_t> zlib_decompress(const uint8_t* src, size_t size) {
    z_stream zs{};
    // 15 + 32: zlib or gzip header, detected automatically
    if (inflateInit2(&zs, 15 + 32) != Z_OK) throw std::runtime_error("zlib: init failed");
    zs.next_in = const_cast<Bytef*>(src);
    zs.avail_in = static_cast<uInt>(size);
    std::vector<uint8_t> out(size * 4 + 64);
    size_t pos = 0;
    int rc = Z_OK;
    while (rc != Z_STREAM_END) {
        if (pos == out.size()) out.resize(out.size() * 2);
        zs.next_out = out.data() + pos;
        zs.avail_out = static_cast<uInt>(out.size() - pos);
        rc = inflate(&zs, Z_NO_FLUSH);
        pos = out.size() - zs.avail_out;
        if (rc != Z_OK && rc != Z_STREAM_END && rc != Z_BUF_ERROR) break;
        if (rc == Z_BUF_ERROR && zs.avail_out != 0) break;  // no progress possible: truncated input
    }
    inflateEnd(&zs);
    if (rc != Z_STREAM_END) throw std::runtime_error("zlib: invalid or truncated stream");
    out.resize(pos);
    return out;
}

}  // namespace gta::zarr
