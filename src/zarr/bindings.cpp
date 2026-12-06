// Python bindings (nanobind) for the native Zarr core: gribtoarrow._core.ZarrArray.
// No I/O: every method takes bytes and returns Arrow data; heavy work runs with the GIL released.
#include <cstring>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <tuple>
#include <vector>

#include <nanobind/nanobind.h>
#include <nanobind/stl/optional.h>
#include <nanobind/stl/pair.h>
#include <nanobind/stl/string.h>
#include <nanobind/stl/tuple.h>
#include <nanobind/stl/vector.h>
#include <nanobind/stl/shared_ptr.h>
#include <nanobind/stl/unique_ptr.h>

#include "nanoarrow/nanoarrow.h"

#include "arrowdata.hpp"
#include "zarr/blosc_partial.hpp"
#include "zarr/decode.hpp"
#include "zarr/meta.hpp"

namespace nb = nanobind;
using namespace nb::literals;

namespace {

using gta::zarr::ArrayMeta;

struct ZarrArray {
    ArrayMeta meta;
};

template <typename F>
auto guarded(F&& f) -> decltype(f()) {
    try {
        return f();
    } catch (const std::invalid_argument& e) {
        throw nb::value_error(e.what());
    } catch (const std::exception& e) {
        throw nb::value_error(e.what());
    }
}

ArrowType arrow_type(char kind, int size) {
    if (kind == 'f') return size == 4 ? NANOARROW_TYPE_FLOAT : NANOARROW_TYPE_DOUBLE;
    if (kind == 'i') {
        return size == 1 ? NANOARROW_TYPE_INT8 : size == 2 ? NANOARROW_TYPE_INT16 : size == 4 ? NANOARROW_TYPE_INT32 : NANOARROW_TYPE_INT64;
    }
    return size == 1 ? NANOARROW_TYPE_UINT8 : size == 2 ? NANOARROW_TYPE_UINT16 : size == 4 ? NANOARROW_TYPE_UINT32 : NANOARROW_TYPE_UINT64;
}

std::shared_ptr<ArrowData> to_arrow(gta::zarr::OutColumn&& col) {
    auto data = std::make_shared<ArrowData>(col.length);
    auto values = std::make_shared<std::vector<uint8_t>>(std::move(col.values));
    std::shared_ptr<std::vector<uint8_t>> validity;
    if (col.null_count > 0) validity = std::make_shared<std::vector<uint8_t>>(std::move(col.validity));
    data->addRaw("values", arrow_type(col.kind, col.size), std::move(values), std::move(validity), col.null_count);
    return data;
}

// Integer indexes from an Arrow integer array, a buffer of int64, or a Python sequence of ints.
std::vector<int64_t> import_indexes(nb::handle obj, const char* what) {
    std::vector<int64_t> out;
    if (nb::hasattr(obj, "__arrow_c_array__")) {
        nb::tuple capsules = nb::cast<nb::tuple>(obj.attr("__arrow_c_array__")());
        auto* schema = static_cast<ArrowSchema*>(PyCapsule_GetPointer(capsules[0].ptr(), "arrow_schema"));
        auto* array = static_cast<ArrowArray*>(PyCapsule_GetPointer(capsules[1].ptr(), "arrow_array"));
        if (!schema || !array) throw nb::python_error();
        ArrowError error;
        error.message[0] = '\0';
        ArrowArrayView view;
        ArrowArrayViewInitFromType(&view, NANOARROW_TYPE_UNINITIALIZED);
        struct Guard {
            ArrowArrayView* v;
            ~Guard() { ArrowArrayViewReset(v); }
        } guard{&view};
        if (ArrowArrayViewInitFromSchema(&view, schema, &error) != NANOARROW_OK ||
            ArrowArrayViewSetArray(&view, array, &error) != NANOARROW_OK) {
            throw nb::value_error((std::string("Unable to import ") + what + ": " + error.message).c_str());
        }
        switch (view.storage_type) {
            case NANOARROW_TYPE_INT8: case NANOARROW_TYPE_INT16: case NANOARROW_TYPE_INT32: case NANOARROW_TYPE_INT64:
            case NANOARROW_TYPE_UINT8: case NANOARROW_TYPE_UINT16: case NANOARROW_TYPE_UINT32: case NANOARROW_TYPE_UINT64:
                break;
            default: throw nb::value_error((std::string(what) + " must be an integer array").c_str());
        }
        out.resize(static_cast<size_t>(view.length));
        for (int64_t i = 0; i < view.length; i++) {
            if (ArrowArrayViewIsNull(&view, i)) throw nb::value_error((std::string(what) + " must not contain nulls").c_str());
            out[static_cast<size_t>(i)] = ArrowArrayViewGetIntUnsafe(&view, i);
        }
        return out;
    }
    Py_buffer view;
    if (PyObject_GetBuffer(obj.ptr(), &view, PyBUF_C_CONTIGUOUS | PyBUF_FORMAT) == 0) {
        struct BufGuard {
            Py_buffer* v;
            ~BufGuard() { PyBuffer_Release(v); }
        } g{&view};
        if (view.itemsize == 8 && view.format && (view.format[0] == 'q' || view.format[0] == 'l') && view.format[1] == '\0') {
            const auto* p = static_cast<const int64_t*>(view.buf);
            return std::vector<int64_t>(p, p + view.len / 8);
        }
        throw nb::value_error((std::string(what) + " must be int64").c_str());
    }
    PyErr_Clear();
    for (nb::handle h : nb::iter(obj)) out.push_back(nb::cast<int64_t>(h));
    return out;
}

nb::tuple to_tuple(const std::vector<int64_t>& v) {
    nb::list l;
    for (auto x : v) l.append(x);
    return nb::tuple(l);
}

const uint8_t* bytes_ptr(const nb::bytes& b) { return reinterpret_cast<const uint8_t*>(b.c_str()); }

}  // namespace

void bind_zarr(nb::module_& m) {
    nb::class_<ZarrArray>(m, "ZarrArray", R"EOL(
            Metadata and codec pipeline of one Zarr array (v2 .zarray or v3 zarr.json). No I/O: methods take the
            stored bytes of a chunk and return Arrow data (a one column struct, column "values", flat C order).
        )EOL")
        .def_static("from_json", [](const std::string& json, int zarr_format) {
                return guarded([&] {
                    auto a = std::make_unique<ZarrArray>();
                    a->meta = ArrayMeta::from_json(json, zarr_format);
                    return a;
                });
            }, "json"_a, "zarr_format"_a)
        .def_prop_ro("zarr_format", [](const ZarrArray& a) { return a.meta.zarr_format; })
        .def_prop_ro("shape", [](const ZarrArray& a) { return to_tuple(a.meta.shape); })
        .def_prop_ro("chunks", [](const ZarrArray& a) { return to_tuple(a.meta.chunks); })
        .def_prop_ro("dtype", [](const ZarrArray& a) { return a.meta.dtype.name(); })
        .def_prop_ro("output_dtype", [](const ZarrArray& a) {
                const auto& d = a.meta.dtype;
                return d.kind == 'f' && d.size == 2 ? std::string("float32") : d.kind == 'b' ? std::string("uint8") : d.name();
            })
        .def_prop_ro("fill_value", [](const ZarrArray& a) -> nb::object {
                const auto& f = a.meta.fill;
                if (f.is_null) return nb::none();
                if (a.meta.dtype.kind == 'f') return nb::float_(f.as_double);
                if (a.meta.dtype.kind == 'u') return nb::int_(f.as_uint);
                if (a.meta.dtype.kind == 'b') return nb::bool_(f.as_int != 0);
                return nb::int_(f.as_int);
            })
        .def_prop_ro("order", [](const ZarrArray& a) { return std::string(1, a.meta.order); })
        .def_prop_ro("dimension_names", [](const ZarrArray& a) -> nb::object {
                if (!a.meta.dimension_names) return nb::none();
                nb::list l;
                for (const auto& n : *a.meta.dimension_names) l.append(n ? nb::object(nb::str(n->c_str())) : nb::none());
                return nb::tuple(l);
            })
        .def_prop_ro("codecs", [](const ZarrArray& a) { return a.meta.chain.describe(); })
        .def_prop_ro("itemsize", [](const ZarrArray& a) { return a.meta.dtype.size; })
        .def_prop_ro("chunk_grid_shape", [](const ZarrArray& a) { return to_tuple(a.meta.chunk_grid_shape()); })
        .def_prop_ro("is_sharded", [](const ZarrArray& a) { return a.meta.sharded; })
        .def_prop_ro("shard_shape", [](const ZarrArray& a) -> nb::object {
                return a.meta.sharded ? nb::object(to_tuple(a.meta.chunks)) : nb::none();
            })
        .def_prop_ro("inner_chunks", [](const ZarrArray& a) -> nb::object {
                return a.meta.sharded ? nb::object(to_tuple(a.meta.inner_chunks)) : nb::none();
            })
        .def_prop_ro("supports_blosc_partial", [](const ZarrArray& a) { return a.meta.blosc_partial_chain() != nullptr; })
        .def("chunk_key", [](const ZarrArray& a, const std::vector<int64_t>& coords) {
                return guarded([&] { return a.meta.chunk_key(coords); });
            }, "chunk_coords"_a)
        .def("decode_chunk", [](const ZarrArray& a, std::optional<nb::bytes> data, bool mask_fill) {
                return guarded([&] {
                    gta::zarr::OutColumn col;
                    {
                        const uint8_t* p = data ? bytes_ptr(*data) : nullptr;
                        const size_t n = data ? data->size() : 0;
                        nb::gil_scoped_release release;
                        col = gta::zarr::make_column(a.meta, gta::zarr::decode_chunk_raw(a.meta, p, n), mask_fill);
                    }
                    return to_arrow(std::move(col));
                });
            }, "data"_a.none(), "mask_fill"_a = false,
            "Decode one stored chunk (a whole shard when sharded); None = missing chunk (all fill value).")
        .def("decode_inner_chunk", [](const ZarrArray& a, std::optional<nb::bytes> data, bool mask_fill) {
                return guarded([&] {
                    gta::zarr::OutColumn col;
                    {
                        const uint8_t* p = data ? bytes_ptr(*data) : nullptr;
                        const size_t n = data ? data->size() : 0;
                        nb::gil_scoped_release release;
                        col = gta::zarr::make_column(a.meta, gta::zarr::decode_inner_chunk_raw(a.meta, p, n), mask_fill);
                    }
                    return to_arrow(std::move(col));
                });
            }, "data"_a.none(), "mask_fill"_a = false,
            "Decode one inner chunk of a sharded array; None = empty inner chunk (all fill value).")
        .def("shard_index_range", [](const ZarrArray& a, std::optional<int64_t> shard_nbytes) {
                return guarded([&] {
                    auto r = gta::zarr::shard_index_range(a.meta, shard_nbytes);
                    return std::make_pair(r.offset, r.length);
                });
            }, "shard_nbytes"_a.none() = nb::none(),
            "(offset, length) of the shard index; offset is negative (-length) for a suffix range when the shard size is unknown.")
        .def("parse_shard_index", [](const ZarrArray& a, nb::bytes index) {
                return guarded([&] {
                    gta::zarr::ShardIndex idx;
                    {
                        const uint8_t* p = bytes_ptr(index);
                        const size_t n = index.size();
                        nb::gil_scoped_release release;
                        idx = gta::zarr::parse_shard_index(a.meta, p, n);
                    }
                    const int64_t n = static_cast<int64_t>(idx.offsets.size());
                    auto data = std::make_shared<ArrowData>(n);
                    const size_t nd = idx.grid.size();
                    std::vector<std::shared_ptr<std::vector<int64_t>>> coords(nd);
                    for (auto& c : coords) c = std::make_shared<std::vector<int64_t>>(static_cast<size_t>(n));
                    for (int64_t k = 0; k < n; k++) {
                        int64_t rem = k;
                        for (size_t d = nd; d-- > 0;) {
                            (*coords[d])[static_cast<size_t>(k)] = rem % idx.grid[d];
                            rem /= idx.grid[d];
                        }
                    }
                    for (size_t d = 0; d < nd; d++) data->addInt64s("coord_" + std::to_string(d), coords[d]);
                    data->addInt64s("offset", std::make_shared<std::vector<int64_t>>(std::move(idx.offsets)));
                    data->addInt64s("nbytes", std::make_shared<std::vector<int64_t>>(std::move(idx.nbytes)));
                    return data;
                });
            }, "index_bytes"_a,
            "Decode the shard index (crc32c verified): columns coord_0.., offset, nbytes (-1 = empty inner chunk).")
        .def("blosc_header_length", [](const ZarrArray&, nb::bytes first) {
                return guarded([&] { return gta::zarr::blosc_header_length(bytes_ptr(first), first.size()); });
            }, "first_bytes"_a, "Bytes of blosc header incl. the block offset table (needs the first 16 bytes).")
        .def("blosc_plan", [](const ZarrArray& a, nb::bytes header, nb::object items)
                 -> std::optional<std::vector<std::pair<int64_t, int64_t>>> {
                auto idx = import_indexes(items, "item_indexes");
                return guarded([&] {
                    std::optional<std::vector<gta::zarr::ByteRange>> r;
                    {
                        const uint8_t* p = bytes_ptr(header);
                        const size_t n = header.size();
                        nb::gil_scoped_release release;
                        r = gta::zarr::blosc_plan(a.meta, p, n, idx);
                    }
                    if (!r) return std::optional<std::vector<std::pair<int64_t, int64_t>>>();
                    std::vector<std::pair<int64_t, int64_t>> out;
                    for (const auto& x : *r) out.emplace_back(x.offset, x.length);
                    return std::optional<std::vector<std::pair<int64_t, int64_t>>>(std::move(out));
                });
            }, "header"_a, "item_indexes"_a,
            "Byte ranges (offset, length) of the blosc blocks holding the items, or None when partial decoding is not possible.")
        .def("blocks_fraction", [](const ZarrArray& a, nb::bytes header, nb::object items) {
                auto idx = import_indexes(items, "item_indexes");
                return guarded([&] { return gta::zarr::blosc_blocks_fraction(a.meta, bytes_ptr(header), header.size(), idx); });
            }, "header"_a, "item_indexes"_a, "Fraction of the chunk's blocks the items touch (-1 if partial is not possible).")
        .def("blosc_decode_items", [](const ZarrArray& a, nb::bytes header,
                                      const std::vector<std::pair<int64_t, nb::bytes>>& ranges, nb::object items,
                                      bool mask_fill) {
                auto idx = import_indexes(items, "item_indexes");
                return guarded([&] {
                    gta::zarr::OutColumn col;
                    {
                        std::vector<gta::zarr::Piece> pieces;
                        for (const auto& r : ranges) pieces.push_back({r.first, bytes_ptr(r.second), r.second.size()});
                        const uint8_t* hp = bytes_ptr(header);
                        const size_t hn = header.size();
                        nb::gil_scoped_release release;
                        col = gta::zarr::make_column(a.meta, gta::zarr::blosc_decode_items(a.meta, hp, hn, std::move(pieces), idx),
                                                     mask_fill);
                    }
                    return to_arrow(std::move(col));
                });
            }, "header"_a, "ranges"_a, "item_indexes"_a, "mask_fill"_a = false,
            "Decode items (flat C-order indexes into the chunk, or inner chunk when sharded) from fetched (offset, bytes) pieces.");
}
