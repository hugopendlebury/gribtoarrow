#include "zarr/meta.hpp"

#include <cmath>
#include <cstdlib>
#include <cstring>
#include <limits>
#include <sstream>
#include <stdexcept>

#include <nlohmann/json.hpp>

namespace gta::zarr {

using json = nlohmann::json;

namespace {

[[noreturn]] void fail(const std::string& msg) { throw std::runtime_error("zarr metadata: " + msg); }

float bits_to_float(uint32_t b) {
    float f;
    std::memcpy(&f, &b, 4);
    return f;
}
uint32_t float_to_bits(float f) {
    uint32_t b;
    std::memcpy(&b, &f, 4);
    return b;
}

std::vector<int64_t> int_list(const json& j, const char* what) {
    if (!j.is_array()) fail(std::string(what) + " must be a list of integers");
    std::vector<int64_t> out;
    for (const auto& v : j) {
        if (!v.is_number_integer()) fail(std::string(what) + " must be a list of integers");
        out.push_back(v.get<int64_t>());
    }
    return out;
}

DType parse_v2_dtype(const json& j, bool& big_endian) {
    if (!j.is_string()) fail("only simple (non-structured) dtypes are supported, got " + j.dump());
    const std::string s = j.get<std::string>();
    size_t pos = 0;
    big_endian = false;
    if (!s.empty() && (s[0] == '<' || s[0] == '>' || s[0] == '|' || s[0] == '=')) {
        big_endian = s[0] == '>';
        pos = 1;
    }
    if (pos >= s.size()) fail("unsupported dtype \"" + s + "\"");
    DType d;
    const char kind = s[pos];
    if (kind != 'f' && kind != 'i' && kind != 'u' && kind != 'b') {
        fail("unsupported dtype \"" + s + "\" (only float, int, uint and bool are supported)");
    }
    d.kind = kind;
    char* end = nullptr;
    const long size = std::strtol(s.c_str() + pos + 1, &end, 10);
    if (end == s.c_str() + pos + 1 || *end != '\0') fail("unsupported dtype \"" + s + "\"");
    d.size = static_cast<int>(size);
    const bool ok = (kind == 'f' && (size == 2 || size == 4 || size == 8)) ||
                    ((kind == 'i' || kind == 'u') && (size == 1 || size == 2 || size == 4 || size == 8)) ||
                    (kind == 'b' && size == 1);
    if (!ok) fail("unsupported dtype \"" + s + "\"");
    if (d.size == 1) big_endian = false;
    return d;
}

DType parse_v3_dtype(const json& j) {
    std::string s;
    if (j.is_string()) s = j.get<std::string>();
    else if (j.is_object() && j.contains("name") && j["name"].is_string()) s = j["name"].get<std::string>();
    else fail("data_type must be a string");
    DType d;
    if (s == "bool") { d.kind = 'b'; d.size = 1; }
    else if (s == "int8") { d.kind = 'i'; d.size = 1; }
    else if (s == "int16") { d.kind = 'i'; d.size = 2; }
    else if (s == "int32") { d.kind = 'i'; d.size = 4; }
    else if (s == "int64") { d.kind = 'i'; d.size = 8; }
    else if (s == "uint8") { d.kind = 'u'; d.size = 1; }
    else if (s == "uint16") { d.kind = 'u'; d.size = 2; }
    else if (s == "uint32") { d.kind = 'u'; d.size = 4; }
    else if (s == "uint64") { d.kind = 'u'; d.size = 8; }
    else if (s == "float16") { d.kind = 'f'; d.size = 2; }
    else if (s == "float32") { d.kind = 'f'; d.size = 4; }
    else if (s == "float64") { d.kind = 'f'; d.size = 8; }
    else fail("unsupported data_type \"" + s + "\"");
    return d;
}

void put_le(FillValue& f, uint64_t v, int size) {
    for (int i = 0; i < size; i++) f.bytes[i] = static_cast<uint8_t>(v >> (8 * i));
}

void set_float_fill(FillValue& f, const DType& dt, double d) {
    f.as_double = d;
    if (dt.size == 8) {
        uint64_t b;
        std::memcpy(&b, &d, 8);
        put_le(f, b, 8);
    } else if (dt.size == 4) {
        put_le(f, float_to_bits(static_cast<float>(d)), 4);
    } else {
        put_le(f, float_to_half(static_cast<float>(d)), 2);
    }
}

FillValue parse_fill(const json& j, const DType& dt) {
    FillValue f;
    if (j.is_null()) return f;
    f.is_null = false;
    if (dt.kind == 'f') {
        if (j.is_number()) {
            set_float_fill(f, dt, j.get<double>());
        } else if (j.is_boolean()) {
            set_float_fill(f, dt, j.get<bool>() ? 1.0 : 0.0);
        } else if (j.is_string()) {
            const std::string s = j.get<std::string>();
            if (s == "NaN") set_float_fill(f, dt, std::numeric_limits<double>::quiet_NaN());
            else if (s == "Infinity" || s == "+Infinity") set_float_fill(f, dt, std::numeric_limits<double>::infinity());
            else if (s == "-Infinity") set_float_fill(f, dt, -std::numeric_limits<double>::infinity());
            else if (s.size() > 2 && s[0] == '0' && (s[1] == 'x' || s[1] == 'X')) {
                // raw IEEE bits, big-endian hex of the value
                char* end = nullptr;
                const uint64_t bits = std::strtoull(s.c_str() + 2, &end, 16);
                if (*end != '\0') fail("invalid fill_value " + j.dump());
                put_le(f, bits, dt.size);
                f.as_double = dt.size == 8 ? [&] { double d; std::memcpy(&d, &bits, 8); return d; }()
                              : dt.size == 4 ? static_cast<double>(bits_to_float(static_cast<uint32_t>(bits)))
                                             : static_cast<double>(half_to_float(static_cast<uint16_t>(bits)));
            } else {
                char* end = nullptr;
                const double d = std::strtod(s.c_str(), &end);
                if (end == s.c_str() || *end != '\0') fail("invalid fill_value " + j.dump());
                set_float_fill(f, dt, d);
            }
        } else {
            fail("invalid fill_value " + j.dump());
        }
        return f;
    }
    // integers and bool
    bool neg = false;
    uint64_t mag = 0;
    if (j.is_boolean()) {
        mag = j.get<bool>() ? 1 : 0;
    } else if (j.is_number_unsigned()) {
        mag = j.get<uint64_t>();
    } else if (j.is_number_integer()) {
        const int64_t v = j.get<int64_t>();
        neg = v < 0;
        mag = neg ? 0 - static_cast<uint64_t>(v) : static_cast<uint64_t>(v);
    } else if (j.is_number_float()) {
        const double d = j.get<double>();
        if (std::isnan(d) || d != std::floor(d)) fail("fill_value " + j.dump() + " is not an integer");
        neg = d < 0;
        mag = static_cast<uint64_t>(std::fabs(d));
    } else if (j.is_string()) {
        const std::string s = j.get<std::string>();
        char* end = nullptr;
        if (!s.empty() && s[0] == '-') {
            const long long v = std::strtoll(s.c_str(), &end, 10);
            neg = true;
            mag = 0 - static_cast<uint64_t>(v);
        } else {
            mag = std::strtoull(s.c_str(), &end, 0);
        }
        if (s.empty() || *end != '\0') fail("invalid fill_value " + j.dump());
    } else {
        fail("invalid fill_value " + j.dump());
    }
    const uint64_t raw = neg ? 0 - mag : mag;
    put_le(f, raw, dt.size);
    f.as_int = static_cast<int64_t>(raw);
    f.as_uint = raw;
    f.as_double = neg ? -static_cast<double>(mag) : static_cast<double>(mag);
    return f;
}

std::string join_ints(const std::vector<int64_t>& v) {
    std::ostringstream o;
    o << "[";
    for (size_t i = 0; i < v.size(); i++) o << (i ? "," : "") << v[i];
    o << "]";
    return o.str();
}

bool is_array_array(CodecKind k) { return k == CodecKind::Transpose; }
bool is_array_bytes(CodecKind k) { return k == CodecKind::Bytes || k == CodecKind::Sharding; }

void validate_chain(const Chain& c, const char* where) {
    int stage = 0;  // 0 array->array, 1 array->bytes seen,
    int ab = 0;
    for (const auto& codec : c.codecs) {
        if (is_array_array(codec.kind)) {
            if (stage != 0) fail(std::string(where) + ": array->array codec after the array->bytes codec");
        } else if (is_array_bytes(codec.kind)) {
            if (stage != 0) fail(std::string(where) + ": more than one array->bytes codec");
            if (codec.kind == CodecKind::Sharding && &codec != &c.codecs.front()) {
                fail(std::string(where) + ": sharding_indexed after an array->array codec is not supported");
            }
            stage = 1;
            ab++;
        } else if (stage != 1) {
            fail(std::string(where) + ": bytes->bytes codec before the array->bytes codec");
        }
    }
    if (ab != 1) fail(std::string(where) + ": exactly one array->bytes codec (bytes or sharding_indexed) is required");
}

Chain parse_v3_chain(const json& codecs, const DType& dt, size_t ndim, const char* where);

Codec parse_v3_codec(const json& entry, const DType& dt, size_t ndim) {
    std::string name;
    json cfg = json::object();
    if (entry.is_string()) {
        name = entry.get<std::string>();
    } else if (entry.is_object() && entry.contains("name") && entry["name"].is_string()) {
        name = entry["name"].get<std::string>();
        if (entry.contains("configuration") && entry["configuration"].is_object()) cfg = entry["configuration"];
    } else {
        fail("invalid codec entry " + entry.dump());
    }
    Codec c;
    if (name == "bytes") {
        c.kind = CodecKind::Bytes;
        std::string endian = cfg.value("endian", std::string("little"));
        if (endian != "little" && endian != "big") fail("bytes codec: invalid endian \"" + endian + "\"");
        c.big_endian = endian == "big" && dt.size > 1;
        c.description = "bytes(" + endian + ")";
    } else if (name == "transpose") {
        c.kind = CodecKind::Transpose;
        const json ord = cfg.contains("order") ? cfg["order"] : json("C");
        if (ord.is_string()) {
            for (size_t i = 0; i < ndim; i++) c.order.push_back(static_cast<int>(ord == "F" ? ndim - 1 - i : i));
            if (ord != "C" && ord != "F") fail("transpose: invalid order " + ord.dump());
        } else {
            for (auto v : int_list(ord, "transpose order")) c.order.push_back(static_cast<int>(v));
        }
        std::vector<bool> seen(ndim, false);
        if (c.order.size() != ndim) fail("transpose order must have one entry per dimension");
        for (int o : c.order) {
            if (o < 0 || static_cast<size_t>(o) >= ndim || seen[o]) fail("transpose order is not a permutation");
            seen[o] = true;
        }
        std::ostringstream d;
        d << "transpose(";
        for (size_t i = 0; i < c.order.size(); i++) d << (i ? "," : "") << c.order[i];
        d << ")";
        c.description = d.str();
    } else if (name == "blosc") {
        c.kind = CodecKind::Blosc;
        std::ostringstream d;
        d << "blosc(" << cfg.value("cname", std::string("?")) << ",cl" << (cfg.contains("clevel") ? cfg["clevel"].dump() : "?");
        if (cfg.contains("shuffle")) d << "," << (cfg["shuffle"].is_string() ? cfg["shuffle"].get<std::string>() : cfg["shuffle"].dump());
        d << ")";
        c.description = d.str();
    } else if (name == "zstd") {
        c.kind = CodecKind::Zstd;
        c.description = "zstd(level=" + (cfg.contains("level") ? cfg["level"].dump() : std::string("?")) + ")";
    } else if (name == "gzip") {
        c.kind = CodecKind::Gzip;
        c.description = "gzip(level=" + (cfg.contains("level") ? cfg["level"].dump() : std::string("?")) + ")";
    } else if (name == "crc32c") {
        c.kind = CodecKind::Crc32c;
        c.description = "crc32c";
    } else if (name == "sharding_indexed") {
        c.kind = CodecKind::Sharding;
        if (!cfg.contains("chunk_shape")) fail("sharding_indexed: chunk_shape is required");
        c.inner_shape = int_list(cfg["chunk_shape"], "sharding chunk_shape");
        if (c.inner_shape.size() != ndim) fail("sharding_indexed: chunk_shape has the wrong number of dimensions");
        for (auto v : c.inner_shape) if (v <= 0) fail("sharding_indexed: chunk_shape must be positive");
        if (!cfg.contains("codecs")) fail("sharding_indexed: codecs is required");
        c.inner = std::make_shared<Chain>(parse_v3_chain(cfg["codecs"], dt, ndim, "sharding inner codecs"));
        DType u64;
        u64.kind = 'u';
        u64.size = 8;
        if (cfg.contains("index_codecs")) {
            c.index_chain = std::make_shared<Chain>(parse_v3_chain(cfg["index_codecs"], u64, ndim + 1, "sharding index codecs"));
        } else {
            json d = json::array({json{{"name", "bytes"}, {"configuration", {{"endian", "little"}}}}, json{{"name", "crc32c"}}});
            c.index_chain = std::make_shared<Chain>(parse_v3_chain(d, u64, ndim + 1, "sharding index codecs"));
        }
        const std::string loc = cfg.value("index_location", std::string("end"));
        if (loc != "end" && loc != "start") fail("sharding_indexed: invalid index_location \"" + loc + "\"");
        c.index_at_end = loc == "end";
        c.description = "sharding_indexed(inner=[" + c.inner->describe() + "], index=[" + c.index_chain->describe() +
                        "], index_location=" + loc + ")";
    } else {
        fail("unsupported codec \"" + name + "\"");
    }
    return c;
}

Chain parse_v3_chain(const json& codecs, const DType& dt, size_t ndim, const char* where) {
    if (!codecs.is_array()) fail(std::string(where) + " must be a list");
    Chain chain;
    for (const auto& e : codecs) chain.codecs.push_back(parse_v3_codec(e, dt, ndim));
    validate_chain(chain, where);
    return chain;
}

void finish_sharding(ArrayMeta& m) {
    for (size_t i = 0; i < m.chain.codecs.size(); i++) {
        const Codec& c = m.chain.codecs[i];
        if (c.kind != CodecKind::Sharding) continue;
        m.sharded = true;
        m.inner_chunks = c.inner_shape;
        for (size_t d = 0; d < m.chunks.size(); d++) {
            if (m.chunks[d] % c.inner_shape[d] != 0) {
                fail("the shard shape must be a multiple of the inner chunk shape");
            }
        }
    }
}

ArrayMeta parse_v2(const json& j) {
    ArrayMeta m;
    m.zarr_format = 2;
    if (j.value("zarr_format", 2) != 2) fail("zarr_format is not 2");
    if (!j.contains("shape") || !j.contains("chunks") || !j.contains("dtype")) fail(".zarray needs shape, chunks and dtype");
    m.shape = int_list(j["shape"], "shape");
    m.chunks = int_list(j["chunks"], "chunks");
    if (m.shape.size() != m.chunks.size()) fail("shape and chunks have different lengths");
    for (auto v : m.chunks) if (v <= 0) fail("chunks must be positive");
    bool big = false;
    m.dtype = parse_v2_dtype(j["dtype"], big);
    m.fill = parse_fill(j.contains("fill_value") ? j["fill_value"] : json(nullptr), m.dtype);
    const std::string order = j.value("order", std::string("C"));
    if (order != "C" && order != "F") fail("invalid order \"" + order + "\"");
    m.order = order[0];
    if (j.contains("dimension_separator") && j["dimension_separator"].is_string()) {
        m.separator = j["dimension_separator"].get<std::string>();
        if (m.separator != "." && m.separator != "/") fail("invalid dimension_separator \"" + m.separator + "\"");
    }
    const size_t nd = m.shape.size();
    if (m.order == 'F' && nd > 1) {
        Codec t;
        t.kind = CodecKind::Transpose;
        std::ostringstream d;
        d << "transpose(F:";
        for (size_t i = 0; i < nd; i++) {
            t.order.push_back(static_cast<int>(nd - 1 - i));
            d << (i ? "," : "") << nd - 1 - i;
        }
        d << ")";
        t.description = d.str();
        m.chain.codecs.push_back(t);
    }
    Codec b;
    b.kind = CodecKind::Bytes;
    b.big_endian = big;
    b.description = std::string("bytes(") + (big ? "big" : "little") + ")";
    m.chain.codecs.push_back(b);
    if (j.contains("filters") && !j["filters"].is_null()) {
        if (!j["filters"].is_array()) fail("filters must be a list or null");
        for (const auto& f : j["filters"]) {
            const std::string id = f.is_object() ? f.value("id", std::string()) : std::string();
            if (id == "shuffle") {
                Codec c;
                c.kind = CodecKind::ShuffleFilter;
                c.elementsize = f.value("elementsize", 4);
                c.description = "shuffle(" + std::to_string(c.elementsize) + ")";
                m.chain.codecs.push_back(c);
            } else {
                fail("unsupported v2 filter \"" + id + "\" (only shuffle is supported)");
            }
        }
    }
    if (j.contains("compressor") && !j["compressor"].is_null()) {
        const json& c = j["compressor"];
        const std::string id = c.is_object() ? c.value("id", std::string()) : std::string();
        Codec cd;
        if (id == "blosc") {
            cd.kind = CodecKind::Blosc;
            cd.description = "blosc(" + c.value("cname", std::string("?")) + ",cl" + std::to_string(c.value("clevel", 0)) + ")";
        } else if (id == "zstd") {
            cd.kind = CodecKind::Zstd;
            cd.description = "zstd";
        } else if (id == "zlib") {
            cd.kind = CodecKind::Zlib;
            cd.description = "zlib";
        } else if (id == "gzip") {
            cd.kind = CodecKind::Gzip;
            cd.description = "gzip";
        } else {
            fail("unsupported v2 compressor \"" + id + "\" (supported: blosc, zstd, zlib, gzip, none)");
        }
        m.chain.codecs.push_back(cd);
    }
    return m;
}

ArrayMeta parse_v3(const json& j) {
    ArrayMeta m;
    m.zarr_format = 3;
    if (j.value("zarr_format", 3) != 3) fail("zarr_format is not 3");
    if (j.contains("node_type") && j["node_type"] != "array") fail("node_type is not \"array\"");
    for (const char* key : {"shape", "data_type", "chunk_grid", "codecs"}) {
        if (!j.contains(key)) fail(std::string("zarr.json is missing \"") + key + "\"");
    }
    m.shape = int_list(j["shape"], "shape");
    m.dtype = parse_v3_dtype(j["data_type"]);
    const json& grid = j["chunk_grid"];
    if (!grid.is_object() || grid.value("name", std::string()) != "regular" || !grid.contains("configuration") ||
        !grid["configuration"].contains("chunk_shape")) {
        fail("only the regular chunk_grid is supported, got " + grid.dump());
    }
    m.chunks = int_list(grid["configuration"]["chunk_shape"], "chunk_shape");
    if (m.chunks.size() != m.shape.size()) fail("shape and chunk_shape have different lengths");
    for (auto v : m.chunks) if (v <= 0) fail("chunk_shape must be positive");
    // chunk key encoding
    m.key_v3_default = true;
    m.separator = "/";
    if (j.contains("chunk_key_encoding")) {
        const json& e = j["chunk_key_encoding"];
        const std::string name = e.is_object() ? e.value("name", std::string("default")) : std::string("default");
        if (name == "default") m.key_v3_default = true;
        else if (name == "v2") { m.key_v3_default = false; m.separator = "."; }
        else fail("unsupported chunk_key_encoding \"" + name + "\"");
        if (e.is_object() && e.contains("configuration") && e["configuration"].contains("separator")) {
            m.separator = e["configuration"]["separator"].get<std::string>();
            if (m.separator != "." && m.separator != "/") fail("invalid chunk key separator \"" + m.separator + "\"");
        }
    }
    m.fill = parse_fill(j.contains("fill_value") ? j["fill_value"] : json(nullptr), m.dtype);
    if (j.contains("dimension_names") && !j["dimension_names"].is_null()) {
        std::vector<std::optional<std::string>> names;
        for (const auto& n : j["dimension_names"]) {
            if (n.is_null()) names.emplace_back(std::nullopt);
            else names.emplace_back(n.get<std::string>());
        }
        if (names.size() != m.shape.size()) fail("dimension_names has the wrong length");
        m.dimension_names = std::move(names);
    }
    if (j.contains("storage_transformers") && j["storage_transformers"].is_array() && !j["storage_transformers"].empty()) {
        fail("storage_transformers are not supported");
    }
    m.chain = parse_v3_chain(j["codecs"], m.dtype, m.shape.size(), "codecs");
    finish_sharding(m);
    return m;
}

}  // namespace

std::string DType::name() const {
    if (kind == 'b') return "bool";
    const char* base = kind == 'f' ? "float" : kind == 'i' ? "int" : "uint";
    return std::string(base) + std::to_string(size * 8);
}

std::string Chain::describe() const {
    std::string out;
    for (const auto& c : codecs) {
        if (!out.empty()) out += " > ";
        out += c.description;
    }
    return out;
}

int64_t shape_size(const std::vector<int64_t>& shape) {
    int64_t n = 1;
    for (auto v : shape) n *= v;
    return n;
}

float half_to_float(uint16_t h) {
    const uint32_t sign = (h & 0x8000u) << 16;
    uint32_t exp = (h >> 10) & 0x1Fu;
    uint32_t man = h & 0x3FFu;
    if (exp == 0) {
        if (man == 0) return bits_to_float(sign);
        // subnormal: normalise
        int e = -1;
        do { e++; man <<= 1; } while (!(man & 0x400u));
        return bits_to_float(sign | ((127 - 15 - e) << 23) | ((man & 0x3FFu) << 13));
    }
    if (exp == 31) return bits_to_float(sign | 0x7F800000u | (man << 13));
    return bits_to_float(sign | ((exp + 112) << 23) | (man << 13));
}

uint16_t float_to_half(float f) {
    const uint32_t b = float_to_bits(f);
    const uint32_t sign = (b >> 16) & 0x8000u;
    const int32_t exp = static_cast<int32_t>((b >> 23) & 0xFF) - 127 + 15;
    uint32_t man = b & 0x7FFFFFu;
    if (((b >> 23) & 0xFF) == 0xFF) return static_cast<uint16_t>(sign | 0x7C00u | (man ? 0x200u : 0));
    if (exp >= 31) return static_cast<uint16_t>(sign | 0x7C00u);
    if (exp <= 0) {
        if (exp < -10) return static_cast<uint16_t>(sign);
        man |= 0x800000u;
        const int shift = 14 - exp;
        uint32_t half = man >> shift;
        const uint32_t rem = man & ((1u << shift) - 1), mid = 1u << (shift - 1);
        if (rem > mid || (rem == mid && (half & 1))) half++;
        return static_cast<uint16_t>(sign | half);
    }
    uint32_t half = (static_cast<uint32_t>(exp) << 10) | (man >> 13);
    const uint32_t rem = man & 0x1FFFu;
    if (rem > 0x1000u || (rem == 0x1000u && (half & 1))) half++;
    return static_cast<uint16_t>(sign | half);
}

ArrayMeta ArrayMeta::from_json(const std::string& text, int zarr_format) {
    json j;
    try {
        j = json::parse(text);
        if (!j.is_object()) fail("metadata is not a JSON object");
        if (zarr_format == 2) return parse_v2(j);
        if (zarr_format == 3) return parse_v3(j);
    } catch (const json::exception& e) {
        fail(std::string("invalid metadata: ") + e.what());
    }
    fail("zarr_format must be 2 or 3");
}

int64_t ArrayMeta::chunk_elements() const { return shape_size(chunks); }

std::vector<int64_t> ArrayMeta::chunk_grid_shape() const {
    std::vector<int64_t> g(shape.size());
    for (size_t i = 0; i < g.size(); i++) g[i] = (shape[i] + chunks[i] - 1) / chunks[i];
    return g;
}

std::string ArrayMeta::chunk_key(const std::vector<int64_t>& coords) const {
    if (coords.size() != shape.size()) throw std::runtime_error("chunk_key: expected " + std::to_string(shape.size()) + " coordinates");
    std::string key = key_v3_default ? "c" : "";
    for (size_t i = 0; i < coords.size(); i++) {
        if (coords[i] < 0) throw std::runtime_error("chunk_key: negative chunk coordinate");
        if (key_v3_default || i > 0) key += separator;
        key += std::to_string(coords[i]);
    }
    if (coords.empty() && !key_v3_default) key = "0";
    return key;
}

const Chain* ArrayMeta::blosc_partial_chain() const {
    const Chain* c = &chain;
    if (sharded) {
        if (chain.codecs.size() != 1) return nullptr;
        c = chain.codecs[0].inner.get();
    }
    const auto& v = c->codecs;
    if (v.size() < 2 || v.size() > 3) return nullptr;
    if (v[0].kind != CodecKind::Bytes || v[1].kind != CodecKind::Blosc) return nullptr;
    if (v.size() == 3 && v[2].kind != CodecKind::Crc32c) return nullptr;
    return c;
}

}  // namespace gta::zarr
