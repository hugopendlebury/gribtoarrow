// Compiled without floating point contraction (see CMakeLists.txt): a fused multiply-add would change the last bit.
#include "fastdecode.hpp"

#include <cstring>
#include <limits>

namespace {

    uint64_t bigEndian(const uint8_t* p, int bytes) {
        uint64_t x = 0;
        while (bytes-- > 0) {
            x = x << 8 | *p++;
        }
        return x;
    }

    // Compilers turn this into one load and a byte swap
    inline uint64_t bigEndian64(const uint8_t* p) {
        return uint64_t(p[0]) << 56 | uint64_t(p[1]) << 48 | uint64_t(p[2]) << 40 | uint64_t(p[3]) << 32 |
               uint64_t(p[4]) << 24 | uint64_t(p[5]) << 16 | uint64_t(p[6]) << 8 | uint64_t(p[7]);
    }

    // GRIB keeps the sign in the top bit (not two's complement)
    int signMagnitude16(const uint8_t* p) {
        const int x = static_cast<int>(bigEndian(p, 2));
        return x & 0x8000 ? -(x & 0x7fff) : x;
    }

    // One multiplication or division at a time, as ecCodes does it: std::pow and 1 / 10^n differ in the last bit for
    // some n (1 / 10^6 is the first)
    double power(double base, int n) {
        double x = 1.0;
        for (; n > 0; --n) {
            x *= base;
        }
        for (; n < 0; ++n) {
            x /= base;
        }
        return x;
    }

    // IBM System/360 single precision: the reference value of GRIB1
    double ibmFloat(const uint8_t* p) {
        const double mantissa = static_cast<double>(bigEndian(p + 1, 3));
        const double x = mantissa * power(16.0, (p[0] & 0x7f) - 70);
        return p[0] & 0x80 ? -x : x;
    }

    double ieeeFloat(const uint8_t* p) {
        const uint32_t bits = static_cast<uint32_t>(bigEndian(p, 4));
        float x;
        static_assert(sizeof(x) == sizeof(bits), "float must be IEEE single precision");
        std::memcpy(&x, &bits, sizeof(x));
        return x;
    }

    // value = (reference + X * 2^binaryScale) * 10^-decimalScale, X being `bits` wide and packed end to end
    struct Packed {
        const uint8_t* data = nullptr;
        size_t dataLength = 0;
        size_t count = 0;                // the number of values stored
        const uint8_t* mask = nullptr;   // one bit per grid point, null without a bitmap
        double reference = 0.0;
        int binaryScale = 0;
        int decimalScale = 0;
        unsigned bits = 0;
        const uint8_t* representation = nullptr;  // section 5 (GRIB2)
        size_t representationLength = 0;
        unsigned packing = 0;                     // its template: 0 is simple, 2 and 3 are complex
    };

    // The `bits` (1 - 32) bits at position `bit`, which must be inside the data. They span at most 7 + 32 bits, so
    // 8 bytes always hold them.
    inline uint64_t bitField(const uint8_t* data, size_t dataLength, size_t bit, unsigned bits) {
        const size_t byte = bit >> 3;
        const size_t left = dataLength - byte;
        const uint64_t word = left >= 8 ? bigEndian64(data + byte)
                                        : bigEndian(data + byte, static_cast<int>(left)) << (64 - 8 * left);
        return word << (bit & 7) >> (64 - bits);
    }

    bool locateGrib1(const uint8_t* msg, size_t length, size_t n, Packed& packed) {
        const size_t end = length - 4;
        // A length with the top bit set is ECMWF's convention for messages over 8 MiB
        const uint64_t declared = bigEndian(msg + 4, 3);
        if ((declared & 0x800000) != 0 || declared != length || end < 8 + 28) {
            return false;
        }
        const uint8_t* pds = msg + 8;
        const bool hasGrid = pds[7] & 0x80;
        const bool hasBitmap = pds[7] & 0x40;
        size_t at = 8 + bigEndian(pds, 3);
        if (hasGrid) {
            if (at > end || end - at < 3) {
                return false;
            }
            at += bigEndian(msg + at, 3);
        }
        if (hasBitmap) {
            if (at > end || end - at < 6) {
                return false;
            }
            const uint8_t* bms = msg + at;
            const size_t size = bigEndian(bms, 3);
            // Octets 5 - 6 refer to a predefined bitmap, which is not in the message
            if (size < 6 || size > end - at || bigEndian(bms + 4, 2) != 0) {
                return false;
            }
            const size_t bitsHeld = (size - 6) * 8;
            if (bms[3] > bitsHeld || bitsHeld - bms[3] != n) {
                return false;
            }
            packed.mask = bms + 6;
            at += size;
        }
        if (at > end || end - at < 11) {
            return false;
        }
        const uint8_t* bds = msg + at;
        const size_t size = bigEndian(bds, 3);
        // The flags in the high half byte: spherical harmonics, complex packing, integer values, more flags
        if (size < 11 || size > end - at || (bds[3] & 0xf0) != 0) {
            return false;
        }
        packed.bits = bds[10];
        packed.data = bds + 11;
        packed.dataLength = size - 11;
        const size_t unused = bds[3] & 0x0f;
        if (packed.bits == 0 || unused > packed.dataLength * 8) {
            return false;
        }
        packed.count = (packed.dataLength * 8 - unused) / packed.bits;
        packed.reference = ibmFloat(bds + 6);
        packed.binaryScale = signMagnitude16(bds + 4);
        packed.decimalScale = signMagnitude16(pds + 26);
        return true;
    }

    bool locateGrib2(const uint8_t* msg, size_t length, size_t n, Packed& packed) {
        const size_t end = length - 4;
        if (bigEndian64(msg + 8) != length) {
            return false;
        }
        const uint8_t *grid = nullptr, *representation = nullptr, *bitmap = nullptr, *data = nullptr;
        size_t bitmapLength = 0;
        for (size_t at = 16; at < end;) {
            if (end - at < 5) {
                return false;
            }
            const uint8_t* section = msg + at;
            const size_t size = bigEndian(section, 4);
            if (size < 5 || size > end - at) {
                return false;
            }
            // A section which is repeated belongs to another field of the message
            switch (section[4]) {
                case 3:
                    if (grid != nullptr || size < 14) return false;
                    grid = section;
                    break;
                case 5:
                    // Template 5.0 is 21 bytes, the others start with the same fields
                    if (representation != nullptr || size < 21) return false;
                    representation = section;
                    packed.representationLength = size;
                    break;
                case 6:
                    if (bitmap != nullptr || size < 6) return false;
                    bitmap = section;
                    bitmapLength = size - 6;
                    break;
                case 7:
                    if (data != nullptr) return false;
                    data = section + 5;
                    packed.dataLength = size - 5;
                    break;
                default:
                    break;
            }
            at += size;
        }
        if (grid == nullptr || representation == nullptr || bitmap == nullptr || data == nullptr ||
            bigEndian(grid + 6, 4) != n) {
            return false;
        }
        if (bitmap[5] == 0) {
            if (n > bitmapLength * 8) {
                return false;
            }
            packed.mask = bitmap + 6;
        } else if (bitmap[5] != 255) {
            return false;  // a predefined bitmap, or that of an earlier field
        }
        packed.data = data;
        packed.count = bigEndian(representation + 5, 4);
        packed.reference = ieeeFloat(representation + 11);
        packed.binaryScale = signMagnitude16(representation + 15);
        packed.decimalScale = signMagnitude16(representation + 17);
        packed.bits = representation[19];
        packed.representation = representation;
        packed.packing = static_cast<unsigned>(bigEndian(representation + 9, 2));
        return true;
    }

    bool locate(const uint8_t* msg, size_t length, size_t n, Packed& packed) {
        if (msg == nullptr || length < 20 || std::memcmp(msg, "GRIB", 4) != 0 ||
            std::memcmp(msg + length - 4, "7777", 4) != 0) {
            return false;
        }
        return msg[7] == 1   ? locateGrib1(msg, length, n, packed)
               : msg[7] == 2 ? locateGrib2(msg, length, n, packed)
                             : false;
    }

    size_t bitsSet(uint64_t x) {
        x -= (x >> 1) & 0x5555555555555555;
        x = (x & 0x3333333333333333) + ((x >> 2) & 0x3333333333333333);
        x = (x + (x >> 4)) & 0x0f0f0f0f0f0f0f0f;
        return static_cast<size_t>((x * 0x0101010101010101) >> 56);
    }

    // The bits set in mask from bit `from` up to (not including) bit `to`
    size_t bitsSet(const uint8_t* mask, size_t from, size_t to) {
        size_t count = 0;
        for (; from < to && (from & 7) != 0; ++from) {
            count += (mask[from >> 3] >> (7 - (from & 7))) & 1;
        }
        for (; to - from >= 64; from += 64) {
            count += bitsSet(bigEndian64(mask + (from >> 3)));
        }
        for (; from < to; ++from) {
            count += (mask[from >> 3] >> (7 - (from & 7))) & 1;
        }
        return count;
    }

    // The points wanted, in the order of the stored values. Points under a bitmap get `missing` as they are passed.
    class Points {
    public:
        static constexpr size_t NONE = std::numeric_limits<size_t>::max();

        Points(const int* indexes, const uint32_t* order, size_t m, const uint8_t* mask, double missing, double* out)
            : indexes(indexes), order(order), m(m), mask(mask), missing(missing), out(out) {
            advance();
        }

        // The position among the stored values of the next point, or NONE
        size_t wanted() const { return want; }

        // The value of that point (several locations can share it). Returns the next position.
        size_t put(double value) {
            const int point = indexes[order[next]];
            do {
                out[order[next++]] = value;
            } while (next < m && indexes[order[next]] == point);
            advance();
            return want;
        }

    private:
        void advance() {
            for (; next < m; ++next) {
                const size_t point = static_cast<size_t>(indexes[order[next]]);
                if (mask == nullptr) {
                    want = point;
                    return;
                }
                if ((mask[point >> 3] >> (7 - (point & 7))) & 1) {
                    stored += bitsSet(mask, counted, point);
                    counted = point;
                    want = stored;
                    return;
                }
                out[order[next]] = missing;
            }
            want = NONE;
        }

        const int* indexes;
        const uint32_t* order;
        size_t m;
        const uint8_t* mask;
        double missing;
        double* out;
        size_t next = 0;
        size_t want = NONE;
        size_t counted = 0;  // the grid points before this one have `stored` values
        size_t stored = 0;
    };

    // Bit fields one after the other
    struct BitStream {
        const uint8_t* data;
        size_t length;
        size_t at = 0;

        uint64_t next(unsigned bits) {
            if (bits == 0) {
                return 0;
            }
            const uint64_t x = bitField(data, length, at, bits);
            at += bits;
            return x;
        }
    };

    // Groups of integers, each with its own reference, width and length; with spatial differencing they are first or
    // second order differences, so every one is needed for those after it.
    template <typename Value>
    bool streamComplex(const Packed& packed, const Value& value, Points& points) {
        const uint8_t* section = packed.representation;
        const bool differences = packed.packing == 3;
        // Octet 23: missing values in the data itself
        if (packed.representationLength < (differences ? 49u : 47u) || section[22] != 0) {
            return false;
        }
        const size_t groups = bigEndian(section + 31, 4);
        const uint64_t referenceWidth = section[35];
        const unsigned widthBits = section[36];
        const uint64_t referenceLength = bigEndian(section + 37, 4);
        const uint64_t lengthIncrement = section[41];
        const uint64_t lastLength = bigEndian(section + 42, 4);
        const unsigned lengthBits = section[46];
        const unsigned diffOrder = differences ? section[47] : 0;
        const unsigned octets = differences ? section[48] : 0;
        if (widthBits > 32 || lengthBits > 32 || (differences && (diffOrder < 1 || diffOrder > 2 || octets < 1 || octets > 4))) {
            return false;
        }

        const size_t descriptors = differences ? (diffOrder + 1) * octets : 0;
        const size_t widthsAt = descriptors + (groups * packed.bits + 7) / 8;
        const size_t lengthsAt = widthsAt + (groups * widthBits + 7) / 8;
        const size_t valuesAt = lengthsAt + (groups * lengthBits + 7) / 8;
        if (valuesAt > packed.dataLength) {
            return false;
        }
        BitStream references{packed.data + descriptors, widthsAt - descriptors};
        BitStream widths{packed.data + widthsAt, lengthsAt - widthsAt};
        BitStream lengths{packed.data + lengthsAt, valuesAt - lengthsAt};
        BitStream values{packed.data + valuesAt, packed.dataLength - valuesAt};

        // Unsigned arithmetic wraps like the signed one of ecCodes does in practice, but is defined
        uint64_t first[2] = {0, 0};
        uint64_t bias = 0;
        if (differences) {
            for (unsigned i = 0; i < diffOrder; ++i) {
                first[i] = bigEndian(packed.data + i * octets, static_cast<int>(octets));
            }
            const uint64_t raw = bigEndian(packed.data + diffOrder * octets, static_cast<int>(octets));
            const uint64_t sign = uint64_t(1) << (8 * octets - 1);
            bias = raw & sign ? 0 - (raw & (sign - 1)) : raw;
        }

        const auto put = [&](uint64_t x) { return points.put(value(static_cast<double>(static_cast<int64_t>(x)))); };
        size_t want = points.wanted();
        size_t at = 0;
        uint64_t last = 0, beforeLast = 0;
        for (size_t group = 0; group < groups; ++group) {
            const uint64_t reference = references.next(packed.bits);
            const uint64_t width = widths.next(widthBits) + referenceWidth;
            uint64_t size = lengths.next(lengthBits) * lengthIncrement + referenceLength;
            if (group + 1 == groups) {
                size = lastLength;
            }
            if (width > 32 || size > packed.count - at || size * width > values.length * 8 - values.at) {
                return false;
            }
            const unsigned bits = static_cast<unsigned>(width);
            const size_t stop = at + size;
            if (!differences || want == Points::NONE) {  // no value needs those before it
                const size_t start = values.at;
                while (want < stop) {
                    values.at = start + (want - at) * bits;
                    want = put(reference + values.next(bits));
                }
                values.at = start + size * bits;
                at = stop;
                continue;
            }
            for (; at < stop && at < diffOrder; ++at) {  // the first ones are in the descriptors
                values.next(bits);
                beforeLast = last;
                last = first[at];
                if (at == want) {
                    want = put(last);
                }
            }
            const uint64_t add = reference + bias;
            if (diffOrder == 1) {
                for (; at < stop; ++at) {
                    last += values.next(bits) + add;
                    if (at == want) {
                        want = put(last);
                    }
                }
            } else {
                for (; at < stop; ++at) {
                    const uint64_t x = values.next(bits) + add + 2 * last - beforeLast;
                    beforeLast = last;
                    last = x;
                    if (at == want) {
                        want = put(x);
                    }
                }
            }
        }
        return at == packed.count;
    }

}

bool fastdecode::decodeSimple(const uint8_t* msg, size_t length, double missing, double* out, size_t n) {
    Packed packed;
    const bool located = locate(msg, length, n, packed) && packed.packing == 0;
    const unsigned bits = packed.bits;
    if (!located || bits == 0 || bits > 32 || packed.count > packed.dataLength * 8 / bits ||
        (packed.mask == nullptr && packed.count != n)) {
        return false;
    }

    const uint8_t* data = packed.data;
    const size_t dataLength = packed.dataLength;
    const double reference = packed.reference;
    const double scale = power(2.0, packed.binaryScale);
    const double factor = power(10.0, -packed.decimalScale);
    const auto value = [=](uint64_t x) { return (static_cast<double>(x) * scale + reference) * factor; };
    const auto packedInteger = [=](size_t i) { return bitField(data, dataLength, i * bits, bits); };

    if (packed.mask != nullptr) {
        const uint8_t* mask = packed.mask;
        const size_t count = packed.count;
        size_t next = 0;
        for (size_t i = 0; i < n; ++i) {
            if ((mask[i >> 3] >> (7 - (i & 7))) & 1) {
                if (next == count) {
                    return false;
                }
                out[i] = value(packedInteger(next++));
            } else {
                out[i] = missing;
            }
        }
        return next == count;
    }
    // Whole bytes: loops simple enough for the compiler to vectorise
    if (bits == 8) {
        for (size_t i = 0; i < n; ++i) {
            out[i] = value(data[i]);
        }
    } else if (bits == 16) {
        for (size_t i = 0; i < n; ++i) {
            out[i] = value(uint32_t(data[2 * i]) << 8 | data[2 * i + 1]);
        }
    } else if (bits == 24) {
        for (size_t i = 0; i < n; ++i) {
            out[i] = value(uint32_t(data[3 * i]) << 16 | uint32_t(data[3 * i + 1]) << 8 | data[3 * i + 2]);
        }
    } else {
        for (size_t i = 0; i < n; ++i) {
            out[i] = value(packedInteger(i));
        }
    }
    return true;
}

bool fastdecode::decodeAt(const uint8_t* msg, size_t length, double missing, const int* indexes, const uint32_t* order,
                          size_t m, double* out, size_t n) {
    Packed packed;
    if (m == 0 || indexes[order[0]] < 0 || static_cast<size_t>(indexes[order[m - 1]]) >= n ||
        !locate(msg, length, n, packed)) {
        return false;
    }
    const unsigned bits = packed.bits;
    const bool simple = packed.packing == 0;
    if ((!simple && packed.packing != 2 && packed.packing != 3) || bits > 32 ||
        packed.count != (packed.mask == nullptr ? n : bitsSet(packed.mask, 0, n)) ||
        (simple && bits != 0 && packed.count > packed.dataLength * 8 / bits)) {
        return false;
    }
    Points points(indexes, order, m, packed.mask, missing, out);
    const double reference = packed.reference;
    if (bits == 0) {  // a constant field: ecCodes does not scale it
        while (points.wanted() != Points::NONE) {
            points.put(reference);
        }
        return true;
    }
    const double scale = power(2.0, packed.binaryScale);
    const double factor = power(10.0, -packed.decimalScale);
    const auto value = [=](double x) { return (x * scale + reference) * factor; };
    if (!simple) {
        return streamComplex(packed, value, points);
    }
    for (size_t at = points.wanted(); at != Points::NONE;) {
        at = points.put(value(static_cast<double>(bitField(packed.data, packed.dataLength, at * bits, bits))));
    }
    return true;
}
