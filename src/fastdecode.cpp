// Compiled without floating point contraction (see CMakeLists.txt): a fused multiply-add would change the last bit.
#include "fastdecode.hpp"

#include <cstring>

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
    };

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
                    // Template 5.0 is 21 bytes
                    if (representation != nullptr || size < 21 || bigEndian(section + 9, 2) != 0) return false;
                    representation = section;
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
        return true;
    }

}

bool fastdecode::decodeSimple(const uint8_t* msg, size_t length, double missing, double* out, size_t n) {
    if (msg == nullptr || length < 20 || std::memcmp(msg, "GRIB", 4) != 0 ||
        std::memcmp(msg + length - 4, "7777", 4) != 0) {
        return false;
    }
    Packed packed;
    const bool located = msg[7] == 1   ? locateGrib1(msg, length, n, packed)
                         : msg[7] == 2 ? locateGrib2(msg, length, n, packed)
                                       : false;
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
    // The integer at position i. It spans at most 7 + 32 bits, so 8 bytes always hold it.
    const auto packedInteger = [=](size_t i) {
        const size_t bit = i * bits;
        const size_t byte = bit >> 3;
        const size_t left = dataLength - byte;
        const uint64_t word = left >= 8 ? bigEndian64(data + byte)
                                        : bigEndian(data + byte, static_cast<int>(left)) << (64 - 8 * left);
        return word << (bit & 7) >> (64 - bits);
    };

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
