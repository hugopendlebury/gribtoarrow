#pragma once
#include <cstddef>
#include <cstdint>

namespace fastdecode {

    // Decodes the values of one GRIB1 or GRIB2 message with simple packing (packingType grid_simple), with or without
    // a bitmap, into out[0..n), in the order of the ecCodes "values" array. Points missing under the bitmap become
    // `missing`. The results have the same bits as those of ecCodes.
    // Returns false, with `out` unspecified, for everything else: other packings, constant fields, more than 32 bits
    // per value, a message of several fields, a number of points other than `n`, or an inconsistent message. The
    // caller then uses ecCodes, which either decodes the message or reports what is wrong with it.
    // Never reads outside msg[0..length).
    bool decodeSimple(const uint8_t* msg, size_t length, double missing, double* out, size_t n);

}
