#ifndef CANDIDATES_H_INCLUDED
#define CANDIDATES_H_INCLUDED

#include <cmath>
#include <cstdint>
#include <cstring>
#include <memory>
#include <vector>

#include "arrowdata.hpp"

// Per field choice among the cached candidate grid points of each location (the k nearest within max_distance,
// nearest first, computed once per grid). Shared by GRIB and Zarr, so both formats pick the same cells.
//
// For location i the candidates are offsets[i] .. offsets[i + 1]; candidate c is grid point idx[c] at dist[c] km and
// its coordinates and value are gridLat / gridLon / values [idx[c]]. A value is null if it is NaN or equals
// missingValue (pass NaN for none).
//
//  * valid = false: the first `k` candidates are taken, null values included (a masked neighbour is a null value)
//  * valid = true : the first `k` candidates with a value
//  * idw = false  : one row per neighbour taken (rank 1..k), or a single null row (rank 1) with no neighbour
//  * idw = true   : one row per location: inverse distance squared weighted mean of the non null values taken, with
//                   the distance / coordinates of the nearest of those; the value of a neighbour at distance 0 as is.
//                   Neighbours taken but all null (masked): a null value at the nearest of them (a masked point, as
//                   without idw); no neighbour taken: a null row without coordinates
//  * weight given : one row per location, as for idw: the mean of its candidates (all of them: `k` is not used) with
//                   these weights (bilinear interpolation, see bilinear.hpp). valid = false: null, at the nearest
//                   candidate, if any of them is null. valid = true: the mean of those with a value.
struct Selection
{
    std::vector<int64_t> location;   // position of the location (0 .. n - 1) of each row
    std::vector<double> distance, latitude, longitude, value;
    std::vector<uint8_t> hasNeighbour, hasValue;
    std::vector<int32_t> rank;
};

inline Selection selectCandidates(size_t n, const int64_t* offsets, const int32_t* idx, const double* dist,
                                  const double* gridLat, const double* gridLon, const double* values,
                                  double missingValue, size_t k, bool valid, bool idw,
                                  const double* weight = nullptr) {
    Selection out;
    out.location.reserve(n);
    const bool mean = idw || weight;
    auto isNull = [&](double v) { return std::isnan(v) || v == missingValue; };
    auto push = [&](int64_t location, int32_t rank, bool has, double d, double lat, double lon, double v, bool ok) {
        out.location.push_back(location);
        out.rank.push_back(rank);
        out.hasNeighbour.push_back(has);
        out.hasValue.push_back(ok);
        out.distance.push_back(has ? d : 0.0);
        out.latitude.push_back(has ? lat : 0.0);
        out.longitude.push_back(has ? lon : 0.0);
        out.value.push_back(ok ? v : 0.0);
    };
    for (size_t i = 0; i < n; ++i) {
        size_t taken = 0;
        double sumW = 0.0, sumWV = 0.0;
        int64_t first = -1;    // the nearest neighbour taken with a value
        int64_t nearest = -1;  // the nearest neighbour taken
        bool exact = false, incomplete = false;
        double exactValue = 0.0;
        for (int64_t c = offsets[i]; c < offsets[i + 1] && (weight || taken < k); ++c) {
            const double v = values[idx[c]];
            const bool ok = !isNull(v);
            if (valid && !ok) {
                continue;
            }
            ++taken;
            if (nearest < 0) {
                nearest = c;
            }
            if (mean) {
                if (!ok) {
                    incomplete = true;
                    continue;
                }
                if (first < 0) {
                    first = c;
                }
                if (weight) {
                    sumW += weight[c];
                    sumWV += weight[c] * v;
                    continue;
                }
                if (dist[c] <= 0.0) {
                    if (!exact) {
                        exact = true;
                        exactValue = v;
                    }
                    continue;
                }
                const double w = 1.0 / (dist[c] * dist[c]);
                sumW += w;
                sumWV += w * v;
            } else {
                push(static_cast<int64_t>(i), static_cast<int32_t>(taken), true, dist[c], gridLat[idx[c]],
                     gridLon[idx[c]], v, ok);
            }
        }
        if (mean) {
            if (nearest >= 0 && (first < 0 || (weight && incomplete))) {
                push(static_cast<int64_t>(i), 1, true, dist[nearest], gridLat[idx[nearest]], gridLon[idx[nearest]], 0,
                     false);
            } else if (first < 0) {
                push(static_cast<int64_t>(i), 1, false, 0, 0, 0, 0, false);
            } else {
                push(static_cast<int64_t>(i), 1, true, dist[first], gridLat[idx[first]], gridLon[idx[first]],
                     exact ? exactValue : sumWV / sumW, true);
            }
        } else if (taken == 0) {
            push(static_cast<int64_t>(i), 1, false, 0, 0, 0, 0, false);
        }
    }
    return out;
}

inline std::shared_ptr<std::vector<uint8_t>> packBits(const std::vector<uint8_t>& flags, int64_t& nulls) {
    auto bits = std::make_shared<std::vector<uint8_t>>((flags.size() + 7) / 8, 0);
    nulls = 0;
    for (size_t i = 0; i < flags.size(); ++i) {
        if (flags[i]) {
            (*bits)[i >> 3] |= static_cast<uint8_t>(1u << (i & 7));
        } else {
            ++nulls;
        }
    }
    return bits;
}

// The columns of a selection: row_index, distance, nearestlatitude, nearestlongitude, value and (withRank) rank.
// `rows` maps a location position to the row_index (null: the position itself).
inline std::shared_ptr<ArrowData> selectionToArrow(Selection&& s, const std::vector<int64_t>* rows, bool withRank) {
    const int64_t length = static_cast<int64_t>(s.location.size());
    auto data = std::make_shared<ArrowData>(length);
    auto rowIndex = std::make_shared<std::vector<int64_t>>(std::move(s.location));
    if (rows) {
        for (auto& r : *rowIndex) {
            r = (*rows)[r];
        }
    }
    data->addInt64s("row_index", std::move(rowIndex));
    auto doubles = [&](const char* name, const std::vector<double>& v, const std::vector<uint8_t>& valid) {
        auto bytes = std::make_shared<std::vector<uint8_t>>(v.size() * sizeof(double));
        if (!v.empty()) {
            std::memcpy(bytes->data(), v.data(), bytes->size());
        }
        int64_t nulls = 0;
        auto bits = packBits(valid, nulls);
        data->addRaw(name, NANOARROW_TYPE_DOUBLE, std::move(bytes), std::move(bits), nulls);
    };
    doubles("distance", s.distance, s.hasNeighbour);
    doubles("nearestlatitude", s.latitude, s.hasNeighbour);
    doubles("nearestlongitude", s.longitude, s.hasNeighbour);
    doubles("value", s.value, s.hasValue);
    if (withRank) {
        auto bytes = std::make_shared<std::vector<uint8_t>>(s.rank.size() * sizeof(int32_t));
        if (!s.rank.empty()) {
            std::memcpy(bytes->data(), s.rank.data(), bytes->size());
        }
        data->addRaw("rank", NANOARROW_TYPE_INT32, std::move(bytes));
    }
    return data;
}

#endif /*CANDIDATES_H_INCLUDED*/
