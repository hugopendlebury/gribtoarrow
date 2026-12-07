#pragma once

// Grid cell bounds for cells="touched" / "fraction" (docs/plans/shapes.md section 2a). Header only.
//
//  - axisEdges: the n + 1 edges of the cells of a 1-D axis (regular lat/lon, regular Gaussian latitudes):
//    midpoints between neighbours, outer edges mirrored, latitudes clamped to [-90, 90], and a global longitude
//    axis wraps (the first cell's west edge is the midpoint with the last point).
//  - curvilinearCorners: the (nj + 1) x (ni + 1) corners of a 2-D layout of centres (nj rows of ni): the mean of
//    the 4 surrounding centres, the outer corners from centres extrapolated by one row / column (the cf_xarray /
//    xESMF method). Longitudes are averaged across the antimeridian and
//    the corner longitudes are continuous (they can leave [-180, 180]).
//
// Both throw std::invalid_argument(kStructuredGridError) for input that has no usable 2-D layout.

#include <cmath>
#include <cstddef>
#include <stdexcept>
#include <vector>

namespace cellbounds {

inline const char* kStructuredGridError = "cells='touched'/'fraction' needs a structured grid; use cells='centre'";

// Edges of the cells of a strictly monotonic axis of at least 2 finite points (ascending or descending).
inline std::vector<double> axisEdges(const double* axis, size_t n, bool isLatitude)
{
    if (n < 2) {
        throw std::invalid_argument(kStructuredGridError);
    }
    const bool ascending = axis[1] > axis[0];
    for (size_t i = 0; i < n; ++i) {
        const bool ok = std::isfinite(axis[i]) && (i == 0 || (ascending ? axis[i] > axis[i - 1] : axis[i] < axis[i - 1]));
        if (!ok) {
            throw std::invalid_argument(kStructuredGridError);
        }
    }
    std::vector<double> e(n + 1);
    for (size_t i = 1; i < n; ++i) {
        e[i] = 0.5 * (axis[i - 1] + axis[i]);
    }
    e[0] = axis[0] - 0.5 * (axis[1] - axis[0]);
    e[n] = axis[n - 1] + 0.5 * (axis[n - 1] - axis[n - 2]);
    if (isLatitude) {
        for (double& v : e) {
            v = v < -90.0 ? -90.0 : (v > 90.0 ? 90.0 : v);
        }
    } else {
        // global: n cells of the mean spacing cover 360 degrees
        const double step = (axis[n - 1] - axis[0]) / static_cast<double>(n - 1);
        if (std::fabs(std::fabs(step) * static_cast<double>(n) - 360.0) <= 1e-6 * std::fabs(step) * static_cast<double>(n)) {
            const double period = ascending ? 360.0 : -360.0;
            e[0] = 0.5 * (axis[n - 1] - period + axis[0]);
            e[n] = 0.5 * (axis[n - 1] + axis[0] + period);
        }
    }
    return e;
}

// v shifted by a multiple of 360 to be within 180 of ref
inline double nearLongitude(double ref, double v)
{
    return v - 360.0 * std::floor((v - ref + 180.0) / 360.0);
}

inline void curvilinearCorners(const double* lat, const double* lon, size_t nj, size_t ni,
                               std::vector<double>& cornerLat, std::vector<double>& cornerLon)
{
    if (nj < 2 || ni < 2) {
        throw std::invalid_argument(kStructuredGridError);
    }
    // the centres padded by one extrapolated row / column on each side
    const size_t pj = nj + 2, pi = ni + 2;
    std::vector<double> la(pj * pi), lo(pj * pi);
    auto L = [&](size_t j, size_t i) -> double& { return la[j * pi + i]; };
    auto O = [&](size_t j, size_t i) -> double& { return lo[j * pi + i]; };
    for (size_t j = 0; j < nj; ++j) {
        for (size_t i = 0; i < ni; ++i) {
            L(j + 1, i + 1) = lat[j * ni + i];
            O(j + 1, i + 1) = lon[j * ni + i];
        }
    }
    auto extrapolate = [&](size_t j0, size_t i0, size_t j1, size_t i1, size_t j2, size_t i2) {
        // (j0,i0) = 2 * (j1,i1) - (j2,i2)
        L(j0, i0) = 2.0 * L(j1, i1) - L(j2, i2);
        O(j0, i0) = 2.0 * O(j1, i1) - nearLongitude(O(j1, i1), O(j2, i2));
    };
    for (size_t i = 1; i <= ni; ++i) {
        extrapolate(0, i, 1, i, 2, i);
        extrapolate(pj - 1, i, pj - 2, i, pj - 3, i);
    }
    for (size_t j = 0; j < pj; ++j) {
        extrapolate(j, 0, j, 1, j, 2);
        extrapolate(j, pi - 1, j, pi - 2, j, pi - 3);
    }
    cornerLat.assign((nj + 1) * (ni + 1), 0.0);
    cornerLon.assign((nj + 1) * (ni + 1), 0.0);
    for (size_t j = 0; j <= nj; ++j) {
        for (size_t i = 0; i <= ni; ++i) {
            const double ref = O(j, i);
            const double lons = ref + nearLongitude(ref, O(j, i + 1)) + nearLongitude(ref, O(j + 1, i)) +
                                nearLongitude(ref, O(j + 1, i + 1));
            double lats = (L(j, i) + L(j, i + 1) + L(j + 1, i) + L(j + 1, i + 1)) * 0.25;
            lats = lats < -90.0 ? -90.0 : (lats > 90.0 ? 90.0 : lats);
            cornerLat[j * (ni + 1) + i] = lats;
            cornerLon[j * (ni + 1) + i] = lons * 0.25;
        }
    }
    // make the longitudes continuous across the grid (they may leave [-180, 180]), so that the 4 corners of
    // a cell are never 360 degrees apart
    for (size_t j = 0; j <= nj; ++j) {
        for (size_t i = 0; i <= ni; ++i) {
            double& v = cornerLon[j * (ni + 1) + i];
            if (i > 0) {
                v = nearLongitude(cornerLon[j * (ni + 1) + i - 1], v);
            } else if (j > 0) {
                v = nearLongitude(cornerLon[(j - 1) * (ni + 1)], v);
            }
        }
    }
}

}  // namespace cellbounds
