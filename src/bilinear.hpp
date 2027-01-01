#ifndef BILINEAR_H_INCLUDED
#define BILINEAR_H_INCLUDED

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <numeric>
#include <stdexcept>
#include <vector>

#include "nearestindex.hpp"

// The grid points and weights of a bilinear interpolation in latitude and longitude, shared by GRIB, Zarr and tables.
//
// The grid is a list of points in rows of constant latitude, one row after the other: regular and reduced lat / lon and
// Gaussian grids (the rows of a reduced grid have different lengths). A value is interpolated linearly in longitude
// along the rows either side of the location, then linearly in latitude between the two, so a field which is linear in
// latitude and longitude is reproduced exactly. For a regular grid this is the usual bilinear interpolation.
//
//  * longitudes are circular: a row which goes round the globe has no edge, also over the antimeridian
//  * a step much wider than its surroundings (the outside of a regional grid, rows or points left out) is not a cell
//  * poleward of the last row of a grid which goes round the globe, the value is that row's at the longitude
//  * a location without a cell around it gets no points
class BilinearGrid
{
    public:
        struct Point {
            int64_t index;    // position in lats / lons
            double distance;  // km
            double weight;    // > 0, the weights of a location sum to 1
        };

        // Keeps the pointers. Throws std::invalid_argument if the points are not in rows of constant latitude.
        BilinearGrid(const double* lats, const double* lons, size_t n, double radiusKm)
            : _lons(lons), _radiusKm(radiusKm) {
            for (size_t begin = 0; begin < n;) {
                size_t end = begin + 1;
                while (end < n && lats[end] == lats[begin]) {
                    ++end;
                }
                if (end - begin < 2 || !std::isfinite(lats[begin])) {
                    unsupported();
                }
                _rows.push_back({lats[begin], begin, end, false, {}, {}, 0.0});
                begin = end;
            }
            if (_rows.size() > 1 && _rows.front().lat > _rows.back().lat) {
                std::reverse(_rows.begin(), _rows.end());
            }
            for (size_t r = 1; r < _rows.size(); ++r) {
                if (!(_rows[r].lat > _rows[r - 1].lat)) {
                    unsupported();
                }
                _steps.push_back(_rows[r].lat - _rows[r - 1].lat);
            }
            _medianStep = median(_steps);
        }

        // Appends the points of a location to `out`, nearest first
        void query(double lat, double lon, std::vector<Point>& out) {
            if (_rows.empty() || !std::isfinite(lat) || !std::isfinite(lon) || std::fabs(lat) > 90.0) {
                return;
            }
            const size_t first = out.size();
            const double lon360 = circular(lon);
            const size_t above = static_cast<size_t>(
                std::lower_bound(_rows.begin(), _rows.end(), lat, [](const Row& row, double v) { return row.lat < v; }) -
                _rows.begin());
            bool found = false;
            if (above < _rows.size() && _rows[above].lat == lat) {
                found = addRow(above, lon360, 1.0, out);
            } else if (above == 0 || above == _rows.size()) {
                const size_t edge = above == 0 ? 0 : above - 1;
                const bool poleward = (above == 0) == (_rows[edge].lat < 0.0);
                found = (std::fabs(lat - _rows[edge].lat) <= kSnap * _medianStep ||
                         (poleward && goesRound(row(edge)))) &&
                        addRow(edge, lon360, 1.0, out);
            } else if (!isHole(_steps, above - 1, _medianStep, false)) {
                const double t = (lat - _rows[above - 1].lat) / _steps[above - 1];
                found = addRow(above - 1, lon360, 1.0 - t, out) && addRow(above, lon360, t, out);
            }
            if (!found) {
                out.resize(first);
                return;
            }
            const double qlon = normaliseLongitude360(lon);
            for (size_t i = first; i < out.size(); ++i) {
                out[i].distance = sphericalDistanceKm(_radiusKm, qlon, lat, _lons[out[i].index], latOf(out[i].index));
            }
            std::sort(out.begin() + static_cast<std::ptrdiff_t>(first), out.end(), [](const Point& a, const Point& b) {
                return a.distance != b.distance ? a.distance < b.distance : a.index < b.index;
            });
        }

    private:
        struct Row {
            double lat;
            size_t begin, end;
            bool ready;                  // the rest is filled in on first use
            std::vector<int64_t> order;  // the points by longitude (0..360)
            std::vector<double> steps;   // steps[i]: from point i to the next, the last one back to the first
            double medianStep;
        };

        // A location this fraction of a step outside the grid is on its edge: the coordinates of a message are rounded
        static constexpr double kSnap = 0.01;
        static constexpr double kHole = 1.5;

        [[noreturn]] static void unsupported() {
            throw std::invalid_argument(
                "bilinear interpolation needs a regular or reduced lat / lon or Gaussian grid (points in rows of constant "
                "latitude); projected, rotated and unstructured grids are not supported: use interpolate=\"idw\" with "
                "neighbours=4 (with_h3: method=\"idw\")");
        }

        static double circular(double lon) {
            const double x = lon - std::floor(lon / 360.0) * 360.0;
            return x >= 360.0 ? 0.0 : x;
        }

        static double median(std::vector<double> v) {
            if (v.empty()) {
                return 0.0;
            }
            const auto mid = v.begin() + static_cast<std::ptrdiff_t>((v.size() - 1) / 2);
            std::nth_element(v.begin(), mid, v.end());
            return *mid;
        }

        // Wider than usual and than a step next to it (so the smoothly changing steps of a stretched axis are cells)
        static bool isHole(const std::vector<double>& steps, size_t i, double usual, bool circle) {
            if (!(steps[i] > kHole * usual)) {
                return false;
            }
            const size_t n = steps.size();
            double beside = steps[i];
            if (i > 0 || circle) {
                beside = std::min(beside, steps[(i + n - 1) % n]);
            }
            if (i + 1 < n || circle) {
                beside = std::min(beside, steps[(i + 1) % n]);
            }
            return steps[i] > kHole * beside;
        }

        double latOf(int64_t index) const {
            // only used for points of the one or two rows of a query
            for (const size_t r : _used) {
                if (static_cast<size_t>(index) >= _rows[r].begin && static_cast<size_t>(index) < _rows[r].end) {
                    return _rows[r].lat;
                }
            }
            return std::nan("");
        }

        Row& row(size_t r) {
            Row& row = _rows[r];
            if (!row.ready) {
                row.order.resize(row.end - row.begin);
                std::iota(row.order.begin(), row.order.end(), static_cast<int64_t>(row.begin));
                for (const int64_t i : row.order) {
                    if (!std::isfinite(_lons[i])) {
                        unsupported();
                    }
                }
                std::sort(row.order.begin(), row.order.end(), [&](int64_t a, int64_t b) {
                    const double x = circular(_lons[a]), y = circular(_lons[b]);
                    return x != y ? x < y : a < b;
                });
                // the same meridian twice (0 and 360): one of them is enough
                row.order.erase(std::unique(row.order.begin(), row.order.end(),
                                            [&](int64_t a, int64_t b) { return circular(_lons[a]) == circular(_lons[b]); }),
                                row.order.end());
                const size_t n = row.order.size();
                for (size_t i = 0; i < n; ++i) {
                    const double here = circular(_lons[row.order[i]]);
                    const double next = circular(_lons[row.order[(i + 1) % n]]) + (i + 1 == n ? 360.0 : 0.0);
                    row.steps.push_back(next - here);
                }
                row.medianStep = median(row.steps);
                row.ready = true;
            }
            return row;
        }

        static bool goesRound(const Row& row) {
            if (row.steps.size() < 3) {
                return false;
            }
            for (size_t i = 0; i < row.steps.size(); ++i) {
                if (isHole(row.steps, i, row.medianStep, true)) {
                    return false;
                }
            }
            return true;
        }

        // The point or two points of row r around a longitude, their weights times `weight`. False: none around it.
        bool addRow(size_t r, double lon360, double weight, std::vector<Point>& out) {
            const Row& points = row(r);
            _used[1] = _used[0];
            _used[0] = r;
            const size_t n = points.order.size();
            const size_t after = static_cast<size_t>(
                std::upper_bound(points.order.begin(), points.order.end(), lon360,
                                 [&](double v, int64_t i) { return v < circular(_lons[i]); }) -
                points.order.begin());
            const size_t i = (after + n - 1) % n;
            const size_t j = (i + 1) % n;
            const double step = points.steps[i];
            double offset = lon360 - circular(_lons[points.order[i]]);
            if (offset < 0.0) {
                offset += 360.0;
            }
            double t = offset / step;
            if (offset != 0.0 && (n < 3 ? step >= 180.0 : isHole(points.steps, i, points.medianStep, true))) {
                if (offset <= kSnap * points.medianStep) {
                    t = 0.0;
                } else if (step - offset <= kSnap * points.medianStep) {
                    t = 1.0;
                } else {
                    return false;
                }
            }
            // a point without weight is left out, so its value does not matter when it is missing
            if (weight * (1.0 - t) > 0.0) {
                out.push_back({points.order[i], 0.0, weight * (1.0 - t)});
            }
            if (weight * t > 0.0) {
                out.push_back({points.order[j], 0.0, weight * t});
            }
            return true;
        }

        const double* _lons;
        double _radiusKm;
        std::vector<Row> _rows;  // south to north
        std::vector<double> _steps;
        double _medianStep = 0.0;
        size_t _used[2] = {0, 0};
};

#endif /*BILINEAR_H_INCLUDED*/
