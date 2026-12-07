#pragma once

// Point in polygon test for gribtoarrow.shapes (docs/plans/shapes.md sections 3 and 4).
//
// The result must be bit identical to gribtoarrow/shapes.py::_reference_contains, so:
//  - the crossing expression is exactly `px < x1 + (py - y1) * (x2 - x1) / (y2 - y1)`, with the edges directed
//    v[k] -> v[k + 1] (the closing edge last -> first), and
//  - floating point contraction (FMA) must be off. clang honours the pragma below; CMake also passes
//    -ffp-contract=off for every source that includes this header (gcc ignores the pragma).
// Both public paths (`contains`: latitude bands, `containsRegular`: one scanline per latitude row) use the same
// edge test and the same candidate longitudes, so they agree with each other and with the reference.

#pragma STDC FP_CONTRACT OFF

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <vector>

class PolygonSet
{
    public:
        // The GeoArrow native MultiPolygon layout: `x` / `y` vertices (rings are implicitly closed),
        // `ringOffsets` (rings -> vertices), `partOffsets` (polygons -> rings, exterior first) and
        // `shapeOffsets` (shapes -> polygons). The offsets arrays have one more entry than they have items.
        PolygonSet(std::vector<double> x, std::vector<double> y, std::vector<int64_t> ringOffsets,
                   std::vector<int64_t> partOffsets, std::vector<int64_t> shapeOffsets)
            : x_(std::move(x)), y_(std::move(y)), ringOffsets_(std::move(ringOffsets)),
              partOffsets_(std::move(partOffsets)), shapeOffsets_(std::move(shapeOffsets))
        {
            validate();
            build();
        }

        size_t numShapes() const { return shapes_.size(); }

        // Appends the members of every shape (in shape order) among the points (lats[i], lons[i]), in point order.
        void contains(const double* lats, const double* lons, size_t n, std::vector<uint32_t>& shapeIds,
                      std::vector<int64_t>& pointIndex) const
        {
            std::vector<double> py(n);
            std::vector<Candidates> cands(n);
            for (size_t i = 0; i < n; ++i) {
                py[i] = clampLat(lats[i]);
                cands[i] = candidates(lons[i]);
            }
            for (size_t s = 0; s < shapes_.size(); ++s) {
                const Shape& shape = shapes_[s];
                for (size_t i = 0; i < n; ++i) {
                    const double y = py[i];
                    if (!(y >= shape.miny && y <= shape.maxy)) {
                        continue;  // also drops NaN
                    }
                    const Candidates& c = cands[i];
                    const size_t band = shape.band(y);
                    bool hit = false;
                    for (int k = 0; k < c.count && !hit; ++k) {
                        const double px = c.px[k];
                        if (px < shape.minx || px > shape.maxx) {
                            continue;
                        }
                        hit = bandContains(shape, band, px, y);
                    }
                    if (hit) {
                        shapeIds.push_back(static_cast<uint32_t>(s));
                        pointIndex.push_back(static_cast<int64_t>(i));
                    }
                }
            }
        }

        // The same for the grid latAxis x lonAxis. The point index is i * nlon + j when `latMajor` (the latitude
        // varies slowest), else j * nlat + i, for the latitude i and the longitude j.
        void containsRegular(const double* latAxis, size_t nlat, const double* lonAxis, size_t nlon, bool latMajor,
                             std::vector<uint32_t>& shapeIds, std::vector<int64_t>& pointIndex) const
        {
            std::vector<Candidates> cands(nlon);
            for (size_t j = 0; j < nlon; ++j) {
                cands[j] = candidates(lonAxis[j]);
            }
            std::vector<size_t> columns;
            std::vector<uint8_t> marked;
            std::vector<Crossing> crossings;
            std::vector<size_t> partStart;
            std::vector<int64_t> found;
            for (size_t s = 0; s < shapes_.size(); ++s) {
                const Shape& shape = shapes_[s];
                // the columns having a candidate in the x range of the shape
                columns.clear();
                for (size_t j = 0; j < nlon; ++j) {
                    const Candidates& c = cands[j];
                    for (int k = 0; k < c.count; ++k) {
                        if (!(c.px[k] < shape.minx || c.px[k] > shape.maxx)) {
                            columns.push_back(j);
                            break;
                        }
                    }
                }
                if (columns.empty()) {
                    continue;
                }
                found.clear();
                for (size_t i = 0; i < nlat; ++i) {
                    const double y = clampLat(latAxis[i]);
                    if (!(y >= shape.miny && y <= shape.maxy)) {
                        continue;
                    }
                    rowCrossings(shape, y, crossings, partStart);
                    if (crossings.empty()) {
                        continue;
                    }
                    for (const size_t j : columns) {
                        const Candidates& c = cands[j];
                        bool hit = false;
                        for (int k = 0; k < c.count && !hit; ++k) {
                            const double px = c.px[k];
                            if (px < shape.minx || px > shape.maxx) {
                                continue;
                            }
                            for (size_t p = 0; p + 1 < partStart.size() && !hit; ++p) {
                                // crossings of the part p, sorted: those with px < x are the ones after the last <= px
                                const auto first = crossings.begin() + static_cast<std::ptrdiff_t>(partStart[p]);
                                const auto last = crossings.begin() + static_cast<std::ptrdiff_t>(partStart[p + 1]);
                                const auto above = std::upper_bound(first, last, px, [](double v, const Crossing& e) {
                                    return v < e.x;
                                });
                                hit = ((last - above) & 1) != 0;
                            }
                        }
                        if (hit) {
                            found.push_back(latMajor ? static_cast<int64_t>(i * nlon + j)
                                                     : static_cast<int64_t>(j * nlat + i));
                        }
                    }
                }
                if (!latMajor) {
                    std::sort(found.begin(), found.end());
                }
                // latMajor: rows ascend and the columns of a row ascend, so `found` is already sorted
                shapeIds.insert(shapeIds.end(), found.size(), static_cast<uint32_t>(s));
                pointIndex.insert(pointIndex.end(), found.begin(), found.end());
            }
        }

    private:
        struct Candidates
        {
            double px[3];
            int count = 0;
        };

        struct Edge
        {
            double x1, y1, x2, y2;
            uint32_t part;  // index of the polygon within its shape
        };

        struct Crossing
        {
            double x;
            uint32_t part;
        };

        // The latitude band index of one shape: equal bands over [miny, maxy], the edges of each band in
        // `edges[bandStart[b] .. bandStart[b + 1])`, ordered by part.
        struct Shape
        {
            double minx = 0, miny = 0, maxx = 0, maxy = 0;
            size_t bands = 1;
            double inverseHeight = 0;
            std::vector<size_t> bandStart;
            std::vector<Edge> edges;

            size_t band(double y) const
            {
                const double t = (y - miny) * inverseHeight;
                if (!(t > 0)) {
                    return 0;
                }
                if (t >= static_cast<double>(bands)) {
                    return bands - 1;
                }
                return static_cast<size_t>(t);
            }
        };

        static double clampLat(double lat)
        {
            if (std::isnan(lat)) {
                return lat;
            }
            const double low = -90.0 + 1e-9, high = 90.0 - 1e-9;
            return lat < low ? low : (lat > high ? high : lat);
        }

        // Python's ((lon + 180.0) % 360.0) - 180.0, then the three candidate longitudes. Non finite longitudes
        // are never inside.
        static Candidates candidates(double lon)
        {
            Candidates c;
            if (!std::isfinite(lon)) {
                return c;
            }
            double m = std::fmod(lon + 180.0, 360.0);
            if (m != 0.0 && m < 0.0) {
                m += 360.0;
            }
            const double px0 = m - 180.0;
            c.px[0] = px0;
            c.px[1] = px0 + 360.0;
            c.px[2] = px0 - 360.0;
            c.count = 3;
            return c;
        }

        // The edge test of the plan; keep the operand order.
        static inline bool crosses(const Edge& e, double px, double py)
        {
            return (e.y1 > py) != (e.y2 > py) && px < e.x1 + (py - e.y1) * (e.x2 - e.x1) / (e.y2 - e.y1);
        }

        static inline bool spans(const Edge& e, double py) { return (e.y1 > py) != (e.y2 > py); }

        static inline double crossingX(const Edge& e, double py)
        {
            return e.x1 + (py - e.y1) * (e.x2 - e.x1) / (e.y2 - e.y1);
        }

        // Even odd per part, the union over the parts.
        static bool bandContains(const Shape& shape, size_t band, double px, double py)
        {
            const Edge* it = shape.edges.data() + shape.bandStart[band];
            const Edge* end = shape.edges.data() + shape.bandStart[band + 1];
            while (it != end) {
                const uint32_t part = it->part;
                bool inside = false;
                for (; it != end && it->part == part; ++it) {
                    if (crosses(*it, px, py)) {
                        inside = !inside;
                    }
                }
                if (inside) {
                    return true;
                }
            }
            return false;
        }

        // Sorted crossing abscissae of the row `py`, grouped by part: part p is
        // crossings[partStart[p] .. partStart[p + 1]) (only parts with a crossing are listed).
        static void rowCrossings(const Shape& shape, double py, std::vector<Crossing>& crossings,
                                 std::vector<size_t>& partStart)
        {
            crossings.clear();
            partStart.clear();
            const size_t band = shape.band(py);
            const Edge* it = shape.edges.data() + shape.bandStart[band];
            const Edge* end = shape.edges.data() + shape.bandStart[band + 1];
            while (it != end) {
                const uint32_t part = it->part;
                const size_t begin = crossings.size();
                for (; it != end && it->part == part; ++it) {
                    if (spans(*it, py)) {
                        crossings.push_back({crossingX(*it, py), part});
                    }
                }
                if (crossings.size() != begin) {
                    partStart.push_back(begin);
                    std::sort(crossings.begin() + static_cast<std::ptrdiff_t>(begin), crossings.end(),
                              [](const Crossing& a, const Crossing& b) { return a.x < b.x; });
                }
            }
            partStart.push_back(crossings.size());
        }

        void validate() const
        {
            auto bad = [](const char* what) { throw std::invalid_argument(what); };
            if (x_.size() != y_.size()) {
                bad("x and y must have the same length");
            }
            if (ringOffsets_.empty() || partOffsets_.empty() || shapeOffsets_.empty()) {
                bad("the offsets arrays must have at least one entry");
            }
            auto check = [&](const std::vector<int64_t>& offsets, int64_t limit, const char* what) {
                if (offsets.front() != 0 || offsets.back() != limit) {
                    bad(what);
                }
                for (size_t i = 1; i < offsets.size(); ++i) {
                    if (offsets[i] < offsets[i - 1]) {
                        bad(what);
                    }
                }
            };
            check(ringOffsets_, static_cast<int64_t>(x_.size()), "ring_offsets do not match the coordinates");
            check(partOffsets_, static_cast<int64_t>(ringOffsets_.size()) - 1, "part_offsets do not match ring_offsets");
            check(shapeOffsets_, static_cast<int64_t>(partOffsets_.size()) - 1,
                  "shape_offsets do not match part_offsets");
        }

        void build()
        {
            const size_t numShapes = shapeOffsets_.size() - 1;
            shapes_.resize(numShapes);
            for (size_t s = 0; s < numShapes; ++s) {
                Shape& shape = shapes_[s];
                std::vector<Edge> all;
                double minx = std::numeric_limits<double>::infinity(), miny = minx;
                double maxx = -minx, maxy = -minx;
                for (int64_t p = shapeOffsets_[s]; p < shapeOffsets_[s + 1]; ++p) {
                    const uint32_t part = static_cast<uint32_t>(p - shapeOffsets_[s]);
                    for (int64_t r = partOffsets_[p]; r < partOffsets_[p + 1]; ++r) {
                        const int64_t lo = ringOffsets_[r], hi = ringOffsets_[r + 1];
                        if (hi <= lo) {
                            continue;
                        }
                        double x1 = x_[hi - 1], y1 = y_[hi - 1];
                        for (int64_t k = lo; k < hi; ++k) {
                            const double x2 = x_[k], y2 = y_[k];
                            minx = std::min(minx, x2);
                            maxx = std::max(maxx, x2);
                            miny = std::min(miny, y2);
                            maxy = std::max(maxy, y2);
                            if (y1 != y2) {  // a horizontal edge never crosses
                                all.push_back({x1, y1, x2, y2, part});
                            }
                            x1 = x2;
                            y1 = y2;
                        }
                    }
                }
                shape.minx = minx;
                shape.miny = miny;
                shape.maxx = maxx;
                shape.maxy = maxy;
                size_t bands = std::min<size_t>(1024, std::max<size_t>(1, all.size() / 8));
                const double height = maxy - miny;
                const double inverse = static_cast<double>(bands) / height;
                if (!(height > 0) || !std::isfinite(inverse)) {
                    bands = 1;
                    shape.inverseHeight = 0;
                } else {
                    shape.inverseHeight = inverse;
                }
                shape.bands = bands;
                // two passes: count the edges of each band, then fill (edges stay ordered by part)
                shape.bandStart.assign(bands + 1, 0);
                for (const Edge& e : all) {
                    const auto [a, b] = bandRange(shape, e);
                    for (size_t k = a; k <= b; ++k) {
                        ++shape.bandStart[k + 1];
                    }
                }
                for (size_t k = 0; k < bands; ++k) {
                    shape.bandStart[k + 1] += shape.bandStart[k];
                }
                shape.edges.resize(shape.bandStart[bands]);
                std::vector<size_t> next(shape.bandStart.begin(), shape.bandStart.end() - 1);
                for (const Edge& e : all) {
                    const auto [a, b] = bandRange(shape, e);
                    for (size_t k = a; k <= b; ++k) {
                        shape.edges[next[k]++] = e;
                    }
                }
            }
        }

        static std::pair<size_t, size_t> bandRange(const Shape& shape, const Edge& e)
        {
            const double lo = std::min(e.y1, e.y2), hi = std::max(e.y1, e.y2);
            return {shape.band(lo), shape.band(hi)};
        }

        std::vector<double> x_, y_;
        std::vector<int64_t> ringOffsets_, partOffsets_, shapeOffsets_;
        std::vector<Shape> shapes_;
};
