#pragma once

// Point in polygon test for gribtoarrow.shapes (docs/plans/shapes.md sections 3 and 4).
//
// The result must be bit identical to gribtoarrow/shapes.py::_reference_contains, so:
//  - the crossing expression is exactly `px < x1 + (py - y1) * (x2 - x1) / (y2 - y1)`, with the edges directed
//    v[k] -> v[k + 1] (the closing edge last -> first), and
//  - floating point contraction (FMA) must be off. clang honours the pragma below; CMake also passes
//    -ffp-contract=off for src/polygons.cpp, the only source that includes this header (gcc ignores the pragma).
// Both public paths (`contains`: latitude bands, `containsRegular`: one scanline per latitude row) use the same
// edge test and the same candidate longitudes, so they agree with each other and with the reference.

#pragma STDC FP_CONTRACT OFF
#if defined(_MSC_VER) && !defined(__clang__)
// MSVC ignores the pragma above. It can fuse multiply-adds on ARM64 (and on x64 with /arch:AVX2), so turn that off too.
#pragma fp_contract(off)
#endif

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <mutex>
#include <stdexcept>
#include <utility>
#include <vector>

#include "cellbounds.hpp"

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

        // ----------------------------------------------------------------------------------------------------
        // cells="touched" / "fraction" (docs/plans/shapes.md section 2a)
        //
        // A cell is touched by a shape when the planar (lon/lat) area of the cell inside the shape is positive
        // (more than kMinFraction of the cell). `fractions` receives that area divided by the cell area, in
        // (0, 1]. Parts of a shape are summed (so overlapping parts of one shape are not a union: the sum is
        // capped at the cell area), the holes of a part are subtracted, and the cell is tried at every shift of
        // 360 degrees that overlaps the shape bbox, like the candidates of the point test.
        // Cells wholly inside get 1 without clipping and cells whose bbox misses the shape are skipped: only the
        // cells crossed by an edge of the outline are clipped. The result is sorted by shape, then point.

        static constexpr double kMinFraction = 1e-12;

        // The cells of the axes latAxis x lonAxis (strictly monotonic, see cellbounds::axisEdges). The point
        // index is as in containsRegular.
        void cellsRegular(const double* latAxis, size_t nlat, const double* lonAxis, size_t nlon, bool latMajor,
                          std::vector<uint32_t>& shapeIds, std::vector<int64_t>& pointIndex,
                          std::vector<double>& fractions) const
        {
            const std::vector<double> latEdges = cellbounds::axisEdges(latAxis, nlat, true);
            const std::vector<double> lonEdges = cellbounds::axisEdges(lonAxis, nlon, false);
            ensureClipIndex();
            struct Column
            {
                size_t j;
                double x0, x1;
                long kmin, kmax;
            };
            struct Hit
            {
                int64_t index;
                double fraction;
            };
            std::vector<Column> columns;
            std::vector<Hit> hits;
            Slab slab;
            Scratch scratch;
            for (size_t s = 0; s < shapes_.size(); ++s) {
                const Shape& shape = shapes_[s];
                columns.clear();
                for (size_t j = 0; j < nlon; ++j) {
                    const double x0 = std::min(lonEdges[j], lonEdges[j + 1]);
                    const double x1 = std::max(lonEdges[j], lonEdges[j + 1]);
                    const long kmin = static_cast<long>(std::ceil((shape.minx - x1) / 360.0));
                    const long kmax = static_cast<long>(std::floor((shape.maxx - x0) / 360.0));
                    if (kmin <= kmax) {
                        columns.push_back({j, x0, x1, kmin, kmax});
                    }
                }
                if (columns.empty()) {
                    continue;
                }
                hits.clear();
                for (size_t i = 0; i < nlat; ++i) {
                    const double ylo = std::min(latEdges[i], latEdges[i + 1]);
                    const double yhi = std::max(latEdges[i], latEdges[i + 1]);
                    if (!(yhi > shape.miny && ylo < shape.maxy)) {
                        continue;
                    }
                    prepare(s, ylo, yhi, slab);
                    if (slab.merged.empty() && !gapInside(shape, slab, 0, 0.5 * (shape.minx + shape.maxx))) {
                        continue;  // the whole row is outside
                    }
                    const double height = yhi - ylo;
                    for (const Column& c : columns) {
                        const double cellArea = (c.x1 - c.x0) * height;
                        double total = 0;
                        bool inside = false;
                        for (long k = c.kmin; k <= c.kmax && !inside; ++k) {
                            const double x0 = c.x0 + 360.0 * static_cast<double>(k);
                            const double x1 = c.x1 + 360.0 * static_cast<double>(k);
                            switch (classify(shape, slab, x0, x1)) {
                                case Cell::Out:
                                    break;
                                case Cell::In:
                                    inside = true;
                                    break;
                                case Cell::Crossing: {
                                    const double corners[8] = {x0, ylo, x1, ylo, x1, yhi, x0, yhi};
                                    total += crossingArea(slab, corners, x0, x1, cellArea, scratch);
                                    break;
                                }
                            }
                        }
                        double fraction;
                        if (inside) {
                            fraction = 1.0;
                        } else if (total > kMinFraction * cellArea) {
                            fraction = std::min(1.0, total / cellArea);
                        } else {
                            continue;
                        }
                        hits.push_back({latMajor ? static_cast<int64_t>(i * nlon + c.j)
                                                 : static_cast<int64_t>(c.j * nlat + i),
                                        fraction});
                    }
                }
                if (!latMajor) {
                    std::sort(hits.begin(), hits.end(), [](const Hit& a, const Hit& b) { return a.index < b.index; });
                }
                for (const Hit& h : hits) {
                    shapeIds.push_back(static_cast<uint32_t>(s));
                    pointIndex.push_back(h.index);
                    fractions.push_back(h.fraction);
                }
            }
        }

        // The cells of a 2-D layout (nj rows of ni cells, point index j * ni + i) with the corners
        // cornerLat / cornerLon, (nj + 1) x (ni + 1) each (cellbounds::curvilinearCorners). A cell with a non
        // finite corner is never touched.
        void cellsGrid(const double* cornerLat, const double* cornerLon, size_t nj, size_t ni,
                       std::vector<uint32_t>& shapeIds, std::vector<int64_t>& pointIndex,
                       std::vector<double>& fractions) const
        {
            ensureClipIndex();
            Slab slab;
            Scratch scratch;
            std::vector<size_t> near;
            const size_t stride = ni + 1;
            for (size_t s = 0; s < shapes_.size(); ++s) {
                const Shape& shape = shapes_[s];
                for (size_t j = 0; j < nj; ++j) {
                    for (size_t i = 0; i < ni; ++i) {
                        const size_t c4[4] = {j * stride + i, j * stride + i + 1, (j + 1) * stride + i + 1,
                                              (j + 1) * stride + i};
                        double xs[4], ys[4];
                        double bx0 = std::numeric_limits<double>::infinity(), bx1 = -bx0, by0 = bx0, by1 = -bx0;
                        for (int q = 0; q < 4; ++q) {
                            xs[q] = cornerLon[c4[q]];
                            ys[q] = cornerLat[c4[q]];
                            bx0 = std::min(bx0, xs[q]);
                            bx1 = std::max(bx1, xs[q]);
                            by0 = std::min(by0, ys[q]);
                            by1 = std::max(by1, ys[q]);
                        }
                        if (!std::isfinite(bx0 + bx1 + by0 + by1) || !(by1 > shape.miny && by0 < shape.maxy)) {
                            continue;
                        }
                        const long kmin = static_cast<long>(std::ceil((shape.minx - bx1) / 360.0));
                        const long kmax = static_cast<long>(std::floor((shape.maxx - bx0) / 360.0));
                        double corners[8];
                        for (int q = 0; q < 4; ++q) {
                            corners[2 * q] = xs[q];
                            corners[2 * q + 1] = ys[q];
                        }
                        const double cellArea = std::fabs(shoelace(corners, 4));
                        if (!(cellArea > 0)) {
                            continue;
                        }
                        double total = 0;
                        bool inside = false;
                        for (long k = kmin; k <= kmax && !inside; ++k) {
                            const double shift = 360.0 * static_cast<double>(k);
                            const double x0 = bx0 + shift, x1 = bx1 + shift;
                            if (!bboxTouchesEdges(s, x0, x1, by0, by1)) {
                                // no edge near the cell: all of it is inside or all outside
                                inside = bandContains(shape, shape.band(0.5 * (by0 + by1)), 0.5 * (x0 + x1),
                                                      0.5 * (by0 + by1));
                                continue;
                            }
                            double shifted[8];
                            for (int q = 0; q < 4; ++q) {
                                shifted[2 * q] = corners[2 * q] + shift;
                                shifted[2 * q + 1] = corners[2 * q + 1];
                            }
                            if (!(slab.valid && slab.ylo == by0 && slab.yhi == by1 && slab.shape == s)) {
                                prepare(s, by0, by1, slab);
                            }
                            total += crossingArea(slab, shifted, x0, x1, cellArea, scratch);
                        }
                        double fraction;
                        if (inside) {
                            fraction = 1.0;
                        } else if (total > kMinFraction * cellArea) {
                            fraction = std::min(1.0, total / cellArea);
                        } else {
                            continue;
                        }
                        shapeIds.push_back(static_cast<uint32_t>(s));
                        pointIndex.push_back(static_cast<int64_t>(j * ni + i));
                        fractions.push_back(fraction);
                    }
                }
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

        // ---- the cell clipping machinery ----------------------------------------------------------------------

        // An edge of the clip index: the edges of a shape in ring order (rings in order, all of them: a
        // horizontal edge inside a slab changes what is inside).
        struct ClipEdge
        {
            double x1, y1, x2, y2;
            uint32_t ring;  // global ring index
        };

        struct ClipShape
        {
            std::vector<ClipEdge> edges;
            std::vector<size_t> bandStart;  // the bands of Shape, listing indexes into `edges`
            std::vector<uint32_t> bandEdges;
        };

        struct RingGroup
        {
            uint32_t part;
            bool hole;
            size_t edgeBegin, edgeEnd;      // range in Slab::sel
            size_t vertexBegin, vertexEnd;  // range in Slab::vx / vy
        };

        // What is known about one shape for the latitude slab [ylo, yhi]:
        //  - `sel`: the edges overlapping the slab, in ring order. Every other edge lies wholly above or below
        //    the slab, so replacing a run of them by the straight chord between its neighbours does not change
        //    the winding number anywhere inside the slab (the run and the chord stay on the same side of it).
        //    This is what keeps the cost of a cell independent of the size of the outline.
        //  - `merged`: the x intervals of the edges inside the slab. A cell whose x range misses all of them is
        //    crossed by no edge: it is wholly in or wholly out, which `gapInside` answers once per gap.
        //  - the ring groups with their vertex lists (the endpoints of the selected edges, closed by a chord).
        struct Slab
        {
            bool valid = false;
            size_t shape = 0;
            double ylo = 0, yhi = 0, ymid = 0;
            std::vector<uint32_t> sel;
            std::vector<std::pair<double, double>> merged;
            std::vector<int8_t> gapState;  // -1 unknown, else 0 / 1: inside
            std::vector<RingGroup> groups;
            std::vector<double> vx, vy;
        };

        struct Scratch
        {
            std::vector<double> sx, sy, bx, by, kx, ky;
        };

        enum class Cell { Out, In, Crossing };

        void ensureClipIndex() const
        {
            std::call_once(clipOnce_, [this]() {
                const size_t numShapes = shapes_.size();
                clip_.resize(numShapes);
                const size_t numRings = ringOffsets_.size() - 1;
                ringPart_.assign(numRings, 0);
                ringHole_.assign(numRings, 0);
                for (size_t p = 0; p + 1 < partOffsets_.size(); ++p) {
                    for (int64_t r = partOffsets_[p]; r < partOffsets_[p + 1]; ++r) {
                        ringPart_[r] = static_cast<uint32_t>(p);
                        ringHole_[r] = r != partOffsets_[p];
                    }
                }
                for (size_t s = 0; s < numShapes; ++s) {
                    ClipShape& cs = clip_[s];
                    const Shape& shape = shapes_[s];
                    for (int64_t r = partOffsets_[shapeOffsets_[s]]; r < partOffsets_[shapeOffsets_[s + 1]]; ++r) {
                        const int64_t lo = ringOffsets_[r], hi = ringOffsets_[r + 1];
                        if (hi <= lo) {
                            continue;
                        }
                        double x1 = x_[hi - 1], y1 = y_[hi - 1];
                        for (int64_t k = lo; k < hi; ++k) {
                            const double x2 = x_[k], y2 = y_[k];
                            cs.edges.push_back({x1, y1, x2, y2, static_cast<uint32_t>(r)});
                            x1 = x2;
                            y1 = y2;
                        }
                    }
                    cs.bandStart.assign(shape.bands + 1, 0);
                    for (const ClipEdge& e : cs.edges) {
                        for (size_t k = shape.band(std::min(e.y1, e.y2)); k <= shape.band(std::max(e.y1, e.y2)); ++k) {
                            ++cs.bandStart[k + 1];
                        }
                    }
                    for (size_t k = 0; k < shape.bands; ++k) {
                        cs.bandStart[k + 1] += cs.bandStart[k];
                    }
                    cs.bandEdges.resize(cs.bandStart[shape.bands]);
                    std::vector<size_t> next(cs.bandStart.begin(), cs.bandStart.end() - 1);
                    for (size_t n = 0; n < cs.edges.size(); ++n) {
                        const ClipEdge& e = cs.edges[n];
                        for (size_t k = shape.band(std::min(e.y1, e.y2)); k <= shape.band(std::max(e.y1, e.y2)); ++k) {
                            cs.bandEdges[next[k]++] = static_cast<uint32_t>(n);
                        }
                    }
                }
            });
        }

        // Is there an edge of the shape whose bbox meets the closed box?
        bool bboxTouchesEdges(size_t s, double x0, double x1, double y0, double y1) const
        {
            const Shape& shape = shapes_[s];
            const ClipShape& cs = clip_[s];
            if (x1 < shape.minx || x0 > shape.maxx) {
                return false;
            }
            for (size_t b = shape.band(y0); b <= shape.band(y1); ++b) {
                for (size_t n = cs.bandStart[b]; n < cs.bandStart[b + 1]; ++n) {
                    const ClipEdge& e = cs.edges[cs.bandEdges[n]];
                    if (std::min(e.y1, e.y2) <= y1 && std::max(e.y1, e.y2) >= y0 && std::min(e.x1, e.x2) <= x1 &&
                        std::max(e.x1, e.x2) >= x0) {
                        return true;
                    }
                }
            }
            return false;
        }

        void prepare(size_t s, double ylo, double yhi, Slab& slab) const
        {
            const Shape& shape = shapes_[s];
            const ClipShape& cs = clip_[s];
            slab.valid = true;
            slab.shape = s;
            slab.ylo = ylo;
            slab.yhi = yhi;
            slab.ymid = 0.5 * (ylo + yhi);
            slab.sel.clear();
            slab.merged.clear();
            slab.groups.clear();
            slab.vx.clear();
            slab.vy.clear();
            for (size_t b = shape.band(ylo); b <= shape.band(yhi); ++b) {
                for (size_t n = cs.bandStart[b]; n < cs.bandStart[b + 1]; ++n) {
                    const ClipEdge& e = cs.edges[cs.bandEdges[n]];
                    if (std::min(e.y1, e.y2) <= yhi && std::max(e.y1, e.y2) >= ylo) {
                        slab.sel.push_back(cs.bandEdges[n]);
                    }
                }
            }
            std::sort(slab.sel.begin(), slab.sel.end());
            slab.sel.erase(std::unique(slab.sel.begin(), slab.sel.end()), slab.sel.end());

            std::vector<std::pair<double, double>> raw;
            raw.reserve(slab.sel.size());
            for (const uint32_t n : slab.sel) {
                const ClipEdge& e = cs.edges[n];
                const double lo = std::max(std::min(e.y1, e.y2), ylo), hi = std::min(std::max(e.y1, e.y2), yhi);
                const double a = e.y1 == e.y2 ? e.x1 : xAt(e, lo), b = e.y1 == e.y2 ? e.x2 : xAt(e, hi);
                raw.emplace_back(std::min(a, b), std::max(a, b));
            }
            std::sort(raw.begin(), raw.end());
            for (const auto& iv : raw) {
                if (!slab.merged.empty() && iv.first <= slab.merged.back().second) {
                    slab.merged.back().second = std::max(slab.merged.back().second, iv.second);
                } else {
                    slab.merged.push_back(iv);
                }
            }
            slab.gapState.assign(slab.merged.size() + 1, -1);

            size_t n = 0;
            while (n < slab.sel.size()) {
                const uint32_t ring = cs.edges[slab.sel[n]].ring;
                RingGroup g{ringPart_[ring], ringHole_[ring] != 0, n, n, slab.vx.size(), slab.vx.size()};
                for (; n < slab.sel.size() && cs.edges[slab.sel[n]].ring == ring; ++n) {
                    const ClipEdge& e = cs.edges[slab.sel[n]];
                    if (slab.vx.size() == g.vertexBegin || slab.vx.back() != e.x1 || slab.vy.back() != e.y1) {
                        slab.vx.push_back(e.x1);
                        slab.vy.push_back(e.y1);
                    }
                    slab.vx.push_back(e.x2);
                    slab.vy.push_back(e.y2);
                }
                g.edgeEnd = n;
                g.vertexEnd = slab.vx.size();
                slab.groups.push_back(g);
            }
        }

        static double xAt(const ClipEdge& e, double y)
        {
            if (y == e.y1) {
                return e.x1;
            }
            if (y == e.y2) {
                return e.x2;
            }
            return e.x1 + (y - e.y1) * (e.x2 - e.x1) / (e.y2 - e.y1);
        }

        // Inside the shape (the union of its parts) for a point of the gap `gap`, memoised.
        bool gapInside(const Shape& shape, Slab& slab, size_t gap, double x) const
        {
            int8_t& state = slab.gapState[gap];
            if (state < 0) {
                state = bandContains(shape, shape.band(slab.ymid), x, slab.ymid) ? 1 : 0;
            }
            return state == 1;
        }

        Cell classify(const Shape& shape, Slab& slab, double x0, double x1) const
        {
            // the first merged interval ending at or after x0
            const auto it = std::lower_bound(slab.merged.begin(), slab.merged.end(), x0,
                                             [](const std::pair<double, double>& iv, double v) { return iv.second < v; });
            if (it != slab.merged.end() && it->first <= x1) {
                return Cell::Crossing;
            }
            const size_t gap = static_cast<size_t>(it - slab.merged.begin());
            return gapInside(shape, slab, gap, 0.5 * (x0 + x1)) ? Cell::In : Cell::Out;
        }

        // the signed area of the polygon (n vertices as x, y pairs)
        static double shoelace(const double* p, size_t n)
        {
            double a = 0;
            for (size_t i = 0; i < n; ++i) {
                const size_t k = (i + 1) % n;
                a += p[2 * i] * p[2 * k + 1] - p[2 * k] * p[2 * i + 1];
            }
            return 0.5 * a;
        }

        // Sutherland-Hodgman: the area of `subject` (not necessarily convex, possibly with degenerate runs along
        // the clip edges) inside the convex counterclockwise polygon `clip`. Absolute value of the signed area:
        // the subject is one ring, so it has the same orientation everywhere.
        static double clippedArea(Scratch& sc, const double* clip, size_t m)
        {
            std::vector<double>* ax = &sc.sx;
            std::vector<double>* ay = &sc.sy;
            std::vector<double>* bx = &sc.bx;
            std::vector<double>* by = &sc.by;
            for (size_t c = 0; c < m && !ax->empty(); ++c) {
                const size_t d = (c + 1) % m;
                const double ex = clip[2 * d] - clip[2 * c], ey = clip[2 * d + 1] - clip[2 * c + 1];
                bx->clear();
                by->clear();
                const size_t n = ax->size();
                double px = (*ax)[n - 1], py = (*ay)[n - 1];
                double dp = ex * (py - clip[2 * c + 1]) - ey * (px - clip[2 * c]);
                for (size_t i = 0; i < n; ++i) {
                    const double qx = (*ax)[i], qy = (*ay)[i];
                    const double dq = ex * (qy - clip[2 * c + 1]) - ey * (qx - clip[2 * c]);
                    if (dq >= 0) {
                        if (dp < 0) {
                            const double t = dp / (dp - dq);
                            bx->push_back(px + t * (qx - px));
                            by->push_back(py + t * (qy - py));
                        }
                        bx->push_back(qx);
                        by->push_back(qy);
                    } else if (dp >= 0) {
                        const double t = dp / (dp - dq);
                        bx->push_back(px + t * (qx - px));
                        by->push_back(py + t * (qy - py));
                    }
                    px = qx;
                    py = qy;
                    dp = dq;
                }
                std::swap(ax, bx);
                std::swap(ay, by);
            }
            const size_t n = ax->size();
            if (n < 3) {
                return 0;
            }
            double a = 0;
            for (size_t i = 0; i < n; ++i) {
                const size_t k = i + 1 == n ? 0 : i + 1;
                a += (*ax)[i] * (*ay)[k] - (*ax)[k] * (*ay)[i];
            }
            return std::fabs(0.5 * a);
        }

        // The area of the cell (4 corners as x, y pairs, any orientation) inside the shape of `slab`, for a cell
        // crossed by the outline. [x0, x1] is its x range, `cellArea` its area.
        double crossingArea(const Slab& slab, const double* corners, double x0, double x1, double cellArea,
                            Scratch& sc) const
        {
            // counterclockwise, relative to the first corner for accuracy
            const double ox = corners[0], oy = corners[1];
            double c[8];
            for (int q = 0; q < 4; ++q) {
                c[2 * q] = corners[2 * q] - ox;
                c[2 * q + 1] = corners[2 * q + 1] - oy;
            }
            if (shoelace(c, 4) < 0) {
                std::swap(c[2], c[6]);
                std::swap(c[3], c[7]);
            }
            auto turn = [&](int a, int b, int d) {
                return (c[2 * b] - c[2 * a]) * (c[2 * d + 1] - c[2 * a + 1]) -
                       (c[2 * b + 1] - c[2 * a + 1]) * (c[2 * d] - c[2 * a]);
            };
            // one convex polygon, or two triangles when the quadrilateral is not convex
            double polys[2][8];
            size_t counts[2] = {4, 0};
            std::copy(c, c + 8, polys[0]);
            const bool reflex13 = turn(0, 1, 2) < 0 || turn(2, 3, 0) < 0;
            const bool reflex02 = turn(1, 2, 3) < 0 || turn(3, 0, 1) < 0;
            if (reflex13 || reflex02) {
                const int a = reflex13 ? 1 : 0;  // the diagonal is a - (a + 2)
                const int idx0[3] = {a, a + 1, (a + 2) % 4}, idx1[3] = {a, (a + 2) % 4, (a + 3) % 4};
                for (int q = 0; q < 3; ++q) {
                    polys[0][2 * q] = c[2 * idx0[q]];
                    polys[0][2 * q + 1] = c[2 * idx0[q] + 1];
                    polys[1][2 * q] = c[2 * idx1[q]];
                    polys[1][2 * q + 1] = c[2 * idx1[q] + 1];
                }
                counts[0] = counts[1] = 3;
            }

            const double xm = 0.5 * (x0 + x1);
            double total = 0, partSum = 0;
            bool open = false;
            uint32_t openPart = 0;
            auto closePart = [&]() {
                if (open) {
                    total += std::min(std::max(partSum, 0.0), cellArea);
                }
                partSum = 0;
                open = false;
            };
            for (const RingGroup& g : slab.groups) {
                if (!open || g.part != openPart) {
                    closePart();
                    open = true;
                    openPart = g.part;
                }
                // the polyline of the ring reduced to the edges overlapping the x range of the cell
                sc.sx.clear();
                sc.sy.clear();
                const size_t n = g.vertexEnd - g.vertexBegin;
                for (size_t i = 0; i < n; ++i) {
                    const size_t k = i + 1 == n ? 0 : i + 1;
                    const double ax = slab.vx[g.vertexBegin + i], ay = slab.vy[g.vertexBegin + i];
                    const double bx = slab.vx[g.vertexBegin + k], by = slab.vy[g.vertexBegin + k];
                    if (std::max(ax, bx) >= x0 && std::min(ax, bx) <= x1) {
                        if (sc.sx.empty() || sc.sx.back() != ax - ox || sc.sy.back() != ay - oy) {
                            sc.sx.push_back(ax - ox);
                            sc.sy.push_back(ay - oy);
                        }
                        sc.sx.push_back(bx - ox);
                        sc.sy.push_back(by - oy);
                    }
                }
                double area;
                if (sc.sx.empty()) {
                    // no edge near the cell: it is wholly inside this ring or wholly outside
                    area = ringContains(slab, g, xm) ? cellArea : 0.0;
                } else {
                    area = 0;
                    sc.kx = sc.sx;
                    sc.ky = sc.sy;
                    for (int p = 0; p < 2 && counts[p] != 0; ++p) {
                        sc.sx = sc.kx;
                        sc.sy = sc.ky;
                        area += clippedArea(sc, polys[p], counts[p]);
                    }
                }
                partSum += g.hole ? -area : area;
            }
            closePart();
            return std::min(total, cellArea);
        }

        // Even-odd parity of one ring at (x, ymid), from its edges overlapping the slab.
        bool ringContains(const Slab& slab, const RingGroup& g, double x) const
        {
            const ClipShape& cs = clip_[slab.shape];
            bool inside = false;
            for (size_t n = g.edgeBegin; n < g.edgeEnd; ++n) {
                const ClipEdge& e = cs.edges[slab.sel[n]];
                if ((e.y1 > slab.ymid) != (e.y2 > slab.ymid) &&
                    x < e.x1 + (slab.ymid - e.y1) * (e.x2 - e.x1) / (e.y2 - e.y1)) {
                    inside = !inside;
                }
            }
            return inside;
        }

        std::vector<double> x_, y_;
        std::vector<int64_t> ringOffsets_, partOffsets_, shapeOffsets_;
        std::vector<Shape> shapes_;
        // the clip index, built on first use by the cell methods
        mutable std::once_flag clipOnce_;
        mutable std::vector<ClipShape> clip_;
        mutable std::vector<uint32_t> ringPart_;
        mutable std::vector<uint8_t> ringHole_;
};
