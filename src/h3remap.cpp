// Conservative (area-weighted) remapping of grid cells to H3 hexagons (docs/plans/h3_conservative.md).
//
// For every cell of a structured grid, the polygon of the cell (the corners of cellbounds::curvilinearCorners, edges
// densified linearly in lat / lon) is intersected with the H3 hexagons that may overlap it. The intersection is done
// per cell in the gnomonic projection centred on the cell, which maps great circles to straight lines: the edges of
// a hexagon (great circle arcs) are exactly straight, convex hexagons are exact convex clip polygons, and the area of
// a clipped polygon is its area on the sphere (radius 6371.0088 km), found from its vertices as a spherical polygon.
// The overlaps are kept as a sparse matrix (CSR by hexagon) that is applied to any number of value arrays.
#include <algorithm>
#include <array>
#include <atomic>
#include <cmath>
#include <cstdint>
#include <exception>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <nanobind/nanobind.h>
#include <nanobind/stl/shared_ptr.h>

#include "arrowdata.hpp"
#include "arrowimport.hpp"
#include "cellbounds.hpp"
#include "exceptions/invalidschemaexception.hpp"
#include "h3api.h"
#include "h3util.hpp"

namespace nb = nanobind;
using namespace nb::literals;
using namespace h3util;

namespace {

constexpr double kEarthRadiusKm = 6371.0088;
// H3's own sphere (constants.h EARTH_RADIUS_KM): its areas are rescaled to ours, so that the hexagons of a resolution
// add up to the same 4 pi R^2 as the cells of a global grid
constexpr double kH3RadiusKm = 6371.007180918475;
constexpr double kAreaScale = (kEarthRadiusKm / kH3RadiusKm) * (kEarthRadiusKm / kH3RadiusKm);
constexpr double kPi = 3.14159265358979323846264338327950288;
constexpr double kCellSegmentRad = 0.05 * kDegToRad;  // densification step of the cell edges (parallels are not great circles)
constexpr int kMaxCellSegments = 64;
constexpr size_t kHexCacheLimit = 40000;

struct V3 {
    double x, y, z;
};
struct P2 {
    double x, y;
};

inline V3 unitVector(double latRad, double lonRad) {
    const double c = std::cos(latRad);
    return V3{c * std::cos(lonRad), c * std::sin(lonRad), std::sin(latRad)};
}
inline double dot(const V3& a, const V3& b) { return a.x * b.x + a.y * b.y + a.z * b.z; }
inline V3 cross(const V3& a, const V3& b) {
    return V3{a.y * b.z - a.z * b.y, a.z * b.x - a.x * b.z, a.x * b.y - a.y * b.x};
}
inline V3 normalised(const V3& a) {
    const double n = std::sqrt(dot(a, a));
    return n > 0.0 ? V3{a.x / n, a.y / n, a.z / n} : a;
}

// The gnomonic projection centred on the unit vector c (e east, n north of it)
struct Projection {
    V3 c, e, n;
    explicit Projection(const V3& centre) : c(centre) {
        const double rho = std::sqrt(c.x * c.x + c.y * c.y);
        e = rho > 1e-12 ? V3{-c.y / rho, c.x / rho, 0.0} : V3{1.0, 0.0, 0.0};
        n = cross(c, e);
    }
    // false for a point too far from the centre (the projection leaves the plane at 90 degrees)
    bool project(const V3& v, P2& out) const {
        const double w = dot(v, c);
        if (w < 1e-3) {
            return false;
        }
        out = P2{dot(v, e) / w, dot(v, n) / w};
        return true;
    }
    V3 unproject(const P2& p) const {
        const double k = 1.0 / std::sqrt(1.0 + p.x * p.x + p.y * p.y);
        return V3{(c.x + p.x * e.x + p.y * n.x) * k, (c.y + p.x * e.y + p.y * n.y) * k, (c.z + p.x * e.z + p.y * n.z) * k};
    }
    // the area on the sphere of radius kEarthRadiusKm of the polygon p of this projection (geodesic edges)
    double area(const std::vector<P2>& p) const {
        if (p.size() < 3) {
            return 0.0;
        }
        const V3 a = unproject(p[0]);
        double sum = 0.0;
        V3 prev = unproject(p[1]);
        for (size_t i = 2; i < p.size(); ++i) {
            const V3 next = unproject(p[i]);
            sum += 2.0 * std::atan2(dot(a, cross(prev, next)), 1.0 + dot(a, prev) + dot(prev, next) + dot(next, a));
            prev = next;
        }
        return std::fabs(sum) * kEarthRadiusKm * kEarthRadiusKm;
    }
};

double signedArea(const std::vector<P2>& p) {
    double s = 0.0;
    for (size_t i = 0, j = p.size() - 1; i < p.size(); j = i++) {
        s += p[j].x * p[i].y - p[i].x * p[j].y;
    }
    return 0.5 * s;
}

struct Box {
    double x0 = 1e300, y0 = 1e300, x1 = -1e300, y1 = -1e300;
    void add(const P2& p) {
        x0 = std::min(x0, p.x);
        y0 = std::min(y0, p.y);
        x1 = std::max(x1, p.x);
        y1 = std::max(y1, p.y);
    }
    bool disjoint(const Box& o) const { return o.x0 > x1 || o.x1 < x0 || o.y0 > y1 || o.y1 < y0; }
};

// Sutherland-Hodgman: `subject` clipped by the convex counter-clockwise `clip`; the result is left in `a`
void clipPolygon(const std::vector<P2>& subject, const std::vector<P2>& clip, std::vector<P2>& a, std::vector<P2>& b) {
    a = subject;
    for (size_t k = 0; k < clip.size() && !a.empty(); ++k) {
        const P2 p = clip[k], q = clip[(k + 1) % clip.size()];
        const double ex = q.x - p.x, ey = q.y - p.y;
        b.clear();
        P2 prev = a.back();
        double sp = ex * (prev.y - p.y) - ey * (prev.x - p.x);
        for (const P2& cur : a) {
            const double sc = ex * (cur.y - p.y) - ey * (cur.x - p.x);
            if (sc >= 0.0) {
                if (sp < 0.0) {
                    const double t = sp / (sp - sc);
                    b.push_back(P2{prev.x + t * (cur.x - prev.x), prev.y + t * (cur.y - prev.y)});
                }
                b.push_back(cur);
            } else if (sp >= 0.0) {
                const double t = sp / (sp - sc);
                b.push_back(P2{prev.x + t * (cur.x - prev.x), prev.y + t * (cur.y - prev.y)});
            }
            prev = cur;
            sp = sc;
        }
        a.swap(b);
    }
}

inline double turn(const P2& a, const P2& b, const P2& c) { return (b.x - a.x) * (c.y - b.y) - (b.y - a.y) * (c.x - b.x); }

// Ear clipping of the simple counter-clockwise polygon `poly`: triples of vertex indices
void earClip(const std::vector<P2>& poly, std::vector<std::array<size_t, 3>>& triangles) {
    std::vector<size_t> idx(poly.size());
    for (size_t i = 0; i < idx.size(); ++i) {
        idx[i] = i;
    }
    triangles.clear();
    while (idx.size() > 3) {
        bool clipped = false;
        for (size_t k = 0; k < idx.size() && !clipped; ++k) {
            const size_t ia = idx[(k + idx.size() - 1) % idx.size()], ib = idx[k], ic = idx[(k + 1) % idx.size()];
            const P2 &a = poly[ia], &b = poly[ib], &c = poly[ic];
            if (turn(a, b, c) <= 0.0) {
                continue;
            }
            bool empty = true;
            for (size_t m = 0; m < idx.size() && empty; ++m) {
                if (idx[m] == ia || idx[m] == ib || idx[m] == ic) {
                    continue;
                }
                const P2& q = poly[idx[m]];
                empty = !(turn(a, b, q) > 0.0 && turn(b, c, q) > 0.0 && turn(c, a, q) > 0.0);
            }
            if (empty) {
                triangles.push_back({ia, ib, ic});
                idx.erase(idx.begin() + static_cast<std::ptrdiff_t>(k));
                clipped = true;
            }
        }
        if (!clipped) {
            // no ear (a nearly flat polygon): drop the vertex that turns the least, its triangle has no area to speak of
            size_t flattest = 0;
            double least = 1e300;
            for (size_t k = 0; k < idx.size(); ++k) {
                const double t = std::fabs(turn(poly[idx[(k + idx.size() - 1) % idx.size()]], poly[idx[k]], poly[idx[(k + 1) % idx.size()]]));
                if (t < least) {
                    least = t;
                    flattest = k;
                }
            }
            idx.erase(idx.begin() + static_cast<std::ptrdiff_t>(flattest));
        }
    }
    if (idx.size() == 3) {
        triangles.push_back({idx[0], idx[1], idx[2]});
    }
}

// A hexagon as convex pieces, each a polygon of unit vectors whose edges are great circle arcs (the edges of an H3 cell
// are). A cell crossing an edge of the icosahedron bends where it crosses it and can be concave, and Sutherland-Hodgman
// needs a convex clip polygon: such a cell is cut into triangles.
void hexPieces(H3Index cell, std::vector<std::vector<V3>>& pieces) {
    pieces.clear();
    CellBoundary bnd;
    if (gta_h3_cellToBoundary(cell, &bnd) != E_SUCCESS || bnd.numVerts < 3) {
        return;
    }
    std::vector<V3> corners;
    V3 centre{0, 0, 0};
    for (int i = 0; i < bnd.numVerts; ++i) {
        corners.push_back(unitVector(bnd.verts[i].lat, bnd.verts[i].lng));
        centre = V3{centre.x + corners.back().x, centre.y + corners.back().y, centre.z + corners.back().z};
    }
    centre = normalised(centre);
    const size_t n = corners.size();
    double orientation = 0.0;
    for (size_t i = 0; i < n; ++i) {
        orientation += dot(cross(corners[i], corners[(i + 1) % n]), centre);
    }
    const double sign = orientation < 0.0 ? -1.0 : 1.0;
    bool concave = false;
    for (size_t i = 0; i < n && !concave; ++i) {
        const V3 &a = corners[i], &b = corners[(i + 1) % n], &c = corners[(i + 2) % n];
        const V3 ab{b.x - a.x, b.y - a.y, b.z - a.z}, bc{c.x - b.x, c.y - b.y, c.z - b.z};
        const double scale = std::sqrt(dot(ab, ab) * dot(bc, bc));
        concave = scale > 0.0 && sign * dot(cross(a, b), c) / scale < -1e-10;
    }
    if (!concave) {
        pieces.push_back(corners);
        return;
    }
    // the gnomonic projection about the centre maps great circles to straight lines: cut the polygon there
    const Projection frame(centre);
    std::vector<P2> flat;
    for (const V3& v : corners) {
        const double w = dot(v, centre);
        flat.push_back(P2{dot(v, frame.e) / w, dot(v, frame.n) / w});
    }
    std::vector<size_t> order(n);
    for (size_t i = 0; i < n; ++i) {
        order[i] = i;
    }
    if (signedArea(flat) < 0.0) {
        std::reverse(order.begin(), order.end());
        std::reverse(flat.begin(), flat.end());
    }
    std::vector<std::array<size_t, 3>> triangles;
    earClip(flat, triangles);
    for (const auto& t : triangles) {
        pieces.push_back({corners[order[t[0]]], corners[order[t[1]]], corners[order[t[2]]]});
    }
}

struct Weight {
    uint64_t hex;
    double overlap;
    uint32_t point;
};

// Per thread state of the build
class CellIntersector {
public:
    explicit CellIntersector(int resolution) : res_(resolution) {
        gta_h3_getHexagonAreaAvgKm2(resolution, &hexAreaKm2_);
        double edge = 0.0;
        gta_h3_getHexagonEdgeLengthAvgKm(resolution, &edge);
        hexEdgeKm_ = edge;
    }

    // Appends the (hex, point, overlap) of the cell whose 4 corners are (lat, lon) in degrees, in ring order
    void run(const double* cornerLat, const double* cornerLon, double centreLat, double centreLon, uint32_t point,
             std::vector<Weight>& out) {
        buildCell(cornerLat, cornerLon);
        if (cellP_.size() < 3 || !(cellArea_ > 0.0)) {
            return;
        }
        (void)centreLat;
        (void)centreLon;
        found_.clear();
        done_.clear();
        double sum = 0.0;
        // the candidates: the cheap neighbourhood of the corners for a small cell, else the polyfill
        candidates_.clear();
        if (maxExtentKm_ <= 1.5 * hexEdgeKm_) {
            seedCandidates(cornerLat, cornerLon);
        } else if (maxExtentKm_ <= 8.0 * hexEdgeKm_) {
            seedCandidates(cornerLat, cornerLon, 0.9 * hexEdgeKm_);
        } else if (!polyfillCandidates()) {
            seedCandidates(cornerLat, cornerLon, 0.9 * hexEdgeKm_);
        }
        sum += intersectAll();
        // a cell not fully covered by its hexagons missed one (or sits on a pole): look at the neighbours of those found
        for (int round = 0; round < 8 && sum < cellArea_ * (1.0 - 1e-7); ++round) {
            candidates_.clear();
            for (const auto& f : found_) {
                ring1(f.first);
            }
            if (round == 0) {
                seedCandidates(cornerLat, cornerLon);
            }
            const double more = intersectAll();
            if (more == 0.0 && candidates_.empty()) {
                break;
            }
            sum += more;
        }
        const double floor = 1e-12 * cellArea_;
        for (const auto& f : found_) {
            if (f.second > floor) {
                out.push_back(Weight{f.first, f.second, point});
            }
        }
    }

private:
    int res_;
    double hexAreaKm2_ = 0.0, hexEdgeKm_ = 0.0;
    // the cell
    std::vector<V3> cellV_;
    std::vector<LatLng> cellLL_;
    std::vector<P2> cellP_;
    Box cellBox_;
    double cellArea_ = 0.0, maxExtentKm_ = 0.0;
    std::unique_ptr<Projection> proj_;
    // scratch
    std::vector<H3Index> candidates_, seeds_;
    std::vector<std::pair<H3Index, double>> found_;
    std::unordered_set<H3Index> done_;
    std::unordered_map<H3Index, std::vector<std::vector<V3>>> hexCache_;
    std::vector<std::vector<V3>> pieces_;
    std::vector<P2> hexP_, clipA_, clipB_;

    void buildCell(const double* cLat, const double* cLon) {
        cellV_.clear();
        cellLL_.clear();
        for (int e = 0; e < 4; ++e) {
            const double la = cLat[e], lb = cLat[(e + 1) % 4], oa = cLon[e], ob = cLon[(e + 1) % 4];
            const double span = std::max(std::fabs(lb - la), std::fabs(ob - oa));
            const int m = std::min(kMaxCellSegments, std::max(1, static_cast<int>(std::ceil(span * kDegToRad / kCellSegmentRad))));
            for (int t = 0; t < m; ++t) {
                const double f = static_cast<double>(t) / m;
                const double lat = std::max(-90.0, std::min(90.0, la + f * (lb - la)));
                const double lon = oa + f * (ob - oa);
                cellV_.push_back(unitVector(lat * kDegToRad, lon * kDegToRad));
                double wrapped = std::fmod(lon + 180.0, 360.0);
                if (wrapped < 0.0) {
                    wrapped += 360.0;
                }
                cellLL_.push_back(LatLng{lat * kDegToRad, (wrapped - 180.0) * kDegToRad});
            }
        }
        V3 mean{0, 0, 0};
        for (int e = 0; e < 4; ++e) {
            const V3 v = unitVector(std::max(-90.0, std::min(90.0, cLat[e])) * kDegToRad, cLon[e] * kDegToRad);
            mean = V3{mean.x + v.x, mean.y + v.y, mean.z + v.z};
        }
        proj_ = std::make_unique<Projection>(normalised(mean));
        cellP_.clear();
        cellBox_ = Box();
        for (const V3& v : cellV_) {
            P2 p;
            if (proj_->project(v, p)) {
                cellP_.push_back(p);
                cellBox_.add(p);
            }
        }
        maxExtentKm_ = std::max(cellBox_.x1 - cellBox_.x0, cellBox_.y1 - cellBox_.y0) * kEarthRadiusKm;
        if (cellP_.size() < 3) {
            cellArea_ = 0.0;
            return;
        }
        if (signedArea(cellP_) < 0.0) {
            std::reverse(cellP_.begin(), cellP_.end());
        }
        cellArea_ = proj_->area(cellP_);
    }

    void addCandidate(H3Index h) {
        if (h != 0 && done_.find(h) == done_.end()) {
            candidates_.push_back(h);
        }
    }

    void ring1(H3Index seed) {
        H3Index disk[7];
        for (H3Index& d : disk) {
            d = 0;
        }
        if (gta_h3_gridDisk(seed, 1, disk) != E_SUCCESS) {
            return;
        }
        for (H3Index d : disk) {
            addCandidate(d);
        }
    }

    // The hexagons around a lattice of points of the cell, spaced by at most `spacingKm` (corners and centre when the
    // cell is small): every point of the cell is then within one hexagon of a seed, so the ring of 1 around the seeds
    // holds every hexagon that overlaps it
    void seedCandidates(const double* cLat, const double* cLon, double spacingKm = 0.0) {
        seeds_.clear();
        auto seed = [&](double lat, double lon) {
            H3Index h = 0;
            const LatLng p{std::max(-90.0, std::min(90.0, lat)) * kDegToRad, lon * kDegToRad};
            if (gta_h3_latLngToCell(&p, res_, &h) == E_SUCCESS) {
                seeds_.push_back(h);
            }
        };
        if (spacingKm > 0.0) {
            const int n = std::max(2, static_cast<int>(std::ceil(maxExtentKm_ / spacingKm)) + 1);
            for (int a = 0; a < n; ++a) {
                const double v = static_cast<double>(a) / (n - 1);
                for (int b = 0; b < n; ++b) {
                    const double u = static_cast<double>(b) / (n - 1);
                    seed((1 - v) * ((1 - u) * cLat[0] + u * cLat[1]) + v * ((1 - u) * cLat[3] + u * cLat[2]),
                         (1 - v) * ((1 - u) * cLon[0] + u * cLon[1]) + v * ((1 - u) * cLon[3] + u * cLon[2]));
                }
            }
        } else {
            for (int e = 0; e < 4; ++e) {
                seed(cLat[e], cLon[e]);
            }
        }
        seed(std::asin(std::max(-1.0, std::min(1.0, proj_->c.z))) * kRadToDeg, std::atan2(proj_->c.y, proj_->c.x) * kRadToDeg);
        std::sort(seeds_.begin(), seeds_.end());
        seeds_.erase(std::unique(seeds_.begin(), seeds_.end()), seeds_.end());
        for (H3Index h : seeds_) {
            ring1(h);
        }
    }

    bool polyfillCandidates() {
        GeoPolygon polygon;
        polygon.geoloop = GeoLoop{static_cast<int>(cellLL_.size()), cellLL_.data()};
        polygon.numHoles = 0;
        polygon.holes = nullptr;
        int64_t size = 0;
        if (gta_h3_maxPolygonToCellsSizeExperimental(&polygon, res_, 2u, &size) != E_SUCCESS) {
            return false;
        }
        std::vector<H3Index> out(static_cast<size_t>(size), 0);
        if (gta_h3_polygonToCellsExperimental(&polygon, res_, 2u, size, out.data()) != E_SUCCESS) {
            return false;
        }
        for (H3Index h : out) {
            addCandidate(h);
        }
        return true;
    }

    const std::vector<std::vector<V3>>& hexVectors(H3Index h) {
        auto it = hexCache_.find(h);
        if (it != hexCache_.end()) {
            return it->second;
        }
        if (hexCache_.size() >= kHexCacheLimit) {
            hexCache_.clear();
        }
        hexPieces(h, pieces_);
        return hexCache_.emplace(h, pieces_).first->second;
    }

    // Intersects the pending candidates with the cell; returns the sum of the overlaps found
    double intersectAll() {
        double total = 0.0;
        for (H3Index h : candidates_) {
            if (!done_.insert(h).second) {
                continue;
            }
            double overlap = 0.0;
            for (const std::vector<V3>& piece : hexVectors(h)) {
                hexP_.clear();
                Box box;
                bool ok = piece.size() >= 3;
                for (const V3& v : piece) {
                    P2 p;
                    if (!ok || !proj_->project(v, p)) {
                        ok = false;
                        break;
                    }
                    hexP_.push_back(p);
                    box.add(p);
                }
                if (!ok || box.disjoint(cellBox_)) {
                    continue;
                }
                if (signedArea(hexP_) < 0.0) {
                    std::reverse(hexP_.begin(), hexP_.end());
                }
                clipPolygon(cellP_, hexP_, clipA_, clipB_);
                overlap += proj_->area(clipA_);
            }
            if (overlap > 0.0) {
                found_.emplace_back(h, overlap);
                total += overlap;
            }
        }
        candidates_.clear();
        return total;
    }
};

}  // namespace

// The overlap matrix between the cells of a grid and the hexagons of a resolution, CSR by hexagon
class H3Weights {
public:
    int64_t numPoints = 0;
    std::vector<uint64_t> hexes;
    std::vector<double> hexArea, hexLat, hexLon;
    std::vector<uint64_t> offsets;
    std::vector<uint32_t> point;
    std::vector<double> overlap;

    size_t nbytes() const {
        return hexes.size() * 8 + (hexArea.size() + hexLat.size() + hexLon.size()) * 8 + offsets.size() * 8 +
               point.size() * 4 + overlap.size() * 8;
    }

    static H3Weights build(const std::vector<double>& lats, const std::vector<double>& lons, size_t nj, size_t ni,
                           int resolution, int threads) {
        const size_t n = nj * ni;
        if (lats.size() != n || lons.size() != n) {
            throw InvalidSchemaException("lats and lons must have nj * ni values");
        }
        if (n >= (static_cast<size_t>(1) << 32)) {
            throw InvalidSchemaException("the grid has too many points for conservative H3 remapping (2^32 or more)");
        }
        for (size_t i = 0; i < n; ++i) {
            if (!std::isfinite(lats[i]) || !std::isfinite(lons[i])) {
                throw InvalidSchemaException("conservative H3 remapping needs finite latitudes and longitudes");
            }
        }
        std::vector<double> cLat, cLon;
        try {
            cellbounds::curvilinearCorners(lats.data(), lons.data(), nj, ni, cLat, cLon);
        } catch (const std::invalid_argument&) {
            throw InvalidSchemaException("h3_method='conservative' needs a structured grid with a 2-D layout");
        }
        unsigned workers = threads > 0 ? static_cast<unsigned>(threads) : std::thread::hardware_concurrency();
        workers = std::max(1u, std::min(workers, 32u));
        const size_t rowsPerBlock = 4;
        const size_t blocks = (nj + rowsPerBlock - 1) / rowsPerBlock;
        workers = static_cast<unsigned>(std::min<size_t>(workers, blocks));
        std::vector<std::vector<Weight>> parts(workers);
        std::atomic<size_t> nextBlock{0};
        std::exception_ptr failure;
        std::mutex failureLock;
        auto work = [&](unsigned w) {
            try {
                CellIntersector cells(resolution);
                const size_t stride = ni + 1;
                for (;;) {
                    const size_t block = nextBlock.fetch_add(1);
                    if (block >= blocks) {
                        break;
                    }
                    const size_t j1 = std::min(nj, (block + 1) * rowsPerBlock);
                    for (size_t j = block * rowsPerBlock; j < j1; ++j) {
                        for (size_t i = 0; i < ni; ++i) {
                            const size_t c00 = j * stride + i, c10 = (j + 1) * stride + i;
                            const double la[4] = {cLat[c00], cLat[c00 + 1], cLat[c10 + 1], cLat[c10]};
                            const double lo[4] = {cLon[c00], cLon[c00 + 1], cLon[c10 + 1], cLon[c10]};
                            cells.run(la, lo, lats[j * ni + i], lons[j * ni + i], static_cast<uint32_t>(j * ni + i),
                                      parts[w]);
                        }
                    }
                }
            } catch (...) {
                std::lock_guard<std::mutex> guard(failureLock);
                if (!failure) {
                    failure = std::current_exception();
                }
            }
        };
        {
            std::vector<std::thread> pool;
            for (unsigned w = 1; w < workers; ++w) {
                pool.emplace_back(work, w);
            }
            work(0);
            for (auto& t : pool) {
                t.join();
            }
        }
        if (failure) {
            std::rethrow_exception(failure);
        }
        std::vector<Weight> all;
        {
            size_t total = 0;
            for (const auto& p : parts) {
                total += p.size();
            }
            all.reserve(total);
            for (auto& p : parts) {
                all.insert(all.end(), p.begin(), p.end());
                std::vector<Weight>().swap(p);
            }
        }
        std::sort(all.begin(), all.end(), [](const Weight& a, const Weight& b) {
            return a.hex != b.hex ? a.hex < b.hex : a.point < b.point;
        });
        H3Weights result;
        result.numPoints = static_cast<int64_t>(n);
        result.point.resize(all.size());
        result.overlap.resize(all.size());
        for (size_t k = 0; k < all.size(); ++k) {
            if (k == 0 || all[k].hex != all[k - 1].hex) {
                result.hexes.push_back(all[k].hex);
                result.offsets.push_back(k);
            }
            result.point[k] = all[k].point;
            result.overlap[k] = all[k].overlap;
        }
        result.offsets.push_back(all.size());
        const size_t nh = result.hexes.size();
        result.hexArea.resize(nh);
        result.hexLat.resize(nh);
        result.hexLon.resize(nh);
        for (size_t h = 0; h < nh; ++h) {
            double area = 0.0;
            LatLng centre{0.0, 0.0};
            gta_h3_cellAreaKm2(result.hexes[h], &area);
            gta_h3_cellToLatLng(result.hexes[h], &centre);
            result.hexArea[h] = area * kAreaScale;
            result.hexLat[h] = centre.lat * kRadToDeg;
            result.hexLon[h] = centre.lng * kRadToDeg;
        }
        return result;
    }

    std::shared_ptr<ArrowData> toArrow() const {
        const size_t nw = overlap.size();
        auto h3 = std::make_shared<std::vector<uint64_t>>(nw);
        auto idx = std::make_shared<std::vector<int64_t>>(nw);
        for (size_t h = 0; h < hexes.size(); ++h) {
            for (uint64_t k = offsets[h]; k < offsets[h + 1]; ++k) {
                (*h3)[k] = hexes[h];
                (*idx)[k] = static_cast<int64_t>(point[k]);
            }
        }
        auto data = std::make_shared<ArrowData>(static_cast<int64_t>(nw));
        data->addRaw("h3", NANOARROW_TYPE_UINT64, rawBytes(h3->data(), nw * 8));
        data->addInt64s("point_index", idx);
        data->addRaw("overlap_km2", NANOARROW_TYPE_DOUBLE, rawBytes(overlap.data(), nw * 8));
        return data;
    }

    std::shared_ptr<ArrowData> apply(const std::vector<double>& values) const {
        if (static_cast<int64_t>(values.size()) != numPoints) {
            throw InvalidSchemaException("values has " + std::to_string(values.size()) + " entries, the grid has " +
                                         std::to_string(numPoints) + " points");
        }
        const size_t nh = hexes.size();
        auto value = std::make_shared<std::vector<double>>(nh, 0.0);
        auto coverage = std::make_shared<std::vector<double>>(nh, 0.0);
        Validity validity(nh);
        for (size_t h = 0; h < nh; ++h) {
            double sw = 0.0, swv = 0.0;
            for (uint64_t k = offsets[h]; k < offsets[h + 1]; ++k) {
                const double v = values[point[k]];
                if (std::isnan(v)) {
                    continue;
                }
                sw += overlap[k];
                swv += overlap[k] * v;
            }
            if (sw > 0.0) {
                (*value)[h] = swv / sw;
                (*coverage)[h] = sw / hexArea[h];
            } else {
                validity.setNull(h);
            }
        }
        auto data = std::make_shared<ArrowData>(static_cast<int64_t>(nh));
        data->addRaw("h3", NANOARROW_TYPE_UINT64, rawBytes(hexes.data(), nh * 8));
        data->addRaw("latitude", NANOARROW_TYPE_DOUBLE, rawBytes(hexLat.data(), nh * 8));
        data->addRaw("longitude", NANOARROW_TYPE_DOUBLE, rawBytes(hexLon.data(), nh * 8));
        data->addRaw("value", NANOARROW_TYPE_DOUBLE, rawBytes(value->data(), nh * 8), validity.take(), validity.nullCount);
        data->addRaw("coverage", NANOARROW_TYPE_DOUBLE, rawBytes(coverage->data(), nh * 8));
        return data;
    }
};

void bind_h3remap(nb::module_& m)
{
    nb::class_<H3Weights>(m, "H3Weights", "The overlap areas between the cells of a grid and the H3 hexagons of a resolution.")
        .def_prop_ro("num_points", [](const H3Weights& w) { return w.numPoints; })
        .def_prop_ro("num_hexagons", [](const H3Weights& w) { return static_cast<int64_t>(w.hexes.size()); })
        .def_prop_ro("num_weights", [](const H3Weights& w) { return static_cast<int64_t>(w.overlap.size()); })
        .def_prop_ro("nbytes", [](const H3Weights& w) { return static_cast<int64_t>(w.nbytes()); })
        .def("to_arrow", [](const H3Weights& w) {
            nb::gil_scoped_release release;
            return w.toArrow();
        }, "The weights as columns h3 (uint64), point_index (int64) and overlap_km2 (float64), sorted by h3 then point_index.")
        .def("apply", [](const H3Weights& w, nb::object values) {
            auto vals = importDoubles(values, "values");
            nb::gil_scoped_release release;
            return w.apply(vals);
        }, "values"_a,
        "The area-weighted mean of values (float64, one per grid point; null and NaN are missing) of every hexagon: "
        "columns h3, latitude, longitude, value (null where no valid cell overlaps) and coverage.");

    m.def("h3_conservative_weights", [](nb::object lats, nb::object lons, int nj, int ni, int resolution, int threads) {
        checkResolution(resolution);
        if (nj < 2 || ni < 2) {
            throw InvalidSchemaException("h3_method='conservative' needs a structured grid with at least 2 rows and 2 columns");
        }
        auto vlats = importDoubles(lats, "lats");
        auto vlons = importDoubles(lons, "lons");
        nb::gil_scoped_release release;
        return H3Weights::build(vlats, vlons, static_cast<size_t>(nj), static_cast<size_t>(ni), resolution, threads);
    }, "lats"_a, "lons"_a, "nj"_a, "ni"_a, "resolution"_a, "threads"_a = 0,
    "The overlap areas of the cells of a grid (nj rows of ni points, latitudes and longitudes in degrees) with the H3 "
    "hexagons of the resolution.");

    m.def("h3_cell_area_km2", [](nb::object cells) {
        std::vector<uint8_t> valid;
        auto vcells = importUInt64s(cells, "cells", valid);
        const size_t n = vcells.size();
        auto area = std::make_shared<std::vector<double>>(n, 0.0);
        Validity validity(n);
        for (size_t i = 0; i < n; ++i) {
            double a = 0.0;
            if (!valid[i] || !gta_h3_isValidCell(vcells[i]) || gta_h3_cellAreaKm2(vcells[i], &a) != E_SUCCESS) {
                validity.setNull(i);
                continue;
            }
            (*area)[i] = a * kAreaScale;
        }
        auto data = std::make_shared<ArrowData>(static_cast<int64_t>(n));
        data->addRaw("area_km2", NANOARROW_TYPE_DOUBLE, rawBytes(area->data(), n * 8), validity.take(), validity.nullCount);
        return data;
    }, "cells"_a, "The area of every H3 cell in km2 on a sphere of radius 6371.0088 km (column area_km2); null for a null or invalid cell.");

    m.def("h3_pentagons", [](int resolution) {
        checkResolution(resolution);
        std::vector<H3Index> out(12, 0);
        if (gta_h3_getPentagons(resolution, out.data()) != E_SUCCESS) {
            throw InvalidSchemaException("no H3 pentagons for resolution " + std::to_string(resolution));
        }
        std::sort(out.begin(), out.end());
        auto data = std::make_shared<ArrowData>(12);
        data->addRaw("h3", NANOARROW_TYPE_UINT64, rawBytes(out.data(), 12 * 8));
        return data;
    }, "resolution"_a, "The 12 pentagons of an H3 resolution (column h3, uint64).");
}
