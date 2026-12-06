#ifndef KDTREE_H_INCLUDED
#define KDTREE_H_INCLUDED

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <vector>

// Exact nearest neighbour search over points on the unit sphere.
// Points are held as 3D unit vectors; the nearest point by chord distance is also the nearest by great circle
// distance. The tree is an implicit balanced k-d tree: the median point of each range is the node (children are the
// ranges either side of it) and leaves are ranges of up to kLeafSize points which are scanned linearly.
// Ties (equal squared chord distance) are broken by the lowest point id.
class SphereKdTree
{
    public:
        static void toUnitVector(double latDegrees, double lonDegrees, double out[3]) {
            const double deg = std::acos(-1.0) / 180.0;
            const double lat = latDegrees * deg;
            const double lon = lonDegrees * deg;
            const double c = std::cos(lat);
            out[0] = c * std::cos(lon);
            out[1] = c * std::sin(lon);
            out[2] = std::sin(lat);
        }

        // Point i (0 <= i < n) has the id i
        SphereKdTree(const double* lats, const double* lons, size_t n) : _points(n), _dim(n, 0) {
            for (size_t i = 0; i < n; ++i) {
                double v[3];
                toUnitVector(lats[i], lons[i], v);
                _points[i] = {{v[0], v[1], v[2]}, static_cast<int64_t>(i)};
            }
            build(0, n);
        }

        // id of the nearest point to (lat, lon), or -1 if the tree is empty
        int64_t nearest(double latDegrees, double lonDegrees) const {
            if (_points.empty()) {
                return -1;
            }
            double q[3];
            toUnitVector(latDegrees, lonDegrees, q);
            Best best{std::numeric_limits<double>::infinity(), -1};
            search(0, _points.size(), q, best);
            return best.id;
        }

    private:
        struct Point {
            double c[3];
            int64_t id;
        };
        struct Best {
            double d2;
            int64_t id;
        };
        static constexpr size_t kLeafSize = 8;

        void build(size_t lo, size_t hi) {
            // iterative over the larger side would be possible, depth is only log2(n) as the tree is balanced
            if (hi - lo <= kLeafSize) {
                return;
            }
            double mn[3] = {1e300, 1e300, 1e300}, mx[3] = {-1e300, -1e300, -1e300};
            for (size_t i = lo; i < hi; ++i) {
                for (int d = 0; d < 3; ++d) {
                    mn[d] = std::min(mn[d], _points[i].c[d]);
                    mx[d] = std::max(mx[d], _points[i].c[d]);
                }
            }
            int dim = 0;
            for (int d = 1; d < 3; ++d) {
                if (mx[d] - mn[d] > mx[dim] - mn[dim]) {
                    dim = d;
                }
            }
            const size_t mid = lo + (hi - lo) / 2;
            std::nth_element(_points.begin() + lo, _points.begin() + mid, _points.begin() + hi,
                             [dim](const Point& a, const Point& b) { return a.c[dim] < b.c[dim]; });
            _dim[mid] = static_cast<uint8_t>(dim);
            build(lo, mid);
            build(mid + 1, hi);
        }

        static void consider(const Point& p, const double q[3], Best& best) {
            const double dx = p.c[0] - q[0], dy = p.c[1] - q[1], dz = p.c[2] - q[2];
            const double d2 = dx * dx + dy * dy + dz * dz;
            if (d2 < best.d2 || (d2 == best.d2 && p.id < best.id)) {
                best.d2 = d2;
                best.id = p.id;
            }
        }

        void search(size_t lo, size_t hi, const double q[3], Best& best) const {
            if (hi - lo <= kLeafSize) {
                for (size_t i = lo; i < hi; ++i) {
                    consider(_points[i], q, best);
                }
                return;
            }
            const size_t mid = lo + (hi - lo) / 2;
            const Point& node = _points[mid];
            const int dim = _dim[mid];
            consider(node, q, best);
            const double diff = q[dim] - node.c[dim];
            if (diff < 0) {
                search(lo, mid, q, best);
                // <= so that equidistant points on the far side are visited (lowest id wins ties)
                if (diff * diff <= best.d2) {
                    search(mid + 1, hi, q, best);
                }
            } else {
                search(mid + 1, hi, q, best);
                if (diff * diff <= best.d2) {
                    search(lo, mid, q, best);
                }
            }
        }

        std::vector<Point> _points;
        std::vector<uint8_t> _dim;
};

#endif /*KDTREE_H_INCLUDED*/
