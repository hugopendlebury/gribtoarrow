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

        // The ids of the (at most) k points nearest to (lat, lon) whose chord distance is within maxChord2 (squared),
        // with their squared chord distances, nearest first. Ties (equal squared chord distance) are broken by the
        // lowest point id, so the first entry is `nearest`. Appended to `out`.
        struct Neighbour {
            double d2;
            int64_t id;
            bool operator<(const Neighbour& o) const { return d2 < o.d2 || (d2 == o.d2 && id < o.id); }
        };
        void nearestK(double latDegrees, double lonDegrees, size_t k, double maxChord2,
                      std::vector<Neighbour>& out) const {
            if (_points.empty() || k == 0) {
                return;
            }
            double q[3];
            toUnitVector(latDegrees, lonDegrees, q);
            std::vector<Neighbour> heap;  // a max heap on (d2, id): the worst kept neighbour is at the front
            heap.reserve(k);
            searchK(0, _points.size(), q, k, maxChord2, heap);
            std::sort_heap(heap.begin(), heap.end());
            out.insert(out.end(), heap.begin(), heap.end());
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

        static void considerK(const Point& p, const double q[3], size_t k, double bound2, std::vector<Neighbour>& heap) {
            const double dx = p.c[0] - q[0], dy = p.c[1] - q[1], dz = p.c[2] - q[2];
            const Neighbour n{dx * dx + dy * dy + dz * dz, p.id};
            if (n.d2 > bound2) {
                return;
            }
            if (heap.size() < k) {
                heap.push_back(n);
                std::push_heap(heap.begin(), heap.end());
            } else if (n < heap.front()) {
                std::pop_heap(heap.begin(), heap.end());
                heap.back() = n;
                std::push_heap(heap.begin(), heap.end());
            }
        }

        void searchK(size_t lo, size_t hi, const double q[3], size_t k, double maxChord2,
                     std::vector<Neighbour>& heap) const {
            if (hi - lo <= kLeafSize) {
                for (size_t i = lo; i < hi; ++i) {
                    considerK(_points[i], q, k, maxChord2, heap);
                }
                return;
            }
            const size_t mid = lo + (hi - lo) / 2;
            const Point& node = _points[mid];
            const int dim = _dim[mid];
            considerK(node, q, k, maxChord2, heap);
            const double diff = q[dim] - node.c[dim];
            // the far side can only hold a neighbour if it is not farther than the worst one kept (<=: equal
            // distances are visited, the lowest id wins) or, until k are kept, than the bound
            auto farSideNeeded = [&]() {
                return diff * diff <= (heap.size() < k ? maxChord2 : heap.front().d2);
            };
            if (diff < 0) {
                searchK(lo, mid, q, k, maxChord2, heap);
                if (farSideNeeded()) {
                    searchK(mid + 1, hi, q, k, maxChord2, heap);
                }
            } else {
                searchK(mid + 1, hi, q, k, maxChord2, heap);
                if (farSideNeeded()) {
                    searchK(lo, mid, q, k, maxChord2, heap);
                }
            }
        }

        std::vector<Point> _points;
        std::vector<uint8_t> _dim;
};

#endif /*KDTREE_H_INCLUDED*/
