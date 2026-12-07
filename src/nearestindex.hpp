#ifndef NEAREST_INDEX_H_INCLUDED
#define NEAREST_INDEX_H_INCLUDED

#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <utility>
#include <vector>

#include "kdtree.hpp"

// Grid-agnostic nearest point logic, shared by GRIB and (later) Zarr grids. A grid is just a list of point
// coordinates in degrees: regular, reduced or curvilinear 2-D lat/lon grids all look the same here.

// eccodes' geographic_distance_spherical (spherical law of cosines), radius in km, angles in degrees
inline double sphericalDistanceKm(double radius, double lon1, double lat1, double lon2, double lat2) {
    const double rad = std::acos(0.0) / 90.0;
    if (lat1 == lat2 && lon1 == lon2) {
        return 0.0;
    }
    if (lon1 >= 360) lon1 -= 360.0;
    if (lon2 >= 360) lon2 -= 360.0;
    const double rlat1 = lat1 * rad, rlat2 = lat2 * rad;
    const double rlon1 = lon1 * rad, rlon2 = lon2 * rad;
    double a = std::sin(rlat1) * std::sin(rlat2) + std::cos(rlat1) * std::cos(rlat2) * std::cos(rlon2 - rlon1);
    if (a > 1.0) a = 1.0;
    if (a < -1.0) a = -1.0;
    return radius * std::acos(a);
}

// eccodes' normalise_longitude_in_degrees (0..360)
inline double normaliseLongitude360(double lon) {
    while (lon < 0) lon += 360;
    while (lon > 360) lon -= 360;
    return lon;
}

// Exact nearest point of a set of grid points. Points with a non finite or out of range (|lat| > 90) coordinate
// are never returned (they are not put in the tree). Ties are broken by the lowest point index.
class NearestIndex
{
    public:
        struct Result {
            int64_t index;   // -1: no point (empty index, invalid query, or farther than maxDistanceKm)
            double distance; // km, NaN for an invalid query or an empty index
        };

        // radiusKm: sphere radius for the distances. maxDistanceKm: a nearest point farther than this (km) is
        // reported as index -1 (outside the domain); infinity disables the test.
        NearestIndex(const double* lats, const double* lons, size_t n, double radiusKm,
                     double maxDistanceKm = std::numeric_limits<double>::infinity())
            : _lats(lats, lats + n), _lons(lons, lons + n), _radiusKm(radiusKm), _maxDistanceKm(maxDistanceKm) {
            std::vector<double> vlats, vlons;
            vlats.reserve(n);
            vlons.reserve(n);
            _ids.reserve(n);
            for (size_t i = 0; i < n; ++i) {
                if (validLat(lats[i]) && std::isfinite(lons[i])) {
                    vlats.push_back(lats[i]);
                    vlons.push_back(lons[i]);
                    _ids.push_back(static_cast<int64_t>(i));
                }
            }
            _tree = std::make_unique<SphereKdTree>(vlats.data(), vlons.data(), vlats.size());
        }

        size_t size() const { return _lats.size(); }
        double radiusKm() const { return _radiusKm; }
        double maxDistanceKm() const { return _maxDistanceKm; }

        Result query(double lat, double lon) const {
            if (!validLat(lat) || !std::isfinite(lon) || _ids.empty()) {
                return {-1, std::nan("")};
            }
            const int64_t k = _tree->nearest(lat, lon);
            const int64_t idx = _ids[k];
            const double d = sphericalDistanceKm(_radiusKm, normaliseLongitude360(lon), lat, _lons[idx], _lats[idx]);
            return {d <= _maxDistanceKm ? idx : -1, d};
        }

        // The (at most) k nearest points to (lat, lon) within maxDistanceKm (inclusive), nearest first, as
        // (point index, distance km) pairs appended to `out`. Ordered by chord distance (the order of the great
        // circle distance) with ties broken by the lowest point index; the distances are those of `query`, so the
        // first neighbour is the one `query` returns. An invalid query or an empty index adds nothing.
        void queryK(double lat, double lon, size_t k, double maxDistanceKm,
                    std::vector<std::pair<int64_t, double>>& out) const {
            if (!validLat(lat) || !std::isfinite(lon) || _ids.empty() || k == 0) {
                return;
            }
            // chord of the angle maxDistance / radius, inflated a little: the exact test below is on the distance
            double bound2 = std::numeric_limits<double>::infinity();
            const double angle = maxDistanceKm / _radiusKm;
            if (angle < std::acos(-1.0)) {
                const double chord = 2.0 * std::sin(angle / 2.0);
                bound2 = chord * chord * (1.0 + 1e-6) + 1e-24;
            }
            std::vector<SphereKdTree::Neighbour> found;
            _tree->nearestK(lat, lon, k, bound2, found);
            const double lon360 = normaliseLongitude360(lon);
            for (const auto& n : found) {
                const int64_t idx = _ids[n.id];
                const double d = sphericalDistanceKm(_radiusKm, lon360, lat, _lons[idx], _lats[idx]);
                if (d <= maxDistanceKm) {
                    out.emplace_back(idx, d);
                }
            }
        }

    private:
        static bool validLat(double lat) { return std::isfinite(lat) && lat >= -90.0 && lat <= 90.0; }

        std::vector<double> _lats, _lons;
        std::vector<int64_t> _ids;
        std::unique_ptr<SphereKdTree> _tree;
        double _radiusKm, _maxDistanceKm;
};

#endif /*NEAREST_INDEX_H_INCLUDED*/
