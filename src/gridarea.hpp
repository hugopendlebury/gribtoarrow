#ifndef GRID_AREA_H_INCLUDED
#define GRID_AREA_H_INCLUDED

#include <cstddef>
#include <functional>
#include <ostream>

class GridArea
{

    public:

        const double m_latitudeOfFirstPoint;
        // Longitudes are standardised to -180..180
        const double m_longitudeOfFirstPoint;
        const double m_latitudeOfLastPoint;
        const double m_longitudeOfLastPoint;
        const bool m_iScansNegatively;
        const bool m_jScansPositively;
        const long m_numberOfPoints;
        // True if the grid covers all longitudes (first / last longitude are then not a bounding box)
        const bool m_globalLongitude;
        friend std::ostream& operator<<(std::ostream &os, const GridArea& a);


        GridArea(const double latitudeOfFirstPoint,
                const double longitudeOfFirstPoint,
                const double latitudeOfLastPoint,
                const double longitudeOfLastPoint,
                const bool iScansNegatively,
                const bool jScansPositively,
                const long numberOfPoints,
                const bool globalLongitude = false) : m_latitudeOfFirstPoint(latitudeOfFirstPoint),
                                             m_longitudeOfFirstPoint(longitudeOfFirstPoint),
                                             m_latitudeOfLastPoint(latitudeOfLastPoint),
                                             m_longitudeOfLastPoint(longitudeOfLastPoint),
                                             m_iScansNegatively(iScansNegatively),
                                             m_jScansPositively(jScansPositively),
                                             m_numberOfPoints(numberOfPoints),
                                             m_globalLongitude(globalLongitude) {}

        // Match all fields incase of collision
        bool operator==(const GridArea& other) const
        {
            return m_latitudeOfFirstPoint == other.m_latitudeOfFirstPoint
                    && m_longitudeOfFirstPoint == other.m_longitudeOfFirstPoint
                    && m_latitudeOfLastPoint == other.m_latitudeOfLastPoint
                    && m_longitudeOfLastPoint == other.m_longitudeOfLastPoint
                    && m_iScansNegatively == other.m_iScansNegatively
                    && m_jScansPositively == other.m_jScansPositively
                    && m_numberOfPoints == other.m_numberOfPoints
                    && m_globalLongitude == other.m_globalLongitude;
        }

};

namespace std {
template<>
struct hash<GridArea>
{
    size_t operator()(const GridArea& ga) const noexcept
    {
        size_t seed = 0;
        auto combine = [&seed](size_t value) {
            // boost style hash_combine
            seed ^= value + 0x9e3779b97f4a7c15ULL + (seed << 6) + (seed >> 2);
        };
        std::hash<double> hd;
        std::hash<long> hl;
        combine(hd(ga.m_latitudeOfFirstPoint));
        combine(hd(ga.m_longitudeOfFirstPoint));
        combine(hd(ga.m_latitudeOfLastPoint));
        combine(hd(ga.m_longitudeOfLastPoint));
        combine(hl(ga.m_numberOfPoints));
        combine(hl(ga.m_iScansNegatively ? 1 : 0));
        combine(hl(ga.m_jScansPositively ? 1 : 0));
        combine(hl(ga.m_globalLongitude ? 1 : 0));
        return seed;
    }
};
}

#endif /*GRID_AREA_H_INCLUDED*/
