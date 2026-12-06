#ifndef GRID_AREA_H_INCLUDED
#define GRID_AREA_H_INCLUDED

#include <cstddef>
#include <functional>
#include <ostream>
#include <string>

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
        // Cache-key fields that stop grids from different editions / representations sharing
        // cached nearest-point indexes (raw longitudes are un-normalised, as stored in the message)
        const long m_edition;
        const double m_rawLongitudeOfFirstPoint;
        const double m_rawLongitudeOfLastPoint;
        const std::string m_gridType;
        // Robust identity of the grid (md5 of the grid section, or the grid defining keys). Part of the cache key.
        const std::string m_gridId;
        // True if the corner fields above describe a lat/lon bounding box (regular_ll / regular_gg). Other
        // grids are tested for being inside the domain with the nearest point distance instead.
        const bool m_isBoundingBox;
        friend std::ostream& operator<<(std::ostream &os, const GridArea& a);


        GridArea(const double latitudeOfFirstPoint,
                const double longitudeOfFirstPoint,
                const double latitudeOfLastPoint,
                const double longitudeOfLastPoint,
                const bool iScansNegatively,
                const bool jScansPositively,
                const long numberOfPoints,
                const bool globalLongitude = false,
                const long edition = 0,
                const double rawLongitudeOfFirstPoint = 0.0,
                const double rawLongitudeOfLastPoint = 0.0,
                const std::string gridType = "",
                const std::string gridId = "",
                const bool isBoundingBox = true) : m_latitudeOfFirstPoint(latitudeOfFirstPoint),
                                             m_longitudeOfFirstPoint(longitudeOfFirstPoint),
                                             m_latitudeOfLastPoint(latitudeOfLastPoint),
                                             m_longitudeOfLastPoint(longitudeOfLastPoint),
                                             m_iScansNegatively(iScansNegatively),
                                             m_jScansPositively(jScansPositively),
                                             m_numberOfPoints(numberOfPoints),
                                             m_globalLongitude(globalLongitude),
                                             m_edition(edition),
                                             m_rawLongitudeOfFirstPoint(rawLongitudeOfFirstPoint),
                                             m_rawLongitudeOfLastPoint(rawLongitudeOfLastPoint),
                                             m_gridType(gridType),
                                             m_gridId(gridId),
                                             m_isBoundingBox(isBoundingBox) {}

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
                    && m_globalLongitude == other.m_globalLongitude
                    && m_edition == other.m_edition
                    && m_rawLongitudeOfFirstPoint == other.m_rawLongitudeOfFirstPoint
                    && m_rawLongitudeOfLastPoint == other.m_rawLongitudeOfLastPoint
                    && m_gridType == other.m_gridType
                    && m_gridId == other.m_gridId
                    && m_isBoundingBox == other.m_isBoundingBox;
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
        combine(hl(ga.m_edition));
        combine(hd(ga.m_rawLongitudeOfFirstPoint));
        combine(hd(ga.m_rawLongitudeOfLastPoint));
        combine(std::hash<std::string>()(ga.m_gridType));
        combine(std::hash<std::string>()(ga.m_gridId));
        combine(hl(ga.m_isBoundingBox ? 1 : 0));
        return seed;
    }
};
}

#endif /*GRID_AREA_H_INCLUDED*/
