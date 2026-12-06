#ifndef GRIB_LOCATION_H_INCLUDED
#define GRIB_LOCATION_H_INCLUDED

#include <cstdint>
#include <memory>
#include <vector>

// Cached nearest point lookups for a set of locations on a particular grid.
// Owns the indexes which are re-used by later messages with the same grid.
// The arrays are shared with the Arrow data handed to python (zero copy), so they are immutable once built.
struct GribLocationData
{
    // Identifies this entry, the python layer caches the pass through location columns by it
    long id = 0;
    // Rows of the locations (in the order they were supplied) which are inside the grid area
    std::shared_ptr<std::vector<int64_t>> rows;
    // Indexes of the nearest grid points, to re-use with codes_get_double_elements
    std::vector<int> indexes;
    std::shared_ptr<std::vector<double>> distance;
    std::shared_ptr<std::vector<double>> nearestLatitude;
    std::shared_ptr<std::vector<double>> nearestLongitude;
};

#endif /*GRIB_LOCATION_H_INCLUDED*/
