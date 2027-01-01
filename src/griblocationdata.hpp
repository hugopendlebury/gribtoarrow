#ifndef GRIB_LOCATION_H_INCLUDED
#define GRIB_LOCATION_H_INCLUDED

#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

// The k nearest grid points within max_distance of each location of a GribLocationData (nearest first), the
// per grid cache behind nearest="valid" and neighbours=k, or the points a bilinear interpolation uses. Grid points are numbered as in the "values" array.
struct GribCandidateTable
{
    // candidates of the location at position i of GribLocationData::rows: offsets[i] .. offsets[i + 1]
    std::vector<int64_t> offsets;
    std::vector<int32_t> indexes;
    std::vector<double> distance;  // km
    std::vector<double> weight;    // interpolate="bilinear" only (see bilinear.hpp), else empty
    // coordinates of every grid point, indexed like the "values" array
    std::vector<double> gridLatitude;
    std::vector<double> gridLongitude;
};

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
    // The positions of `indexes` sorted by index, built on first use (see fastdecode::decodeAt)
    std::once_flag orderOnce;
    std::vector<uint32_t> order;
    std::shared_ptr<std::vector<double>> distance;
    std::shared_ptr<std::vector<double>> nearestLatitude;
    std::shared_ptr<std::vector<double>> nearestLongitude;
    // Selection by shapes only (see GribReader::setShapes): `rows` holds the shape ids, `distance` is null and
    // `fraction` the float32 cell fractions as bytes (cells="touched" / "fraction"), else null
    std::shared_ptr<std::vector<uint8_t>> fraction;
    // Built on first use by the options that need it (see GribReader::setLocationOptions)
    std::mutex candidatesMutex;
    std::shared_ptr<const GribCandidateTable> candidates;
};

#endif /*GRIB_LOCATION_H_INCLUDED*/
