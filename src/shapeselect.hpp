#pragma once

// Which grid points of a grid are selected by the shapes of a PolygonSet (docs/plans/shapes.md). The functions live
// in polygons.cpp, the only translation unit compiled with -ffp-contract=off, so that the readers (gribmessage.cpp)
// can use the kernels without including polygons.hpp.

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

class PolygonSet;

namespace shapeselect {

enum class Cells : int { Centre = 0, Touched = 1, Fraction = 2 };

// The (shape, point) pairs sorted by shape and then point. `fractions` is only filled for Cells::Touched / Fraction.
struct Membership
{
    std::vector<uint32_t> shapeIds;
    std::vector<int64_t> pointIndex;
    std::vector<double> fractions;
};

// What a reader needs to select points with shapes (set once with setShapes, immutable afterwards)
struct ShapeOptions
{
    std::shared_ptr<const PolygonSet> shapes;
    Cells cells = Cells::Centre;
    // if_empty="nearest": a shape without any point gets the grid point nearest to its representative point
    bool nearestIfEmpty = true;
    std::vector<double> representativeLatitudes;
    std::vector<double> representativeLongitudes;
};

size_t shapeCount(const PolygonSet& shapes);

// The grid that is the product of lat axis (slowest) x lon axis. Throws std::invalid_argument with the structured
// grid error for cells touched / fraction on unusable axes.
void selectRegular(const PolygonSet& shapes, const double* lats, size_t nlat, const double* lons, size_t nlon,
                   Cells cells, Membership& out);

// Any set of points. For touched / fraction `nj` x `ni` (point index j * ni + i) is the layout of the points, or
// 0 x 0 when there is none (then std::invalid_argument is thrown with the structured grid error).
void selectPoints(const PolygonSet& shapes, const double* lats, const double* lons, size_t n, Cells cells, size_t nj,
                  size_t ni, Membership& out);

}  // namespace shapeselect
