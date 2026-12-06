#ifndef GRIB_LOCATION_H_INCLUDED
#define GRIB_LOCATION_H_INCLUDED

#include <memory>
#include <vector>
#include <arrow/api.h>

// Cached nearest point lookups for a set of locations on a particular grid.
// Owns the indexes which are re-used by later messages with the same grid.
class GribLocationData
{

    public:

        long numberOfPoints;
        std::vector<int> indexes;
        std::shared_ptr<arrow::Array> latsArray;
        std::shared_ptr<arrow::Array> lonsArray;
        std::shared_ptr<arrow::Array> distanceArray;
        std::shared_ptr<arrow::Array> outlatsArray;
        std::shared_ptr<arrow::Array> outlonsArray;
        std::shared_ptr<arrow::RecordBatch> tableData;

        GribLocationData(long numberOfPoints,
                        std::vector<int> indexes,
                        std::shared_ptr<arrow::Array> latsArray,
                        std::shared_ptr<arrow::Array> lonsArray,
                        std::shared_ptr<arrow::Array> distanceArray,
                        std::shared_ptr<arrow::Array> outlatsArray,
                        std::shared_ptr<arrow::Array> outlonsArray,
                        std::shared_ptr<arrow::RecordBatch> tableData);
};

#endif /*GRIB_LOCATION_H_INCLUDED*/
