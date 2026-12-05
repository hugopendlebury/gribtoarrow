#include "griblocationdata.hpp"

GribLocationData::GribLocationData(long numberOfPoints,
                    std::vector<int> indexes,
                    std::shared_ptr<arrow::Array> latsArray,
                    std::shared_ptr<arrow::Array> lonsArray,
                    std::shared_ptr<arrow::Array> distanceArray,
                    std::shared_ptr<arrow::Array> outlatsArray,
                    std::shared_ptr<arrow::Array> outlonsArray,
                    std::shared_ptr<arrow::RecordBatch> tableData) :
                    numberOfPoints(numberOfPoints),
                    indexes(std::move(indexes)),
                    latsArray(std::move(latsArray)),
                    lonsArray(std::move(lonsArray)),
                    distanceArray(std::move(distanceArray)),
                    outlatsArray(std::move(outlatsArray)),
                    outlonsArray(std::move(outlonsArray)),
                    tableData(std::move(tableData)) {}
