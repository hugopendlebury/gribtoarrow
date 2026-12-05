#ifndef ARROW_UTILS_INCLUDED
#define ARROW_UTILS_INCLUDED

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <vector>
#include <arrow/api.h>

struct data_row {
  int64_t parameterId;
  std::optional<double> additionValue;
  std::optional<double> subtractionValue;
  std::optional<double> multiplicationValue;
  std::optional<double> divisionValue;
  std::optional<double> ceilingValue;
};

arrow::Result<std::vector<data_row>> ColumnarTableToVector(
    const std::shared_ptr<arrow::Table>& table);


// If replaceMissingWithNull is true values equal to missingValue become nulls
arrow::Result<std::shared_ptr<arrow::Array>> doubleFieldToArrow(long numberOfPoints,
        const double *fieldValues,
        bool replaceMissingWithNull,
        double missingValue = 9999.0);

arrow::Result<std::shared_ptr<arrow::Array>> fieldToArrow(long numberOfPoints, long value );
arrow::Result<std::shared_ptr<arrow::Array>> fieldToArrow(long numberOfPoints, u_int32_t value ) ;
arrow::Result<std::shared_ptr<arrow::Array>> fieldToArrow(long numberOfPoints, int32_t value ) ;
arrow::Result<std::shared_ptr<arrow::Array>> fieldToArrow(long numberOfPoints, uint8_t value );
arrow::Result<std::shared_ptr<arrow::Array>> fieldToArrow(long numberOfPoints, std::chrono::system_clock::time_point  value ) ;

#endif /* ARROW_UTILS_INCLUDED */