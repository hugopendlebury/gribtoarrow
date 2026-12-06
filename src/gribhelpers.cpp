#include <arrow/api.h>
#include <memory>
#include <string>
#include <unordered_map>
#include <utility>
#include <cstdint>
#include <iomanip>
#include <chrono>
#include <sstream>
#include <time.h>
#include <vector>
#include "gribhelpers.hpp"

std::unordered_map<std::string, std::shared_ptr<arrow::DataType>>  getConversionFieldDefinitions() {

    std::unordered_map<std::string, std::shared_ptr<arrow::DataType>> fieldTypes;
    fieldTypes.emplace(std::make_pair("parameterId", arrow::int64()));
    fieldTypes.emplace(std::make_pair("addition_value", arrow::float64()));
    fieldTypes.emplace(std::make_pair("subtraction_value", arrow::float64()));
    fieldTypes.emplace(std::make_pair("multiplication_value", arrow::float64()));
    fieldTypes.emplace(std::make_pair("division_value", arrow::float64()));
    fieldTypes.emplace(std::make_pair("ceiling_value", arrow::float64()));

    return fieldTypes;

}

std::unordered_map<std::string, std::shared_ptr<arrow::DataType>>  getLocationFieldDefinitions() {

    std::unordered_map<std::string, std::shared_ptr<arrow::DataType>> fieldTypes;
    fieldTypes.emplace(std::make_pair("lat", arrow::float64()));
    fieldTypes.emplace(std::make_pair("lon", arrow::float64()));

    return fieldTypes;

}