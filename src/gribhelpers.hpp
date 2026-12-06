#pragma once
#include <memory>
#include <string>
#include <unordered_map>
#include <arrow/api.h>

std::unordered_map<std::string, std::shared_ptr<arrow::DataType>>  getConversionFieldDefinitions() ;
std::unordered_map<std::string, std::shared_ptr<arrow::DataType>>  getLocationFieldDefinitions() ;
