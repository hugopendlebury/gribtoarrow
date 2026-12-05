#include <algorithm>
#include <cstdio>
#include <limits>
#include <set>
#include <sstream>
#include <vector>
#include <arrow/api.h>
#include <arrow/dataset/api.h>
#include <arrow/compute/api.h>
#include <arrow/compute/expression.h>
#include <arrow/csv/api.h>
#include <arrow/result.h>
#include <arrow/status.h>
#include "eccodes.h"
#include "arrowutils.hpp"
#include "gridarea.hpp"
#include "gribreader.hpp"
#include "gribmessage.hpp"
#include "converter.hpp"
#include "gribhelpers.hpp"
#include "exceptions/nosuchgribfileexception.hpp"
#include "exceptions/nosuchlocationsfileexception.hpp"
#include "exceptions/arrowtablereadercreationexception.hpp"
#include "exceptions/arrowgenericexception.hpp"
#include "exceptions/invalidcsvexception.hpp"
#include "exceptions/invalidschemaexception.hpp"
#include "exceptions/gribexception.hpp"

using namespace std;
namespace cp = arrow::compute;
namespace ad = arrow::dataset;

GribReader::GribReader(string filepath) : filepath(filepath) {
    // Open the file before anything else is allocated so a throw leaks nothing
    fin = fopen(filepath.c_str(), "rb");
    if (fin == nullptr) {
        throw NoSuchGribFileException(filepath);
    }
}

GribReader::~GribReader() {
    // Delete any message we read ahead before closing the file
    pendingMessage.reset();
    if (fin != nullptr) {
        fclose(fin);
        fin = nullptr;
    }
}

GribReader& GribReader::withLocations(std::shared_ptr<arrow::Table> locations) {
    //TODO - add some validation
    validateLocationFields(locations, " passed locations via arrow");
    locations = enrichLocationsWithSurrogateKey(locations);
    locations = castTableFields(locations, " passed locations via arrow",  getLocationFieldDefinitions());
    this->shared_locations = locations;
    return *this;
}

void GribReader::validateLocationFields(std::shared_ptr<arrow::Table> locations, std::string table_name) {
    auto table = locations.get();
    auto columns = table->ColumnNames();
    std::set<std::string> columnsSet(std::make_move_iterator(columns.begin()),
              std::make_move_iterator(columns.end()));


    std::vector<std::string> required_columns = {"lat", 
                                                "lon"};

    for (auto col : required_columns) {
        const bool is_in = columnsSet.find(col) != columnsSet.end();
        if (!is_in){
            std::string errDetail = "Column " + col + " is not present in schema of table " + table_name;
            throw InvalidSchemaException(errDetail);
        }
    }
}

std::shared_ptr<arrow::Table> GribReader::enrichLocationsWithSurrogateKey(std::shared_ptr<arrow::Table> locations) {
        //Append an additional column to the table called surrogate key

    auto locationsTable = locations.get();
    auto columns = locationsTable->ColumnNames();
    std::set<std::string> columnsSet(std::make_move_iterator(columns.begin()),
              std::make_move_iterator(columns.end()));

    const bool hasSurrogateKey = columnsSet.find("surrogate_key") != columnsSet.end();

    if (!hasSurrogateKey) {
        auto numberOfRows = locationsTable->num_rows();
        auto surrogate_columns = createSurrogateKeyCol(numberOfRows);
        if (!surrogate_columns.ok()) {
            throw ArrowGenericException("Error creating surrogate key " + surrogate_columns.status().message());
        }
        auto skField = arrow::field("surrogate_key", arrow::uint32());
        auto chunkedArray = std::make_shared<arrow::ChunkedArray>(surrogate_columns.ValueOrDie());
        auto locationsResult = locationsTable->AddColumn(0, skField, chunkedArray);
        if (!locationsResult.ok()) {
            std::string errDetails = "Error adding surrogate key " 
                    " " + locationsResult.status().message();
                throw UnableToCreateArrowTableReaderException(errDetails);
            
        } 
        return locationsResult.ValueOrDie();
    }
    return locations;

}

GribReader& GribReader::withEnabledStationFiltering(bool enableFiltering) {
    this->filteringEnabled = enableFiltering;
    return *this;
}


GribReader& GribReader::withRepeatableIterator(bool repeatable) {
    this->isRepeatable = repeatable;
    return *this;
}

void GribReader::validateConversionFields(std::shared_ptr<arrow::Table> conversions, std::string table_name) {
    auto table = conversions.get();
    auto columns = table->ColumnNames();
    std::set<std::string> columnsSet(std::make_move_iterator(columns.begin()),
              std::make_move_iterator(columns.end()));


    std::vector<std::string> required_columns = {"parameterId", 
                                        "addition_value", 
                                        "subtraction_value",
                                        "multiplication_value",
                                        "division_value",
                                        "ceiling_value"};

    for (auto col : required_columns) {
        const bool is_in = columnsSet.find(col) != columnsSet.end();
        if (!is_in){
            std::string errDetail = "Column " + col + " is not present in schema of table " + table_name;
            throw InvalidSchemaException(errDetail);
        }
    }
}

arrow::ArrayVector GribReader::castColumn(std::shared_ptr<arrow::Table> locations,
                    std::string colName,
                    std::shared_ptr<arrow::DataType> fieldType) {

    auto col = locations->GetColumnByName(colName);
    cp::CastOptions castOptions;
    castOptions.to_type = fieldType.get();

    arrow::ArrayVector chunkVector;

    for (const auto& chunk : col->chunks()) {
        auto result = cp::Cast(*chunk, fieldType.get(), castOptions);
        if (result.ok()) {
            chunkVector.emplace_back(result.ValueOrDie());
        } else{
            std::string errMsg = "Unable to cast conversion column " + colName + " " + result.status().message();
            throw InvalidSchemaException(errMsg);
        }
    }
    return chunkVector;
}

std::shared_ptr<arrow::Table> GribReader::castTableFields(std::shared_ptr<arrow::Table> arrow_table,
                                                             std::string table_name,
                                                             std::unordered_map<std::string, std::shared_ptr<arrow::DataType>> fieldTypes) {
    
    //Ok this is a PITA - Although there is a .swap method of a column it doesn't work if we want to 
    //swap the column with a new data type or had an issue with 
    //TODO see if we can use swap - was it a problem with mixing datatypes which was resolved on 3rd Feb ?
    //trying to remove and add wasn't working either so we basically create a new table

    auto table = arrow_table.get();

    
    std::vector<std::shared_ptr<arrow::ChunkedArray>> resultsArray;
    arrow::FieldVector fieldVector;

    //We don't want to loose any columns which won't be cast
    auto columnNames = table->ColumnNames();
                                   
    for (auto columnName : columnNames) {

        auto it = fieldTypes.find(columnName);
        
        if(it != fieldTypes.end()) {
            auto colName = it->first;
            auto colType = it->second;
            fieldVector.push_back(arrow::field(colName, colType));
            
            auto chunkVector = castColumn(arrow_table, colName, colType);
            auto chunkedArrayResult = arrow::ChunkedArray::Make(chunkVector, colType);
            if(chunkedArrayResult.ok()) {
                resultsArray.emplace_back(chunkedArrayResult.ValueOrDie());
            }else {
                std::string errMsg = "Unable to create arrow column for column " + colName  + " " + chunkedArrayResult.status().message();
                throw InvalidSchemaException(errMsg);
            } 
        }
        else { 
            //Make sure we add any columns which aren't cast to the table
            //This whole thing seems to messy and complex
            //TODO - Investigate issue with swap 
            //This is a small table so although not ideal this will do for now
            auto col = table->GetColumnByName(columnName);
            fieldVector.push_back(arrow::field(columnName, col->type()));
            resultsArray.emplace_back(col);
        }
    }

    auto schema = arrow::schema(fieldVector);
    auto newTable = arrow::Table::Make(schema, resultsArray);

    return newTable;

}

GribReader& GribReader::withLocations(std::string path){

    //Reads a CSV  with the location data and enriches it with a row_number / surrogate_key

    std::shared_ptr<arrow::Table> locations = getTableFromCsv(path, arrow::csv::ConvertOptions::Defaults());
    return withLocations(locations);

}

enum conversionMethods {
    Add,
    Subtract,
    Multiply,
    Divide
};

enum conversionDataTypes {
    String,
    Float
};


GribReader& GribReader::withConversions(std::string conversionsPath) {

    auto fieldTypes = getConversionFieldDefinitions();

    auto convertOptions = arrow::csv::ConvertOptions::Defaults();
    convertOptions.column_types = fieldTypes;

    std::shared_ptr<arrow::Table> conversions = getTableFromCsv(conversionsPath, convertOptions);
    validateConversionFields(conversions, " passed conversions via arrow");
    withConversions(conversions);
    return *this;
}

GribReader& GribReader::withConversions(std::shared_ptr<arrow::Table> conversions) {

    //the table should contain 2 columns "lat" and "lon"
    validateConversionFields(conversions, " passed conversions via arrow");
    conversions = castTableFields(conversions, " passed conversions via arrow",  getConversionFieldDefinitions());
        
    auto rowConversion = ColumnarTableToVector(conversions);
    if (!rowConversion.ok()) {
        throw ArrowGenericException("Error reading conversions " + rowConversion.status().message());
    }

    for (const auto& row : rowConversion.ValueOrDie()) {

        // TODO: row.ceilingValue is read but is not applied yet
        vector<pair<conversionMethods, optional<double>>> methods {
                            make_pair(conversionMethods::Add, row.additionValue),
                            make_pair(conversionMethods::Subtract, row.subtractionValue),
                            make_pair(conversionMethods::Multiply, row.multiplicationValue),
                            make_pair(conversionMethods::Divide , row.divisionValue)
        };

        pair<conversionMethods, optional<double>> firstMatch;
        bool match = false;
        for(const auto& method: methods) {
            if(method.second.has_value()) {
                match = true;
                firstMatch = method;
                break;
            }
        }

        if (match) {

            std::function<arrow::Result<arrow::Datum>(arrow::Datum, arrow::Datum)> conversionFunc;

            switch(firstMatch.first) {
                case conversionMethods::Add:
                    conversionFunc = [](arrow::Datum lhs, arrow::Datum rhs) {
                        return cp::Add(lhs, rhs);
                    };
                    break;
                case conversionMethods::Subtract:
                    conversionFunc = [](arrow::Datum lhs, arrow::Datum rhs) {
                        return cp::Subtract(lhs, rhs);
                    };
                    break;
                case conversionMethods::Multiply:
                    conversionFunc = [](arrow::Datum lhs, arrow::Datum rhs) {
                        return cp::Multiply(lhs, rhs);
                    };
                    break;
                case conversionMethods::Divide:
                    conversionFunc = [](arrow::Datum lhs, arrow::Datum rhs) {
                        return cp::Divide(lhs, rhs);
                    };
                    break;
            }

            conversion_funcs.emplace(row.parameterId, Converter(conversionFunc, firstMatch.second.value()));
            
        }
        
    }
    
    return *this;
}

optional<function<arrow::Result<shared_ptr<arrow::Array>>(shared_ptr<arrow::Array>)>> GribReader::getConversions(long parameterId) {
    auto match = conversion_funcs.find((int64_t) parameterId);
    if (match == conversion_funcs.end()) {
        return std::nullopt;
    } else {
        return std::function<arrow::Result<std::shared_ptr<arrow::Array>>(std::shared_ptr<arrow::Array>)>(match->second);
    }
}

std::unique_ptr<GribMessage> GribReader::readMessage(bool failIfNoMessage) {
    int err = 0;
    codes_handle* h = codes_handle_new_from_file(0, fin, PRODUCT_GRIB, &err);
    if (h == nullptr) {
        if (failIfNoMessage || err != 0) {
            std::ostringstream oss;
            oss << "Error calling codes_handle_new_from_file got error code " << err
             << " whilst processing file " << filepath;
            throw GribException (oss.str());
        }
        return nullptr;
    }
    // GribMessage takes ownership of the handle
    return std::make_unique<GribMessage>(this, h, nextMessageId++);
}

void GribReader::startIteration() {
    if (isRepeatable) {
        pendingMessage.reset();
        fseek(fin, 0, SEEK_SET);
        isExhausted = false;
        nextMessageId = 0;
    }
    if (!isExhausted && !pendingMessage) {
        // The first message must exist, this reports files which aren't grib (e.g. compressed) early
        if (nextMessageId == 0) {
            pendingMessage = readMessage(true);
        }
    }
}

std::unique_ptr<GribMessage> GribReader::next() {
    if (pendingMessage) {
        return std::move(pendingMessage);
    }
    if (isExhausted) {
        return nullptr;
    }
    auto message = readMessage(false);
    if (!message) {
        isExhausted = true;
    }
    return message;
}

GribLocationData* GribReader::getLocationDataFromCache(const GridArea& area) {
    auto cache_result = location_cache.find(area);
    return cache_result != location_cache.end() ? cache_result->second.get() : nullptr;
}

GribLocationData* GribReader::addLocationDataToCache(const GridArea& area, std::unique_ptr<GribLocationData> locationData) {
    auto result = location_cache.emplace(area, std::move(locationData));
    return result.first->second.get();
}

std::shared_ptr<arrow::Table> GribReader::getLocations(const GridArea& ga) {

    if (!filteringEnabled) {
        return shared_locations;
    }

    auto search = locations_in_area.find(ga);
    if (search == locations_in_area.end()) {

            const bool latPositive = ga.m_jScansPositively;

            cp::Expression c1, c2;

            if(latPositive) {
                c1 = cp::greater_equal(cp::field_ref("lat"), cp::literal(ga.m_latitudeOfFirstPoint));
                c2 = cp::less_equal(cp::field_ref("lat"), cp::literal(ga.m_latitudeOfLastPoint));
            } else {
                c1 = cp::less_equal(cp::field_ref("lat"), cp::literal(ga.m_latitudeOfFirstPoint));
                c2 = cp::greater_equal(cp::field_ref("lat"), cp::literal(ga.m_latitudeOfLastPoint));
            }

            cp::Expression filterCondition = cp::and_(c1, c2);

            if (!ga.m_globalLongitude) {
                // Longitudes are standardised to -180..180 here
                const double lonLow = ga.m_iScansNegatively ? ga.m_longitudeOfLastPoint : ga.m_longitudeOfFirstPoint;
                const double lonHigh = ga.m_iScansNegatively ? ga.m_longitudeOfFirstPoint : ga.m_longitudeOfLastPoint;
                auto lonGe = cp::greater_equal(cp::field_ref("lon"), cp::literal(lonLow));
                auto lonLe = cp::less_equal(cp::field_ref("lon"), cp::literal(lonHigh));
                if (lonLow <= lonHigh) {
                    filterCondition = cp::and_({filterCondition, lonGe, lonLe});
                } else {
                    // The area crosses the antimeridian (e.g. 170E to 170W)
                    filterCondition = cp::and_(filterCondition, cp::or_(lonGe, lonLe));
                }
            }

            // Wrap the Table in a Dataset so we can use a Scanner
            std::shared_ptr<arrow::dataset::Dataset> dataset =
                    std::make_shared<arrow::dataset::InMemoryDataset>(shared_locations);

            auto options = std::make_shared<arrow::dataset::ScanOptions>();
            options->filter = filterCondition;

            auto builder = arrow::dataset::ScannerBuilder(dataset, options);
            auto scanner = builder.Finish();

            if (!scanner.ok()) {
                throw ArrowGenericException("Unable to create a scanner to filter the locations: " + scanner.status().message());
            }

            // Perform the Scan and make a Table with the result
            auto result = scanner.ValueOrDie()->ToTable();
            if (!result.ok()) {
                throw ArrowGenericException("Unable to filter the locations: " + result.status().message());
            }
            search = locations_in_area.emplace(ga, result.ValueOrDie()).first;
    }

    return search->second;
}

bool GribReader::hasLocations() {
    return shared_locations != nullptr;
}

std::shared_ptr<arrow::Table> GribReader::getTableFromCsv(std::string path, arrow::csv::ConvertOptions convertOptions){
    auto infile = arrow::io::ReadableFile::Open(path);

    if (infile.ok()) {

        auto csv_reader =
            arrow::csv::TableReader::Make(
            arrow::io::default_io_context(), infile.ValueOrDie(), arrow::csv::ReadOptions::Defaults(),
            arrow::csv::ParseOptions::Defaults(), convertOptions);
            
        if(csv_reader.ok()) {
            auto table = csv_reader.ValueOrDie()->Read();
            
            if (table.ok()) {
                return table.ValueOrDie();
            } else {
                std::string errDetails = "Error reading results into arrow table is this a valid CSV ? " + table.status().message();
                throw InvalidCSVException(errDetails );
            }

        } else {
            std::string errDetails = "Unable to create arrow CSV table reader for file " + path + 
                " " + csv_reader.status().message();
            throw UnableToCreateArrowTableReaderException(errDetails);
        }

    } else {
        throw NoSuchLocationsFileException(path + " " + infile.status().message());
    }

}

arrow::Result<std::shared_ptr<arrow::Array>> GribReader::createSurrogateKeyCol(long numberOfRows){

    if (numberOfRows > static_cast<long>(std::numeric_limits<uint32_t>::max())) {
        return arrow::Status::Invalid("Too many locations for a uint32 surrogate key");
    }

    arrow::UInt32Builder surrogateBuilder;
    ARROW_RETURN_NOT_OK(surrogateBuilder.Reserve(numberOfRows));
    for(long i = 0 ; i < numberOfRows; ++i) {
        surrogateBuilder.UnsafeAppend(static_cast<uint32_t>(i));
    }
    std::shared_ptr<arrow::Array> arrayValues;
    ARROW_ASSIGN_OR_RAISE(arrayValues,surrogateBuilder.Finish());
    return arrayValues;

 }

std::string GribReader::getFilePath() {
    return filepath;
}