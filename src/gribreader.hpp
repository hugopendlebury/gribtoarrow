#pragma once

#include <cstdio>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <utility>
#include <arrow/api.h>
#include <arrow/csv/api.h>
#include "gridarea.hpp"
#include "griblocationdata.hpp"
#include "converter.hpp"

class GribMessage;

class GribReader
{

public:

    FILE* fin           = NULL;

    // Throws NoSuchGribFileException if the file can't be opened
    GribReader(std::string filepath);
    ~GribReader();

    // The reader owns a FILE* and caches so it can't be copied
    GribReader(const GribReader&) = delete;
    GribReader& operator=(const GribReader&) = delete;

    GribReader& withLocations(std::shared_ptr<arrow::Table> locations);
    GribReader& withLocations(std::string path);
    GribReader& withConversions(std::shared_ptr<arrow::Table> conversions);
    GribReader& withConversions(std::string path);
    GribReader& withRepeatableIterator(bool repeatable);
    GribReader& withEnabledStationFiltering(bool enableFiltering);

    // Prepares iteration: rewinds the file if the iterator is repeatable and reads
    // the first message (throws GribException if the file holds no readable grib messages).
    void startIteration();

    // Returns the next message, owned by the caller, or nullptr when there are no more messages.
    std::unique_ptr<GribMessage> next();

    bool hasLocations();
    std::shared_ptr<arrow::Table> getLocations(const GridArea& area);

    std::optional<std::function<arrow::Result<std::shared_ptr<arrow::Array>>(std::shared_ptr<arrow::Array>)>> getConversions(long parameterId);

    // Non-owning pointer to cached data (owned by the reader) or nullptr if there is none
    GribLocationData* getLocationDataFromCache(const GridArea& area);
    GribLocationData* addLocationDataToCache(const GridArea& area, std::unique_ptr<GribLocationData> locationData);

    std::string getFilePath();

    private:
        std::unique_ptr<GribMessage> readMessage(bool failIfNoMessage);

        std::string filepath;
        bool isRepeatable = false;
        bool filteringEnabled = true;
        bool isExhausted  = false;
        long nextMessageId = 0;
        std::unique_ptr<GribMessage> pendingMessage;
        std::shared_ptr<arrow::Table> shared_locations;
        std::unordered_map<GridArea, std::shared_ptr<arrow::Table>> locations_in_area;
        std::unordered_map<GridArea, std::unique_ptr<GribLocationData>> location_cache;
        std::unordered_map<int64_t, Converter> conversion_funcs;
        std::shared_ptr<arrow::Table> getTableFromCsv(std::string path, arrow::csv::ConvertOptions convertOptions);
        arrow::Result<std::shared_ptr<arrow::Array>> createSurrogateKeyCol(long numberOfRows);
        void validateConversionFields(std::shared_ptr<arrow::Table> conversions, std::string table_name);
        std::shared_ptr<arrow::Table> castTableFields(std::shared_ptr<arrow::Table> arrow_table,
                                                             std::string table_name,
                                                             std::unordered_map<std::string, std::shared_ptr<arrow::DataType>> fieldTypes);
        void validateLocationFields(std::shared_ptr<arrow::Table> locations, std::string table_name) ;
        std::shared_ptr<arrow::Table> enrichLocationsWithSurrogateKey(std::shared_ptr<arrow::Table> locations) ;
        arrow::ArrayVector castColumn(std::shared_ptr<arrow::Table> locations,
                            std::string colName,
                            std::shared_ptr<arrow::DataType> fieldType) ;


};
