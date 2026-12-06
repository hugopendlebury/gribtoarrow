#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <sstream>
#include <utility>
#include <vector>
#include <arrow/api.h>
#include "eccodes.h"
#include "gribmessage.hpp"
#include "gribreader.hpp"
#include "griblocationdata.hpp"
#include "gridarea.hpp"
#include "arrowutils.hpp"
#include "exceptions/arrowgenericexception.hpp"
#include "exceptions/gribexception.hpp"
#include "exceptions/memoryallocationexception.hpp"

using std::string;

namespace {

    // Days since 1970-01-01 for a proleptic Gregorian civil date (Howard Hinnant's algorithm).
    // Avoids mktime / timegm so the result never depends on the local time zone.
    int64_t daysFromCivil(int64_t y, int64_t m, int64_t d) {
        y -= m <= 2;
        const int64_t era = (y >= 0 ? y : y - 399) / 400;
        const int64_t yoe = y - era * 400;
        const int64_t doy = (153 * (m + (m > 2 ? -3 : 9)) + 2) / 5 + d - 1;
        const int64_t doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
        return era * 146097 + doe - 719468;
    }

    // yyyymmdd / hhmm (both UTC) to a time point
    std::chrono::system_clock::time_point toTimePoint(long yyyymmdd, long hhmm) {
        const int64_t year = yyyymmdd / 10000;
        const int64_t month = (yyyymmdd / 100) % 100;
        const int64_t day = yyyymmdd % 100;
        const int64_t hours = hhmm / 100;
        const int64_t minutes = hhmm % 100;
        const int64_t seconds = daysFromCivil(year, month, day) * 86400 + hours * 3600 + minutes * 60;
        return std::chrono::system_clock::time_point(
            std::chrono::duration_cast<std::chrono::system_clock::duration>(std::chrono::seconds(seconds)));
    }

    // Normalise a longitude from 0..360 to -180..180
    double normaliseLongitude(double longitude) {
        if (longitude > 180.0) {
            longitude -= 360.0;
        }
        return longitude;
    }

    template <typename T>
    std::vector<T> allocateVector(size_t n, const char* what) {
        try {
            return std::vector<T>(n);
        } catch (const std::bad_alloc&) {
            std::ostringstream oss;
            oss << "Error: unable to allocate " << (n * sizeof(T)) << " bytes for " << what;
            throw MemoryAllocationException(oss.str());
        }
    }

    std::shared_ptr<arrow::Array> valueOrThrow(arrow::Result<std::shared_ptr<arrow::Array>> result, const char* what) {
        if (!result.ok()) {
            throw ArrowGenericException(std::string("Error creating arrow array for ") + what + ": " + result.status().message());
        }
        return result.ValueOrDie();
    }
}

    GribMessage::GribMessage(GribReader* reader,
                            codes_handle* codes_handle,
                             long message_id) :
                                        _reader(reader),
                                        h(codes_handle),
                                        _message_id(message_id)
    {
        if (codes_handle == nullptr) {
            throw GribException("GribMessage created with a null codes_handle");
        }
    }

    long GribMessage::getGribMessageId() {
        return _message_id;
    }

    string GribMessage::getCodesHandleAddress() {
        std::ostringstream address;
        address << (void const *)h.get();
        return address.str();
    }

    string GribMessage::getObjectAddress() {
        std::ostringstream address;
        address << (void const *)this;
        return address.str();
    }

    double GribMessage::getLatitudeOfFirstPoint() {
        return getDoubleParameter("latitudeOfFirstGridPointInDegrees");
    }

    double GribMessage::getLongitudeOfFirstPoint() {
        return getDoubleParameter("longitudeOfFirstGridPointInDegrees");
    }

    double GribMessage::getLatitudeOfLastPoint() {
        return getDoubleParameter("latitudeOfLastGridPointInDegrees");
    }

    double GribMessage::getLongitudeOfLastPoint() {
        return getDoubleParameter("longitudeOfLastGridPointInDegrees");
    }

    double GribMessage::getStandardisedLongitudeOfFirstPoint() {
        return normaliseLongitude(getLongitudeOfFirstPoint());
    }

    double GribMessage::getStandardisedLongitudeOfLastPoint() {
        return normaliseLongitude(getLongitudeOfLastPoint());
    }

    string GribMessage::getShortName() {
        return getStringParameter("shortName");
    }

    string GribMessage::getDate() {
        return getStringParameter("date");
    }

    string GribMessage::getDataType() {
        return getStringParameter("dataType");
    }

    std::chrono::system_clock::time_point GribMessage::getChronoDate() {
        // date is yyyymmdd and time is hhmm, both UTC
        return toTimePoint(getDateNumeric(), getTimeNumeric());
    }

    std::chrono::system_clock::time_point GribMessage::getObsDate() {
        // validityDate / validityTime take the step and its units into account
        return toTimePoint(getNumericParameter("validityDate"), getNumericParameter("validityTime"));
    }

    string GribMessage::getTime() {
        return getStringParameter("time");
    }

    long GribMessage::getDateNumeric() {
        return getNumericParameter("date");
    }

    long GribMessage::getTimeNumeric() {
        return getNumericParameter("time");
    }

    long GribMessage::getParameterId() {
        return getNumericParameter("paramId");
    }

    long GribMessage::getModelNumber() {
        //Had some issues with this key missing
        //maybe it isn't mandatory so use this method
        return getNumericParameterOrDefault("number", 0l);
    }

    long GribMessage::getStep() {
        return getNumericParameter("step");
    }

    string GribMessage::getStepUnits() {
        return getStringParameter("stepUnits");
    }

    string GribMessage::getStepRange() {
        //stepRange is a string such as "0-6" for accumulations
        return getStringParameter("stepRange");
    }

    long GribMessage::getEditionNumber() {
        return getNumericParameter("editionNumber");
    }

    long GribMessage::getNumberOfPoints() {
        return getNumericParameter("numberOfPoints");
    }

    long GribMessage::getGridDefinitionTemplateNumber() {
        return getNumericParameterOrDefault("gridDefinitionTemplateNumber", -1);
    }

    bool GribMessage::iScansNegatively() {
        return (int)getNumericParameter("iScansNegatively") == 1 ;
    }

    bool GribMessage::jScansPositively() {
        return (int)getNumericParameter("jScansPositively") == 1 ;
    }

    std::shared_ptr<arrow::Table> GribMessage::getData() {

        long numberOfPoints = getNumberOfPoints();
        if (numberOfPoints < 0) {
            throw GribException("Negative numberOfPoints in message");
        }

        auto lats = allocateVector<double>(numberOfPoints, "latitudes");
        auto lons = allocateVector<double>(numberOfPoints, "longitudes");
        auto values = allocateVector<double>(numberOfPoints, "values");

        auto err = codes_grib_get_data(h.get(), lats.data(), lons.data(), values.data());
        if (err != 0) {
            std::ostringstream oss;
            oss << "Error calling codes_grib_get_data got error code " << err
                << " (" << codes_get_error_message(err) << ") whilst processing message id " << _message_id
                << " whilst processing file " << _reader->getFilePath();
            throw GribException(oss.str());
        }

        auto valuesArray = valueOrThrow(doubleFieldToArrow(numberOfPoints, values.data(), false), "values");
        auto latsArray = valueOrThrow(doubleFieldToArrow(numberOfPoints, lats.data(), false), "latitudes");
        auto lonsArray = valueOrThrow(doubleFieldToArrow(numberOfPoints, lons.data(), false), "longitudes");

        auto schema = arrow::schema({arrow::field("Latitudes", arrow::float64()),
                                     arrow::field("Longitudes", arrow::float64()),
                                     arrow::field("Values", arrow::float64())});

        return arrow::Table::Make(schema, {latsArray, lonsArray, valuesArray}, numberOfPoints);
    }

    string GribMessage::getStringParameter(string parameterName) {
        size_t parameterNameLength = 0;
        auto  parameterNameC = parameterName.c_str();
        auto err = codes_get_length(h.get(), parameterNameC, &parameterNameLength);
        if(err !=0 ) {
            std::ostringstream oss;
            oss << "Error calling codes_get_length whilst trying to access string key with name " <<
             parameterName << " got error code " << err << " whilst processing message id " << _message_id
             << " whilst processing file " << _reader->getFilePath();

            throw GribException (oss.str());
        }
        std::vector<char> buffer(parameterNameLength + 1, '\0');
        size_t bufferLength = parameterNameLength + 1;
        err = codes_get_string(h.get(), parameterNameC, buffer.data(), &bufferLength);
        if(err !=0 ) {
            std::ostringstream oss;
            oss << "Error calling codes_get_string whilst trying to access string key with name " <<
             parameterName << " got error code " << err << " whilst processing message id " << _message_id
             << " whilst processing file " << _reader->getFilePath();

            throw GribException (oss.str());
        }
        return string(buffer.data());
    }

    string GribMessage::getStringParameterOrDefault(string parameterName, string defaultValue) {
        size_t parameterNameLength = 0;
        auto parameterNameC = parameterName.c_str();
        auto err = codes_get_length(h.get(), parameterNameC, &parameterNameLength);
        if (err !=0) {
            return defaultValue;
        }
        std::vector<char> buffer(parameterNameLength + 1, '\0');
        size_t bufferLength = parameterNameLength + 1;
        err = codes_get_string(h.get(), parameterNameC, buffer.data(), &bufferLength);
        if (err == 0) {
            return string(buffer.data());
        }
        return defaultValue;
    }

    long GribMessage::getNumericParameter(string parameterName) {
        long parameterId;
        auto err = codes_get_long(h.get(), parameterName.c_str(), &parameterId);
        if(err !=0 ) {
            std::ostringstream oss;
            oss << "Error calling codes_get_long got error code " << err
             << " Whilst trying to get key " << parameterName << " in message id " << _message_id
             << " whilst processing file " << _reader->getFilePath();

            throw GribException (oss.str());
        }
        return parameterId;
    }

    long GribMessage::getNumericParameterOrDefault(string parameterName, long defaultValue) {
        long parameterId = defaultValue;
        auto ret = codes_get_long(h.get(), parameterName.c_str(), &parameterId);
        return ret == 0 ? parameterId : defaultValue;
    }

    double GribMessage::getDoubleParameterOrDefault(string parameterName, double defaultValue) {
        double value = defaultValue;
        auto ret = codes_get_double(h.get(), parameterName.c_str(), &value);
        return ret == 0 ? value : defaultValue;
    }

    std::variant<long, std::string, double, std::nullptr_t> GribMessage::tryGetKey(string parameterName) {

        auto dblDefault = std::nan("");
        long maxLong {std::numeric_limits<long>::max()};
        auto stringDefault = "InTheBlueRidgeMountainsOfViriginaOnTheTrailOfTheLonesomePine";

        auto longResult = getNumericParameterOrDefault(parameterName, maxLong);
        if (longResult != maxLong) {
            //we got a result but it's possibly a string
            if (longResult == 0) {
                auto stringResult = getStringParameterOrDefault(parameterName, stringDefault);
                if(stringResult == stringDefault) {
                    return {longResult};
                }
                return {stringResult};
            }
            return {longResult};
        }

        //it wasn't a long or the key doesn't exist
        auto doubleResult = getDoubleParameterOrDefault(parameterName, dblDefault);
        if (!std::isnan(doubleResult)) {
            //it's a double but it might also be a string key
            auto stringResult = getStringParameterOrDefault(parameterName, stringDefault);
            if(stringResult == stringDefault) {
                return {doubleResult};
            }
            return {stringResult};
        }

        auto stringResult = getStringParameterOrDefault(parameterName, stringDefault);
        if (stringResult != stringDefault) {
            return {stringResult};
        }

        return {nullptr};
    }

    double GribMessage::getDoubleParameter(string parameterName) {
        double value;
        auto err = codes_get_double(h.get(), parameterName.c_str(), &value);
        if(err !=0 ) {

            if(err == -10) {
                //If the return code is -10 the value is a long ?
                return getNumericParameter(parameterName);
            }

            std::ostringstream oss;
            oss << "Error calling codes_get_double got error code " << err
            << " Whilst trying to get key " << parameterName << " in message id " << _message_id
             << " whilst processing file " << _reader->getFilePath();

            throw GribException (oss.str());
        }
        return value;
    }

    std::unique_ptr<GridArea> GribMessage::getGridArea() {
        //Note here we are using a standardised version of longitude (-180 to 180)
        auto lat1 = getLatitudeOfFirstPoint();
        auto rawLon1 = getLongitudeOfFirstPoint();
        auto lat2 = getLatitudeOfLastPoint();
        auto rawLon2 = getLongitudeOfLastPoint();
        auto iDirection = iScansNegatively();
        auto jDirection = jScansPositively();
        auto numPoints = getNumberOfPoints();

        // Work out if the grid wraps all the way around the globe. In that case
        // first / last longitude can't be used as a bounding box
        double span = iDirection ? rawLon1 - rawLon2 : rawLon2 - rawLon1;
        if (span < 0) {
            span += 360.0;
        }
        double dx = getDoubleParameterOrDefault("iDirectionIncrementInDegrees", 0.0);
        if (std::isnan(dx) || dx < 0) {
            dx = 0.0;
        }
        bool isGlobal = span >= 359.0 || (span + dx) >= 359.999;

        return std::make_unique<GridArea>(lat1, normaliseLongitude(rawLon1), lat2, normaliseLongitude(rawLon2),
                                          iDirection, jDirection, numPoints, isGlobal,
                                          getEditionNumber(), rawLon1, rawLon2,
                                          getStringParameterOrDefault("gridType", ""));
    }

    std::vector<double> GribMessage::colToVector(std::shared_ptr<arrow::ChunkedArray> columnArray) {
        std::vector<double> double_vector;
        double_vector.reserve(columnArray->length());
        for(int i=0; i < columnArray->num_chunks(); i++) {
            auto chunk = columnArray->chunk(i);
            auto arrow_double_array = std::static_pointer_cast<arrow::DoubleArray>(chunk);

            for (int64_t j = 0; j < chunk->length(); ++j)
            {
                double_vector.push_back(arrow_double_array->Value(j));
            }
        }
        return double_vector;
    }

    GribLocationData* GribMessage::getLocationData(const GridArea& gridArea) {

        if (auto cached = _reader->getLocationDataFromCache(gridArea)) {
            return cached;
        }

        auto locations = _reader->getLocations(gridArea);
        //Ok we have an arrow table - get the columns
        auto lats = locations->GetColumnByName("lat");
        auto lons = locations->GetColumnByName("lon");
        if (!lats || !lons) {
            throw ArrowGenericException("The locations table must contain the columns lat and lon");
        }
        auto inlats = colToVector(lats);
        auto inlons = colToVector(lons);

        long numberOfPoints = inlats.size();

        auto outlats = allocateVector<double>(numberOfPoints, "nearest latitudes");
        auto outlons = allocateVector<double>(numberOfPoints, "nearest longitudes");
        auto outvalues = allocateVector<double>(numberOfPoints, "nearest values");
        auto distances = allocateVector<double>(numberOfPoints, "distances");
        // indexes are kept in GribLocationData and re-used by later messages on the same grid
        auto indexes = allocateVector<int>(numberOfPoints, "indexes");

        if (numberOfPoints > 0) {
            // is_lsm = 0 -> plain nearest neighbour (1 would treat this message as a land sea mask)
            auto err = codes_grib_nearest_find_multiple(h.get(), 0, inlats.data(), inlons.data(),
                                    numberOfPoints, outlats.data(), outlons.data(), outvalues.data(),
                                    distances.data(), indexes.data());
            if (err != 0) {
                std::ostringstream oss;
                oss << "Error calling codes_grib_nearest_find_multiple got error code " << err
                    << " (" << codes_get_error_message(err) << ") whilst processing message id " << _message_id
                    << " whilst processing file " << _reader->getFilePath();
                throw GribException(oss.str());
            }
        }

        auto latsArray = valueOrThrow(doubleFieldToArrow(numberOfPoints, inlats.data(), false), "lat");
        auto lonsArray = valueOrThrow(doubleFieldToArrow(numberOfPoints, inlons.data(), false), "lon");
        auto distanceArray = valueOrThrow(doubleFieldToArrow(numberOfPoints, distances.data(), false), "distance");
        auto outlatsArray = valueOrThrow(doubleFieldToArrow(numberOfPoints, outlats.data(), false), "nearestlatitude");
        auto outlonsArray = valueOrThrow(doubleFieldToArrow(numberOfPoints, outlons.data(), false), "nearestlongitude");

        auto batchResult = locations->CombineChunksToBatch();
        if (!batchResult.ok()) {
            throw ArrowGenericException("Unable to combine location chunks: " + batchResult.status().message());
        }

        auto cache_data = std::make_unique<GribLocationData>(numberOfPoints,
                                                std::move(indexes),
                                                latsArray,
                                                lonsArray,
                                                distanceArray,
                                                outlatsArray,
                                                outlonsArray,
                                                batchResult.ValueOrDie());

        return _reader->addLocationDataToCache(gridArea, std::move(cache_data));
    }


   std::shared_ptr<arrow::Table> GribMessage::getDataWithLocations() {

        if (!_reader->hasLocations()) {
            throw GribException("getDataWithLocations called but no locations were set on the reader; use withLocations");
        }

        auto gridArea = getGridArea();

        auto location_data = getLocationData(*gridArea);

        long numberOfPoints = location_data->numberOfPoints;
        auto doubleValues = allocateVector<double>(numberOfPoints, "values");

        if (numberOfPoints > 0) {
            auto ret_code = codes_get_double_elements(h.get(), "values", location_data->indexes.data(),
                                                      numberOfPoints, doubleValues.data());
            if (ret_code != 0) {
                std::ostringstream oss;
                oss << "Error calling codes_get_double_elements got error code " << ret_code
                    << " (" << codes_get_error_message(ret_code) << ") whilst processing message id " << _message_id
                    << " whilst processing file " << _reader->getFilePath();
                throw GribException(oss.str());
            }
        }

        double missingValue = getDoubleParameterOrDefault("missingValue", 9999.0);
        auto valuesArray = valueOrThrow(doubleFieldToArrow(numberOfPoints, doubleValues.data(), true, missingValue), "values");

        //apply any conversions
        auto parameterId = getParameterId();
        auto conversionFunc = _reader->getConversions(parameterId);

        if(conversionFunc.has_value()) {
            auto converted = conversionFunc.value()(valuesArray);
            if (!converted.ok()) {
                throw ArrowGenericException("Error applying conversion for parameterId " + std::to_string(parameterId)
                                            + ": " + converted.status().message());
            }
            valuesArray = converted.ValueOrDie();
        }

        arrow::FieldVector fields;
        std::vector<std::shared_ptr<arrow::Array>> resultsArray;

        //Add all the fields from our lookup table first
        auto tableData = location_data->tableData;
        for (int i = 0; i < tableData->num_columns(); ++i) {
            fields.push_back(arrow::field(tableData->schema()->field(i)->name(), tableData->column(i)->type()));
            resultsArray.push_back(tableData->column(i));
        }

        auto addConstant = [&](const std::string& name, const std::shared_ptr<arrow::DataType>& type,
                               arrow::Result<std::shared_ptr<arrow::Array>> array) {
            auto arr = valueOrThrow(std::move(array), name.c_str());
            fields.push_back(arrow::field(name, type));
            resultsArray.push_back(arr);
        };

        auto timestampType = arrow::timestamp(arrow::TimeUnit::MICRO);
        addConstant("parameterId", arrow::int32(), fieldToArrow(numberOfPoints, (int32_t)parameterId));
        addConstant("modelNo", arrow::uint8(), fieldToArrow(numberOfPoints, (uint8_t)getModelNumber()));
        addConstant("forecast_date", timestampType, fieldToArrow(numberOfPoints, getChronoDate()));
        addConstant("datetime", timestampType, fieldToArrow(numberOfPoints, getObsDate()));
        //Now add the data from the lookups and grib data.
        addConstant("distance", arrow::float64(), location_data->distanceArray);
        addConstant("nearestlatitude", arrow::float64(), location_data->outlatsArray);
        addConstant("nearestlongitude", arrow::float64(), location_data->outlonsArray);
        addConstant("value", arrow::float64(), valuesArray);

        auto table = arrow::Table::Make(arrow::schema(fields), resultsArray, numberOfPoints);

        auto validation = table->ValidateFull();
        if (!validation.ok()) {
            throw ArrowGenericException("Invalid arrow table produced: " + validation.message());
        }

        return table;
    }
