#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <sstream>
#include <utility>
#include <vector>
#include "eccodes.h"
#include "gribmessage.hpp"
#include "gribreader.hpp"
#include "griblocationdata.hpp"
#include "gridarea.hpp"
#include "arrowdata.hpp"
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

    template <typename T>
    std::shared_ptr<std::vector<T>> allocateShared(size_t n, const char* what) {
        try {
            return std::make_shared<std::vector<T>>(n);
        } catch (const std::bad_alloc&) {
            std::ostringstream oss;
            oss << "Error: unable to allocate " << (n * sizeof(T)) << " bytes for " << what;
            throw MemoryAllocationException(oss.str());
        }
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

    int64_t GribMessage::getChronoDateMicros() {
        return std::chrono::duration_cast<std::chrono::microseconds>(getChronoDate().time_since_epoch()).count();
    }

    int64_t GribMessage::getObsDateMicros() {
        return std::chrono::duration_cast<std::chrono::microseconds>(getObsDate().time_since_epoch()).count();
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

    std::shared_ptr<ArrowData> GribMessage::getData() {

        long numberOfPoints = getNumberOfPoints();
        if (numberOfPoints < 0) {
            throw GribException("Negative numberOfPoints in message");
        }

        auto lats = allocateShared<double>(numberOfPoints, "latitudes");
        auto lons = allocateShared<double>(numberOfPoints, "longitudes");
        auto values = allocateShared<double>(numberOfPoints, "values");

        auto err = codes_grib_get_data(h.get(), lats->data(), lons->data(), values->data());
        if (err != 0) {
            std::ostringstream oss;
            oss << "Error calling codes_grib_get_data got error code " << err
                << " (" << codes_get_error_message(err) << ") whilst processing message id " << _message_id
                << " whilst processing file " << _reader->getFilePath();
            throw GribException(oss.str());
        }

        auto data = std::make_shared<ArrowData>(numberOfPoints);
        data->addDoubles("Latitudes", std::move(lats));
        data->addDoubles("Longitudes", std::move(lons));
        data->addDoubles("Values", std::move(values));
        return data;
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

    namespace {
        std::atomic<ValueExtractionMode> valueExtractionMode{ValueExtractionMode::Auto};
        std::atomic<bool> nearestRepackEnabled{true};
    }

    void setValueExtractionMode(ValueExtractionMode mode) { valueExtractionMode.store(mode); }
    void setNearestRepackEnabled(bool enabled) { nearestRepackEnabled.store(enabled); }

    std::unique_ptr<codes_handle, CodesHandleDeleter> GribMessage::makeNearestSearchHandle() {
        if (!nearestRepackEnabled.load()) {
            return nullptr;
        }
        const auto packing = getStringParameterOrDefault("packingType", "");
        if (packing.empty() || packing == "grid_simple" || packing == "grid_ieee") {
            return nullptr;
        }
        std::unique_ptr<codes_handle, CodesHandleDeleter> copy(codes_handle_clone(h.get()));
        if (!copy) {
            return nullptr;
        }
        size_t length = std::strlen("grid_simple");
        if (codes_set_string(copy.get(), "packingType", "grid_simple", &length) != 0) {
            // not every message can be repacked, search the original
            return nullptr;
        }
        return copy;
    }

    GribLocationData* GribMessage::getLocationData(const GridArea& gridArea) {

        if (auto cached = _reader->getLocationDataFromCache(gridArea)) {
            return cached;
        }

        auto rows = std::make_shared<std::vector<int64_t>>(_reader->getLocationsInArea(gridArea));
        const long numberOfPoints = static_cast<long>(rows->size());

        // Gather the coordinates of the locations to search for
        const auto& allLats = _reader->locationLatitudes();
        const auto& allLons = _reader->locationLongitudes();
        auto inlats = allocateVector<double>(numberOfPoints, "lat");
        auto inlons = allocateVector<double>(numberOfPoints, "lon");
        for (long i = 0; i < numberOfPoints; ++i) {
            inlats[i] = allLats[(*rows)[i]];
            inlons[i] = allLons[(*rows)[i]];
        }

        auto outlats = allocateShared<double>(numberOfPoints, "nearest latitudes");
        auto outlons = allocateShared<double>(numberOfPoints, "nearest longitudes");
        auto outvalues = allocateVector<double>(numberOfPoints, "nearest values");
        auto distances = allocateShared<double>(numberOfPoints, "distances");
        // indexes are kept in GribLocationData and re-used by later messages on the same grid
        auto indexes = allocateVector<int>(numberOfPoints, "indexes");

        if (numberOfPoints > 0) {
            // eccodes decodes the whole field for every point it searches for when the message is not simple
            // packed (about 5 ms per point for GFS), so search a cheaply decodable copy where possible
            auto searchHandle = makeNearestSearchHandle();
            // is_lsm = 0 -> plain nearest neighbour (1 would treat this message as a land sea mask)
            auto err = codes_grib_nearest_find_multiple(searchHandle ? searchHandle.get() : h.get(), 0, inlats.data(), inlons.data(),
                                    numberOfPoints, outlats->data(), outlons->data(), outvalues.data(),
                                    distances->data(), indexes.data());
            if (err != 0) {
                std::ostringstream oss;
                oss << "Error calling codes_grib_nearest_find_multiple got error code " << err
                    << " (" << codes_get_error_message(err) << ") whilst processing message id " << _message_id
                    << " whilst processing file " << _reader->getFilePath();
                throw GribException(oss.str());
            }
        }

        auto cache_data = std::make_unique<GribLocationData>();
        cache_data->rows = std::move(rows);
        cache_data->indexes = std::move(indexes);
        cache_data->distance = std::move(distances);
        cache_data->nearestLatitude = std::move(outlats);
        cache_data->nearestLongitude = std::move(outlons);

        return _reader->addLocationDataToCache(gridArea, std::move(cache_data));
    }

    std::pair<long, std::shared_ptr<ArrowData>> GribMessage::getLocationValues() {

        if (!_reader->hasLocations()) {
            throw GribException("getDataWithLocations called but no locations were set on the reader; use withLocations");
        }

        auto gridArea = getGridArea();

        auto location_data = getLocationData(*gridArea);

        long numberOfPoints = static_cast<long>(location_data->indexes.size());
        auto values = allocateShared<double>(numberOfPoints, "values");

        if (numberOfPoints > 0) {
            // Element access on complex / ccsds packed messages decodes the whole field anyway, and for simple
            // packing it is 3 - 15 times slower than a full decode once there are many points. Full decode into a
            // reused buffer followed by a gather is never meaningfully slower, so it is the default.
            const bool useElements = valueExtractionMode.load() == ValueExtractionMode::Elements;
            int ret_code = 0;
            const char* what = "codes_get_double_elements";
            if (useElements) {
                ret_code = codes_get_double_elements(h.get(), "values", location_data->indexes.data(),
                                                     numberOfPoints, values->data());
            } else {
                what = "codes_get_double_array";
                size_t size = 0;
                ret_code = codes_get_size(h.get(), "values", &size);
                if (ret_code == 0) {
                    auto& scratch = _reader->scratchValues(size);
                    ret_code = codes_get_double_array(h.get(), "values", scratch.data(), &size);
                    if (ret_code == 0) {
                        const int* indexes = location_data->indexes.data();
                        double* out = values->data();
                        const double* in = scratch.data();
                        for (long i = 0; i < numberOfPoints; ++i) {
                            if (indexes[i] < 0 || static_cast<size_t>(indexes[i]) >= size) {
                                throw GribException("Grid point index out of range of the message values");
                            }
                            out[i] = in[indexes[i]];
                        }
                    }
                }
            }
            if (ret_code != 0) {
                std::ostringstream oss;
                oss << "Error calling " << what << " got error code " << ret_code
                    << " (" << codes_get_error_message(ret_code) << ") whilst processing message id " << _message_id
                    << " whilst processing file " << _reader->getFilePath();
                throw GribException(oss.str());
            }
        }

        double missingValue = getDoubleParameterOrDefault("missingValue", 9999.0);

        auto data = std::make_shared<ArrowData>(numberOfPoints);
        data->addInt64s("row_index", location_data->rows);
        data->addDoubles("distance", location_data->distance);
        data->addDoubles("nearestlatitude", location_data->nearestLatitude);
        data->addDoubles("nearestlongitude", location_data->nearestLongitude);
        data->addDoublesWithMissing("value", std::move(values), missingValue);
        return {location_data->id, data};
    }
