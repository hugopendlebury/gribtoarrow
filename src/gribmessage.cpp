#include <atomic>
#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstring>
#include <limits>
#include <memory>
#include <numeric>
#include <sstream>
#include <utility>
#include <vector>
#include "eccodes.h"
#include "gribmessage.hpp"
#include "gribreader.hpp"
#include "griblocationdata.hpp"
#include "kdtree.hpp"
#include "nearestindex.hpp"
#include "gridarea.hpp"
#include "arrowdata.hpp"
#include "bilinear.hpp"
#include "candidates.hpp"
#include "exceptions/gribexception.hpp"
#include "fastdecode.hpp"
#include "exceptions/memoryallocationexception.hpp"

using std::string;

namespace {

    // ecCodes' nearest search on a rotated lat / lon grid rotates the location into the grid's frame and runs the
    // iterator there: it sets iteratorDisableUnrotate = 1 on the handle it is given and does not set it back
    // (geo/nearest/Regular.cc, ECC-600, still so in 2.41). Every later iterator on that handle then returns the
    // points in the rotated frame: getData's coordinates and the candidates of the neighbour search were those of
    // the rotated grid when they were built on a handle a nearest search had run on. So the flag is cleared before
    // every iterator of ours and after every nearest search.
    // The key is transient (never stored in the message, 0 when it is read: grib2 template.3.latlon.def) and exists
    // for callers who choose rotated-frame points (ECC-808). Nothing in gribtoarrow sets it and every coordinate it
    // returns is geographic, so the only 1 seen here is the one a search left behind. An option for rotated-frame
    // coordinates would have to be honoured here (and the value saved and restored) rather than forced to 0.
    void clearDisableUnrotate(codes_handle* h) {
        long disabled = 0;
        if (h != nullptr && codes_get_long(h, "iteratorDisableUnrotate", &disabled) == 0 && disabled != 0) {
            codes_set_long(h, "iteratorDisableUnrotate", 0);
        }
    }

    // Clears the flag when the scope of a nearest search ends, however it ends
    struct ClearDisableUnrotateOnExit {
        codes_handle* handle;
        ~ClearDisableUnrotateOnExit() { clearDisableUnrotate(handle); }
    };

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

    // A decode buffer of at least `size` doubles, one per thread (a message is 1.9M doubles for HRRR) and
    // reused by the calls of that thread
    std::vector<double>& threadScratch(size_t size) {
        thread_local std::vector<double> scratch;
        if (scratch.size() < size) {
            scratch.resize(size);
        }
        return scratch;
    }

    std::atomic<bool> fastDecodeEnabled{true};
    std::atomic<uint64_t> fastDecodes{0};

    // codes_get_double_array(h, "values", ...), but simple packing is decoded here (src/fastdecode.hpp), which is
    // faster and gives the same bits. ecCodes decodes everything else. `size` must be the size of "values".
    int getValues(codes_handle* h, double* out, size_t* size) {
        const void* message = nullptr;
        size_t length = 0;
        double missing = 0.0;
        if (fastDecodeEnabled.load(std::memory_order_relaxed) && codes_get_message(h, &message, &length) == 0 &&
            codes_get_double(h, "missingValue", &missing) == 0 &&
            fastdecode::decodeSimple(static_cast<const uint8_t*>(message), length, missing, out, *size)) {
            fastDecodes.fetch_add(1, std::memory_order_relaxed);
            return 0;
        }
        return codes_get_double_array(h, "values", out, size);
    }

    // The values at location.indexes without decoding the whole field into memory; false if that needs ecCodes.
    // `size` is the size of "values".
    bool getValuesAt(codes_handle* h, GribLocationData& location, double* out, size_t size) {
        const auto& indexes = location.indexes;
        const void* message = nullptr;
        size_t length = 0;
        double missing = 0.0;
        if (!fastDecodeEnabled.load(std::memory_order_relaxed) ||
            indexes.size() > std::numeric_limits<uint32_t>::max() || codes_get_message(h, &message, &length) != 0 ||
            codes_get_double(h, "missingValue", &missing) != 0) {
            return false;
        }
        std::call_once(location.orderOnce, [&]() {
            std::vector<uint32_t> order(indexes.size());
            std::iota(order.begin(), order.end(), uint32_t(0));
            std::sort(order.begin(), order.end(), [&](uint32_t a, uint32_t b) { return indexes[a] < indexes[b]; });
            location.order = std::move(order);
        });
        if (!fastdecode::decodeAt(static_cast<const uint8_t*>(message), length, missing, indexes.data(),
                                  location.order.data(), indexes.size(), out, size)) {
            return false;
        }
        fastDecodes.fetch_add(1, std::memory_order_relaxed);
        return true;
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

    long GribMessage::getStartStep() {
        return getNumericParameterOrDefault("startStep", getStep());
    }

    string GribMessage::getStepType() {
        return getStringParameterOrDefault("stepType", "instant");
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

        // codes_grib_get_data builds an eccodes iterator, which computes the latitude / longitude of every point
        // (most of the time for lambert grids) while holding an eccodes global lock, so it neither runs in
        // parallel nor needs repeating: the coordinates only depend on the grid. They are computed by the first
        // message with a grid and shared by the others, which then only decode the values.
        std::unique_ptr<GridArea> area;
        try {
            area = getGridArea();
        } catch (const GribException&) {
            // not a grid we can identify: no sharing
        }

        std::shared_ptr<std::vector<double>> lats;
        std::shared_ptr<std::vector<double>> lons;
        std::shared_ptr<std::vector<double>> values;
        auto fail = [&](int err) {
            std::ostringstream oss;
            oss << "Error calling codes_grib_get_data got error code " << err
                << " (" << codes_get_error_message(err) << ") whilst processing message id " << _message_id
                << " whilst processing file " << _reader->getFilePath();
            throw GribException(oss.str());
        };
        // Everything from the iterator, as codes_grib_get_data returns it
        auto decodeAll = [&]() {
            lats = allocateShared<double>(numberOfPoints, "latitudes");
            lons = allocateShared<double>(numberOfPoints, "longitudes");
            values = allocateShared<double>(numberOfPoints, "values");
            clearDisableUnrotate(h.get());
            auto err = codes_grib_get_data(h.get(), lats->data(), lons->data(), values->data());
            if (err != 0) {
                fail(err);
            }
        };

        if (!area) {
            decodeAll();
        } else {
            std::shared_ptr<std::vector<double>> firstValues;
            auto geometry = _reader->getOrBuildGeometry(*area, [&]() {
                decodeAll();
                firstValues = values;
                auto built = std::make_unique<GridGeometry>();
                built->latitudes = lats;
                built->longitudes = lons;
                built->perm = iteratorToValuesPermutation();
                return built;
            });
            lats = geometry->latitudes;
            lons = geometry->longitudes;
            if (firstValues) {
                values = firstValues;
            } else {
                const size_t n = static_cast<size_t>(numberOfPoints);
                size_t size = 0;
                const bool usable = codes_get_size(h.get(), "values", &size) == 0 && size == n &&
                                    lats->size() == n && (geometry->perm.empty() || geometry->perm.size() == n);
                if (!usable) {
                    decodeAll();  // unexpected shape: do it the long way
                } else {
                    values = allocateShared<double>(numberOfPoints, "values");
                    if (geometry->perm.empty()) {
                        auto err = getValues(h.get(), values->data(), &size);
                        if (err != 0) {
                            fail(err);
                        }
                    } else {
                        auto& raw = threadScratch(n);
                        auto err = getValues(h.get(), raw.data(), &size);
                        if (err != 0) {
                            fail(err);
                        }
                        for (size_t k = 0; k < n; ++k) {
                            (*values)[k] = raw[geometry->perm[k]];
                        }
                    }
                }
            }
        }

        auto data = std::make_shared<ArrowData>(numberOfPoints);
        data->addDoubles("Latitudes", std::move(lats));
        data->addDoubles("Longitudes", std::move(lons));
        // Points missing under a bitmap come back from eccodes at the message's missingValue: make them null. Without
        // a bitmap a value equal to missingValue is genuine data (NaN never equals a value, so nothing is null)
        const bool hasBitmap = getNumericParameterOrDefault("bitmapPresent", 0) == 1;
        const double missingValue = hasBitmap ? getDoubleParameterOrDefault("missingValue", 9999.0) : std::nan("");
        data->addDoublesWithMissing("Values", std::move(values), missingValue);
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
        // The key's native type decides what is returned (a numeric key whose value is 0 stays an int, not "0")
        int type = 0;
        if (codes_get_native_type(h.get(), parameterName.c_str(), &type) != 0) {
            return {nullptr};
        }
        switch (type) {
            case GRIB_TYPE_LONG: {
                long value = 0;
                if (codes_get_long(h.get(), parameterName.c_str(), &value) == 0) {
                    return {value};
                }
                break;
            }
            case GRIB_TYPE_DOUBLE: {
                double value = 0;
                if (codes_get_double(h.get(), parameterName.c_str(), &value) == 0) {
                    return {value};
                }
                break;
            }
            case GRIB_TYPE_STRING: {
                const char* none = "\x01<missing>";
                auto value = getStringParameterOrDefault(parameterName, none);
                if (value != none) {
                    return {value};
                }
                break;
            }
            default:
                break;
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

    // A grid identity which can be used as a cache key without relying on corner keys which only exist for
    // some grids. Prefers the md5 of the grid section (md5GridSection, md5Section3 for GRIB2, md5Section2 for
    // GRIB1) and otherwise falls back to the grid defining keys which are present. Never throws.
    string GribMessage::getGridIdentity() {
        for (const char* key : {"md5GridSection", "md5Section3", "md5Section2"}) {
            auto md5 = getStringParameterOrDefault(key, "");
            if (!md5.empty()) {
                return md5;
            }
        }
        std::ostringstream oss;
        oss.precision(17);
        for (const char* key : {"gridType", "gridDefinitionTemplateNumber", "numberOfPoints", "Ni", "Nj", "Nx", "Ny",
                                "N", "scanningMode", "shapeOfTheEarth", "earthIsOblate", "radius",
                                "latitudeOfFirstGridPointInDegrees", "longitudeOfFirstGridPointInDegrees",
                                "latitudeOfLastGridPointInDegrees", "longitudeOfLastGridPointInDegrees",
                                "iDirectionIncrementInDegrees", "jDirectionIncrementInDegrees",
                                "DxInMetres", "DyInMetres", "DiInMetres", "DjInMetres", "Dx", "Dy",
                                "LaDInDegrees", "LoVInDegrees", "Latin1InDegrees", "Latin2InDegrees",
                                "latitudeOfSouthernPoleInDegrees", "longitudeOfSouthernPoleInDegrees",
                                "angleOfRotationInDegrees", "orientationOfTheGridInDegrees",
                                "altitudeOfTheCameraFromTheEarthsCentreMeasuredInUnitsOfTheEarthsRadius",
                                "xpInGridLengths", "ypInGridLengths", "dx", "dy", "projectionCentreFlag"}) {
            // missing keys are written as "-" so the identity is still deterministic
            auto numeric = getDoubleParameterOrDefault(key, std::nan(""));
            if (!std::isnan(numeric)) {
                oss << key << '=' << numeric << ';';
                continue;
            }
            auto text = getStringParameterOrDefault(key, "");
            oss << key << '=' << (text.empty() ? "-" : text) << ';';
        }
        return oss.str();
    }

    std::unique_ptr<GridArea> GribMessage::getGridArea() {
        const string gridType = getStringParameterOrDefault("gridType", "");
        const string gridId = getGridIdentity();
        if (gridType != "regular_ll" && gridType != "regular_gg") {
            // The corner keys (and iScansNegatively etc.) don't exist or don't describe a lat / lon box for
            // lambert, polar stereographic, mercator, rotated, reduced and space view grids.
            return std::make_unique<GridArea>(0.0, 0.0, 0.0, 0.0, false, false,
                                              getNumericParameterOrDefault("numberOfPoints", -1), false,
                                              getNumericParameterOrDefault("editionNumber", 0), 0.0, 0.0,
                                              gridType, gridId, false);
        }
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
                                          gridType, gridId, true);
    }

    // How far (km) the nearest grid point may be for a location to count as inside a non bounding box grid.
    // Rule: 0.75 * sqrt(Dx^2 + Dy^2) when the grid has a spacing in metres (lambert, polar stereographic,
    // mercator: a point inside the domain is at most half a cell diagonal, 0.707 * that, from its nearest point).
    // Otherwise 1.5 * the median nearest neighbour spacing of ~64 grid points spread over the message.
    // Returns infinity (nothing is excluded) if no estimate can be made.
    double GribMessage::getDomainToleranceKm() {
        const char* pairs[][2] = {{"DxInMetres", "DyInMetres"}, {"DiInMetres", "DjInMetres"}, {"Dx", "Dy"}};
        for (const auto& pair : pairs) {
            const double dx = getDoubleParameterOrDefault(pair[0], std::nan(""));
            const double dy = getDoubleParameterOrDefault(pair[1], std::nan(""));
            if (std::isfinite(dx) && std::isfinite(dy) && dx > 0 && dy > 0) {
                return 0.75 * std::sqrt(dx * dx + dy * dy) / 1000.0;
            }
        }

        const long n = getNumericParameterOrDefault("numberOfPoints", 0);
        if (n < 2) {
            return std::numeric_limits<double>::infinity();
        }
        int err = 0;
        // search a cheaply decodable copy where possible (see makeNearestSearchHandle)
        auto searchCopy = makeNearestSearchHandle();
        codes_handle* search = searchCopy ? searchCopy.get() : h.get();
        ClearDisableUnrotateOnExit clearAfterSearch{search};
        clearDisableUnrotate(h.get());
        std::unique_ptr<codes_iterator, int (*)(codes_iterator*)> it(codes_grib_iterator_new(h.get(), 0, &err),
                                                                     codes_grib_iterator_delete);
        std::unique_ptr<codes_nearest, int (*)(codes_nearest*)> nearest(codes_grib_nearest_new(search, &err),
                                                                        codes_grib_nearest_delete);
        if (!it || !nearest) {
            return std::numeric_limits<double>::infinity();
        }
        const long step = std::max(1L, n / 64);
        std::vector<double> spacings;
        double lat, lon, value;
        long i = 0;
        while (codes_grib_iterator_next(it.get(), &lat, &lon, &value) > 0) {
            if (i++ % step != 0) {
                continue;
            }
            double outLats[4], outLons[4], outValues[4], dist[4];
            int outIndexes[4];
            size_t len = 4;
            if (codes_grib_nearest_find(nearest.get(), search, lat, lon, 0, outLats, outLons, outValues, dist,
                                        outIndexes, &len) != 0 || len < 2) {
                continue;
            }
            std::sort(dist, dist + len);
            // dist[0] is the grid point itself
            if (dist[1] > 0) {
                spacings.push_back(dist[1]);
            }
        }
        if (spacings.empty()) {
            return std::numeric_limits<double>::infinity();
        }
        std::nth_element(spacings.begin(), spacings.begin() + spacings.size() / 2, spacings.end());
        return 1.5 * spacings[spacings.size() / 2];
    }

    namespace {
        // Candidates kept per location for nearest="valid" (at least the neighbours wanted)
        constexpr size_t kValidCandidateDepth = 48;
        std::atomic<ValueExtractionMode> valueExtractionMode{ValueExtractionMode::Auto};
        std::atomic<bool> nearestRepackEnabled{true};
        // 0 = k-d tree (auto), 1 = always eccodes
        std::atomic<int> nonRegularNearestMode{0};
    }

    void setFastDecodeEnabled(bool enabled) { fastDecodeEnabled.store(enabled); }
    uint64_t fastDecodeCount() { return fastDecodes.load(); }

    void setValueExtractionMode(ValueExtractionMode mode) { valueExtractionMode.store(mode); }
    void setNearestRepackEnabled(bool enabled) { nearestRepackEnabled.store(enabled); }
    void setNonRegularNearestMode(int mode) { nonRegularNearestMode.store(mode); }

    namespace {
        // The radius (km) eccodes uses for its nearest distances (grib_nearest_get_radius): the "radius" key, or
        // the mean of the earth's major and minor axes. False if it can't be determined.
        bool getNearestRadiusKm(codes_handle* h, double& radiusKm) {
            long radiusMetres = 0;
            int err = 0;
            if (codes_get_long(h, "radius", &radiusMetres) == 0) {
                if (codes_is_missing(h, "radius", &err) || radiusMetres == GRIB_MISSING_LONG) {
                    return false;
                }
                radiusKm = static_cast<double>(radiusMetres) / 1000.0;
                return true;
            }
            double minor = 0, major = 0;
            if (codes_get_double(h, "earthMinorAxisInMetres", &minor) != 0 ||
                codes_get_double(h, "earthMajorAxisInMetres", &major) != 0 ||
                codes_is_missing(h, "earthMinorAxisInMetres", &err) || codes_is_missing(h, "earthMajorAxisInMetres", &err)) {
                return false;
            }
            radiusKm = (major + minor) / 2.0 / 1000.0;
            return true;
        }
    }

    // The eccodes iterator (used by the nearest search, getData and the codes_grib_nearest_* functions) returns the
    // points of lambert, polar stereographic, mercator and lambert azimuthal grids in a canonical order (+i, +j
    // starting at the first grid point) and re-orders the values to match (transform_iterator_data), so iterator
    // position k holds values[perm[k]] when the scanning mode isn't +i +j. Returns perm, or an empty vector when
    // the iterator order is the order of the "values" array.
    std::vector<int> GribMessage::iteratorToValuesPermutation() {
        const string gridType = getStringParameterOrDefault("gridType", "");
        if (gridType != "lambert" && gridType != "polar_stereographic" && gridType != "mercator" &&
            gridType != "lambert_azimuthal_equal_area") {
            return {};
        }
        const long iNeg = getNumericParameterOrDefault("iScansNegatively", 0);
        const long jPos = getNumericParameterOrDefault("jScansPositively", 0);
        const long jConsecutive = getNumericParameterOrDefault("jPointsAreConsecutive", 0);
        const long altRows = getNumericParameterOrDefault("alternativeRowScanning", 0);
        if (!iNeg && jPos && !jConsecutive && !altRows) {
            return {};
        }
        long nx = getNumericParameterOrDefault("Nx", -1);
        long ny = getNumericParameterOrDefault("Ny", -1);
        if (nx < 1 || ny < 1) {
            nx = getNumericParameterOrDefault("Ni", -1);
            ny = getNumericParameterOrDefault("Nj", -1);
        }
        if (nx < 1 || ny < 1 || nx * ny > std::numeric_limits<int>::max()) {
            return {};
        }
        // mirrors pointer_to_data (eccodes grib_iterator_class_gen.cc)
        std::vector<int> perm(static_cast<size_t>(nx * ny));
        size_t k = 0;
        for (long iy = 0; iy < ny; ++iy) {
            for (long ix = 0; ix < nx; ++ix) {
                long j = jPos ? iy : ny - 1 - iy;
                long i = (altRows && (j % 2 == 1)) ? nx - 1 - ix : ix;
                i = iNeg ? nx - 1 - i : i;
                perm[k++] = static_cast<int>(jConsecutive ? j + i * ny : i + nx * j);
            }
        }
        return perm;
    }

    // Exact nearest grid point of every location with a k-d tree over the grid points (eccodes searches every grid
    // point for every location). Same outputs as codes_grib_nearest_find_multiple for the generic nearest search:
    // the index is the position of the point in the "values" array (the order of the grid iterator), the nearest
    // latitude / longitude are the iterator's and the distance is eccodes' (law of cosines, km). Returns false
    // (nothing written) if the grid can't be indexed this way, and the caller then uses eccodes.
    bool GribMessage::readGridPoints(std::vector<double>& gridLats, std::vector<double>& gridLons,
                                     std::vector<int>& perm, double& radiusKm) {
        size_t valuesSize = 0;
        if (!getNearestRadiusKm(h.get(), radiusKm) || codes_get_size(h.get(), "values", &valuesSize) != 0 ||
            valuesSize == 0 || valuesSize > static_cast<size_t>(std::numeric_limits<int>::max())) {
            return false;
        }
        int err = 0;
        clearDisableUnrotate(h.get());
        std::unique_ptr<codes_iterator, int (*)(codes_iterator*)> it(codes_grib_iterator_new(h.get(), 0, &err),
                                                                     codes_grib_iterator_delete);
        if (!it || err != 0) {
            return false;
        }
        std::vector<double> iteratorValues;
        gridLats.clear();
        gridLons.clear();
        gridLats.reserve(valuesSize);
        gridLons.reserve(valuesSize);
        iteratorValues.reserve(valuesSize);
        double lat, lon, value;
        while (codes_grib_iterator_next(it.get(), &lat, &lon, &value) > 0) {
            gridLats.push_back(lat);
            gridLons.push_back(lon);
            iteratorValues.push_back(value);
        }
        it.reset();
        if (gridLats.size() != valuesSize) {
            return false;
        }
        // Position of each iterator point in the "values" array. Checked against the decoded values (the iterator
        // carries the values re-ordered to match its points), so an unexpected order is never used silently.
        perm = iteratorToValuesPermutation();
        {
            std::vector<double> decoded(valuesSize);
            size_t size = valuesSize;
            if (codes_get_double_array(h.get(), "values", decoded.data(), &size) != 0 || size != valuesSize) {
                return false;
            }
            auto matches = [&](const std::vector<int>& p) {
                for (size_t k = 0; k < valuesSize; ++k) {
                    const double expected = decoded[p.empty() ? k : p[k]];
                    if (!(iteratorValues[k] == expected) && !(std::isnan(expected) && std::isnan(iteratorValues[k]))) {
                        return false;
                    }
                }
                return true;
            };
            if (!perm.empty() && perm.size() != valuesSize) {
                perm.clear();
            }
            if (!matches(perm)) {
                perm.clear();
                if (!matches(perm)) {
                    return false;
                }
            }
        }
        return true;
    }

    bool GribMessage::findNearestWithKdTree(const std::vector<double>& inlats, const std::vector<double>& inlons,
                                            std::vector<double>& outlats, std::vector<double>& outlons,
                                            std::vector<double>& distances, std::vector<int>& indexes) {
        double radiusKm = 0;
        std::vector<double> gridLats, gridLons;
        std::vector<int> perm;
        if (!readGridPoints(gridLats, gridLons, perm, radiusKm)) {
            return false;
        }
        const size_t n = inlats.size();
        outlats.assign(n, 0.0);
        outlons.assign(n, 0.0);
        distances.assign(n, 0.0);
        indexes.assign(n, 0);
        // the tree only lives for this search, the nearest points are cached by the caller
        SphereKdTree tree(gridLats.data(), gridLons.data(), gridLats.size());
        for (size_t i = 0; i < n; ++i) {
            const int64_t idx = tree.nearest(inlats[i], inlons[i]);
            if (idx < 0) {
                return false;
            }
            indexes[i] = perm.empty() ? static_cast<int>(idx) : perm[idx];
            outlats[i] = gridLats[idx];
            outlons[i] = gridLons[idx];
            distances[i] = sphericalDistanceKm(radiusKm, normaliseLongitude360(inlons[i]), inlats[i],
                                             gridLons[idx], gridLats[idx]);
        }
        return true;
    }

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
        // Decode the original once, switch the copy to simple packing and write the values back explicitly.
        // Switching packingType alone can leave an inconsistent data section (seen on NOAA HRRR complex packed
        // messages with eccodes 2.41), so the copy is only used if it decodes back to the same number of values.
        size_t size = 0;
        if (codes_get_size(h.get(), "values", &size) != 0 || size == 0) {
            return nullptr;
        }
        std::vector<double> values(size);
        if (codes_get_double_array(h.get(), "values", values.data(), &size) != 0) {
            return nullptr;
        }
        size_t length = std::strlen("grid_simple");
        if (codes_set_string(copy.get(), "packingType", "grid_simple", &length) != 0 ||
            codes_set_double_array(copy.get(), "values", values.data(), size) != 0) {
            // not every message can be repacked, search the original
            return nullptr;
        }
        size_t checkSize = 0;
        if (codes_get_size(copy.get(), "values", &checkSize) != 0 || checkSize != size ||
            codes_get_double_array(copy.get(), "values", values.data(), &checkSize) != 0) {
            return nullptr;
        }
        return copy;
    }

    std::shared_ptr<GribLocationData> GribMessage::getLocationData(const GridArea& gridArea) {
        // Built once per grid (see GribReader::getOrBuildLocationData); the build only reads this message's handle
        return _reader->getOrBuildLocationData(gridArea, [&]() {
            const auto& lats = _reader->locationLatitudes();
            const auto& lons = _reader->locationLongitudes();
            const bool filtering = _reader->isFilteringEnabled();
            return gridArea.m_isBoundingBox ? buildBoundingBoxLocationData(gridArea, lats, lons, filtering)
                                            : buildNonBoundingBoxLocationData(gridArea, lats, lons, filtering);
        });
    }

    std::shared_ptr<GribLocationData> GribMessage::getShapeData(const GridArea& gridArea) {
        return _reader->getOrBuildLocationData(gridArea, [&]() { return buildShapeData(gridArea); });
    }

    // The grid points selected by the shapes of the reader (see GribReader::setShapes), built once per grid. The
    // members are the points of the grid (in the order of the eccodes iterator) in each shape, by shape and then
    // point, with their index in the "values" array. `rows` holds the shape ids.
    std::unique_ptr<GribLocationData> GribMessage::buildShapeData(const GridArea& gridArea) {
        const auto& options = _reader->shapeOptions();
        const long numberOfPoints = getNumberOfPoints();
        if (numberOfPoints < 0) {
            throw GribException("Negative numberOfPoints in message");
        }
        const size_t n = static_cast<size_t>(numberOfPoints);

        // The latitudes / longitudes are shared with getData (one decode per grid)
        auto geometry = _reader->getOrBuildGeometry(gridArea, [&]() {
            auto lats = allocateShared<double>(numberOfPoints, "latitudes");
            auto lons = allocateShared<double>(numberOfPoints, "longitudes");
            auto values = allocateVector<double>(numberOfPoints, "values");
            clearDisableUnrotate(h.get());
            auto err = codes_grib_get_data(h.get(), lats->data(), lons->data(), values.data());
            if (err != 0) {
                std::ostringstream oss;
                oss << "Error calling codes_grib_get_data got error code " << err
                    << " (" << codes_get_error_message(err) << ") whilst processing message id " << _message_id
                    << " whilst processing file " << _reader->getFilePath();
                throw GribException(oss.str());
            }
            auto built = std::make_unique<GridGeometry>();
            built->latitudes = lats;
            built->longitudes = lons;
            built->perm = iteratorToValuesPermutation();
            return built;
        });
        const std::vector<double>& lats = *geometry->latitudes;
        const std::vector<double>& lons = *geometry->longitudes;
        if (lats.size() != n || lons.size() != n || (!geometry->perm.empty() && geometry->perm.size() != n) ||
            n > static_cast<size_t>(std::numeric_limits<int>::max())) {
            throw GribException("The message has a different number of points than the grid it was cached for");
        }

        // The layout of the iterator order: Nj rows of Ni points (the cells of touched / fraction need it)
        const string gridType = getStringParameterOrDefault("gridType", "");
        long ni = getNumericParameterOrDefault("Ni", -1);
        long nj = getNumericParameterOrDefault("Nj", -1);
        if (ni < 1 || nj < 1) {
            ni = getNumericParameterOrDefault("Nx", -1);
            nj = getNumericParameterOrDefault("Ny", -1);
        }
        const bool layout = ni >= 1 && nj >= 1 && static_cast<size_t>(ni) * static_cast<size_t>(nj) == n &&
                            gridType.find("reduced") == string::npos;
        // A regular lat / lon (or Gaussian) grid is the product of two axes: much faster to scan
        std::vector<double> latAxis, lonAxis;
        bool regular = layout && (gridType == "regular_ll" || gridType == "regular_gg");
        if (regular) {
            const size_t w = static_cast<size_t>(ni), rows = static_cast<size_t>(nj);
            lonAxis.assign(lons.begin(), lons.begin() + w);
            latAxis.resize(rows);
            for (size_t j = 0; j < rows && regular; ++j) {
                const double lat = lats[j * w];
                latAxis[j] = lat;
                for (size_t i = 0; i < w; ++i) {
                    if (lats[j * w + i] != lat || lons[j * w + i] != lonAxis[i]) {
                        regular = false;
                        break;
                    }
                }
            }
        }

        shapeselect::Membership members;
        // std::invalid_argument (cells touched / fraction on a grid without a 2-D layout) reaches python as ValueError
        if (regular) {
            shapeselect::selectRegular(*options.shapes, latAxis.data(), latAxis.size(), lonAxis.data(),
                                       lonAxis.size(), options.cells, members);
        } else {
            shapeselect::selectPoints(*options.shapes, lats.data(), lons.data(), n, options.cells,
                                      layout ? static_cast<size_t>(nj) : 0, layout ? static_cast<size_t>(ni) : 0,
                                      members);
        }

        // if_empty="nearest": the grid point nearest to the representative point of the shapes without a point
        const size_t shapeCount = shapeselect::shapeCount(*options.shapes);
        std::unique_ptr<GribLocationData> nearest;
        std::vector<int64_t> emptyIds;
        if (options.nearestIfEmpty && options.representativeLatitudes.size() == shapeCount) {
            std::vector<char> hasPoint(shapeCount, 0);
            for (const uint32_t id : members.shapeIds) {
                hasPoint[id] = 1;
            }
            std::vector<double> emptyLats, emptyLons;
            for (size_t s = 0; s < shapeCount; ++s) {
                if (!hasPoint[s]) {
                    emptyIds.push_back(static_cast<int64_t>(s));
                    emptyLats.push_back(options.representativeLatitudes[s]);
                    emptyLons.push_back(options.representativeLongitudes[s]);
                }
            }
            if (!emptyIds.empty()) {
                // a point outside the grid leaves its shape empty (filtering is always on here)
                nearest = gridArea.m_isBoundingBox ? buildBoundingBoxLocationData(gridArea, emptyLats, emptyLons, true)
                                                   : buildNonBoundingBoxLocationData(gridArea, emptyLats, emptyLons, true);
            }
        }
        const size_t nearestRows = nearest ? nearest->rows->size() : 0;
        const size_t total = members.shapeIds.size() + nearestRows;
        if (total > static_cast<size_t>(std::numeric_limits<int>::max())) {
            throw std::invalid_argument(
                "The shapes select more than 2^31 grid points on one grid: use fewer or smaller shapes");
        }

        const bool withFraction = options.cells != shapeselect::Cells::Centre;
        auto rows = std::make_shared<std::vector<int64_t>>();
        auto outLats = std::make_shared<std::vector<double>>();
        auto outLons = std::make_shared<std::vector<double>>();
        auto fraction = std::make_shared<std::vector<uint8_t>>();
        std::vector<int> indexes;
        rows->reserve(total);
        outLats->reserve(total);
        outLons->reserve(total);
        indexes.reserve(total);
        if (withFraction) {
            fraction->reserve(total * sizeof(float));
        }
        auto addFraction = [&](float f) {
            const auto* bytes = reinterpret_cast<const uint8_t*>(&f);
            fraction->insert(fraction->end(), bytes, bytes + sizeof(float));
        };
        // the nearest point of each empty shape, by position in emptyIds
        std::vector<int64_t> nearestOfShape(shapeCount, -1);
        for (size_t r = 0; r < nearestRows; ++r) {
            nearestOfShape[emptyIds[(*nearest->rows)[r]]] = static_cast<int64_t>(r);
        }
        size_t p = 0;
        for (size_t s = 0; s < shapeCount; ++s) {
            bool any = false;
            for (; p < members.shapeIds.size() && members.shapeIds[p] == s; ++p) {
                any = true;
                const size_t k = static_cast<size_t>(members.pointIndex[p]);
                rows->push_back(static_cast<int64_t>(s));
                indexes.push_back(geometry->perm.empty() ? static_cast<int>(k) : geometry->perm[k]);
                outLats->push_back(lats[k]);
                outLons->push_back(lons[k]);
                if (withFraction) {
                    addFraction(static_cast<float>(members.fractions[p]));
                }
            }
            if (!any && nearestOfShape[s] >= 0) {
                const size_t r = static_cast<size_t>(nearestOfShape[s]);
                rows->push_back(static_cast<int64_t>(s));
                indexes.push_back(nearest->indexes[r]);
                outLats->push_back((*nearest->nearestLatitude)[r]);
                outLons->push_back((*nearest->nearestLongitude)[r]);
                if (withFraction) {
                    addFraction(1.0f);
                }
            }
        }

        auto data = std::make_unique<GribLocationData>();
        data->rows = std::move(rows);
        data->indexes = std::move(indexes);
        data->nearestLatitude = std::move(outLats);
        data->nearestLongitude = std::move(outLons);
        if (withFraction) {
            data->fraction = std::move(fraction);
        }
        return data;
    }

    // The candidate grid points of the locations of `data` (see GribCandidateTable), built once per grid.
    std::shared_ptr<const GribCandidateTable> GribMessage::getCandidates(GribLocationData& data) {
        std::lock_guard<std::mutex> lock(data.candidatesMutex);
        if (data.candidates) {
            return data.candidates;
        }
        const auto& options = _reader->locationOptions();
        std::vector<double> iteratorLats, iteratorLons;
        std::vector<int> perm;
        double radiusKm = 0;
        if (!readGridPoints(iteratorLats, iteratorLons, perm, radiusKm)) {
            std::ostringstream oss;
            oss << "Unable to read the grid points of message id " << _message_id << " whilst processing file "
                << _reader->getFilePath() << ": nearest=\"valid\", neighbours and interpolate need them";
            throw GribException(oss.str());
        }
        auto table = std::make_shared<GribCandidateTable>();
        const size_t points = iteratorLats.size();
        const auto& allLats = _reader->locationLatitudes();
        const auto& allLons = _reader->locationLongitudes();
        const auto& rows = *data.rows;
        table->offsets.reserve(rows.size() + 1);
        table->offsets.push_back(0);
        if (options.bilinear) {
            // in the order of the iterator, which goes along the rows of the grid
            BilinearGrid grid(iteratorLats.data(), iteratorLons.data(), points, radiusKm);
            std::vector<BilinearGrid::Point> corners;
            for (const int64_t row : rows) {
                corners.clear();
                grid.query(allLats[row], allLons[row], corners);
                for (const auto& corner : corners) {
                    table->indexes.push_back(static_cast<int32_t>(perm.empty() ? corner.index : perm[corner.index]));
                    table->distance.push_back(corner.distance);
                    table->weight.push_back(corner.weight);
                }
                table->offsets.push_back(static_cast<int64_t>(table->indexes.size()));
            }
        }
        table->gridLatitude.resize(points);
        table->gridLongitude.resize(points);
        for (size_t k = 0; k < points; ++k) {
            const size_t position = perm.empty() ? k : static_cast<size_t>(perm[k]);
            table->gridLatitude[position] = iteratorLats[k];
            table->gridLongitude[position] = iteratorLons[k];
        }
        iteratorLats = std::vector<double>();
        iteratorLons = std::vector<double>();
        if (options.bilinear) {
            data.candidates = table;
            return data.candidates;
        }

        // how many candidates to keep per location: the neighbours wanted, and for "valid" enough to get past a
        // masked area (the nearest few dozen cells, which is more than a 75 km radius on a 0.25 degree grid)
        const size_t depth = options.valid ? std::max<size_t>(options.neighbours, kValidCandidateDepth)
                                           : options.neighbours;
        NearestIndex index(table->gridLatitude.data(), table->gridLongitude.data(), points, radiusKm);
        std::vector<std::pair<int64_t, double>> found;
        for (size_t i = 0; i < rows.size(); ++i) {
            index.queryK(allLats[rows[i]], allLons[rows[i]], depth, options.maxDistanceKm, found);
            table->offsets.push_back(static_cast<int64_t>(found.size()));
        }
        table->indexes.reserve(found.size());
        table->distance.reserve(found.size());
        for (const auto& hit : found) {
            table->indexes.push_back(static_cast<int32_t>(hit.first));
            table->distance.push_back(hit.second);
        }
        data.candidates = table;
        return data.candidates;
    }

    // The rows of the options other than the default: see selectCandidates. The row_index of a location is the
    // same for all the fields of a grid unless "valid" is combined with several neighbours, which gives the id -1
    // (the python layer then does not cache the pass through columns).
    std::pair<long, std::shared_ptr<ArrowData>> GribMessage::getCandidateValues(const GridArea&,
                                                                                GribLocationData& data) {
        const auto& options = _reader->locationOptions();
        auto table = getCandidates(data);
        size_t size = 0;
        int ret_code = codes_get_size(h.get(), "values", &size);
        if (ret_code == 0) {
            if (size != table->gridLatitude.size()) {
                throw GribException("The message has a different number of values than the grid it was cached for");
            }
            auto& scratch = threadScratch(size);
            ret_code = getValues(h.get(), scratch.data(), &size);
            if (ret_code == 0) {
                const bool hasBitmap = getNumericParameterOrDefault("bitmapPresent", 0) == 1;
                const double missingValue = hasBitmap ? getDoubleParameterOrDefault("missingValue", 9999.0)
                                                      : std::nan("");
                // (data() of an empty vector may be null, which would mean no weights)
                const double none = 0.0;
                const double* weight = table->weight.empty() ? &none : table->weight.data();
                auto selection = selectCandidates(data.rows->size(), table->offsets.data(), table->indexes.data(),
                                                  table->distance.data(), table->gridLatitude.data(),
                                                  table->gridLongitude.data(), scratch.data(), missingValue,
                                                  options.neighbours, options.valid, options.idw,
                                                  options.bilinear ? weight : nullptr);
                const bool withRank = options.neighbours > 1 && !options.idw && !options.bilinear;
                auto arrow = selectionToArrow(std::move(selection), data.rows.get(), withRank);
                const bool rowsVary = options.valid && withRank;
                return {rowsVary ? -1L : data.id, arrow};
            }
        }
        std::ostringstream oss;
        oss << "Error calling codes_get_double_array got error code " << ret_code
            << " (" << codes_get_error_message(ret_code) << ") whilst processing message id " << _message_id
            << " whilst processing file " << _reader->getFilePath();
        throw GribException(oss.str());
    }

    std::unique_ptr<GribLocationData> GribMessage::buildBoundingBoxLocationData(const GridArea& gridArea,
                                                                                const std::vector<double>& allLats,
                                                                                const std::vector<double>& allLons,
                                                                                bool filtering) {

        auto rows = std::make_shared<std::vector<int64_t>>(GribReader::getLocationsInArea(gridArea, allLats, allLons,
                                                                                         filtering));
        const long numberOfPoints = static_cast<long>(rows->size());

        // Gather the coordinates of the locations to search for
        auto inlats = allocateVector<double>(numberOfPoints, "lat");
        auto inlons = allocateVector<double>(numberOfPoints, "lon");
        for (long i = 0; i < numberOfPoints; ++i) {
            inlats[i] = allLats[(*rows)[i]];
            inlons[i] = allLons[(*rows)[i]];
        }

        auto outlats = allocateShared<double>(numberOfPoints, "nearest latitudes");
        auto outlons = allocateShared<double>(numberOfPoints, "nearest longitudes");
        auto distances = allocateShared<double>(numberOfPoints, "distances");
        // indexes are kept in GribLocationData and re-used by later messages on the same grid
        auto indexes = allocateVector<int>(numberOfPoints, "indexes");

        if (numberOfPoints > 0) {
            // With an array for the values eccodes decodes the four points around every location, which takes most
            // of the search and isn't used here. The versions known to take NULL instead are asked not to.
            const bool skipValues = codes_get_api_version() >= 23000;
            // Older ones decode the whole field for every location when the message is not simple packed (about 5 ms
            // each for GFS), so they search a cheaply decodable copy where possible
            auto searchHandle = skipValues ? nullptr : makeNearestSearchHandle();
            auto outvalues = allocateVector<double>(skipValues ? 0 : numberOfPoints, "nearest values");
            ClearDisableUnrotateOnExit clearAfterSearch{searchHandle ? searchHandle.get() : h.get()};
            // is_lsm = 0 -> plain nearest neighbour (1 would treat this message as a land sea mask)
            auto err = codes_grib_nearest_find_multiple(searchHandle ? searchHandle.get() : h.get(), 0, inlats.data(), inlons.data(),
                                    numberOfPoints, outlats->data(), outlons->data(),
                                    skipValues ? nullptr : outvalues.data(), distances->data(), indexes.data());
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

        return cache_data;
    }

    // Lookup for grids without a lat / lon bounding box (lambert, polar stereographic, mercator, rotated,
    // reduced, space view...). eccodes always returns a nearest point, even for a location a long way outside
    // the domain, so the location is inside the grid only if that point is within getDomainToleranceKm().
    // With station filtering enabled the other locations are dropped. With it disabled they raise a
    // GribException (as eccodes does for locations outside a regular_ll grid).
    std::unique_ptr<GribLocationData> GribMessage::buildNonBoundingBoxLocationData(const GridArea& gridArea,
                                                                                   const std::vector<double>& allLats,
                                                                                   const std::vector<double>& allLons,
                                                                                   bool filtering) {

        std::vector<int64_t> candidates;
        candidates.reserve(allLats.size());
        for (size_t i = 0; i < allLats.size(); ++i) {
            // null / out of range coordinates are never inside the grid (and could make eccodes fail)
            const bool valid = std::isfinite(allLats[i]) && std::isfinite(allLons[i])
                                && allLats[i] >= -90.0 && allLats[i] <= 90.0;
            if (valid || !filtering) {
                candidates.push_back(static_cast<int64_t>(i));
            }
        }

        auto inlats = allocateVector<double>(candidates.size(), "lat");
        auto inlons = allocateVector<double>(candidates.size(), "lon");
        for (size_t i = 0; i < candidates.size(); ++i) {
            inlats[i] = allLats[candidates[i]];
            inlons[i] = allLons[candidates[i]];
        }
        std::vector<double> outlats, outlons, outvalues, distances;
        std::vector<int> indexes;

        // k-d tree search (exact, fast). Rotated grids keep eccodes: their nearest search works in the rotated
        // frame and reports locations outside the grid as GRIB_OUT_OF_AREA, which is handled below.
        const string gridType = getStringParameterOrDefault("gridType", "");
        const bool rotated = gridType.compare(0, 7, "rotated") == 0;
        bool done = false;
        if (nonRegularNearestMode.load() == 0 && !rotated && !inlats.empty()) {
            done = findNearestWithKdTree(inlats, inlons, outlats, outlons, distances, indexes);
        }

        // eccodes decodes the whole field per searched location unless the message is simple packed, so search a
        // cheaply decodable copy where possible (see makeNearestSearchHandle)
        std::unique_ptr<codes_handle, CodesHandleDeleter> searchCopy;
        if (!done) {
            searchCopy = makeNearestSearchHandle();
        }
        codes_handle* search = searchCopy ? searchCopy.get() : h.get();
        ClearDisableUnrotateOnExit clearAfterSearch{search};

        auto findNearest = [&]() {
            if (done) {
                return 0;
            }
            const size_t n = inlats.size();
            outlats = allocateVector<double>(n, "nearest latitudes");
            outlons = allocateVector<double>(n, "nearest longitudes");
            outvalues = allocateVector<double>(n, "nearest values");
            distances = allocateVector<double>(n, "distances");
            indexes = allocateVector<int>(n, "indexes");
            if (n == 0) {
                return 0;
            }
            return static_cast<int>(codes_grib_nearest_find_multiple(search, 0, inlats.data(), inlons.data(), n,
                                    outlats.data(), outlons.data(), outvalues.data(), distances.data(),
                                    indexes.data()));
        };

        auto err = findNearest();
        if (err == 0 && !done) {
            // eccodes' indexes are iterator positions, convert them to positions in the values array
            const auto perm = iteratorToValuesPermutation();
            if (!perm.empty()) {
                for (auto& index : indexes) {
                    if (index >= 0 && static_cast<size_t>(index) < perm.size()) {
                        index = perm[index];
                    }
                }
            }
        }
        if (err == GRIB_OUT_OF_AREA) {
            // Some grids (e.g. rotated lat / lon) report a location outside the grid as an error for the whole
            // search. Find out which locations they are (a slow path, taken once per grid) and drop them.
            int newErr = 0;
            std::unique_ptr<codes_nearest, int (*)(codes_nearest*)> nearest(codes_grib_nearest_new(search, &newErr),
                                                                            codes_grib_nearest_delete);
            if (!nearest) {
                throw GribException("Unable to create a nearest search for the message");
            }
            std::vector<int64_t> keptCandidates;
            std::vector<double> keptInLats, keptInLons, keptOutLats, keptOutLons, keptDistances, keptValues;
            std::vector<int> keptIndexes;
            newErr = 0;
            for (size_t i = 0; i < inlats.size(); ++i) {
                double la[4], lo[4], va[4], di[4];
                int ix[4];
                size_t len = 4;
                newErr = codes_grib_nearest_find(nearest.get(), search, inlats[i], inlons[i], 0, la, lo, va, di, ix, &len);
                if (newErr == 0 && len == 0) {
                    newErr = GRIB_OUT_OF_AREA;
                }
                if (newErr == GRIB_OUT_OF_AREA) {
                    if (!filtering) {
                        std::ostringstream oss;
                        oss << "Location in row " << candidates[i] << " (lat " << inlats[i] << ", lon " << inlons[i]
                            << ") is outside the grid of message id " << _message_id << " whilst processing file "
                            << _reader->getFilePath();
                        throw GribException(oss.str());
                    }
                    newErr = 0;
                    continue;
                }
                if (newErr != 0) {
                    break;
                }
                // the closest of the (up to 4) neighbours returned
                size_t best = std::min_element(di, di + len) - di;
                keptCandidates.push_back(candidates[i]);
                keptInLats.push_back(inlats[i]);
                keptInLons.push_back(inlons[i]);
                keptOutLats.push_back(la[best]);
                keptOutLons.push_back(lo[best]);
                keptValues.push_back(va[best]);
                keptDistances.push_back(di[best]);
                keptIndexes.push_back(ix[best]);
            }
            if (newErr == 0) {
                candidates = std::move(keptCandidates);
                inlats = std::move(keptInLats);
                inlons = std::move(keptInLons);
                outlats = std::move(keptOutLats);
                outlons = std::move(keptOutLons);
                outvalues = std::move(keptValues);
                distances = std::move(keptDistances);
                indexes = std::move(keptIndexes);
                err = 0;
            } else {
                err = newErr;
            }
        }
        if (err != 0) {
            std::ostringstream oss;
            oss << "Error calling codes_grib_nearest_find_multiple got error code " << err
                << " (" << codes_get_error_message(err) << ") whilst processing message id " << _message_id
                << " whilst processing file " << _reader->getFilePath();
            throw GribException(oss.str());
        }
        const long numberOfCandidates = static_cast<long>(candidates.size());

        const double tolerance = getDomainToleranceKm();
        auto rows = std::make_shared<std::vector<int64_t>>();
        auto keptLats = std::make_shared<std::vector<double>>();
        auto keptLons = std::make_shared<std::vector<double>>();
        auto keptDistances = std::make_shared<std::vector<double>>();
        std::vector<int> keptIndexes;
        for (long i = 0; i < numberOfCandidates; ++i) {
            if (!(distances[i] <= tolerance)) {
                if (filtering) {
                    continue;
                }
                std::ostringstream oss;
                oss << "Location in row " << candidates[i] << " (lat " << inlats[i] << ", lon " << inlons[i]
                    << ") is outside the grid of message id " << _message_id << ": the nearest grid point is "
                    << distances[i] << " km away (limit " << tolerance << " km) whilst processing file "
                    << _reader->getFilePath();
                throw GribException(oss.str());
            }
            rows->push_back(candidates[i]);
            keptLats->push_back(outlats[i]);
            keptLons->push_back(outlons[i]);
            keptDistances->push_back(distances[i]);
            keptIndexes.push_back(indexes[i]);
        }

        auto cache_data = std::make_unique<GribLocationData>();
        cache_data->rows = std::move(rows);
        cache_data->indexes = std::move(keptIndexes);
        cache_data->distance = std::move(keptDistances);
        cache_data->nearestLatitude = std::move(keptLats);
        cache_data->nearestLongitude = std::move(keptLons);
        return cache_data;
    }

    std::pair<long, std::shared_ptr<ArrowData>> GribMessage::getLocationValues() {

        const bool shapes = _reader->hasShapes();
        if (!shapes && !_reader->hasLocations()) {
            throw GribException("getDataWithLocations called but no locations were set on the reader; use withLocations");
        }

        auto gridArea = getGridArea();

        auto location_data = shapes ? getShapeData(*gridArea) : getLocationData(*gridArea);
        if (!shapes && !_reader->locationOptions().isDefault()) {
            return getCandidateValues(*gridArea, *location_data);
        }

        long numberOfPoints = static_cast<long>(location_data->indexes.size());
        auto values = allocateShared<double>(numberOfPoints, "values");

        if (numberOfPoints > 0) {
            // The default is our own decoder, which needs no memory for the field, and for the messages it does not
            // take a full decode by ecCodes into a reused buffer followed by a gather. (ecCodes' element access decodes
            // the whole field of complex / ccsds packed messages anyway, and for simple packing it is 3 - 15 times
            // slower than a full decode once there are many points.)
            const auto mode = valueExtractionMode.load();
            const bool useElements = mode == ValueExtractionMode::Elements;
            int ret_code = 0;
            const char* what = "codes_get_double_elements";
            if (useElements) {
                ret_code = codes_get_double_elements(h.get(), "values", location_data->indexes.data(),
                                                     numberOfPoints, values->data());
            } else {
                what = "codes_get_double_array";
                size_t size = 0;
                ret_code = codes_get_size(h.get(), "values", &size);
                const bool done = ret_code == 0 && mode == ValueExtractionMode::Auto &&
                                  getValuesAt(h.get(), *location_data, values->data(), size);
                if (ret_code == 0 && !done) {
                    auto& scratch = threadScratch(size);
                    ret_code = getValues(h.get(), scratch.data(), &size);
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

        // Only a bitmap marks values as missing; without one a value equal to missingValue is genuine data
        // (NaN never equals a value, so nothing becomes null)
        const bool hasBitmap = getNumericParameterOrDefault("bitmapPresent", 0) == 1;
        const double missingValue = hasBitmap ? getDoubleParameterOrDefault("missingValue", 9999.0) : std::nan("");

        auto data = std::make_shared<ArrowData>(numberOfPoints);
        data->addInt64s("row_index", location_data->rows);
        if (!shapes) {
            data->addDoubles("distance", location_data->distance);
        }
        data->addDoubles("nearestlatitude", location_data->nearestLatitude);
        data->addDoubles("nearestlongitude", location_data->nearestLongitude);
        if (location_data->fraction) {
            data->addRaw("fraction", NANOARROW_TYPE_FLOAT, location_data->fraction);
        }
        data->addDoublesWithMissing("value", std::move(values), missingValue);
        return {location_data->id, data};
    }
