#ifndef GRIB_MESSAGE_H_INCLUDED
#define GRIB_MESSAGE_H_INCLUDED

#include <chrono>
#include <cmath>
#include <memory>
#include <string>
#include <variant>
#include <vector>
#include "eccodes.h"

class GribReader;
class GridArea;
struct GribLocationData;
struct GribCandidateTable;
class ArrowData;

// How getLocationValues reads the values at the nearest points (selectable so tests can compare the paths)
enum class ValueExtractionMode { Auto, Elements, FullDecode };
void setValueExtractionMode(ValueExtractionMode mode);

// Test / benchmark hooks of the simple packing decoder (src/fastdecode.hpp): switching it off leaves all decoding to
// ecCodes, and the number of messages it has decoded in this process
void setFastDecodeEnabled(bool enabled);
uint64_t fastDecodeCount();
// Whether the nearest point search uses a simple packed copy of non simple packed messages
void setNearestRepackEnabled(bool enabled);
// How grids without a lat / lon bounding box find their nearest points: 0 = k-d tree (default), 1 = eccodes
void setNonRegularNearestMode(int mode);

// RAII deleter for codes_handle
struct CodesHandleDeleter
{
    void operator()(codes_handle* handle) const noexcept
    {
        if (handle != nullptr) {
            codes_handle_delete(handle);
        }
    }
};

class GribMessage
{

    public:

        // Takes ownership of the handle (it is released with codes_handle_delete)
        // The reader must outlive the message.
        GribMessage(GribReader* reader,
                    codes_handle* handle,
                    long message_id);

        GribMessage(const GribMessage&) = delete;
        GribMessage& operator=(const GribMessage&) = delete;

        long getGribMessageId();
        double getLatitudeOfFirstPoint();
        double getLongitudeOfFirstPoint();
        double getLatitudeOfLastPoint();
        double getLongitudeOfLastPoint();

        //In some instances different coordinate systems appear to be used
        //eg sometime it's -180 / 180 (Mercator)
        //   othertimes it's 0 / 360
        //These return the longitude normalised to the range (-180, 180]
        double getStandardisedLongitudeOfFirstPoint();
        double getStandardisedLongitudeOfLastPoint();

        std::string getShortName();
        std::string getCodesHandleAddress();
        std::string getObjectAddress();
        std::string getDate();
        // Date / time (UTC) of the message as a time point
        std::chrono::system_clock::time_point getChronoDate();
        std::string getTime();
        // Validity date / time (UTC) of the message
        std::chrono::system_clock::time_point getObsDate();
        long getDateNumeric();
        long getTimeNumeric();
        long getParameterId();
        long getModelNumber();
        long getStep();
        std::string getStepUnits();
        std::string getDataType();
        std::string getStepRange();
        // Start of the time window of a statistical field (accumulation, average, max, min), in stepUnits;
        // equal to getStep() for instantaneous fields
        long getStartStep();
        // instant, accum, avg, max, min, ... (ecCodes stepType)
        std::string getStepType();
        long getEditionNumber();
        long getNumberOfPoints();
        long getGridDefinitionTemplateNumber();
        bool iScansNegatively();
        bool jScansPositively();
        long getNumericParameterOrDefault(std::string parameterName, long defaultValue = -9999);
        double getDoubleParameterOrDefault(std::string parameterName, double defaultValue = std::nan(""));
        std::string getStringParameterOrDefault(std::string parameterName, std::string defaultValue = "");

        std::variant<long, std::string, double, std::nullptr_t> tryGetKey(std::string parameterName);

        // Latitudes, Longitudes and Values of every point in the message
        std::shared_ptr<ArrowData> getData();

        // The values at the nearest points to the locations set on the reader (restricted to the locations
        // inside the grid area unless filtering is disabled). Columns: row_index (of the locations),
        // distance, nearestlatitude, nearestlongitude and value (null for missing values).
        // Also returns the id of the cached lookup, which identifies the row_index column.
        std::pair<long, std::shared_ptr<ArrowData>> getLocationValues();

        // UTC microseconds since the epoch
        int64_t getChronoDateMicros();
        int64_t getObsDateMicros();
        ~GribMessage() = default;

    private:
        std::string getStringParameter(std::string parameterName);
        long getNumericParameter(std::string parameterName);
        double getDoubleParameter(std::string parameterName);
        std::unique_ptr<GridArea> getGridArea();
        std::shared_ptr<GribLocationData> getLocationData(const GridArea& gridArea);
        // A simple packed copy of the message (cheap to search), or nullptr to use the message itself
        std::unique_ptr<codes_handle, CodesHandleDeleter> makeNearestSearchHandle();
        std::vector<int> iteratorToValuesPermutation();
        // The coordinates of every grid point in the order of the eccodes iterator and the earth radius (km);
        // `perm` maps the iterator order to the position in the "values" array (empty: the same). False if the
        // grid can't be read.
        bool readGridPoints(std::vector<double>& gridLats, std::vector<double>& gridLons, std::vector<int>& perm,
                            double& radiusKm);
        std::shared_ptr<const GribCandidateTable> getCandidates(GribLocationData& data);
        std::pair<long, std::shared_ptr<ArrowData>> getCandidateValues(const GridArea& gridArea,
                                                                       GribLocationData& data);
        bool findNearestWithKdTree(const std::vector<double>& inlats, const std::vector<double>& inlons,
                                   std::vector<double>& outlats, std::vector<double>& outlons,
                                   std::vector<double>& distances, std::vector<int>& indexes);
        // The nearest points of the locations (lats[i], lons[i]); `filtering` drops the ones outside the grid
        // (otherwise they raise)
        std::unique_ptr<GribLocationData> buildBoundingBoxLocationData(const GridArea& gridArea,
                                                                       const std::vector<double>& allLats,
                                                                       const std::vector<double>& allLons,
                                                                       bool filtering);
        std::unique_ptr<GribLocationData> buildNonBoundingBoxLocationData(const GridArea& gridArea,
                                                                          const std::vector<double>& allLats,
                                                                          const std::vector<double>& allLons,
                                                                          bool filtering);
        std::shared_ptr<GribLocationData> getShapeData(const GridArea& gridArea);
        std::unique_ptr<GribLocationData> buildShapeData(const GridArea& gridArea);
        std::string getGridIdentity();
        double getDomainToleranceKm();
        GribReader* _reader;
        std::unique_ptr<codes_handle, CodesHandleDeleter> h;
        long _message_id;

};

#endif /*GRIB_MESSAGE_H_INCLUDED*/
