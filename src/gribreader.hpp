#pragma once

#include <cstdint>
#include <cstdio>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>
#include "gridarea.hpp"
#include "griblocationdata.hpp"

class GribMessage;

class GribReader
{

public:

    FILE* fin           = NULL;

    // Throws NoSuchGribFileException if the file can't be opened
    GribReader(std::string filepath);

    // Reads grib messages from an in-memory copy of `size` bytes (fmemopen). Throws GribException if
    // the memory can't be opened (e.g. it is empty). The caller's buffer is not referenced afterwards.
    GribReader(const unsigned char* data, size_t size);
    ~GribReader();

    // The reader owns a FILE* and caches so it can't be copied
    GribReader(const GribReader&) = delete;
    GribReader& operator=(const GribReader&) = delete;

    // Replaces the locations. Any cached nearest point lookups are discarded.
    void setLocations(std::vector<double> lats, std::vector<double> lons);
    void withRepeatableIterator(bool repeatable);
    void withEnabledStationFiltering(bool enableFiltering);

    // Prepares iteration: rewinds the file if the iterator is repeatable and reads
    // the first message (throws GribException if the file holds no readable grib messages).
    void startIteration();

    // Returns the next message, owned by the caller, or nullptr when there are no more messages.
    std::unique_ptr<GribMessage> next();

    bool hasLocations() const;
    bool isFilteringEnabled() const;
    const std::vector<double>& locationLatitudes() const;
    const std::vector<double>& locationLongitudes() const;

    // Rows of the locations which are within the grid area (all of them if filtering is disabled)
    std::vector<int64_t> getLocationsInArea(const GridArea& area) const;

    // Non-owning pointer to cached data (owned by the reader) or nullptr if there is none
    GribLocationData* getLocationDataFromCache(const GridArea& area);
    GribLocationData* addLocationDataToCache(const GridArea& area, std::unique_ptr<GribLocationData> locationData);

    std::string getFilePath();

    // Reusable buffer for decoding the values of a whole message, at least `size` doubles
    std::vector<double>& scratchValues(size_t size);

    private:
        std::unique_ptr<GribMessage> readMessage(bool failIfNoMessage);

        std::string filepath;
        // Owned copy of the bytes when reading from memory, `fin` is an fmemopen of it. Declared before
        // use in the destructor, which closes `fin` first.
        std::vector<unsigned char> memory;
        bool isRepeatable = false;
        bool filteringEnabled = true;
        bool isExhausted  = false;
        bool locationsSet = false;
        long nextMessageId = 0;
        // Ids of cache entries are never re-used, even after the cache is cleared
        long nextCacheId = 0;
        std::unique_ptr<GribMessage> pendingMessage;
        std::vector<double> locationLats;
        std::vector<double> locationLons;
        std::unordered_map<GridArea, std::unique_ptr<GribLocationData>> location_cache;
        std::vector<double> scratch;
};
