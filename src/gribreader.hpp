#pragma once

#include <cstdint>
#include <atomic>
#include <cstdio>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>
#include "gridarea.hpp"
#include "griblocationdata.hpp"

class GribMessage;

// Thread safety: once configured (setLocations, withEnabledStationFiltering, withRepeatableIterator), any number
// of threads may use the messages of one reader at the same time (decode, nearest point search ...). The
// location cache is shared and synchronised. Iteration (startIteration / next) advances a single FILE* so it is
// serialised by a mutex: it is safe but there is no parallelism in it. Configuration must not change while
// messages are being decoded.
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

    // The cached nearest point lookups of a grid, built with `build` on a miss. The build runs without the cache
    // lock held, and at most once per grid even if several threads miss at the same time (the others wait for
    // it, other grids are built concurrently). If `build` throws nothing is cached and the next caller retries.
    // The data is shared so it stays valid if the cache is cleared meanwhile.
    std::shared_ptr<GribLocationData> getOrBuildLocationData(
        const GridArea& area, const std::function<std::unique_ptr<GribLocationData>()>& build);

    void clearCache();

    // Number of grids in the cache (for tests)
    size_t locationCacheSize() const;

    std::string getFilePath();

    private:
        std::unique_ptr<GribMessage> readMessage(bool failIfNoMessage);

        std::string filepath;
        bool isRepeatable = false;
        bool filteringEnabled = true;
        bool isExhausted  = false;
        bool locationsSet = false;
        long nextMessageId = 0;
        // Ids of cache entries are never re-used, even after the cache is cleared
        std::atomic<long> nextCacheId{0};
        // Serialises startIteration / next (they move the FILE*)
        std::mutex iterationMutex;
        std::unique_ptr<GribMessage> pendingMessage;
        std::vector<double> locationLats;
        std::vector<double> locationLons;
        // One slot per grid: `built` is filled in under the slot's own mutex, so the cache mutex is never held
        // while a lookup is being computed.
        struct CacheSlot
        {
            std::mutex mutex;
            std::shared_ptr<GribLocationData> data;
        };
        mutable std::mutex cacheMutex;
        std::unordered_map<GridArea, std::shared_ptr<CacheSlot>> location_cache;
};
