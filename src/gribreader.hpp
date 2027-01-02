#pragma once

#include <cmath>
#include <cstdint>
#include <limits>
#include <atomic>
#include <cstdio>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>
#include "gridarea.hpp"
#include "griblocationdata.hpp"
#include "shapeselect.hpp"

class GribMessage;

// Latitudes / longitudes of every point of a grid, in the order of the eccodes iterator. They only depend on the
// grid, so they are computed once and shared (zero copy) by all the messages with that grid.
struct GridGeometry
{
    std::shared_ptr<std::vector<double>> latitudes;
    std::shared_ptr<std::vector<double>> longitudes;
    // iterator position k holds values[perm[k]]; empty when the iterator order is the order of "values"
    std::vector<int> perm;

    // The longitudes in [-180, 180) by the rule of gribtoarrow.normalise_lonlat, computed once on first use and
    // shared like the others: `longitudes` itself when no value changes (most GRIB1 grids, ECMWF open data).
    // Normalising does not move a point: index k is the same point in both.
    std::shared_ptr<std::vector<double>> normalisedLongitudes();

    // The memory held, for the cache's budget
    size_t bytes() const;

    private:
        mutable std::mutex normaliseMutex;
        std::shared_ptr<std::vector<double>> normalised;
};

// `lons` in [-180, 180) by the rule of gribtoarrow.normalise_lonlat (a value already in range is unchanged, 180 becomes
// -180, +-inf becomes NaN): `lons` itself when no value changes, else a new vector.
std::shared_ptr<std::vector<double>> normaliseLongitudes(const std::shared_ptr<std::vector<double>>& lons);

// The normalised longitudes of the grid whose longitudes are the `length` doubles at `data` (a column exported by
// getData, which keeps them alive while the caller holds it), or null if no live grid geometry owns them. The
// geometries are found through a registry of weak pointers, so it never keeps a grid alive.
std::shared_ptr<std::vector<double>> normalisedGridLongitudes(const void* data, size_t length);

// The memory the grid geometries of one reader may hold (default 512 MiB); a test hook sets it.
size_t gridGeometryBudget();
void setGridGeometryBudget(size_t bytes);

// Thread safety: once configured (setLocations, withEnabledStationFiltering), any number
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

    // Reads grib messages from an in-memory copy of `size` bytes (fmemopen, or a temporary file on Windows). Throws GribException if
    // the memory can't be opened (e.g. it is empty). The caller's buffer is not referenced afterwards.
    GribReader(const unsigned char* data, size_t size);
    ~GribReader();

    // The reader owns a FILE* and caches so it can't be copied
    GribReader(const GribReader&) = delete;
    GribReader& operator=(const GribReader&) = delete;

    // Replaces the locations. Any cached nearest point lookups are discarded.
    void setLocations(std::vector<double> lats, std::vector<double> lons);
    // What each location gets from a field (see candidates.hpp). The default is the nearest grid point, exactly
    // as without options. `valid`: the nearest point with a value. `maxDistanceKm`: candidates farther than this are
    // not used. `neighbours`: how many points per location. `idw`: one inverse distance weighted value per location.
    // `bilinear`: one bilinearly interpolated value per location (the distance and neighbours are not used).
    struct LocationOptions
    {
        bool valid = false;
        double maxDistanceKm = std::numeric_limits<double>::infinity();
        size_t neighbours = 1;
        bool idw = false;
        bool bilinear = false;
        bool isDefault() const {
            return !valid && std::isinf(maxDistanceKm) && neighbours == 1 && !idw && !bilinear;
        }
    };
    // Discards the cached lookups
    void setLocationOptions(const LocationOptions& options);
    const LocationOptions& locationOptions() const;
    // Selects the grid points inside the shapes instead of the nearest points of locations (the two exclude each
    // other: each call clears the other). Any cached lookups are discarded.
    void setShapes(std::shared_ptr<const shapeselect::ShapeOptions> options);
    bool hasShapes() const;
    const shapeselect::ShapeOptions& shapeOptions() const;
    void withEnabledStationFiltering(bool enableFiltering);

    // Takes the locations or shapes, and their options, of `other` and shares its caches: the lookups and the geometry of
    // a grid are then computed once for the two readers (of two files of one forecast, say). Reconfiguring either
    // of them afterwards gives it a cache of its own. Call it before decoding, like the other configuration.
    void configureLike(GribReader& other);

    // Prepares iteration: every pass restarts at the first message (a later pass throws GribException if the
    // source can't seek, e.g. a pipe) and reads the first message (throws GribException if the file holds no
    // readable grib messages).
    void startIteration();

    // Returns the next message, owned by the caller, or nullptr when there are no more messages.
    std::unique_ptr<GribMessage> next();

    // Reads the first message starting at or after byte `offset` (the ecCodes `offset` key of a message of this
    // reader), giving it the id `messageId`; nullptr if there is none before the end. Random access for a header scan
    // or a second pass over selected messages: the position of an iteration in progress is kept.
    std::unique_ptr<GribMessage> messageAt(long offset, long messageId);

    // Closes the file (or frees the memory) before the reader is destroyed: its messages stay usable, and keep the reader
    // alive. Reading another message throws GribException.
    void closeFile();

    bool hasLocations() const;
    bool isFilteringEnabled() const;
    const std::vector<double>& locationLatitudes() const;
    const std::vector<double>& locationLongitudes() const;

    // Rows of the locations which are within the grid area (all of them if filtering is disabled)
    std::vector<int64_t> getLocationsInArea(const GridArea& area) const;
    // The same for any coordinates, with the filtering choice given (the shapes' representative points)
    static std::vector<int64_t> getLocationsInArea(const GridArea& area, const std::vector<double>& lats,
                                                   const std::vector<double>& lons, bool filtering);

    // The cached nearest point lookups of a grid, built with `build` on a miss. The build runs without the cache
    // lock held, and at most once per grid even if several threads miss at the same time (the others wait for
    // it, other grids are built concurrently). If `build` throws nothing is cached and the next caller retries.
    // The data is shared so it stays valid if the cache is cleared meanwhile.
    std::shared_ptr<GribLocationData> getOrBuildLocationData(
        const GridArea& area, const std::function<std::unique_ptr<GribLocationData>()>& build);

    void clearCache();

    // The geometry of a grid, built with `build` once per grid (same protocol as getOrBuildLocationData). The most
    // recent grids are kept, at most maxGeometries of them and gridGeometryBudget() bytes in all (the newest is
    // always kept); an evicted grid is rebuilt from its message when needed again.
    std::shared_ptr<GridGeometry> getOrBuildGeometry(
        const GridArea& area, const std::function<std::unique_ptr<GridGeometry>()>& build);

    // Number of grids in the cache (for tests)
    size_t locationCacheSize() const;

    std::string getFilePath();

    private:
        std::unique_ptr<GribMessage> readMessage(bool failIfNoMessage);
        // Throws if closeFile was called
        void requireOpen() const;

        std::string filepath;
        // Owned copy of the bytes when reading from memory, `fin` is an fmemopen of it (unused on Windows). Declared before
        // use in the destructor, which closes `fin` first.
        std::vector<unsigned char> memory;
        bool hasStarted = false;
        bool filteringEnabled = true;
        bool isExhausted  = false;
        bool locationsSet = false;
        long nextMessageId = 0;
        // Serialises startIteration / next (they move the FILE*)
        std::mutex iterationMutex;
        std::unique_ptr<GribMessage> pendingMessage;
        LocationOptions locOptions;
        std::vector<double> locationLats;
        std::vector<double> locationLons;
        std::shared_ptr<const shapeselect::ShapeOptions> shapeSelection;
        // One slot per grid: `built` is filled in under the slot's own mutex, so the cache mutex is never held
        // while a lookup is being computed.
        struct CacheSlot
        {
            std::mutex mutex;
            std::shared_ptr<GribLocationData> data;
        };
        struct GeometrySlot
        {
            std::mutex mutex;
            std::shared_ptr<GridGeometry> data;
        };
        static constexpr size_t maxGeometries = 8;
        // The caches are held by pointer as the readers made by configureLike share them
        struct GeometryCache
        {
            std::mutex mutex;
            std::list<std::pair<GridArea, std::shared_ptr<GeometrySlot>>> entries;
        };
        struct LocationCache
        {
            std::mutex mutex;
            std::unordered_map<GridArea, std::shared_ptr<CacheSlot>> entries;
            // Ids of entries are never re-used by a reader, even after its cache is cleared
            std::atomic<long> nextId{0};
        };
        std::shared_ptr<GeometryCache> geometryCache = std::make_shared<GeometryCache>();
        std::shared_ptr<LocationCache> locationCache = std::make_shared<LocationCache>();
};
