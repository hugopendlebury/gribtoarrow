#include <cmath>
#include <cstdio>
#include <numeric>
#include <sstream>
#include "eccodes.h"
#include "gridarea.hpp"
#include "gribreader.hpp"
#include "gribmessage.hpp"
#include "exceptions/nosuchgribfileexception.hpp"
#include "exceptions/gribexception.hpp"
#if defined(_WIN32)
#define WIN32_LEAN_AND_MEAN
#define NOMINMAX
#include <windows.h>
#endif

using namespace std;

GribReader::GribReader(string filepath) : filepath(filepath) {
    // Open the file before anything else is allocated so a throw leaks nothing
#if defined(_WIN32)
    // The path is UTF-8 (from Python). fopen would read it in the ANSI code page and fail on non-ASCII names.
    const int wlen = MultiByteToWideChar(CP_UTF8, 0, filepath.c_str(), -1, nullptr, 0);
    if (wlen > 0) {
        std::wstring wpath(static_cast<size_t>(wlen), L'\0');
        MultiByteToWideChar(CP_UTF8, 0, filepath.c_str(), -1, &wpath[0], wlen);
        fin = _wfopen(wpath.c_str(), L"rb");
    }
#else
    fin = fopen(filepath.c_str(), "rb");
#endif
    if (fin == nullptr) {
        throw NoSuchGribFileException(filepath);
    }
}

GribReader::GribReader(const unsigned char* data, size_t size) : filepath("<memory>") {
    if (size == 0) {
        throw GribException("Unable to read grib messages from memory: the buffer is empty");
    }
#if defined(_WIN32)
    // No fmemopen on Windows: spool the bytes to an anonymous temporary file (removed when closed).
    fin = tmpfile();
    if (fin == nullptr || fwrite(data, 1, size, fin) != size || fflush(fin) != 0) {
        if (fin != nullptr) {
            fclose(fin);
            fin = nullptr;
        }
        throw GribException("Unable to spool the in memory buffer to a temporary file");
    }
    rewind(fin);
#else
    memory.assign(data, data + size);
    fin = fmemopen(memory.data(), memory.size(), "rb");
    if (fin == nullptr) {
        throw GribException("Unable to open the in memory buffer with fmemopen");
    }
#endif
}

GribReader::~GribReader() {
    // Delete any message we read ahead before closing the file
    pendingMessage.reset();
    if (fin != nullptr) {
        fclose(fin);
        fin = nullptr;
    }
}

void GribReader::setLocations(std::vector<double> lats, std::vector<double> lons) {
    locationLats = std::move(lats);
    locationLons = std::move(lons);
    locationsSet = true;
    shapeSelection.reset();
    clearCache();
}

void GribReader::setShapes(std::shared_ptr<const shapeselect::ShapeOptions> options) {
    shapeSelection = std::move(options);
    locationLats.clear();
    locationLons.clear();
    locationsSet = false;
    clearCache();
}

bool GribReader::hasShapes() const {
    return shapeSelection != nullptr;
}

const shapeselect::ShapeOptions& GribReader::shapeOptions() const {
    return *shapeSelection;
}

void GribReader::setLocationOptions(const LocationOptions& options) {
    locOptions = options;
    clearCache();
}

const GribReader::LocationOptions& GribReader::locationOptions() const {
    return locOptions;
}

void GribReader::withEnabledStationFiltering(bool enableFiltering) {
    if (filteringEnabled != enableFiltering) {
        clearCache();
    }
    this->filteringEnabled = enableFiltering;
}

void GribReader::withRepeatableIterator(bool repeatable) {
    this->isRepeatable = repeatable;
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

std::unique_ptr<GribMessage> GribReader::messageAt(long offset, long messageId) {
    std::lock_guard<std::mutex> lock(iterationMutex);
    long position = ftell(fin);
    if (offset < 0 || fseek(fin, offset, SEEK_SET) != 0) {
        std::ostringstream oss;
        oss << "Unable to seek to offset " << offset << " in " << filepath;
        throw GribException(oss.str());
    }
    int err = 0;
    codes_handle* h = codes_handle_new_from_file(0, fin, PRODUCT_GRIB, &err);
    fseek(fin, position, SEEK_SET);
    if (h == nullptr && err == 0) {
        return nullptr; // no message from there to the end of the file
    }
    if (h == nullptr) {
        std::ostringstream oss;
        oss << "No grib message at offset " << offset << " in " << filepath << " (error code " << err << ")";
        throw GribException(oss.str());
    }
    return std::make_unique<GribMessage>(this, h, messageId);
}

void GribReader::startIteration() {
    std::lock_guard<std::mutex> lock(iterationMutex);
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
    std::lock_guard<std::mutex> lock(iterationMutex);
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

void GribReader::clearCache() {
    std::lock_guard<std::mutex> lock(cacheMutex);
    location_cache.clear();
}

std::shared_ptr<GridGeometry> GribReader::getOrBuildGeometry(
        const GridArea& area, const std::function<std::unique_ptr<GridGeometry>()>& build) {
    std::shared_ptr<GeometrySlot> slot;
    {
        std::lock_guard<std::mutex> lock(geometryMutex);
        for (auto& entry : geometries) {
            if (entry.first == area) {
                slot = entry.second;
                break;
            }
        }
        if (!slot) {
            slot = std::make_shared<GeometrySlot>();
            if (geometries.size() >= maxGeometries) {
                geometries.pop_front();
            }
            geometries.emplace_back(area, slot);
        }
    }
    std::lock_guard<std::mutex> slotLock(slot->mutex);
    if (!slot->data) {
        slot->data = build();
    }
    return slot->data;
}

size_t GribReader::locationCacheSize() const {
    std::lock_guard<std::mutex> lock(cacheMutex);
    size_t n = 0;
    for (const auto& entry : location_cache) {
        std::lock_guard<std::mutex> slotLock(entry.second->mutex);
        if (entry.second->data) {
            ++n;
        }
    }
    return n;
}

std::shared_ptr<GribLocationData> GribReader::getOrBuildLocationData(
        const GridArea& area, const std::function<std::unique_ptr<GribLocationData>()>& build) {
    std::shared_ptr<CacheSlot> slot;
    {
        std::lock_guard<std::mutex> lock(cacheMutex);
        auto& entry = location_cache[area];
        if (!entry) {
            entry = std::make_shared<CacheSlot>();
        }
        slot = entry;
    }
    // The slot mutex is held during the build: threads needing the same grid wait, the others carry on.
    std::lock_guard<std::mutex> slotLock(slot->mutex);
    if (!slot->data) {
        std::unique_ptr<GribLocationData> built = build();
        built->id = nextCacheId++;
        slot->data = std::move(built);
    }
    return slot->data;
}

std::vector<int64_t> GribReader::getLocationsInArea(const GridArea& ga) const {
    return getLocationsInArea(ga, locationLats, locationLons, filteringEnabled);
}

std::vector<int64_t> GribReader::getLocationsInArea(const GridArea& ga, const std::vector<double>& locationLats,
                                                    const std::vector<double>& locationLons, bool filteringEnabled) {

    const int64_t n = static_cast<int64_t>(locationLats.size());
    std::vector<int64_t> rows;

    if (!filteringEnabled) {
        rows.resize(n);
        std::iota(rows.begin(), rows.end(), int64_t{0});
        return rows;
    }

    const bool latPositive = ga.m_jScansPositively;
    const double latFirst = ga.m_latitudeOfFirstPoint;
    const double latLast = ga.m_latitudeOfLastPoint;
    // Longitudes are standardised to -180..180 here
    const double lonLow = ga.m_iScansNegatively ? ga.m_longitudeOfLastPoint : ga.m_longitudeOfFirstPoint;
    const double lonHigh = ga.m_iScansNegatively ? ga.m_longitudeOfFirstPoint : ga.m_longitudeOfLastPoint;
    // The area crosses the antimeridian (e.g. 170E to 170W) if low > high
    const bool wraps = lonLow > lonHigh;

    for (int64_t i = 0; i < n; ++i) {
        const double lat = locationLats[i];
        // 260 and -100 are the same place: compare in -180..180 like the grid's (standardised) longitudes
        double lon = locationLons[i];
        if (std::isfinite(lon) && (lon > 180.0 || lon < -180.0)) {
            lon = std::fmod(lon, 360.0);
            if (lon > 180.0) {
                lon -= 360.0;
            } else if (lon < -180.0) {
                lon += 360.0;
            }
        }

        // NaN (null) coordinates fail every comparison so are never in the area
        const bool latOk = latPositive ? (lat >= latFirst && lat <= latLast)
                                       : (lat <= latFirst && lat >= latLast);
        if (!latOk) {
            continue;
        }
        if (!ga.m_globalLongitude) {
            const auto inRange = [&](double x) {
                return wraps ? (x >= lonLow || x <= lonHigh) : (x >= lonLow && x <= lonHigh);
            };
            // 180 and -180 are the same meridian: a grid edge may be written either way (GRIB1 allows -180, a
            // normalised 0..360 location gives 180), so a location on the antimeridian is tested as both
            const bool lonOk = inRange(lon) || (std::fabs(lon) == 180.0 && inRange(-lon));
            if (!lonOk) {
                continue;
            }
        }
        rows.push_back(i);
    }
    return rows;
}

bool GribReader::hasLocations() const {
    return locationsSet;
}

bool GribReader::isFilteringEnabled() const {
    return filteringEnabled;
}

const std::vector<double>& GribReader::locationLatitudes() const {
    return locationLats;
}

const std::vector<double>& GribReader::locationLongitudes() const {
    return locationLons;
}

std::string GribReader::getFilePath() {
    return filepath;
}
