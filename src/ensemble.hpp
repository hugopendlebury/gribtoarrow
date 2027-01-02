#pragma once

#include <algorithm>
#include <cmath>
#include <cstdint>
#include <limits>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "arrowdata.hpp"

// Statistics at each point over the fields (ensemble members) added one at a time. Only percentiles keep the values of
// every member. NaN is a missing value: it is left out of the statistics of its point.
class EnsembleAccumulator {
public:
    EnsembleAccumulator(size_t points, std::vector<double> above, std::vector<double> below, bool keep)
        : count(points, 0), mean(points, 0.0), squares(points, 0.0),
          lowest(points, std::numeric_limits<double>::infinity()),
          highest(points, -std::numeric_limits<double>::infinity()), above(std::move(above)), below(std::move(below)),
          nAbove(this->above.size(), std::vector<uint32_t>(points, 0)),
          nBelow(this->below.size(), std::vector<uint32_t>(points, 0)), keep(keep) {}

    size_t size() const { return count.size(); }

    void add(std::vector<double> values) {
        const size_t n = size();
        if (values.size() != n) {
            throw std::invalid_argument("a field of " + std::to_string(values.size()) + " points was added to one of " +
                                        std::to_string(n));
        }
        for (size_t i = 0; i < n; ++i) {
            const double x = values[i];
            if (std::isnan(x)) {
                continue;
            }
            const double delta = x - mean[i];
            mean[i] += delta / ++count[i];
            squares[i] += delta * (x - mean[i]);  // Welford: no loss for values far from 0 (pressure)
            lowest[i] = std::min(lowest[i], x);
            highest[i] = std::max(highest[i], x);
        }
        for (size_t t = 0; t < above.size(); ++t) {
            for (size_t i = 0; i < n; ++i) nAbove[t][i] += values[i] > above[t];  // false for NaN
        }
        for (size_t t = 0; t < below.size(); ++t) {
            for (size_t i = 0; i < n; ++i) nBelow[t][i] += values[i] < below[t];
        }
        if (keep) {
            members.push_back(std::move(values));
        }
    }

    // Columns count, mean, std, min, max, above0.., below0.., percentile0..; null where no member has a value
    std::shared_ptr<ArrowData> result(const std::vector<double>& percentiles, uint32_t ddof) const {
        const size_t n = size();
        const double none = std::numeric_limits<double>::infinity();  // marks a null
        if (!percentiles.empty() && !keep) {
            throw std::invalid_argument("percentiles need the values to be kept");
        }
        auto data = std::make_shared<ArrowData>(static_cast<int64_t>(n));
        auto column = [&](std::string name, auto value) {
            auto out = std::make_shared<std::vector<double>>(n);
            for (size_t i = 0; i < n; ++i) (*out)[i] = count[i] == 0 ? none : value(i);
            data->addDoublesWithMissing(std::move(name), std::move(out), none);
        };
        data->addInt64s("count", std::make_shared<std::vector<int64_t>>(count.begin(), count.end()));
        column("mean", [&](size_t i) { return mean[i]; });
        column("std", [&](size_t i) { return count[i] <= ddof ? none : std::sqrt(squares[i] / (count[i] - ddof)); });
        column("min", [&](size_t i) { return lowest[i]; });
        column("max", [&](size_t i) { return highest[i]; });
        for (size_t t = 0; t < above.size(); ++t) {
            column("above" + std::to_string(t), [&](size_t i) { return static_cast<double>(nAbove[t][i]) / count[i]; });
        }
        for (size_t t = 0; t < below.size(); ++t) {
            column("below" + std::to_string(t), [&](size_t i) { return static_cast<double>(nBelow[t][i]) / count[i]; });
        }
        if (!percentiles.empty()) {
            std::vector<std::shared_ptr<std::vector<double>>> out;
            for (size_t p = 0; p < percentiles.size(); ++p) out.push_back(std::make_shared<std::vector<double>>(n, none));
            // a block of points at a time, so that each member is read along its values
            constexpr size_t BLOCK = 512;
            std::vector<double> block(BLOCK * members.size());
            std::vector<size_t> filled(BLOCK);
            for (size_t start = 0; start < n; start += BLOCK) {
                const size_t size = std::min(BLOCK, n - start);
                std::fill(filled.begin(), filled.end(), 0);
                for (const auto& member : members) {
                    for (size_t i = 0; i < size; ++i) {
                        const double x = member[start + i];
                        if (!std::isnan(x)) block[i * members.size() + filled[i]++] = x;
                    }
                }
                for (size_t i = 0; i < size; ++i) {
                    if (filled[i] == 0) continue;
                    double* values = block.data() + i * members.size();
                    std::sort(values, values + filled[i]);
                    for (size_t p = 0; p < percentiles.size(); ++p) {
                        // linear interpolation between the closest ranks, the default of numpy
                        const double rank = percentiles[p] / 100.0 * static_cast<double>(filled[i] - 1);
                        const size_t low = static_cast<size_t>(rank);
                        const size_t high = std::min(low + 1, filled[i] - 1);
                        (*out[p])[start + i] = values[low] + (values[high] - values[low]) * (rank - static_cast<double>(low));
                    }
                }
            }
            for (size_t p = 0; p < percentiles.size(); ++p) {
                data->addDoublesWithMissing("percentile" + std::to_string(p), std::move(out[p]), none);
            }
        }
        return data;
    }

private:
    std::vector<uint32_t> count;
    std::vector<double> mean, squares, lowest, highest;
    std::vector<double> above, below;
    std::vector<std::vector<uint32_t>> nAbove, nBelow;
    bool keep;
    std::vector<std::vector<double>> members;
};
