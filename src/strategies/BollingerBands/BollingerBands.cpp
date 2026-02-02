#include "BollingerBands.h"
#include <limits>
#include <cmath>

namespace orchestrator::strategies {

BollingerBands bollinger_bands(const std::vector<orchestrator::common::Candle>& candles, int period, double numStdDev)
{
    BollingerBands bb{};

    if (period <= 0 || candles.size() < static_cast<size_t>(period))
        return {std::numeric_limits<double>::quiet_NaN(),
                std::numeric_limits<double>::quiet_NaN(),
                std::numeric_limits<double>::quiet_NaN()};

    // SMA
    double sum = 0.0;
    size_t start = candles.size() - period;
    for (size_t i = start; i < candles.size(); ++i)
        sum += static_cast<double>(candles[i].Close);
    double sma = sum / period;

    // Standard deviation
    double sqSum = 0.0;
    for (size_t i = start; i < candles.size(); ++i)
        sqSum += std::pow(static_cast<double>(candles[i].Close) - sma, 2);
    double stdev = std::sqrt(sqSum / period);

    bb.middle = sma;
    bb.upper = sma + numStdDev * stdev;
    bb.lower = sma - numStdDev * stdev;

    return bb;
}

} // namespace orchestrator::strategies
