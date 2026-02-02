#include "StochasticOscillator.h"
#include <limits>
#include <algorithm>

namespace orchestrator::strategies {

double stochastic(const std::vector<orchestrator::common::Candle>& candles, int period)
{
    if (period <= 0 || candles.size() < static_cast<size_t>(period))
        return std::numeric_limits<double>::quiet_NaN();

    size_t start = candles.size() - period;
    double highestHigh = static_cast<double>(candles[start].High);
    double lowestLow = static_cast<double>(candles[start].Low);

    for (size_t i = start; i < candles.size(); ++i)
    {
        highestHigh = std::max(highestHigh, static_cast<double>(candles[i].High));
        lowestLow = std::min(lowestLow, static_cast<double>(candles[i].Low));
    }

    double currentClose = static_cast<double>(candles.back().Close);
    return 100.0 * (currentClose - lowestLow) / (highestHigh - lowestLow);
}

} // namespace orchestrator::strategies
