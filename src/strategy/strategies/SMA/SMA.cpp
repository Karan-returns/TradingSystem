#include "SMA.h"
#include <limits>

namespace orchestrator::strategies {

double sma(const std::vector<orchestrator::common::Candle>& candles, int period, const std::string& priceField)
{
    if (period <= 0)
        return std::numeric_limits<double>::quiet_NaN();
    if (candles.size() < static_cast<size_t>(period))
        return std::numeric_limits<double>::quiet_NaN();

    auto getPrice = [&](const orchestrator::common::Candle& c)
    {
        if (priceField == "open")
            return static_cast<double>(c.Open);
        if (priceField == "high")
            return static_cast<double>(c.High);
        if (priceField == "low")
            return static_cast<double>(c.Low);
        return static_cast<double>(c.Close); // default
    };

    double sum = 0.0;
    size_t start = candles.size() - static_cast<size_t>(period);

    for (size_t i = start; i < candles.size(); ++i)
    {
        sum += getPrice(candles[i]);
    }
    return sum / period;
}

} // namespace orchestrator::strategies
