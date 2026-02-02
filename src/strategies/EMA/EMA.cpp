#include "EMA.h"
#include <limits>

namespace orchestrator::strategies {

double ema(const std::vector<orchestrator::common::Candle>& candles, int period, const std::string& priceField)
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

    double multiplier = 2.0 / (period + 1.0);

    // Start with SMA of the first `period` candles
    double sma = 0.0;
    for (size_t i = candles.size() - period; i < candles.size(); ++i)
    {
        sma += getPrice(candles[i]);
    }
    sma /= period;

    double ema_val = sma;

    // Apply EMA recursively forward (if more candles exist beyond `period`)
    for (size_t i = candles.size() - period + 1; i < candles.size(); ++i)
    {
        double price = getPrice(candles[i]);
        ema_val = (price - ema_val) * multiplier + ema_val;
    }

    return ema_val;
}

} // namespace orchestrator::strategies
