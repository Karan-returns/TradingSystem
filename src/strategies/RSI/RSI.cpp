#include "RSI.h"
#include <limits>

namespace orchestrator::strategies {

double rsi(const std::vector<orchestrator::common::Candle>& candles, int period, const std::string& priceField)
{
    if (period <= 0)
        return std::numeric_limits<double>::quiet_NaN();
    if (candles.size() < static_cast<size_t>(period + 1))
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

    double gainSum = 0.0, lossSum = 0.0;
    size_t start = candles.size() - static_cast<size_t>(period) - 1;

    for (size_t i = start; i < candles.size() - 1; ++i)
    {
        double diff = getPrice(candles[i + 1]) - getPrice(candles[i]);
        if (diff > 0)
            gainSum += diff;
        else
            lossSum += -diff;
    }

    double avgGain = gainSum / period;
    double avgLoss = lossSum / period;

    if (avgGain == 0.0 && avgLoss == 0.0)
        return 50.0;
    if (avgLoss == 0.0)
        return 100.0;

    double rs = avgGain / avgLoss;
    return 100.0 - (100.0 / (1.0 + rs));
}

} // namespace orchestrator::strategies
