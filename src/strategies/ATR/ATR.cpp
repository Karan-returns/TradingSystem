#include "ATR.h"
#include <limits>
#include <cmath>
#include <algorithm>

namespace orchestrator::strategies {

double atr(const std::vector<orchestrator::common::Candle>& candles, int period)
{
    if (period <= 0)
        return std::numeric_limits<double>::quiet_NaN();
    if (candles.size() < static_cast<size_t>(period + 1))
        return std::numeric_limits<double>::quiet_NaN();

    double tr_sum = 0.0;
    size_t start = candles.size() - static_cast<size_t>(period);

    for (size_t i = start; i < candles.size(); ++i)
    {
        const orchestrator::common::Candle& curr = candles[i];
        const orchestrator::common::Candle& prev = candles[i - 1];

        double high_low = static_cast<double>(curr.High) - static_cast<double>(curr.Low);
        double high_pc = std::fabs(static_cast<double>(curr.High) - static_cast<double>(prev.Close));
        double low_pc = std::fabs(static_cast<double>(curr.Low) - static_cast<double>(prev.Close));

        double tr = std::max({high_low, high_pc, low_pc});
        tr_sum += tr;
    }

    return tr_sum / period;
}

} // namespace orchestrator::strategies
