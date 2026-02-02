#include "PivotIndicator.h"
#include <limits>

namespace orchestrator::strategies {

PivotLevels pivot_points(const std::vector<orchestrator::common::Candle>& candles)
{
    PivotLevels piv{};

    if (candles.empty())
    {
        piv.pivot = piv.r1 = piv.s1 = piv.r2 = piv.s2 = piv.r3 = piv.s3 = std::numeric_limits<double>::quiet_NaN();
        return piv;
    }

    const orchestrator::common::Candle& c = candles.back(); // use last completed candle

    double high = static_cast<double>(c.High);
    double low = static_cast<double>(c.Low);
    double close = static_cast<double>(c.Close);

    double p = (high + low + close) / 3.0;

    piv.pivot = p;
    piv.r1 = 2 * p - low;
    piv.s1 = 2 * p - high;
    piv.r2 = p + (high - low);
    piv.s2 = p - (high - low);
    piv.r3 = high + 2 * (p - low);
    piv.s3 = low - 2 * (high - p);

    return piv;
}

} // namespace orchestrator::strategies
