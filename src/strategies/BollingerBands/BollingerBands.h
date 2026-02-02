#pragma once

#include <vector>
#include "../../common/Candle.h"

namespace orchestrator::strategies {

struct BollingerBands {
    double upper;
    double middle;
    double lower;
};

BollingerBands bollinger_bands(const std::vector<orchestrator::common::Candle>& candles, int period, double numStdDev);

} // namespace orchestrator::strategies

