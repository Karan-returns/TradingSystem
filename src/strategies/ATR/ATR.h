#pragma once

#include <vector>
#include "../../common/Candle.h"

namespace orchestrator::strategies {

double atr(const std::vector<orchestrator::common::Candle>& candles, int period);

} // namespace orchestrator::strategies

