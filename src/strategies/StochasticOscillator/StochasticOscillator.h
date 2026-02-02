#pragma once

#include <vector>
#include "../../common/Candle.h"

namespace orchestrator::strategies {

double stochastic(const std::vector<orchestrator::common::Candle>& candles, int period);

} // namespace orchestrator::strategies

