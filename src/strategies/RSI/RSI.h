#pragma once

#include <vector>
#include <string>
#include "../../common/Candle.h"

namespace orchestrator::strategies {

double rsi(const std::vector<orchestrator::common::Candle>& candles, int period, const std::string& priceField = "close");

} // namespace orchestrator::strategies

