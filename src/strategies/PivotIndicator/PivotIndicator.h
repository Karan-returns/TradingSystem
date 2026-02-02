#pragma once

#include <vector>
#include "../../common/Candle.h"

namespace orchestrator::strategies {

struct PivotLevels {
    double pivot;
    double r1;  // Resistance 1
    double s1;  // Support 1
    double r2;  // Resistance 2
    double s2;  // Support 2
    double r3;  // Resistance 3
    double s3;  // Support 3
};

PivotLevels pivot_points(const std::vector<orchestrator::common::Candle>& candles);

} // namespace orchestrator::strategies

