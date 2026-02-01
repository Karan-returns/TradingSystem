#pragma once

#include <cstdint>

namespace orchestrator::common {

struct Candle {
  int64_t Volume;  // Volume as int64_t (best for long long)
  float Close;     // Closing price
  float Low;       // Low price
  float Open;      // Opening price
  int64_t DT;      // Date-time timestamp as int64_t
  float High;      // High price
};

} // namespace orchestrator::common

