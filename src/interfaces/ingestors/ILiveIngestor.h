#pragma once

#include <nlohmann/json.hpp>
#include <functional>

namespace orchestrator::interfaces {

/**
 * Callback type for live market data updates.
 * Receives JSON data from the live data stream.
 */
using LiveMarketDataCallback = std::function<void(const nlohmann::json&)>;

} // namespace orchestrator::interfaces

