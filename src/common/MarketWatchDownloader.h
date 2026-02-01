#pragma once

#include <string>

namespace orchestrator::common {

/**
 * Downloads market watch CSV file from the API.
 * 
 * @param filename Output filename (default: "market_watch.csv")
 * @return true on success, false on failure
 */
bool downloadMarketWatchCSV(const std::string& filename = "market_watch.csv");

} // namespace orchestrator::common

