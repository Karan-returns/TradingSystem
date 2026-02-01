#pragma once

#include <string>
#include <vector>
#include <utility>

namespace orchestrator::common {

/**
 * Parses CSV file and returns vector of (exchange|tokenId, ticker) pairs.
 * Filters rows where isinNumber is not empty AND exchange is "NSE" or "BSE".
 * 
 * @param filename Path to the CSV file to parse
 * @return Vector of pairs where first is "exchange|tokenId" and second is "ticker"
 */
std::vector<std::pair<std::string, std::string>> parseMarketWatchCSV(const std::string& filename);

} // namespace orchestrator::common

