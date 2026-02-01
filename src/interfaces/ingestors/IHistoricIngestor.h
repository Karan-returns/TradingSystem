#pragma once

#include <string>
#include <vector>
#include "../../common/Candle.h"

namespace orchestrator::interfaces::ingestor {

/**
 * Interface for historic data ingestor implementations.
 * Provides a common contract for all historic data fetcher classes.
 */
class IHistoricIngestor {
public:
    virtual ~IHistoricIngestor() = default;
    
    /**
     * Fetch historical candlestick data for a given symbol.
     * 
     * @param symbol Stock symbol/identifier
     * @param interval Time interval (e.g., "1min", "5min", "1day", "minute")
     * @param start Start date (format expected by API)
     * @param end End date (format expected by API)
     * @param exch Exchange identifier (e.g., "NSE", "BSE")
     * @param period Period identifier (e.g., "5" for 5-minute candles)
     * @return Vector of Candle structures (empty on failure)
     */
    virtual std::vector<orchestrator::common::Candle> fetch(
        const std::string& symbol,
        const std::string& interval,
        const std::string& start,
        const std::string& end,
        const std::string& exch,
        const std::string& period) = 0;
};

} // namespace orchestrator::interfaces::ingestor

