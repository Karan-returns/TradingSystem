#pragma once

#include <string>
#include <vector>
#include "../../common/Candle.h"

namespace orchestrator::interfaces::storage {

/**
 * Interface for candle storage implementations.
 * Provides a common contract for all candle storage classes.
 */
class ICandleStorage {
public:
    virtual ~ICandleStorage() = default;
    
    /**
     * Push candles to storage for a specific stock.
     * Uses bulk insert for performance.
     * 
     * @param stock Stock symbol
     * @param candles Vector of candles to insert
     * @return true if insertion was successful
     */
    virtual bool mongopush(const std::string& stock, 
                           const std::vector<orchestrator::common::Candle>& candles) = 0;
    
    /**
     * Import candles from storage for a specific stock.
     * Optionally filter by time range.
     * 
     * @param stock Stock symbol
     * @param startTime Optional start timestamp in seconds (0 = no limit)
     * @param endTime Optional end timestamp in seconds (0 = no limit)
     * @return Vector of candles sorted by timestamp
     */
    virtual std::vector<orchestrator::common::Candle> import(const std::string& stock,
                                                             int64_t startTime = 0,
                                                             int64_t endTime = 0) = 0;
};

} // namespace orchestrator::interfaces::storage

