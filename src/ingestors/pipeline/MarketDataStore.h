#pragma once

#include <string>
#include <vector>
#include <unordered_map>
#include <mutex>
#include "../../common/Candle.h"

namespace orchestrator::ingestor::pipeline {

/**
 * Thread-safe in-memory storage for market data.
 * Manages candles for different timeframes (1min, 1hour, 1day).
 */
class MarketDataStore {
public:
    /**
     * Store candles for a symbol and timeframe.
     * Replaces existing candles for that symbol/timeframe.
     */
    void storeCandles(const std::string& symbol, 
                     const std::string& timeframe,
                     const std::vector<orchestrator::common::Candle>& candles);

    /**
     * Get candles for a symbol and timeframe.
     * Returns empty vector if not found.
     */
    std::vector<orchestrator::common::Candle> getCandles(
        const std::string& symbol,
        const std::string& timeframe
    ) const;

    /**
     * Update or add a single candle (for live updates).
     * If candle with same timestamp exists, it's updated; otherwise added.
     */
    void updateCandle(const std::string& symbol,
                     const std::string& timeframe,
                     const orchestrator::common::Candle& candle);

    /**
     * Get all symbols for a timeframe.
     */
    std::vector<std::string> getSymbols(const std::string& timeframe) const;

private:
    mutable std::mutex mutex_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_1min_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_1hour_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_1day_;
};

} // namespace orchestrator::ingestor::pipeline

