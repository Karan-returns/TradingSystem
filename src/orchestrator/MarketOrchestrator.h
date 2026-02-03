#pragma once

#include <string>
#include <vector>
#include <unordered_map>
#include <mutex>
#include <memory>
#include "../common/Candle.h"

namespace orchestrator {

/**
 * Central storage for all market data across all timeframes.
 * Thread-safe in-memory storage for candles.
 * 
 * Manages data for timeframes:
 * - Historic: 1min, 1hour, 1day
 * - Aggregated: 5min, 15min, 30min, 4hour
 */
class MarketOrchestrator {
public:
    /**
     * Get singleton instance of MarketOrchestrator.
     */
    static MarketOrchestrator& getInstance();

    /**
     * Store candles for a symbol and timeframe.
     * Thread-safe.
     */
    void storeCandles(const std::string& symbol, 
                     const std::string& timeframe,
                     const std::vector<orchestrator::common::Candle>& candles);

    /**
     * Get candles for a symbol and timeframe.
     * Thread-safe.
     * Returns empty vector if not found.
     */
    std::vector<orchestrator::common::Candle> getCandles(
        const std::string& symbol,
        const std::string& timeframe
    ) const;

    /**
     * Update or add a single candle (for live updates).
     * Thread-safe.
     * If candle with same timestamp exists, it's updated; otherwise added.
     */
    void updateCandle(const std::string& symbol,
                     const std::string& timeframe,
                     const orchestrator::common::Candle& candle);

    /**
     * Get references to the data maps for Pipeline construction.
     * These references remain valid for the lifetime of MarketOrchestrator.
     */
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData1min() { return data_1min_; }
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData1hour() { return data_1hour_; }
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData1day() { return data_1day_; }
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData5min() { return data_5min_; }
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData15min() { return data_15min_; }
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData30min() { return data_30min_; }
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& getData4hour() { return data_4hour_; }
    std::mutex& getDataMutex() { return dataMutex_; }

    // Delete copy and move constructors (singleton pattern)
    MarketOrchestrator(const MarketOrchestrator&) = delete;
    MarketOrchestrator& operator=(const MarketOrchestrator&) = delete;
    MarketOrchestrator(MarketOrchestrator&&) = delete;
    MarketOrchestrator& operator=(MarketOrchestrator&&) = delete;

private:
    MarketOrchestrator() = default;
    ~MarketOrchestrator() = default;

    // In-memory storage for all timeframes
    // Maps: symbol (exchange|tokenId) -> vector of candles
    mutable std::mutex dataMutex_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_1min_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_1hour_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_1day_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_5min_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_15min_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_30min_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> data_4hour_;
};

} // namespace orchestrator

