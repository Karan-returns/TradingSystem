#pragma once

#include <string>
#include <vector>
#include <unordered_map>
#include <mutex>
#include <optional>
#include <chrono>
#include "../../common/Candle.h"
#include "../../common/Logger.h"

namespace orchestrator::ingestor::pipeline {

/**
 * Handles aggregation of 1-minute candles into higher timeframes.
 * Manages live candles for computed timeframes (5min, 15min, 30min, 4hour).
 */
class CandleAggregator {
public:
    CandleAggregator();

    /**
     * Update 1-minute candle and trigger aggregation for all timeframes.
     * This is called when a new live update arrives.
     */
    void updateMinuteCandle(const std::string& symbol, 
                           const orchestrator::common::Candle& candle);

    /**
     * Get aggregated live candle for a timeframe.
     * @param symbol Stock symbol
     * @param timeframe Timeframe string ("5min", "15min", "30min", "4hour")
     * @return Optional live candle (nullopt if not found)
     */
    std::optional<orchestrator::common::Candle> getLiveCandle(
        const std::string& symbol,
        const std::string& timeframe
    ) const;

    /**
     * Aggregate timeframes from existing 1-minute candles.
     * Called during initialization to compute initial aggregated candles.
     */
    void aggregateFromMinuteCandles(
        const std::string& symbol,
        const std::vector<orchestrator::common::Candle>& minuteCandles
    );

private:
    /**
     * Aggregate 1-minute candles into a specific timeframe.
     * @param symbol Stock symbol
     * @param timeframeMinutes Timeframe in minutes (5, 15, 30, 240)
     */
    void aggregateTimeframe(const std::string& symbol, int timeframeMinutes);

    /**
     * Get current timestamp in seconds.
     */
    int64_t getCurrentTime() const;

    /**
     * Get reference to 1-minute candles for a symbol.
     */
    std::vector<orchestrator::common::Candle> getMinuteCandles(const std::string& symbol) const;

    mutable std::mutex liveCandleMutex_;
    std::unordered_map<std::string, orchestrator::common::Candle> liveCandle_5min_;
    std::unordered_map<std::string, orchestrator::common::Candle> liveCandle_15min_;
    std::unordered_map<std::string, orchestrator::common::Candle> liveCandle_30min_;
    std::unordered_map<std::string, orchestrator::common::Candle> liveCandle_4hour_;
    
    // Store latest 1-minute candles for aggregation
    mutable std::mutex minuteCandlesMutex_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> minuteCandles_;

    std::shared_ptr<spdlog::logger> logger_;
};

} // namespace orchestrator::ingestor::pipeline

