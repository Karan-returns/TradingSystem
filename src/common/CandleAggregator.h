#pragma once

#include <string>
#include <vector>
#include <unordered_map>
#include <mutex>
#include <optional>
#include <chrono>
#include <functional>
#include "Candle.h"
#include "Logger.h"

namespace orchestrator::common {

/**
 * Handles aggregation of 1-minute candles into higher timeframes.
 * Manages live candles for computed timeframes (5min, 15min, 30min, 4hour).
 * Uses callbacks to read from and write to Pipeline's storage.
 */
class CandleAggregator {
public:
    // Callback types for reading/writing candles
    using GetCandlesCallback = std::function<std::vector<Candle>(const std::string&, const std::string&)>;
    using StoreCandleCallback = std::function<void(const std::string&, const std::string&, const Candle&)>;

    /**
     * Constructor with callbacks for reading/writing candles.
     * @param getCandlesCallback Callback to get candles from storage
     * @param storeCandleCallback Callback to store aggregated candle to storage
     */
    CandleAggregator(
        GetCandlesCallback getCandlesCallback,
        StoreCandleCallback storeCandleCallback
    );

    /**
     * Update 1-minute candle and trigger aggregation for all timeframes.
     * This is called when a new live update arrives.
     */
    void updateMinuteCandle(const std::string& symbol, 
                           const Candle& candle);

    /**
     * Get aggregated live candle for a timeframe.
     * @param symbol Stock symbol
     * @param timeframe Timeframe string ("5min", "15min", "30min", "4hour")
     * @return Optional live candle (nullopt if not found)
     */
    std::optional<Candle> getLiveCandle(
        const std::string& symbol,
        const std::string& timeframe
    ) const;

    /**
     * Aggregate timeframes from existing 1-minute candles.
     * Called during initialization to compute initial aggregated candles.
     */
    void aggregateFromMinuteCandles(
        const std::string& symbol,
        const std::vector<Candle>& minuteCandles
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
     * Get reference to 1-minute candles for a symbol from Pipeline storage.
     */
    std::vector<Candle> getMinuteCandles(const std::string& symbol) const;

    // Callbacks for reading/writing candles
    GetCandlesCallback getCandlesCallback_;
    StoreCandleCallback storeCandleCallback_;

    mutable std::mutex liveCandleMutex_;
    std::unordered_map<std::string, Candle> liveCandle_5min_;
    std::unordered_map<std::string, Candle> liveCandle_15min_;
    std::unordered_map<std::string, Candle> liveCandle_30min_;
    std::unordered_map<std::string, Candle> liveCandle_4hour_;

    std::shared_ptr<spdlog::logger> logger_;
};

} // namespace orchestrator::common

