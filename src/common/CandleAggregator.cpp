#include "CandleAggregator.h"
#include <algorithm>

namespace orchestrator::common {

CandleAggregator::CandleAggregator(
    GetCandlesCallback getCandlesCallback,
    StoreCandleCallback storeCandleCallback)
    : getCandlesCallback_(std::move(getCandlesCallback)),
      storeCandleCallback_(std::move(storeCandleCallback)),
      logger_(Logger::get("CandleAggregator")) {
}

void CandleAggregator::updateMinuteCandle(const std::string& symbol, 
                                         const Candle& candle) {
    // Note: The minute candle is already stored in Pipeline's storage
    // We just need to trigger aggregation for all timeframes
    aggregateTimeframe(symbol, 5);
    aggregateTimeframe(symbol, 15);
    aggregateTimeframe(symbol, 30);
    aggregateTimeframe(symbol, 240); // 4 hours
}

std::optional<Candle> CandleAggregator::getLiveCandle(
    const std::string& symbol,
    const std::string& timeframe
) const {
    std::lock_guard<std::mutex> lock(liveCandleMutex_);

    if (timeframe == "5min") {
        auto it = liveCandle_5min_.find(symbol);
        return (it != liveCandle_5min_.end()) ? std::make_optional(it->second) : std::nullopt;
    } else if (timeframe == "15min") {
        auto it = liveCandle_15min_.find(symbol);
        return (it != liveCandle_15min_.end()) ? std::make_optional(it->second) : std::nullopt;
    } else if (timeframe == "30min") {
        auto it = liveCandle_30min_.find(symbol);
        return (it != liveCandle_30min_.end()) ? std::make_optional(it->second) : std::nullopt;
    } else if (timeframe == "4hour") {
        auto it = liveCandle_4hour_.find(symbol);
        return (it != liveCandle_4hour_.end()) ? std::make_optional(it->second) : std::nullopt;
    }

    return std::nullopt;
}

void CandleAggregator::aggregateFromMinuteCandles(
    const std::string& symbol,
    const std::vector<Candle>& minuteCandles) {
    
    // Note: Minute candles are already stored in Pipeline's storage
    // We just need to aggregate all timeframes
    aggregateTimeframe(symbol, 5);
    aggregateTimeframe(symbol, 15);
    aggregateTimeframe(symbol, 30);
    aggregateTimeframe(symbol, 240); // 4 hours
}

void CandleAggregator::aggregateTimeframe(const std::string& symbol, int timeframeMinutes) {
    try {
        std::vector<Candle> minCandles = getMinuteCandles(symbol);
        
        if (minCandles.empty()) {
            return;
        }

        // Get the most recent candles for aggregation
        int64_t timeframeSeconds = timeframeMinutes * 60;
        int64_t currentTime = getCurrentTime();
        int64_t windowStart = ((currentTime / timeframeSeconds) * timeframeSeconds);

        // Find candles in the current timeframe window
        std::vector<Candle> windowCandles;
        for (const auto& candle : minCandles) {
            if (candle.DT >= windowStart && candle.DT < windowStart + timeframeSeconds) {
                windowCandles.push_back(candle);
            }
        }

        if (windowCandles.empty()) {
            return;
        }

        // Aggregate OHLCV
        Candle aggregated{};
        aggregated.DT = windowStart;
        aggregated.Open = windowCandles.front().Open;
        aggregated.Close = windowCandles.back().Close;
        aggregated.High = windowCandles[0].High;
        aggregated.Low = windowCandles[0].Low;
        aggregated.Volume = windowCandles[0].Volume;

        for (size_t i = 1; i < windowCandles.size(); ++i) {
            aggregated.High = std::max(aggregated.High, windowCandles[i].High);
            aggregated.Low = std::min(aggregated.Low, windowCandles[i].Low);
            aggregated.Volume += windowCandles[i].Volume;
        }

        // Store in appropriate live candle map (for quick access)
        {
            std::lock_guard<std::mutex> liveLock(liveCandleMutex_);
            
            if (timeframeMinutes == 5) {
                liveCandle_5min_[symbol] = aggregated;
            } else if (timeframeMinutes == 15) {
                liveCandle_15min_[symbol] = aggregated;
            } else if (timeframeMinutes == 30) {
                liveCandle_30min_[symbol] = aggregated;
            } else if (timeframeMinutes == 240) {
                liveCandle_4hour_[symbol] = aggregated;
            }
        }

        // Also store in Pipeline's storage via callback
        std::string timeframeStr;
        if (timeframeMinutes == 5) {
            timeframeStr = "5min";
        } else if (timeframeMinutes == 15) {
            timeframeStr = "15min";
        } else if (timeframeMinutes == 30) {
            timeframeStr = "30min";
        } else if (timeframeMinutes == 240) {
            timeframeStr = "4hour";
        }
        
        if (!timeframeStr.empty() && storeCandleCallback_) {
            storeCandleCallback_(symbol, timeframeStr, aggregated);
        }

    } catch (const std::exception& e) {
        logger_->error("Error aggregating timeframe {} for {}: {}", timeframeMinutes, symbol, e.what());
    }
}

int64_t CandleAggregator::getCurrentTime() const {
    return std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

std::vector<Candle> CandleAggregator::getMinuteCandles(const std::string& symbol) const {
    // Get 1min candles from Pipeline's storage via callback
    if (getCandlesCallback_) {
        return getCandlesCallback_(symbol, "1min");
    }
    return {};
}

} // namespace orchestrator::common

