#include "CandleAggregator.h"
#include <algorithm>

namespace orchestrator::ingestor::pipeline {

CandleAggregator::CandleAggregator()
    : logger_(orchestrator::common::Logger::get("CandleAggregator")) {
}

void CandleAggregator::updateMinuteCandle(const std::string& symbol, 
                                         const orchestrator::common::Candle& candle) {
    // Store the minute candle
    {
        std::lock_guard<std::mutex> lock(minuteCandlesMutex_);
        auto& candles = minuteCandles_[symbol];
        
        // Find or create candle for current minute
        auto it = std::find_if(candles.rbegin(), candles.rend(),
            [&candle](const orchestrator::common::Candle& c) {
                return c.DT == candle.DT;
            });

        if (it != candles.rend()) {
            // Update existing candle
            *it = candle;
        } else {
            // Add new candle and keep sorted
            candles.push_back(candle);
            std::sort(candles.begin(), candles.end(),
                [](const orchestrator::common::Candle& a, const orchestrator::common::Candle& b) {
                    return a.DT < b.DT;
                });
        }
    }

    // Trigger aggregation for all timeframes
    aggregateTimeframe(symbol, 5);
    aggregateTimeframe(symbol, 15);
    aggregateTimeframe(symbol, 30);
    aggregateTimeframe(symbol, 240); // 4 hours
}

std::optional<orchestrator::common::Candle> CandleAggregator::getLiveCandle(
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
    const std::vector<orchestrator::common::Candle>& minuteCandles) {
    
    // Store minute candles
    {
        std::lock_guard<std::mutex> lock(minuteCandlesMutex_);
        minuteCandles_[symbol] = minuteCandles;
    }

    // Aggregate all timeframes
    aggregateTimeframe(symbol, 5);
    aggregateTimeframe(symbol, 15);
    aggregateTimeframe(symbol, 30);
    aggregateTimeframe(symbol, 240); // 4 hours
}

void CandleAggregator::aggregateTimeframe(const std::string& symbol, int timeframeMinutes) {
    try {
        std::vector<orchestrator::common::Candle> minCandles = getMinuteCandles(symbol);
        
        if (minCandles.empty()) {
            return;
        }

        // Get the most recent candles for aggregation
        int64_t timeframeSeconds = timeframeMinutes * 60;
        int64_t currentTime = getCurrentTime();
        int64_t windowStart = ((currentTime / timeframeSeconds) * timeframeSeconds);

        // Find candles in the current timeframe window
        std::vector<orchestrator::common::Candle> windowCandles;
        for (const auto& candle : minCandles) {
            if (candle.DT >= windowStart && candle.DT < windowStart + timeframeSeconds) {
                windowCandles.push_back(candle);
            }
        }

        if (windowCandles.empty()) {
            return;
        }

        // Aggregate OHLCV
        orchestrator::common::Candle aggregated{};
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

        // Store in appropriate live candle map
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

    } catch (const std::exception& e) {
        logger_->error("Error aggregating timeframe {} for {}: {}", timeframeMinutes, symbol, e.what());
    }
}

int64_t CandleAggregator::getCurrentTime() const {
    return std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

std::vector<orchestrator::common::Candle> CandleAggregator::getMinuteCandles(const std::string& symbol) const {
    std::lock_guard<std::mutex> lock(minuteCandlesMutex_);
    auto it = minuteCandles_.find(symbol);
    return (it != minuteCandles_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
}

} // namespace orchestrator::ingestor::pipeline

