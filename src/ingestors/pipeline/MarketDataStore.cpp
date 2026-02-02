#include "MarketDataStore.h"
#include <algorithm>

namespace orchestrator::ingestor::pipeline {

void MarketDataStore::storeCandles(const std::string& symbol, 
                                   const std::string& timeframe,
                                   const std::vector<orchestrator::common::Candle>& candles) {
    std::lock_guard<std::mutex> lock(mutex_);
    
    if (timeframe == "1min") {
        data_1min_[symbol] = candles;
    } else if (timeframe == "1hour") {
        data_1hour_[symbol] = candles;
    } else if (timeframe == "1day") {
        data_1day_[symbol] = candles;
    }
}

std::vector<orchestrator::common::Candle> MarketDataStore::getCandles(
    const std::string& symbol,
    const std::string& timeframe
) const {
    std::lock_guard<std::mutex> lock(mutex_);
    
    if (timeframe == "1min") {
        auto it = data_1min_.find(symbol);
        return (it != data_1min_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
    } else if (timeframe == "1hour") {
        auto it = data_1hour_.find(symbol);
        return (it != data_1hour_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
    } else if (timeframe == "1day") {
        auto it = data_1day_.find(symbol);
        return (it != data_1day_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
    }
    
    return {};
}

void MarketDataStore::updateCandle(const std::string& symbol,
                                   const std::string& timeframe,
                                   const orchestrator::common::Candle& candle) {
    std::lock_guard<std::mutex> lock(mutex_);
    
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>* targetMap = nullptr;
    
    if (timeframe == "1min") {
        targetMap = &data_1min_;
    } else if (timeframe == "1hour") {
        targetMap = &data_1hour_;
    } else if (timeframe == "1day") {
        targetMap = &data_1day_;
    } else {
        return; // Unknown timeframe
    }
    
    auto& candles = (*targetMap)[symbol];
    
    // Find existing candle with same timestamp
    auto it = std::find_if(candles.begin(), candles.end(),
        [&candle](const orchestrator::common::Candle& c) {
            return c.DT == candle.DT;
        });
    
    if (it != candles.end()) {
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

std::vector<std::string> MarketDataStore::getSymbols(const std::string& timeframe) const {
    std::lock_guard<std::mutex> lock(mutex_);
    
    std::vector<std::string> symbols;
    
    if (timeframe == "1min") {
        for (const auto& [symbol, _] : data_1min_) {
            symbols.push_back(symbol);
        }
    } else if (timeframe == "1hour") {
        for (const auto& [symbol, _] : data_1hour_) {
            symbols.push_back(symbol);
        }
    } else if (timeframe == "1day") {
        for (const auto& [symbol, _] : data_1day_) {
            symbols.push_back(symbol);
        }
    }
    
    return symbols;
}

} // namespace orchestrator::ingestor::pipeline

