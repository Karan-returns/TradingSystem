#include "MarketOrchestrator.h"
#include <algorithm>

namespace orchestrator {

MarketOrchestrator& MarketOrchestrator::getInstance() {
    static MarketOrchestrator instance;
    return instance;
}

void MarketOrchestrator::storeCandles(const std::string& symbol, 
                                     const std::string& timeframe,
                                     const std::vector<orchestrator::common::Candle>& candles) {
    std::lock_guard<std::mutex> lock(dataMutex_);
    
    if (timeframe == "1min") {
        data_1min_[symbol] = candles;
    } else if (timeframe == "1hour") {
        data_1hour_[symbol] = candles;
    } else if (timeframe == "1day") {
        data_1day_[symbol] = candles;
    } else if (timeframe == "5min") {
        data_5min_[symbol] = candles;
    } else if (timeframe == "15min") {
        data_15min_[symbol] = candles;
    } else if (timeframe == "30min") {
        data_30min_[symbol] = candles;
    } else if (timeframe == "4hour") {
        data_4hour_[symbol] = candles;
    }
}

std::vector<orchestrator::common::Candle> MarketOrchestrator::getCandles(
    const std::string& symbol,
    const std::string& timeframe
) const {
    std::lock_guard<std::mutex> lock(dataMutex_);
    
    if (timeframe == "1min") {
        auto it = data_1min_.find(symbol);
        return (it != data_1min_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
    } else if (timeframe == "1hour") {
        auto it = data_1hour_.find(symbol);
        return (it != data_1hour_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
    } else if (timeframe == "1day") {
        auto it = data_1day_.find(symbol);
        return (it != data_1day_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
    } else if (timeframe == "5min") {
        auto it = data_5min_.find(symbol);
        return (it != data_5min_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
    } else if (timeframe == "15min") {
        auto it = data_15min_.find(symbol);
        return (it != data_15min_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
    } else if (timeframe == "30min") {
        auto it = data_30min_.find(symbol);
        return (it != data_30min_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
    } else if (timeframe == "4hour") {
        auto it = data_4hour_.find(symbol);
        return (it != data_4hour_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
    }
    
    return {};
}

void MarketOrchestrator::updateCandle(const std::string& symbol,
                                     const std::string& timeframe,
                                     const orchestrator::common::Candle& candle) {
    std::lock_guard<std::mutex> lock(dataMutex_);
    
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>* targetMap = nullptr;
    
    if (timeframe == "1min") {
        targetMap = &data_1min_;
    } else if (timeframe == "1hour") {
        targetMap = &data_1hour_;
    } else if (timeframe == "1day") {
        targetMap = &data_1day_;
    } else if (timeframe == "5min") {
        targetMap = &data_5min_;
    } else if (timeframe == "15min") {
        targetMap = &data_15min_;
    } else if (timeframe == "30min") {
        targetMap = &data_30min_;
    } else if (timeframe == "4hour") {
        targetMap = &data_4hour_;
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

} // namespace orchestrator
