#include "HistoricDataManager.h"
#include <algorithm>
#include <iomanip>
#include <sstream>
#include <ctime>
#include <chrono>

namespace orchestrator::ingestor::pipeline {

HistoricDataManager::HistoricDataManager(
    std::shared_ptr<orchestrator::interfaces::ingestor::IHistoricIngestor> historicIngestor,
    std::shared_ptr<orchestrator::interfaces::storage::ICandleStorage> candleStorage
) : historicIngestor_(std::move(historicIngestor)),
    candleStorage_(std::move(candleStorage)),
    logger_(orchestrator::common::Logger::get("HistoricDataManager")) {
}

std::vector<orchestrator::common::Candle> HistoricDataManager::processStock(const StockSymbol& stock) {
    logger_->info("Processing historic data for {} ({}, tokenId: {})", 
                 stock.ticker, stock.exchange, stock.tokenId);

    // Import existing 1-minute candles from storage
    std::vector<orchestrator::common::Candle> existingCandles = 
        candleStorage_->import(stock.ticker);
    
    logger_->info("Existing candles: {}", existingCandles.size());
    
    int64_t lastAvailableDate = getLastAvailableDate(existingCandles);
    int64_t timeNow = getCurrentTime();

    

    logger_->info("Last available date for {}: {} (current: {})", 
                 stock.ticker, lastAvailableDate, timeNow);

    // Fetch missing historic data if needed
    if (lastAvailableDate < timeNow) {
        // If no previous data, fetch last 7 days
        int64_t startTimestamp = lastAvailableDate;
        if (startTimestamp == 0) {
            startTimestamp = timeNow - (7 * 24 * 60 * 60); // 7 days ago
        }
        
        std::string startDate = formatTimestamp(startTimestamp);
        std::string endDate = formatTimestamp(timeNow);

        logger_->info("Fetching historic 1min data from {} to {}", startDate, endDate);
        
        // Use "minute" interval with period "1" for 1-minute candles
        std::vector<orchestrator::common::Candle> historicCandles = 
            historicIngestor_->fetch(stock.ticker, "minute", startDate, endDate, stock.exchange, "1");

        if (!historicCandles.empty()) {
            // Store new candles
            bool success = candleStorage_->mongopush(stock.ticker, historicCandles);
            if (success) {
                logger_->info("Stored {} new 1min candles for {}", 
                             historicCandles.size(), stock.ticker);
                // Merge with existing candles
                existingCandles.insert(existingCandles.end(), 
                                      historicCandles.begin(), 
                                      historicCandles.end());
            } else {
                logger_->error("Failed to store candles for {}", stock.ticker);
            }
        }
    }

    // Sort candles by timestamp
    std::sort(existingCandles.begin(), existingCandles.end(),
             [](const orchestrator::common::Candle& a, 
                const orchestrator::common::Candle& b) {
                 return a.DT < b.DT;
             });

    logger_->info("Processed {} total candles for {}", existingCandles.size(), stock.ticker);
    return existingCandles;
}

int64_t HistoricDataManager::getLastAvailableDate(const std::vector<orchestrator::common::Candle>& candles) const {
    if (candles.empty()) {
        return 0;
    }

    // Get current time for validation
    int64_t currentTime = getCurrentTime();
    // Minimum valid timestamp: Jan 1, 2020 (1577836800 seconds)
    // Maximum valid timestamp: current time + 1 day buffer
    int64_t minValidTimestamp = 1577836800; // Jan 1, 2020
    int64_t maxValidTimestamp = currentTime + (24 * 60 * 60); // 1 day in future

    // Find maximum valid timestamp
    int64_t maxTimestamp = 0;
    int64_t minFoundTimestamp = std::numeric_limits<int64_t>::max();
    int64_t maxFoundTimestamp = 0;
    int validCount = 0;
    int invalidCount = 0;
    
    for (const auto& candle : candles) {
        // Track min/max found timestamps for debugging
        if (candle.DT > 0) {
            if (candle.DT < minFoundTimestamp) {
                minFoundTimestamp = candle.DT;
            }
            if (candle.DT > maxFoundTimestamp) {
                maxFoundTimestamp = candle.DT;
            }
        }
        
        // Only consider valid timestamps (reasonable date range)
        if (candle.DT >= minValidTimestamp && candle.DT <= maxValidTimestamp) {
            if (candle.DT > maxTimestamp) {
                maxTimestamp = candle.DT;
            }
            validCount++;
        } else if (candle.DT > 0) {
            invalidCount++;
        }
    }

    // If no valid timestamps found, return 0
    if (maxTimestamp == 0) {
        logger_->warn("No valid timestamps found in {} candles, returning 0", candles.size());
        if (candles.size() > 0) {
            logger_->warn("Timestamp range found: min={}, max={} (valid range: {} to {})", 
                         minFoundTimestamp, maxFoundTimestamp, minValidTimestamp, maxValidTimestamp);
            logger_->warn("Valid timestamps: {}, Invalid (but > 0): {}, Zero timestamps: {}", 
                         validCount, invalidCount, candles.size() - validCount - invalidCount);
        }
        return 0;
    }

    return maxTimestamp;
}

int64_t HistoricDataManager::getCurrentTime() const {
    return std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

std::string HistoricDataManager::formatTimestamp(int64_t timestamp) const {
    if (timestamp <= 0) {
        timestamp = getCurrentTime();
    }

    // Convert UTC timestamp (seconds since epoch) to IST (UTC + 5:30)
    constexpr int64_t IST_OFFSET_SECONDS = (5 * 60 * 60) + (30 * 60);
    std::time_t time = static_cast<std::time_t>(timestamp + IST_OFFSET_SECONDS);
    std::tm* tm = std::gmtime(&time);
    
    // Use ISO 8601-like format: YYYY-MM-DDTHH:MM:SS.000Z
    // Note: Time component is in IST (UTC+5:30) even though we keep the "Z" suffix for compatibility
    std::ostringstream oss;
    oss << std::put_time(tm, "%Y-%m-%dT%H:%M:%S.000Z");
    return oss.str();
}

} // namespace orchestrator::ingestor::pipeline

