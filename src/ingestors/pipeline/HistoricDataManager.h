#pragma once

#include <string>
#include <vector>
#include <memory>
#include "../../interfaces/ingestors/IHistoricIngestor.h"
#include "../../interfaces/storage/ICandleStorage.h"
#include "../../common/Candle.h"
#include "../../common/Logger.h"

namespace orchestrator::ingestor::pipeline {

struct StockSymbol {
    std::string exchange;  // Exchange name (e.g., "NSE", "BSE")
    std::string tokenId;   // Token ID from the exchange
    std::string ticker;    // Stock ticker/symbol
    
    StockSymbol() = default;
    StockSymbol(const std::string& exch, const std::string& token, const std::string& tick)
        : exchange(exch), tokenId(token), ticker(tick) {}
};

/**
 * Manages historic data fetching, storage, and retrieval.
 * Handles importing existing data, fetching missing data, and storing new candles.
 */
class HistoricDataManager {
public:
    HistoricDataManager(
        std::shared_ptr<orchestrator::interfaces::ingestor::IHistoricIngestor> historicIngestor,
        std::shared_ptr<orchestrator::interfaces::storage::ICandleStorage> candleStorage
    );

    /**
     * Process historic data for a stock - imports existing, fetches missing, stores new
     * @param stock Stock symbol information
     * @return Vector of 1-minute candles (sorted by timestamp)
     */
    std::vector<orchestrator::common::Candle> processStock(const StockSymbol& stock);

private:
    /**
     * Get the last available timestamp from a vector of candles.
     */
    int64_t getLastAvailableDate(const std::vector<orchestrator::common::Candle>& candles) const;

    /**
     * Get current timestamp in seconds since epoch.
     */
    int64_t getCurrentTime() const;

    /**
     * Format timestamp as string for API calls (ISO 8601 format).
     */
    std::string formatTimestamp(int64_t timestamp) const;

    std::shared_ptr<orchestrator::interfaces::ingestor::IHistoricIngestor> historicIngestor_;
    std::shared_ptr<orchestrator::interfaces::storage::ICandleStorage> candleStorage_;
    std::shared_ptr<spdlog::logger> logger_;
};

} // namespace orchestrator::ingestor::pipeline

