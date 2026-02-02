#pragma once

#include <string>
#include <vector>
#include <memory>
#include <thread>
#include <atomic>
#include <optional>
#include <nlohmann/json.hpp>
#include "../../common/Candle.h"
#include "../../common/Logger.h"
#include "../../common/MarketWatchParser.h"
#include "../../common/CandleAggregator.h"
#include "../../interfaces/ingestors/IHistoricIngestor.h"
#include "../../interfaces/ingestors/ILiveIngestor.h"
#include "../../interfaces/ingestors/IAuthenticator.h"
#include "../../interfaces/storage/ICandleStorage.h"
#include "HistoricDataManager.h"  // For StockSymbol

// Forward declarations
namespace orchestrator::ingestor::pipeline {
    class LiveDataManager;
    class MarketDataStore;
}

namespace orchestrator::ingestor::pipeline {

using json = nlohmann::json;

/**
 * Pipeline class orchestrates the entire data ingestion workflow.
 * Manages historic data fetching, live data streaming, storage, and timeframe aggregation.
 * 
 * Features:
 * - Fetches historic data for multiple timeframes (1min, 1hour, 1day)
 * - Computes aggregated timeframes (5min, 15min, 30min, 4hour) from 1min candles
 * - Streams live market data and updates candles in real-time
 * - Thread-safe operations with proper synchronization
 * - Queue-based live data processing
 */
class Pipeline {
public:
    /**
     * Stock symbol information structure.
     * Defined in the pipeline namespace (same as HistoricDataManager::StockSymbol).
     */
    using StockSymbol = orchestrator::ingestor::pipeline::StockSymbol;

    /**
     * Constructor with explicit stock list
     * 
     * @param historicIngestor Shared pointer to historic data ingestor
     * @param liveIngestor Shared pointer to live data ingestor
     * @param authenticator Shared pointer to authenticator
     * @param candleStorage Shared pointer to candle storage
     * @param stocks Vector of stock symbols to process
     */
    Pipeline(
        std::shared_ptr<orchestrator::interfaces::ingestor::IHistoricIngestor> historicIngestor,
        std::shared_ptr<orchestrator::interfaces::ingestor::ILiveIngestor> liveIngestor,
        std::shared_ptr<::interfaces::ingestor::IAuthenticator> authenticator,
        std::shared_ptr<orchestrator::interfaces::storage::ICandleStorage> candleStorage,
        const std::vector<StockSymbol>& stocks
    );

    /**
     * Constructor that loads stocks from MarketWatch CSV file
     * 
     * @param historicIngestor Shared pointer to historic data ingestor
     * @param liveIngestor Shared pointer to live data ingestor
     * @param authenticator Shared pointer to authenticator
     * @param candleStorage Shared pointer to candle storage
     * @param csvFilename Path to MarketWatch CSV file to parse
     */
    Pipeline(
        std::shared_ptr<orchestrator::interfaces::ingestor::IHistoricIngestor> historicIngestor,
        std::shared_ptr<orchestrator::interfaces::ingestor::ILiveIngestor> liveIngestor,
        std::shared_ptr<::interfaces::ingestor::IAuthenticator> authenticator,
        std::shared_ptr<orchestrator::interfaces::storage::ICandleStorage> candleStorage,
        const std::string& csvFilename
    );

    /**
     * Destructor - gracefully stops all operations
     */
    ~Pipeline();

    // Delete copy and move constructors
    Pipeline(const Pipeline&) = delete;
    Pipeline& operator=(const Pipeline&) = delete;
    Pipeline(Pipeline&&) = delete;
    Pipeline& operator=(Pipeline&&) = delete;

    /**
     * Run the pipeline - orchestrates the entire workflow.
     * This method:
     * 1. Authenticates with the API
     * 2. For each stock, imports existing data from storage
     * 3. Fetches missing historic data and stores it
     * 4. Starts live data streaming
     * 5. Processes live updates and updates candles
     * 6. Runs background thread for periodic updates
     */
    void run();

    /**
     * Stop the pipeline gracefully.
     * Stops live data streaming, joins threads, and cleans up resources.
     */
    void stop();

    /**
     * Check if the pipeline is currently running.
     * 
     * @return true if pipeline is running
     */
    bool isRunning() const { return running_.load(); }

    /**
     * Get market data for a specific stock and timeframe.
     * Thread-safe access to market data.
     * 
     * @param symbol Stock symbol
     * @param timeframe Timeframe identifier ("1min", "1hour", "1day", "5min", "15min", "30min", "4hour")
     * @return Vector of candles (empty if not found)
     */
    std::vector<orchestrator::common::Candle> getMarketData(
        const std::string& symbol,
        const std::string& timeframe
    ) const;

    /**
     * Get live candle for a specific stock and computed timeframe.
     * Thread-safe access to live candles.
     * 
     * @param symbol Stock symbol
     * @param timeframe Computed timeframe ("5min", "15min", "30min", "4hour")
     * @return Optional live candle (nullptr if not found)
     */
    std::optional<orchestrator::common::Candle> getLiveCandle(
        const std::string& symbol,
        const std::string& timeframe
    ) const;

private:
    /**
     * Background thread function for periodic updates.
     * Processes live data updates and handles periodic tasks.
     */
    void timeUpdateThread();

    /**
     * Process live market data update.
     * Extracts data from JSON and updates candles via aggregator.
     * 
     * @param marketData JSON containing live market data (LTP, volume, etc.)
     */
    void processLiveUpdate(const json& marketData);

    /**
     * Get current timestamp in seconds since epoch.
     */
    int64_t getCurrentTime() const;

    /**
     * Generate storage key from exchange and tokenId.
     * Format: "EXCHANGE|TOKENID" (e.g., "NSE|26000")
     * @param exchange Exchange name (e.g., "nse", "bse")
     * @param tokenId Token ID from the market data
     * @return Storage key in format "EXCHANGE|TOKENID"
     */
    static std::string makeStorageKey(const std::string& exchange, const std::string& tokenId);

    /**
     * Find storage key (exchange|tokenId) from ticker symbol.
     * Used for public API compatibility when ticker is provided.
     * @param ticker Ticker symbol (e.g., "RELIANCE.NSE")
     * @return Storage key in format "EXCHANGE|TOKENID" if found, empty string otherwise
     */
    std::string findStorageKeyFromTicker(const std::string& ticker) const;

    /**
     * Find ticker symbol from tokenId and exchange.
     * @param tokenId Token ID from the market data
     * @param exchange Exchange name (e.g., "nse", "bse")
     * @return Ticker symbol if found, empty string otherwise
     */
    std::string findSymbolFromToken(const std::string& tokenId, const std::string& exchange) const;

    // Components
    std::unique_ptr<HistoricDataManager> historicManager_;
    std::unique_ptr<LiveDataManager> liveManager_;
    std::unique_ptr<orchestrator::common::CandleAggregator> aggregator_;
    std::unique_ptr<MarketDataStore> dataStore_;

    // Dependencies
    std::shared_ptr<::interfaces::ingestor::IAuthenticator> authenticator_;
    std::vector<StockSymbol> stocks_;

    // Thread management
    std::atomic<bool> running_;
    std::thread timeUpdateThread_;

    // Logger
    std::shared_ptr<spdlog::logger> logger_;
};

} // namespace orchestrator::ingestor::pipeline

