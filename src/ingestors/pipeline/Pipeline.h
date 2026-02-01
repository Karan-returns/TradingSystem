#pragma once

#include <string>
#include <vector>
#include <unordered_map>
#include <memory>
#include <thread>
#include <atomic>
#include <mutex>
#include <chrono>
#include <functional>
#include <optional>
#include <nlohmann/json.hpp>
#include "../../common/Candle.h"
#include "../../common/Logger.h"
#include "../../common/QueueManager.h"
#include "../../common/MarketWatchParser.h"
#include "../../interfaces/ingestors/IHistoricIngestor.h"
#include "../../interfaces/ingestors/ILiveIngestor.h"
#include "../../interfaces/ingestors/IAuthenticator.h"
#include "../../interfaces/storage/ICandleStorage.h"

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
     */
    struct StockSymbol {
        std::string exchange;  // Exchange name (e.g., "NSE", "BSE")
        std::string tokenId;   // Token ID from the exchange
        std::string ticker;    // Stock ticker/symbol (preserved exactly as from CSV, e.g., "RELIANCE", "RELIANCE.NSE", "TCS")
        
        StockSymbol() = default;
        StockSymbol(const std::string& exch, const std::string& token, const std::string& tick)
            : exchange(exch), tokenId(token), ticker(tick) {}
    };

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
     * Get the last available timestamp from a vector of candles.
     * 
     * @param candles Vector of candles (assumed sorted by timestamp)
     * @return Last timestamp in seconds, or 0 if empty
     */
    int64_t getLastAvailableDate(const std::vector<orchestrator::common::Candle>& candles) const;

    /**
     * Get current timestamp in seconds since epoch.
     * 
     * @return Current timestamp
     */
    int64_t getCurrentTime() const;

    /**
     * Format timestamp as string for API calls.
     * 
     * @param timestamp Timestamp in seconds
     * @return Formatted date string
     */
    std::string formatTimestamp(int64_t timestamp) const;

    /**
     * Generate stock hash for subscription.
     * Creates a JSON string with stock symbols for live data subscription.
     * 
     * @return JSON string for subscription
     */
    json generateStockHash() const;

    /**
     * Process live market data update.
     * Updates live candles and triggers timeframe aggregation.
     * 
     * @param marketData JSON containing live market data (LTP, volume, etc.)
     */
    void updateLiveCandle(const json& marketData);

    /**
     * Aggregate 1-minute candles into higher timeframes.
     * Computes OHLCV for aggregated candles.
     * 
     * @param symbol Stock symbol
     * @param timeframe Target timeframe in minutes (5, 15, 30, 240)
     */
    void aggregateTimeframe(const std::string& symbol, int timeframe);

    /**
     * Background thread function for periodic updates.
     * Periodically finalizes and stores completed candles.
     */
    void timeUpdateThread();

    /**
     * Process queued live data updates.
     * Consumes from the queue and updates candles.
     */
    void processLiveDataQueue();

    // Dependencies
    std::shared_ptr<orchestrator::interfaces::ingestor::IHistoricIngestor> historicIngestor_;
    std::shared_ptr<orchestrator::interfaces::ingestor::ILiveIngestor> liveIngestor_;
    std::shared_ptr<::interfaces::ingestor::IAuthenticator> authenticator_;
    std::shared_ptr<orchestrator::interfaces::storage::ICandleStorage> candleStorage_;

    // Stock symbols to process
    std::vector<StockSymbol> stocks_;

    // Market data storage - directly fetched from API
    // Key: stock symbol, Value: vector of candles
    mutable std::mutex marketDataMutex_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> marketData_1min_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> marketData_1hour_;
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>> marketData_1day_;

    // Live candles for computed timeframes
    // Key: stock symbol, Value: current live candle
    mutable std::mutex liveCandleMutex_;
    std::unordered_map<std::string, orchestrator::common::Candle> liveCandle_5min_;
    std::unordered_map<std::string, orchestrator::common::Candle> liveCandle_15min_;
    std::unordered_map<std::string, orchestrator::common::Candle> liveCandle_30min_;
    std::unordered_map<std::string, orchestrator::common::Candle> liveCandle_4hour_;

    // Live data queue
    orchestrator::common::QueueManager<json> liveDataQueue_;

    // Thread management
    std::atomic<bool> running_;
    std::thread timeUpdateThread_;
    std::thread liveDataProcessorThread_;

    // Logger
    std::shared_ptr<spdlog::logger> logger_;
};

} // namespace orchestrator::ingestor::pipeline

