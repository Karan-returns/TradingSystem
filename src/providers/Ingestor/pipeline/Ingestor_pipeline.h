#pragma once

#include "../../../interfaces/ILiveData.h"
#include "../../../interfaces/IHistoricData.h"
#include "../storage/storage_ingestor.h"
#include "../../../common/MongoDBTimeSeries.h"
#include "../../../common/Cron.h"
#include <memory>
#include <string>
#include <vector>
#include <unordered_map>
#include <mutex>
#include <shared_mutex>
#include <atomic>
#include <thread>
#include <chrono>
#include <nlohmann/json.hpp>
#include <functional>
#include <sstream>
#include <iomanip>
#include <algorithm>

namespace orchestrator::ingestor::pipeline {

/**
 * Timeframe enum for different candle intervals
 */
enum class Timeframe {
    M1 = 1,    // 1 minute
    M3 = 3,    // 3 minutes
    M5 = 5,    // 5 minutes
    M15 = 15,  // 15 minutes
    M30 = 30,  // 30 minutes
    H1 = 60,   // 1 hour
    H4 = 240,  // 4 hours
    D1 = 1440  // 1 day
};

/**
 * OHLCV structure for candle data
 */
struct OHLCV {
    double open = 0.0;
    double high = 0.0;
    double low = 0.0;
    double close = 0.0;
    int64_t firstVol = 0;      // Volume at start of candle
    int64_t lastVol = 0;       // Cumulative volume at end of candle
    int64_t minute_ts = 0;     // Timestamp in milliseconds (bucket start time)
    
    OHLCV() = default;
    
    OHLCV(double o, double h, double l, double c, int64_t fv, int64_t lv, int64_t ts)
        : open(o), high(h), low(l), close(c), firstVol(fv), lastVol(lv), minute_ts(ts) {}
    
    nlohmann::json toJson() const;
    
    void fromJson(const nlohmann::json& json);
    
    // Merge with another candle (for same timestamp)
    void merge(const OHLCV& other) {
        if (open == 0.0) open = other.open;
        high = std::max(high, other.high);
        low = (low == 0.0) ? other.low : std::min(low, other.low);
        close = other.close;
        lastVol = std::max(lastVol, other.lastVol);  // Use max cumulative volume
    }
    
private:
    static std::string unixMsToISO(int64_t unixMs);
    static int64_t isoToUnixMs(const std::string& iso);
};

/**
 * Token data structure containing live and historical candles
 */
struct TokenData {
    std::string token;           // Token ID from websocket (e.g., "2885")
    std::string symbol;          // Symbol name (if mapped, otherwise same as token)
    std::string exchange;        // Exchange code (e.g., "nse")
    
    // Live candles: timeframe -> current incomplete candle
    std::unordered_map<Timeframe, OHLCV> liveCandles;
    
    // Historical candles: timeframe -> vector of completed candles
    std::unordered_map<Timeframe, std::vector<OHLCV>> history;
    
    // Last bucket timestamp for each timeframe (to detect new candle period)
    std::unordered_map<Timeframe, int64_t> lastBuckets;
    
    // Last cumulative volume seen (for incremental volume calculation)
    int64_t lastCumVol = 0;
    
    mutable std::mutex mutex;    // Per-token mutex for fine-grained locking
    
    // Get historical candles for a timeframe (thread-safe)
    std::vector<OHLCV> getHistory(Timeframe tf) const {
        std::lock_guard<std::mutex> lock(mutex);
        auto it = history.find(tf);
        if (it != history.end()) {
            return it->second;
        }
        return {};
    }
    
    // Get live candle for a timeframe (thread-safe)
    OHLCV getLiveCandle(Timeframe tf) const {
        std::lock_guard<std::mutex> lock(mutex);
        auto it = liveCandles.find(tf);
        if (it != liveCandles.end()) {
            return it->second;
        }
        return OHLCV{};
    }
};

/**
 * Production-ready Stock Market Ingestor Pipeline
 * 
 * Features:
 * - Aggregates LTPs (lp field) from websocket into candles (OHLC) during market hours (9:15 IST - 3:50 IST)
 * - Maintains live candles and history in unordered_map structure
 * - Supports multiple timeframes (M1, M3, M5, M15, M30, H1, H4, D1)
 * - Merges new candles with existing candles from database
 * - Cron job to fetch historic data after 3:50 IST daily
 * - Thread-safe operations with per-token locking
 * - Automatic persistence to MongoDB
 * 
 * Websocket Data Format:
 * {
 *   "t": "tk",           // tick type
 *   "e": "nse",          // exchange
 *   "ft": "1769098427",  // Unix timestamp (seconds)
 *   "tk": "2885",        // token ID
 *   "lp": "1402.50",     // last price (LTP) - this is aggregated into candles
 *   "v": "15721693",     // cumulative volume
 *   ...
 * }
 */
class IngestorPipeline {
public:
    /**
     * Constructor
     * @param liveIngestor Live data provider (e.g., EnrichMoneyIngestor)
     * @param historicProvider Historic data provider (e.g., EnrichMoneyHistoric)
     * @param mongoStorage MongoDB TimeSeries storage instance
     * @param collectionName MongoDB collection name for candles
     * @param tokenToSymbolMap Optional map from token ID to symbol name
     * @param exchange Exchange code (e.g., "NSE", "BSE")
     */
    IngestorPipeline(
        std::shared_ptr<orchestrator::interfaces::ILiveData> liveIngestor,
        std::shared_ptr<orchestrator::interfaces::IHistoricData> historicProvider,
        std::shared_ptr<common::MongoDBTimeSeries> mongoStorage,
        const std::string& collectionName,
        const std::unordered_map<std::string, std::string>& tokenToSymbolMap = {},
        const std::string& exchange = "NSE"
    );

    ~IngestorPipeline();

    /**
     * Start the pipeline
     * @param authToken Authentication token for live data
     * @param userId User ID for live data
     * @return true if started successfully
     */
    bool start(const std::string& authToken = "", const std::string& userId = "");

    /**
     * Stop the pipeline
     */
    void stop();

    /**
     * Check if pipeline is healthy
     */
    bool isHealthy() const;

    /**
     * Update candle with a new tick (main entry point for live data)
     * @param token Token ID
     * @param ltp Last traded price
     * @param cumVol Cumulative volume
     * @param ts Unix timestamp in seconds (or milliseconds, auto-detected)
     */
    void updateTick(const std::string& token, double ltp, int64_t cumVol, int64_t ts);

    /**
     * Get live candle for a token and timeframe (thread-safe)
     * @param token Token ID
     * @param tf Timeframe
     * @return Live candle or empty candle if not found
     */
    OHLCV getLiveCandle(const std::string& token, Timeframe tf) const;

    /**
     * Get historical candles for a token and timeframe (thread-safe)
     * @param token Token ID
     * @param tf Timeframe
     * @return Vector of historical candles
     */
    std::vector<OHLCV> getHistory(const std::string& token, Timeframe tf) const;

    /**
     * Get complete data for a token (thread-safe)
     * @param token Token ID
     * @return JSON object with all candles for the token, or empty JSON if not found
     */
    nlohmann::json getTokenData(const std::string& token) const;

    /**
     * Merge historical candles from database/external source
     * @param token Token ID
     * @param tf Timeframe
     * @param candles Vector of candles to merge
     */
    void mergeHistory(const std::string& token, Timeframe tf, const std::vector<OHLCV>& candles);

    /**
     * Build higher timeframes from M1 candles (e.g., M5 from M1, H1 from M1)
     */
    void buildHigherTimeframes(const std::string& token);

    /**
     * Trim history to keep only last N candles
     * @param token Token ID
     * @param tf Timeframe
     * @param maxCandles Maximum number of candles to keep
     */
    void trimHistory(const std::string& token, Timeframe tf, size_t maxCandles);

    /**
     * Get statistics about the pipeline
     */
    nlohmann::json getStatistics() const;

    /**
     * Manually trigger historic data fetch
     * @param tokens List of token IDs to fetch (empty = fetch all tracked tokens)
     * @param daysBack Number of days to fetch back
     */
    nlohmann::json fetchHistoricData(const std::vector<std::string>& tokens = {}, int daysBack = 1);

    /**
     * Load existing candles from MongoDB into memory
     * @param tokens Token IDs to load (empty = load all)
     * @param daysBack Number of days to load back
     */
    void loadCandlesFromDB(const std::vector<std::string>& tokens = {}, int daysBack = 30);

    /**
     * Add or update token-to-symbol mapping
     */
    void setTokenSymbolMapping(const std::string& token, const std::string& symbol);

private:
    // Components
    std::shared_ptr<orchestrator::interfaces::ILiveData> liveIngestor_;
    std::shared_ptr<orchestrator::interfaces::IHistoricData> historicProvider_;
    std::shared_ptr<orchestrator::ingestor::storage::StorageIngestor> storageIngestor_;
    std::shared_ptr<common::MongoDBTimeSeries> mongoStorage_;
    
    // Configuration
    std::string collectionName_;
    std::string exchange_;
    std::unordered_map<std::string, std::string> tokenToSymbolMap_;  // token -> symbol name
    mutable std::shared_mutex tokenMapMutex_;  // For token mapping access
    
    // In-memory data storage: token -> TokenData
    mutable std::shared_mutex dataMutex_;  // For token map access
    std::unordered_map<std::string, std::shared_ptr<TokenData>> tokenDataMap_;
    
    // Live data processing
    std::atomic<bool> isRunning_{false};
    std::atomic<size_t> totalTicksReceived_{0};
    std::atomic<size_t> totalCandlesCreated_{0};
    std::atomic<size_t> totalCandlesClosed_{0};
    
    // Persistence
    static constexpr size_t PERSIST_BATCH_SIZE = 100;  // Persist every N candles
    static constexpr size_t PERSIST_INTERVAL_SECONDS = 60;  // Or every N seconds
    std::atomic<size_t> candlesPendingPersistence_{0};
    std::thread persistThread_;
    std::atomic<bool> shouldPersist_{true};
    
    // Cron scheduling for historic data (3:50 IST daily)
    common::Cron::TaskId cronTaskId_{0};
    static constexpr int CRON_HOUR_IST = 15;   // 3:50 PM IST
    static constexpr int CRON_MINUTE_IST = 50;
    
    // Market hours (IST)
    static constexpr int MARKET_OPEN_HOUR = 9;
    static constexpr int MARKET_OPEN_MINUTE = 15;
    static constexpr int MARKET_CLOSE_HOUR = 15;
    static constexpr int MARKET_CLOSE_MINUTE = 50;
    
    // Supported timeframes
    static const std::vector<Timeframe> SUPPORTED_TIMEFRAMES;
    
    /**
     * Helper: Convert timeframe to seconds
     */
    static int timeframeToSeconds(Timeframe tf);
    
    /**
     * Helper: Get bucket timestamp for a given timestamp and interval
     */
    static int64_t getBucket(int64_t tsSeconds, int intervalSec);
    
    /**
     * Callback for live market data - processes websocket ticks
     */
    void onLiveMarketData(const nlohmann::json& liveData);
    
    /**
     * Parse websocket tick data and extract relevant fields
     */
    bool parseWebsocketTick(
        const nlohmann::json& liveData,
        std::string& token,
        double& ltp,
        int64_t& cumVol,
        int64_t& timestamp,
        std::string& exchange
    ) const;
    
    /**
     * Get or create TokenData for a token (thread-safe)
     */
    std::shared_ptr<TokenData> getOrCreateTokenData(
        const std::string& token,
        const std::string& exchange
    );
    
    /**
     * Get symbol name for a token (uses mapping if available)
     */
    std::string getSymbolName(const std::string& token) const;
    
    /**
     * Update candle for a specific timeframe (internal method)
     */
    void updateCandle(
        const std::string& token,
        double ltp,
        int64_t cumVol,
        int64_t ts,
        int intervalSec,
        Timeframe tf
    );
    
    /**
     * Check if current time is within market hours (IST)
     */
    bool isMarketHours() const;
    
    /**
     * Get current IST time as Unix timestamp (seconds)
     */
    int64_t getCurrentISTTimestamp() const;
    
    /**
     * Convert Unix timestamp (seconds) to ISO 8601 string
     */
    static std::string unixTimestampToISO(int64_t unixSeconds);
    
    /**
     * Convert ISO 8601 timestamp to Unix timestamp (seconds)
     */
    static int64_t isoToUnixTimestamp(const std::string& isoTimestamp);
    
    /**
     * Persist candles to MongoDB (runs in background thread)
     */
    void persistCandlesToDB();
    
    /**
     * Persist candles for a single token and timeframe
     */
    void persistTokenCandles(const std::string& token, Timeframe tf, const std::vector<OHLCV>& candles);
    
    /**
     * Cron job function - fetches historic data after market close
     */
    void cronJobFetchHistoric();
    
    /**
     * Schedule the daily cron job for historic data fetch
     */
    void scheduleHistoricDataCron();
    
    /**
     * Transform historic data to OHLCV candles format
     */
    std::vector<OHLCV> transformHistoricToCandles(
        const nlohmann::json& historicData,
        const std::string& token,
        const std::string& symbol,
        Timeframe tf
    );
};

} // namespace orchestrator::ingestor::pipeline

