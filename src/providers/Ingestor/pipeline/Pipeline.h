#pragma once

#include <string>
#include <vector>
#include <unordered_map>
#include <memory>
#include <thread>
#include <atomic>
#include <mutex>
#include <queue>
#include <chrono>
#include <nlohmann/json.hpp>
#include "../../../interfaces/IHistoricData.h"
#include "../../../interfaces/ILiveData.h"
#include "../../../interfaces/IAuthenticator.h"
#include "../../../common/MongoDBTimeSeries.h"

namespace orchestrator::ingestor::pipeline {

using json = nlohmann::json;

/**
 * OHLCV Candle structure
 */
struct Candle {
    double open = 0.0;
    double high = 0.0;
    double low = 0.0;
    double close = 0.0;
    long long volume = 0;
    long long timestamp = 0;  // Unix timestamp in milliseconds
    
    Candle() = default;
    Candle(double o, double h, double l, double c, long long v, long long ts)
        : open(o), high(h), low(l), close(c), volume(v), timestamp(ts) {}
};

/**
 * Pipeline class for orchestrating historic data fetching, MongoDB storage,
 * and live market data updates with multiple timeframe support.
 */
class Pipeline {
public:
    /**
     * Constructor
     * @param historic Shared pointer to historic data provider
     * @param live Shared pointer to live data provider
     * @param mongo Shared pointer to MongoDB TimeSeries storage
     * @param authenticator Shared pointer to authenticator
     * @param stocks Vector of stock pairs (symbol, token)
     * @param collectionName MongoDB collection name for storing candles
     * @param exchange Exchange code (e.g., "NSE", "BSE")
     */
    Pipeline(
        std::shared_ptr<orchestrator::interfaces::IHistoricData> historic,
        std::shared_ptr<orchestrator::interfaces::ILiveData> live,
        std::shared_ptr<common::MongoDBTimeSeries> mongo,
        std::shared_ptr<orchestrator::interfaces::IAuthenticator> authenticator,
        const std::vector<std::pair<std::string, std::string>>& stocks,
        const std::string& collectionName,
        const std::string& exchange = "NSE"
    );

    /**
     * Destructor
     */
    ~Pipeline();

    /**
     * Run the pipeline: authenticate, fetch historic data, start live feed
     */
    void run();

    /**
     * Stop the pipeline and cleanup resources
     */
    void stop();

private:
    // Component instances
    std::shared_ptr<orchestrator::interfaces::IHistoricData> historic_;
    std::shared_ptr<orchestrator::interfaces::ILiveData> live_;
    std::shared_ptr<common::MongoDBTimeSeries> mongo_;
    std::shared_ptr<orchestrator::interfaces::IAuthenticator> authenticator_;

    // Configuration
    std::vector<std::pair<std::string, std::string>> stocks_;  // (symbol, token) pairs
    std::string collectionName_;
    std::string exchange_;

    // Market data storage - directly fetched from chart API
    std::unordered_map<std::string, std::vector<Candle>> market_data_1min;
    std::unordered_map<std::string, std::vector<Candle>> market_data_1hour;
    std::unordered_map<std::string, std::vector<Candle>> market_data_1day;

    // Computed live candles from 1min data
    std::unordered_map<std::string, Candle> live_candle_5min;
    std::unordered_map<std::string, Candle> live_candle_15min;
    std::unordered_map<std::string, Candle> live_candle_30min;
    std::unordered_map<std::string, Candle> live_candle_4hour;

    // Threading and synchronization
    std::atomic<bool> running_{false};
    std::thread timeUpdateThread_;
    std::mutex dataMutex_;
    std::queue<json> queueManager_;

    // Helper methods
    /**
     * Get the last available date from a vector of candles
     * @param candles Vector of candles
     * @return Last available timestamp in milliseconds, or 0 if empty
     */
    long long last_aval_date(const std::vector<Candle>& candles);

    /**
     * Generate stock hash for subscription
     * @return JSON string for subscription
     */
    std::string stockhash();

    /**
     * Update live candle with new LTP data
     * @param ltpJson JSON containing LTP data (symbol, ltp, timestamp, etc.)
     */
    void updatelive_candle(const json& ltpJson);

    /**
     * Convert historic data JSON to vector of Candles
     * @param historicJson JSON response from historic API
     * @param symbol Stock symbol
     * @return Vector of Candles
     */
    std::vector<Candle> parseHistoricData(const json& historicJson, const std::string& symbol);

    /**
     * Push candles to MongoDB
     * @param symbol Stock symbol
     * @param candles Vector of candles to push
     * @return true if successful
     */
    bool mongopush(const std::string& symbol, const std::vector<Candle>& candles);

    /**
     * Import candles from MongoDB
     * @param symbol Stock symbol
     * @return Vector of candles from MongoDB
     */
    std::vector<Candle> mongoImport(const std::string& symbol);

    /**
     * Build higher timeframes from 1min data
     * @param symbol Stock symbol
     */
    void buildHigherTimeframes(const std::string& symbol);

    /**
     * Time update thread function - periodically updates candles
     */
    void timeUpdateThread();

    /**
     * Live market data callback
     * @param liveMarketData JSON containing live market data
     */
    void onLiveMarketData(const json& liveMarketData);

    /**
     * Process queued data
     */
    void processQueue();
};

} // namespace orchestrator::ingestor::pipeline

