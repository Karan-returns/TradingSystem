#include "Pipeline.h"
#include <spdlog/spdlog.h>
#include <algorithm>
#include <sstream>
#include <iomanip>

namespace orchestrator::ingestor::pipeline {

using json = nlohmann::json;

//=============================================================================
// Pipeline class implementation
//=============================================================================

Pipeline::Pipeline(
    std::shared_ptr<orchestrator::interfaces::IHistoricData> historic,
    std::shared_ptr<orchestrator::interfaces::ILiveData> live,
    std::shared_ptr<common::MongoDBTimeSeries> mongo,
    std::shared_ptr<orchestrator::interfaces::IAuthenticator> authenticator,
    const std::vector<std::pair<std::string, std::string>>& stocks,
    const std::string& collectionName,
    const std::string& exchange)
    : historic_(historic),
      live_(live),
      mongo_(mongo),
      authenticator_(authenticator),
      stocks_(stocks),
      collectionName_(collectionName),
      exchange_(exchange) {
    
    spdlog::info("[Pipeline] Initialized with {} stocks", stocks_.size());
}

Pipeline::~Pipeline() {
    stop();
}

void Pipeline::run() {
    if (running_.exchange(true)) {
        spdlog::warn("[Pipeline] Already running");
        return;
    }

    spdlog::info("[Pipeline] Starting pipeline...");

    // Step 1: Authenticate
    json auth = authenticator_->authenticate();
    if (auth.empty()) {
        spdlog::error("[Pipeline] Authentication failed");
        running_ = false;
        return;
    }
    spdlog::info("[Pipeline] Authentication successful");

    // Step 2: For each stock, fetch historic data and update MongoDB
    for (const auto& stockPair : stocks_) {
        const std::string& symbol = stockPair.first;
        const std::string& token = stockPair.second;

        spdlog::info("[Pipeline] Processing stock: {} (token: {})", symbol, token);

        // Import existing data from MongoDB
        std::vector<Candle> candles_stock = mongoImport(symbol);
        
        // Get last available date
        long long last_aval_date_ts = last_aval_date(candles_stock);
        
        // Get current time
        auto now = std::chrono::system_clock::now();
        auto time_now = std::chrono::duration_cast<std::chrono::milliseconds>(
            now.time_since_epoch()).count();
        
        // Fetch historic data for 1min, 1hour, 1day
        std::vector<std::string> intervals = {"1min", "1hour", "1day"};
        std::vector<std::string> periods = {"1", "1", "1"};
        
        for (size_t i = 0; i < intervals.size(); i++) {
            const std::string& interval = intervals[i];
            const std::string& period = periods[i];
            
            // Convert timestamps to date strings (format: YYYY-MM-DD)
            std::string startDate, endDate;
            if (last_aval_date_ts > 0) {
                // Start from last available date + 1 day
                auto lastDate = std::chrono::milliseconds(last_aval_date_ts);
                auto lastTimePoint = std::chrono::system_clock::time_point(lastDate);
                auto lastTimeT = std::chrono::system_clock::to_time_t(lastTimePoint);
                std::tm* lastTm = std::gmtime(&lastTimeT);
                lastTm->tm_mday += 1;  // Add 1 day
                std::mktime(lastTm);
                
                std::ostringstream startStream;
                startStream << std::put_time(lastTm, "%Y-%m-%d");
                startDate = startStream.str();
            } else {
                // Start from 30 days ago if no data exists
                auto thirtyDaysAgo = now - std::chrono::hours(24 * 30);
                auto timeT = std::chrono::system_clock::to_time_t(thirtyDaysAgo);
                std::tm* tm = std::gmtime(&timeT);
                std::ostringstream startStream;
                startStream << std::put_time(tm, "%Y-%m-%d");
                startDate = startStream.str();
            }
            
            // End date is today
            auto timeT = std::chrono::system_clock::to_time_t(now);
            std::tm* tm = std::gmtime(&timeT);
            std::ostringstream endStream;
            endStream << std::put_time(tm, "%Y-%m-%d");
            endDate = endStream.str();

            spdlog::info("[Pipeline] Fetching {} data for {} from {} to {}", 
                        interval, symbol, startDate, endDate);

            // Fetch historic data
            json historicResponse = historic_->getHistoricData(
                symbol, interval, startDate, endDate, exchange_, period
            );

            if (!historicResponse.empty()) {
                std::vector<Candle> historic_candles = parseHistoricData(historicResponse, symbol);
                
                if (!historic_candles.empty()) {
                    // Push to MongoDB
                    bool pushSuccess = mongopush(symbol, historic_candles);
                    
                    if (pushSuccess) {
                        // Combine with existing candles
                        std::vector<Candle> complete_candles = candles_stock;
                        complete_candles.insert(complete_candles.end(), 
                                               historic_candles.begin(), 
                                               historic_candles.end());
                        
                        // Sort by timestamp
                        std::sort(complete_candles.begin(), complete_candles.end(),
                                [](const Candle& a, const Candle& b) {
                                    return a.timestamp < b.timestamp;
                                });
                        
                        // Store in appropriate map
                        std::lock_guard<std::mutex> lock(dataMutex_);
                        if (interval == "1min") {
                            market_data_1min[symbol] = complete_candles;
                        } else if (interval == "1hour") {
                            market_data_1hour[symbol] = complete_candles;
                        } else if (interval == "1day") {
                            market_data_1day[symbol] = complete_candles;
                        }
                        
                        spdlog::info("[Pipeline] Stored {} {} candles for {}", 
                                    complete_candles.size(), interval, symbol);
                    }
                }
            }
        }
    }

        // Step 3: Start live data feed
    if (live_) {
        // Set callback for live market data
        live_->setLiveMarketDataCallback([this](const json& liveMarketData) {
            this->onLiveMarketData(liveMarketData);
        });

        // Connect and authenticate live feed
        // Extract auth token and user_id from auth JSON
        std::string authToken = "";
        std::string userId = "";
        if (auth.contains("data") && auth["data"].is_array() && !auth["data"].empty()) {
            if (auth["data"][0].contains("x_authorization")) {
                authToken = auth["data"][0]["x_authorization"].get<std::string>();
            }
            if (auth["data"][0].contains("user_id")) {
                userId = auth["data"][0]["user_id"].get<std::string>();
            }
        }
        
        if (live_->connect(authToken, userId)) {
            // Authenticate with the auth JSON
            live_->authenticate(auth);
            
            // Subscribe to stocks
            std::string subscribeJson = stockhash();
            json subscribeData = json::parse(subscribeJson);
            live_->subscribe(subscribeData);
            
            // Start the live feed
            live_->start();
            spdlog::info("[Pipeline] Live data feed started");
        } else {
            spdlog::error("[Pipeline] Failed to connect live data feed");
        }
    }

    // Step 4: Start time update thread
    timeUpdateThread_ = std::thread(&Pipeline::timeUpdateThread, this);
    spdlog::info("[Pipeline] Pipeline started successfully");
}

void Pipeline::stop() {
    if (!running_.exchange(false)) {
        return;
    }

    spdlog::info("[Pipeline] Stopping pipeline...");

    // Stop live feed
    if (live_) {
        live_->stop();
    }

    // Stop time update thread
    if (timeUpdateThread_.joinable()) {
        timeUpdateThread_.join();
    }

    spdlog::info("[Pipeline] Pipeline stopped");
}

long long Pipeline::last_aval_date(const std::vector<Candle>& candles) {
    if (candles.empty()) {
        return 0;
    }
    
    // Find maximum timestamp
    long long maxTimestamp = 0;
    for (const auto& candle : candles) {
        if (candle.timestamp > maxTimestamp) {
            maxTimestamp = candle.timestamp;
        }
    }
    
    return maxTimestamp;
}

std::string Pipeline::stockhash() {
    json subscribeData;
    subscribeData["t"] = "c";  // Command type
    subscribeData["k"] = "#";  // Subscribe to all
    
    // Add all tokens
    json tokens = json::array();
    for (const auto& stockPair : stocks_) {
        tokens.push_back(stockPair.second);  // Add token
    }
    subscribeData["tk"] = tokens;
    
    return subscribeData.dump();
}

void Pipeline::updatelive_candle(const json& ltpJson) {
    try {
        // Extract symbol/token from JSON
        std::string symbol;
        if (ltpJson.contains("symbol")) {
            symbol = ltpJson["symbol"].get<std::string>();
        } else if (ltpJson.contains("tk")) {
            // Token might be in tk field, need to map to symbol
            std::string token = ltpJson["tk"].get<std::string>();
            for (const auto& stockPair : stocks_) {
                if (stockPair.second == token) {
                    symbol = stockPair.first;
                    break;
                }
            }
        } else {
            spdlog::warn("[Pipeline] Cannot find symbol/token in LTP JSON");
            return;
        }

        if (symbol.empty()) {
            return;
        }

        // Extract LTP and timestamp
        double ltp = 0.0;
        if (ltpJson.contains("ltp")) {
            ltp = ltpJson["ltp"].get<double>();
        } else if (ltpJson.contains("lp")) {
            ltp = ltpJson["lp"].get<double>();
        }

        long long timestamp = 0;
        if (ltpJson.contains("timestamp")) {
            timestamp = ltpJson["timestamp"].get<long long>();
        } else {
            // Use current time if not provided
            auto now = std::chrono::system_clock::now();
            timestamp = std::chrono::duration_cast<std::chrono::milliseconds>(
                now.time_since_epoch()).count();
        }

        std::lock_guard<std::mutex> lock(dataMutex_);

        // Update 1min live candle
        if (market_data_1min.find(symbol) == market_data_1min.end()) {
            market_data_1min[symbol] = std::vector<Candle>();
        }

        // Get current minute bucket
        long long minuteBucket = (timestamp / 60000) * 60000;  // Round to minute

        // Find or create current minute candle
        auto& candles = market_data_1min[symbol];
        Candle* currentCandle = nullptr;

        if (!candles.empty() && candles.back().timestamp >= minuteBucket && 
            candles.back().timestamp < minuteBucket + 60000) {
            currentCandle = &candles.back();
        } else {
            // Create new candle
            Candle newCandle;
            newCandle.open = ltp;
            newCandle.high = ltp;
            newCandle.low = ltp;
            newCandle.close = ltp;
            newCandle.volume = 0;
            newCandle.timestamp = minuteBucket;
            candles.push_back(newCandle);
            currentCandle = &candles.back();
        }

        // Update candle with new LTP
        if (currentCandle) {
            currentCandle->high = std::max(currentCandle->high, ltp);
            currentCandle->low = std::min(currentCandle->low, ltp);
            currentCandle->close = ltp;
        }

        // Build higher timeframes
        buildHigherTimeframes(symbol);
    } catch (const std::exception& e) {
        spdlog::error("[Pipeline] Error updating live candle: {}", e.what());
    }
}

std::vector<Candle> Pipeline::parseHistoricData(const json& historicJson, const std::string& symbol) {
    std::vector<Candle> candles;
    
    try {
        // Parse the response based on EnrichMoney API format
        // This is a placeholder - actual format depends on API response structure
        if (historicJson.contains("data") && historicJson["data"].is_array()) {
            for (const auto& item : historicJson["data"]) {
                Candle candle;
                
                if (item.contains("o")) candle.open = item["o"].get<double>();
                if (item.contains("h")) candle.high = item["h"].get<double>();
                if (item.contains("l")) candle.low = item["l"].get<double>();
                if (item.contains("c")) candle.close = item["c"].get<double>();
                if (item.contains("v")) candle.volume = item["v"].get<long long>();
                if (item.contains("time") || item.contains("timestamp")) {
                    std::string timeStr = item.contains("time") ? 
                                        item["time"].get<std::string>() : 
                                        item["timestamp"].get<std::string>();
                    // Parse timestamp string to milliseconds
                    // This is a simplified version - adjust based on actual format
                    candle.timestamp = 0;  // TODO: Parse timestamp properly
                }
                
                candles.push_back(candle);
            }
        }
    } catch (const std::exception& e) {
        spdlog::error("[Pipeline] Error parsing historic data: {}", e.what());
    }
    
    return candles;
}

bool Pipeline::mongopush(const std::string& symbol, const std::vector<Candle>& candles) {
    if (!mongo_) {
        spdlog::error("[Pipeline] MongoDB not initialized");
        return false;
    }

    try {
        std::vector<json> documents;
        documents.reserve(candles.size());

        for (const auto& candle : candles) {
            json doc;
            doc["symbol"] = symbol;
            doc["timestamp"] = candle.timestamp;
            doc["open"] = candle.open;
            doc["high"] = candle.high;
            doc["low"] = candle.low;
            doc["close"] = candle.close;
            doc["volume"] = candle.volume;
            documents.push_back(doc);
        }

        size_t inserted = mongo_->insertDocuments(collectionName_, documents);
        spdlog::info("[Pipeline] Inserted {}/{} documents for {} into MongoDB", 
                    inserted, candles.size(), symbol);
        return inserted > 0;
    } catch (const std::exception& e) {
        spdlog::error("[Pipeline] Error pushing to MongoDB: {}", e.what());
        return false;
    }
}

std::vector<Candle> Pipeline::mongoImport(const std::string& symbol) {
    std::vector<Candle> candles;
    
    if (!mongo_) {
        return candles;
    }

    try {
        json filter;
        filter["symbol"] = symbol;
        
        std::vector<json> documents = mongo_->queryDocuments(
            collectionName_, filter, 0, 1  // Sort ascending by timestamp
        );

        for (const auto& doc : documents) {
            Candle candle;
            if (doc.contains("open")) candle.open = doc["open"].get<double>();
            if (doc.contains("high")) candle.high = doc["high"].get<double>();
            if (doc.contains("low")) candle.low = doc["low"].get<double>();
            if (doc.contains("close")) candle.close = doc["close"].get<double>();
            if (doc.contains("volume")) candle.volume = doc["volume"].get<long long>();
            if (doc.contains("timestamp")) {
                if (doc["timestamp"].is_number()) {
                    candle.timestamp = doc["timestamp"].get<long long>();
                } else if (doc["timestamp"].is_string()) {
                    // Parse timestamp string if needed
                    candle.timestamp = 0;  // TODO: Parse properly
                }
            }
            candles.push_back(candle);
        }
        
        spdlog::info("[Pipeline] Imported {} candles from MongoDB for {}", 
                    candles.size(), symbol);
    } catch (const std::exception& e) {
        spdlog::error("[Pipeline] Error importing from MongoDB: {}", e.what());
    }
    
    return candles;
}

void Pipeline::buildHigherTimeframes(const std::string& symbol) {
    std::lock_guard<std::mutex> lock(dataMutex_);
    
    auto it = market_data_1min.find(symbol);
    if (it == market_data_1min.end() || it->second.empty()) {
        return;
    }

    const auto& oneMinCandles = it->second;
    if (oneMinCandles.empty()) {
        return;
    }

    // Helper lambda to aggregate candles for a timeframe
    auto aggregateCandles = [](const std::vector<Candle>& candles, int minutes) -> Candle {
        if (candles.empty()) return Candle();
        
        Candle result;
        result.open = candles.front().open;
        result.close = candles.back().close;
        result.high = candles[0].high;
        result.low = candles[0].low;
        result.volume = 0;
        result.timestamp = (candles.front().timestamp / (minutes * 60000)) * (minutes * 60000);
        
        for (const auto& candle : candles) {
            result.high = std::max(result.high, candle.high);
            result.low = std::min(result.low, candle.low);
            result.volume += candle.volume;
        }
        
        return result;
    };

    // Get current time bucket
    auto now = std::chrono::system_clock::now();
    long long currentTime = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()).count();
    
    // Build 5min candle from last 5 minutes
    long long bucket5min = (currentTime / (5 * 60000)) * (5 * 60000);
    std::vector<Candle> candles5min;
    for (const auto& candle : oneMinCandles) {
        long long candleBucket = (candle.timestamp / (5 * 60000)) * (5 * 60000);
        if (candleBucket == bucket5min) {
            candles5min.push_back(candle);
        }
    }
    if (!candles5min.empty()) {
        live_candle_5min[symbol] = aggregateCandles(candles5min, 5);
    }
    
    // Build 15min candle from last 15 minutes
    long long bucket15min = (currentTime / (15 * 60000)) * (15 * 60000);
    std::vector<Candle> candles15min;
    for (const auto& candle : oneMinCandles) {
        long long candleBucket = (candle.timestamp / (15 * 60000)) * (15 * 60000);
        if (candleBucket == bucket15min) {
            candles15min.push_back(candle);
        }
    }
    if (!candles15min.empty()) {
        live_candle_15min[symbol] = aggregateCandles(candles15min, 15);
    }
    
    // Build 30min candle from last 30 minutes
    long long bucket30min = (currentTime / (30 * 60000)) * (30 * 60000);
    std::vector<Candle> candles30min;
    for (const auto& candle : oneMinCandles) {
        long long candleBucket = (candle.timestamp / (30 * 60000)) * (30 * 60000);
        if (candleBucket == bucket30min) {
            candles30min.push_back(candle);
        }
    }
    if (!candles30min.empty()) {
        live_candle_30min[symbol] = aggregateCandles(candles30min, 30);
    }
    
    // Build 4hour candle from last 4 hours
    long long bucket4hour = (currentTime / (4 * 60 * 60000)) * (4 * 60 * 60000);
    std::vector<Candle> candles4hour;
    for (const auto& candle : oneMinCandles) {
        long long candleBucket = (candle.timestamp / (4 * 60 * 60000)) * (4 * 60 * 60000);
        if (candleBucket == bucket4hour) {
            candles4hour.push_back(candle);
        }
    }
    if (!candles4hour.empty()) {
        live_candle_4hour[symbol] = aggregateCandles(candles4hour, 4 * 60);
    }
}

void Pipeline::timeUpdateThread() {
    spdlog::info("[Pipeline] Time update thread started");
    
    auto lastUpdate = std::chrono::system_clock::now();
    
    while (running_.load()) {
        // Use sleep with periodic checks to allow faster shutdown
        for (int i = 0; i < 10 && running_.load(); ++i) {
            std::this_thread::sleep_for(std::chrono::milliseconds(100));
        }
        
        if (!running_.load()) {
            break;
        }
        
        // Process queue
        processQueue();
        
        // Update candles periodically (e.g., every minute)
        auto now = std::chrono::system_clock::now();
        
        if (std::chrono::duration_cast<std::chrono::seconds>(now - lastUpdate).count() >= 60) {
            std::lock_guard<std::mutex> lock(dataMutex_);
            
            // Update all stocks' candles
            for (const auto& stockPair : stocks_) {
                const std::string& symbol = stockPair.first;
                buildHigherTimeframes(symbol);
            }
            
            lastUpdate = now;
        }
    }
    
    spdlog::info("[Pipeline] Time update thread stopped");
}

void Pipeline::onLiveMarketData(const json& liveMarketData) {
    // Push to queue
    {
        std::lock_guard<std::mutex> lock(dataMutex_);
        queueManager_.push(liveMarketData);
    }
}

void Pipeline::processQueue() {
    std::queue<json> localQueue;
    
    // Move items from main queue to local queue
    {
        std::lock_guard<std::mutex> lock(dataMutex_);
        localQueue.swap(queueManager_);
    }
    
    // Process all items in local queue
    while (!localQueue.empty()) {
        json ltp = localQueue.front();
        localQueue.pop();
        
        updatelive_candle(ltp);
    }
}

} // namespace orchestrator::ingestor::pipeline

