#include "Ingestor_pipeline.h"
#include <spdlog/spdlog.h>
#include <algorithm>
#include <sstream>
#include <iomanip>
#include <ctime>
#include <cmath>

namespace orchestrator::ingestor::pipeline {

// Supported timeframes
const std::vector<Timeframe> IngestorPipeline::SUPPORTED_TIMEFRAMES = {
    Timeframe::M1, Timeframe::M3, Timeframe::M5, Timeframe::M15,
    Timeframe::M30, Timeframe::H1, Timeframe::H4, Timeframe::D1
};

// ==================== OHLCV Helper Methods ====================

nlohmann::json OHLCV::toJson() const {
    return {
        {"open", open},
        {"high", high},
        {"low", low},
        {"close", close},
        {"firstVol", firstVol},
        {"lastVol", lastVol},
        {"minute_ts", minute_ts},
        {"timestamp", unixMsToISO(minute_ts)}
    };
}

void OHLCV::fromJson(const nlohmann::json& json) {
    if (json.contains("open")) open = json["open"].get<double>();
    if (json.contains("high")) high = json["high"].get<double>();
    if (json.contains("low")) low = json["low"].get<double>();
    if (json.contains("close")) close = json["close"].get<double>();
    if (json.contains("firstVol")) firstVol = json["firstVol"].get<int64_t>();
    if (json.contains("lastVol")) lastVol = json["lastVol"].get<int64_t>();
    if (json.contains("minute_ts")) {
        minute_ts = json["minute_ts"].get<int64_t>();
    } else if (json.contains("timestamp")) {
        minute_ts = isoToUnixMs(json["timestamp"].get<std::string>());
    }
}

std::string OHLCV::unixMsToISO(int64_t unixMs) {
    auto timePoint = std::chrono::system_clock::time_point(std::chrono::milliseconds(unixMs));
    auto time_t = std::chrono::system_clock::to_time_t(timePoint);
    auto tm = *std::gmtime(&time_t);
    std::ostringstream oss;
    oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%S");
    int64_t ms = unixMs % 1000;
    oss << "." << std::setfill('0') << std::setw(3) << ms << "Z";
    return oss.str();
}

int64_t OHLCV::isoToUnixMs(const std::string& iso) {
    // Parse ISO 8601 format: "2024-01-15T09:30:00.000Z"
    std::tm tm = {};
    std::istringstream ss(iso);
    ss >> std::get_time(&tm, "%Y-%m-%dT%H:%M:%S");
    if (ss.fail()) {
        return 0;
    }
    auto timePoint = std::chrono::system_clock::from_time_t(std::mktime(&tm));
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(timePoint.time_since_epoch()).count();
    return ms;
}

// ==================== Static Helper Methods ====================

int IngestorPipeline::timeframeToSeconds(Timeframe tf) {
    switch (tf) {
        case Timeframe::M1: return 60;
        case Timeframe::M3: return 180;
        case Timeframe::M5: return 300;
        case Timeframe::M15: return 900;
        case Timeframe::M30: return 1800;
        case Timeframe::H1: return 3600;
        case Timeframe::H4: return 14400;
        case Timeframe::D1: return 86400;
        default: return 60;
    }
}

int64_t IngestorPipeline::getBucket(int64_t tsSeconds, int intervalSec) {
    return (tsSeconds / intervalSec) * intervalSec;
}

std::string IngestorPipeline::unixTimestampToISO(int64_t unixSeconds) {
    auto timePoint = std::chrono::system_clock::time_point(std::chrono::seconds(unixSeconds));
    auto time_t = std::chrono::system_clock::to_time_t(timePoint);
    auto tm = *std::gmtime(&time_t);
    std::ostringstream oss;
    oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%S.000Z");
    return oss.str();
}

int64_t IngestorPipeline::isoToUnixTimestamp(const std::string& isoTimestamp) {
    std::tm tm = {};
    std::istringstream ss(isoTimestamp);
    ss >> std::get_time(&tm, "%Y-%m-%dT%H:%M:%S");
    if (ss.fail()) {
        return 0;
    }
    auto timePoint = std::chrono::system_clock::from_time_t(std::mktime(&tm));
    return std::chrono::duration_cast<std::chrono::seconds>(timePoint.time_since_epoch()).count();
}

// ==================== Constructor & Destructor ====================

IngestorPipeline::IngestorPipeline(
    std::shared_ptr<orchestrator::interfaces::ILiveData> liveIngestor,
    std::shared_ptr<orchestrator::interfaces::IHistoricData> historicProvider,
    std::shared_ptr<common::MongoDBTimeSeries> mongoStorage,
    const std::string& collectionName,
    const std::unordered_map<std::string, std::string>& tokenToSymbolMap,
    const std::string& exchange)
    : liveIngestor_(liveIngestor),
      historicProvider_(historicProvider),
      mongoStorage_(mongoStorage),
      collectionName_(collectionName),
      exchange_(exchange),
      tokenToSymbolMap_(tokenToSymbolMap) {
    
    // Create StorageIngestor for historic data
    if (historicProvider_ && mongoStorage_) {
        storageIngestor_ = std::make_shared<orchestrator::ingestor::storage::StorageIngestor>(
            historicProvider_,
            mongoStorage_,
            collectionName_,
            "minute",
            "1"
        );
    }
    
    spdlog::info("[IngestorPipeline] Initialized with collection: {}", collectionName_);
}

IngestorPipeline::~IngestorPipeline() {
    stop();
}

// ==================== Lifecycle Methods ====================

bool IngestorPipeline::start(const std::string& authToken, const std::string& userId) {
    if (isRunning_.exchange(true)) {
        spdlog::warn("[IngestorPipeline] Already running");
        return true;
    }
    
    if (!liveIngestor_) {
        spdlog::error("[IngestorPipeline] Cannot start: live ingestor not provided");
        isRunning_ = false;
        return false;
    }
    
    // Set callback for live market data
    liveIngestor_->setLiveMarketDataCallback(
        [this](const nlohmann::json& liveData) {
            this->onLiveMarketData(liveData);
        }
    );
    
    // Connect and start live ingestor
    if (!liveIngestor_->connect(authToken, userId)) {
        spdlog::error("[IngestorPipeline] Failed to connect live ingestor");
        isRunning_ = false;
        return false;
    }
    
    liveIngestor_->start();
    
    // Start persistence thread
    shouldPersist_ = true;
    persistThread_ = std::thread(&IngestorPipeline::persistCandlesToDB, this);
    
    // Schedule cron job for historic data fetch
    scheduleHistoricDataCron();
    
    spdlog::info("[IngestorPipeline] Started successfully");
    return true;
}

void IngestorPipeline::stop() {
    if (!isRunning_.exchange(false)) {
        return;
    }
    
    // Stop live ingestor
    if (liveIngestor_) {
        liveIngestor_->stop();
    }
    
    // Stop persistence thread
    shouldPersist_ = false;
    if (persistThread_.joinable()) {
        persistThread_.join();
    }
    
    // Cancel cron job
    if (cronTaskId_ != 0) {
        common::Cron::cancel(cronTaskId_);
        cronTaskId_ = 0;
    }
    
    spdlog::info("[IngestorPipeline] Stopped");
}

bool IngestorPipeline::isHealthy() const {
    return isRunning_.load() && 
           liveIngestor_ && 
           liveIngestor_->isHealthy() &&
           mongoStorage_ && 
           mongoStorage_->isConnected();
}

// ==================== Websocket Data Processing ====================

void IngestorPipeline::onLiveMarketData(const nlohmann::json& liveData) {
    std::string token;
    double ltp = 0.0;
    int64_t cumVol = 0;
    int64_t timestamp = 0;
    std::string exchange;
    
    if (!parseWebsocketTick(liveData, token, ltp, cumVol, timestamp, exchange)) {
        return;
    }
    
    // Only process during market hours
    if (!isMarketHours()) {
        return;
    }
    
    updateTick(token, ltp, cumVol, timestamp);
}

bool IngestorPipeline::parseWebsocketTick(
    const nlohmann::json& liveData,
    std::string& token,
    double& ltp,
    int64_t& cumVol,
    int64_t& timestamp,
    std::string& exchange) const {
    
    try {
        // Extract token
        if (liveData.contains("tk")) {
            token = liveData["tk"].is_string() ? 
                    liveData["tk"].get<std::string>() : 
                    std::to_string(liveData["tk"].get<int64_t>());
        } else {
            return false;
        }
        
        // Extract LTP
        if (liveData.contains("lp")) {
            ltp = liveData["lp"].is_number() ? 
                  liveData["lp"].get<double>() : 
                  std::stod(liveData["lp"].get<std::string>());
        } else {
            return false;
        }
        
        // Extract cumulative volume
        if (liveData.contains("v")) {
            cumVol = liveData["v"].is_number() ? 
                     liveData["v"].get<int64_t>() : 
                     std::stoll(liveData["v"].get<std::string>());
        }
        
        // Extract timestamp (ft field - Unix timestamp in seconds)
        if (liveData.contains("ft")) {
            timestamp = liveData["ft"].is_number() ? 
                        liveData["ft"].get<int64_t>() : 
                        std::stoll(liveData["ft"].get<std::string>());
        } else {
            return false;
        }
        
        // Extract exchange
        if (liveData.contains("e")) {
            exchange = liveData["e"].get<std::string>();
        }
        
        return true;
    } catch (const std::exception& e) {
        spdlog::warn("[IngestorPipeline] Failed to parse websocket tick: {}", e.what());
        return false;
    }
}

// ==================== Candle Update Logic ====================

void IngestorPipeline::updateTick(const std::string& token, double ltp, int64_t cumVol, int64_t ts) {
    totalTicksReceived_++;
    
    // Update candles for all supported timeframes
    for (Timeframe tf : SUPPORTED_TIMEFRAMES) {
        int intervalSec = timeframeToSeconds(tf);
        updateCandle(token, ltp, cumVol, ts, intervalSec, tf);
    }
}

void IngestorPipeline::updateCandle(
    const std::string& token,
    double ltp,
    int64_t cumVol,
    int64_t ts,
    int intervalSec,
    Timeframe tf) {
    
    // Convert milliseconds to seconds if needed
    int64_t tsSeconds = ts;
    if (ts > 10000000000LL) {  // If timestamp is in milliseconds
        tsSeconds = ts / 1000;
    }
    
    int64_t bucket = getBucket(tsSeconds, intervalSec);
    
    // Get or create token data
    auto tokenData = getOrCreateTokenData(token, exchange_);
    std::lock_guard<std::mutex> lock(tokenData->mutex);
    
    // First tick for this timeframe
    if (tokenData->liveCandles.find(tf) == tokenData->liveCandles.end()) {
        OHLCV c{ltp, ltp, ltp, ltp, 0, cumVol, bucket * 1000};
        tokenData->liveCandles[tf] = c;
        tokenData->lastBuckets[tf] = bucket;
        tokenData->lastCumVol = cumVol;
        totalCandlesCreated_++;
        
        spdlog::debug("[IngestorPipeline] New candle started - Token: {}, TF: {}, Bucket: {}, Price: {}",
                     token, static_cast<int>(tf), bucket, ltp);
        return;
    }
    
    OHLCV& c = tokenData->liveCandles[tf];
    int64_t prevBucket = tokenData->lastBuckets[tf];
    
    // New candle period started
    if (bucket != prevBucket) {
        // Finalize previous candle and add to history
        tokenData->history[tf].push_back(c);
        totalCandlesClosed_++;
        candlesPendingPersistence_++;
        
        spdlog::debug("[IngestorPipeline] Candle closed - Token: {}, TF: {}, O:{} H:{} L:{} C:{} Vol:{}",
                     token, static_cast<int>(tf), c.open, c.high, c.low, c.close, c.lastVol);
        
        // Start new candle with incremental volume
        int64_t volumeIncrement = cumVol - tokenData->lastCumVol;
        OHLCV newC{ltp, ltp, ltp, ltp, 0, volumeIncrement, bucket * 1000};
        tokenData->liveCandles[tf] = newC;
        tokenData->lastBuckets[tf] = bucket;
        tokenData->lastCumVol = cumVol;
        totalCandlesCreated_++;
        
        spdlog::debug("[IngestorPipeline] New candle started after close - Token: {}, TF: {}, Bucket: {}, Price: {}",
                     token, static_cast<int>(tf), bucket, ltp);
    } else {
        // Update current candle
        c.high = std::max(c.high, ltp);
        c.low = std::min(c.low, ltp);
        c.close = ltp;
        
        // Update volume incrementally
        int64_t volumeIncrement = cumVol - (tokenData->lastCumVol + c.firstVol);
        c.lastVol += volumeIncrement;
        tokenData->lastCumVol = cumVol;
    }
}

// ==================== Data Access Methods ====================

std::shared_ptr<TokenData> IngestorPipeline::getOrCreateTokenData(
    const std::string& token,
    const std::string& exchange) {
    
    {
        std::shared_lock<std::shared_mutex> lock(dataMutex_);
        auto it = tokenDataMap_.find(token);
        if (it != tokenDataMap_.end()) {
            return it->second;
        }
    }
    
    // Create new token data
    std::unique_lock<std::shared_mutex> lock(dataMutex_);
    // Double-check after acquiring write lock
    auto it = tokenDataMap_.find(token);
    if (it != tokenDataMap_.end()) {
        return it->second;
    }
    
    auto tokenData = std::make_shared<TokenData>();
    tokenData->token = token;
    tokenData->symbol = getSymbolName(token);
    tokenData->exchange = exchange;
    
    tokenDataMap_[token] = tokenData;
    return tokenData;
}

std::string IngestorPipeline::getSymbolName(const std::string& token) const {
    std::shared_lock<std::shared_mutex> lock(tokenMapMutex_);
    auto it = tokenToSymbolMap_.find(token);
    return (it != tokenToSymbolMap_.end()) ? it->second : token;
}

OHLCV IngestorPipeline::getLiveCandle(const std::string& token, Timeframe tf) const {
    std::shared_lock<std::shared_mutex> lock(dataMutex_);
    auto it = tokenDataMap_.find(token);
    if (it != tokenDataMap_.end()) {
        return it->second->getLiveCandle(tf);
    }
    return OHLCV{};
}

std::vector<OHLCV> IngestorPipeline::getHistory(const std::string& token, Timeframe tf) const {
    std::shared_lock<std::shared_mutex> lock(dataMutex_);
    auto it = tokenDataMap_.find(token);
    if (it != tokenDataMap_.end()) {
        return it->second->getHistory(tf);
    }
    return {};
}

nlohmann::json IngestorPipeline::getTokenData(const std::string& token) const {
    std::shared_lock<std::shared_mutex> lock(dataMutex_);
    auto it = tokenDataMap_.find(token);
    if (it == tokenDataMap_.end()) {
        return nlohmann::json{};
    }
    
    auto& tokenData = it->second;
    std::lock_guard<std::mutex> tokenLock(tokenData->mutex);
    
    nlohmann::json result;
    result["token"] = tokenData->token;
    result["symbol"] = tokenData->symbol;
    result["exchange"] = tokenData->exchange;
    
    // Add live candles
    nlohmann::json liveCandlesJson;
    for (const auto& [tf, candle] : tokenData->liveCandles) {
        liveCandlesJson[std::to_string(static_cast<int>(tf))] = candle.toJson();
    }
    result["liveCandles"] = liveCandlesJson;
    
    // Add history
    nlohmann::json historyJson;
    for (const auto& [tf, candles] : tokenData->history) {
        nlohmann::json candlesArray = nlohmann::json::array();
        for (const auto& candle : candles) {
            candlesArray.push_back(candle.toJson());
        }
        historyJson[std::to_string(static_cast<int>(tf))] = candlesArray;
    }
    result["history"] = historyJson;
    
    return result;
}

void IngestorPipeline::mergeHistory(const std::string& token, Timeframe tf, const std::vector<OHLCV>& candles) {
    auto tokenData = getOrCreateTokenData(token, exchange_);
    std::lock_guard<std::mutex> lock(tokenData->mutex);
    
    auto& existingCandles = tokenData->history[tf];
    
    // Merge candles by timestamp
    for (const auto& newCandle : candles) {
        auto it = std::find_if(existingCandles.begin(), existingCandles.end(),
            [&newCandle](const OHLCV& c) {
                return c.minute_ts == newCandle.minute_ts;
            });
        
        if (it != existingCandles.end()) {
            it->merge(newCandle);
        } else {
            existingCandles.push_back(newCandle);
        }
    }
    
    // Sort by timestamp
    std::sort(existingCandles.begin(), existingCandles.end(),
        [](const OHLCV& a, const OHLCV& b) {
            return a.minute_ts < b.minute_ts;
        });
}

void IngestorPipeline::buildHigherTimeframes(const std::string& token) {
    auto tokenData = getOrCreateTokenData(token, exchange_);
    std::lock_guard<std::mutex> lock(tokenData->mutex);
    
    // Check if M1 history exists
    if (tokenData->history.find(Timeframe::M1) == tokenData->history.end()) {
        return;
    }
    
    const std::vector<OHLCV>& base = tokenData->history[Timeframe::M1];
    
    const std::vector<std::pair<Timeframe, int>> tfMap = {
        {Timeframe::M3, 3},
        {Timeframe::M5, 5},
        {Timeframe::M15, 15},
        {Timeframe::M30, 30},
        {Timeframe::H1, 60},
        {Timeframe::H4, 240},
        {Timeframe::D1, 1440}
    };
    
    for (const auto& [tf, minutes] : tfMap) {
        if (tf == Timeframe::M1) continue;
        
        std::vector<OHLCV> aggCandles;
        OHLCV current{};
        bool hasCurrent = false;
        int64_t bucketStart = 0;
        int64_t bucketMs = minutes * 60 * 1000LL;
        
        for (const auto& c : base) {
            int64_t aligned = (c.minute_ts / bucketMs) * bucketMs;
            
            if (!hasCurrent || aligned != bucketStart) {
                if (hasCurrent) {
                    aggCandles.push_back(current);
                }
                
                current = c;
                current.minute_ts = aligned;
                current.firstVol = 0;
                current.lastVol = c.lastVol;
                bucketStart = aligned;
                hasCurrent = true;
            } else {
                current.high = std::max(current.high, c.high);
                current.low = std::min(current.low, c.low);
                current.close = c.close;
                current.lastVol += c.lastVol;
            }
        }
        
        if (hasCurrent) {
            aggCandles.push_back(current);
        }
        
        tokenData->history[tf] = std::move(aggCandles);
    }
    
    spdlog::info("[IngestorPipeline] Built higher timeframes for token: {}", token);
}

void IngestorPipeline::trimHistory(const std::string& token, Timeframe tf, size_t maxCandles) {
    auto tokenData = getOrCreateTokenData(token, exchange_);
    std::lock_guard<std::mutex> lock(tokenData->mutex);
    
    auto& hist = tokenData->history[tf];
    if (hist.size() > maxCandles) {
        hist.erase(hist.begin(), hist.begin() + (hist.size() - maxCandles));
    }
}

void IngestorPipeline::setTokenSymbolMapping(const std::string& token, const std::string& symbol) {
    std::unique_lock<std::shared_mutex> lock(tokenMapMutex_);
    tokenToSymbolMap_[token] = symbol;
    
    // Update existing token data if it exists
    std::shared_lock<std::shared_mutex> dataLock(dataMutex_);
    auto it = tokenDataMap_.find(token);
    if (it != tokenDataMap_.end()) {
        std::lock_guard<std::mutex> tokenLock(it->second->mutex);
        it->second->symbol = symbol;
    }
}

// ==================== Persistence ====================

void IngestorPipeline::persistCandlesToDB() {
    while (shouldPersist_.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(PERSIST_INTERVAL_SECONDS));
        
        if (!shouldPersist_.load()) break;
        
        std::shared_lock<std::shared_mutex> lock(dataMutex_);
        
        for (const auto& [token, tokenData] : tokenDataMap_) {
            std::lock_guard<std::mutex> tokenLock(tokenData->mutex);
            
            // Persist completed candles for each timeframe
            for (const auto& [tf, candles] : tokenData->history) {
                if (!candles.empty()) {
                    persistTokenCandles(token, tf, candles);
                }
            }
        }
    }
}

void IngestorPipeline::persistTokenCandles(
    const std::string& token,
    Timeframe tf,
    const std::vector<OHLCV>& candles) {
    
    if (!mongoStorage_ || !mongoStorage_->isConnected()) {
        return;
    }
    
    std::string symbol = getSymbolName(token);
    std::vector<nlohmann::json> documents;
    
    for (const auto& candle : candles) {
        nlohmann::json doc = candle.toJson();
        doc["token"] = token;
        doc["symbol"] = symbol;
        doc["exchange"] = exchange_;
        doc["timeframe"] = static_cast<int>(tf);
        documents.push_back(doc);
    }
    
    if (!documents.empty()) {
        size_t inserted = mongoStorage_->insertDocuments(collectionName_, documents);
        spdlog::debug("[IngestorPipeline] Persisted {} candles for token: {}, timeframe: {}",
                     inserted, token, static_cast<int>(tf));
    }
}

// ==================== Historic Data Fetching ====================

void IngestorPipeline::scheduleHistoricDataCron() {
    // Schedule to run daily at 3:50 IST
    // For now, schedule to run every 24 hours starting from next 3:50 IST
    cronTaskId_ = common::Cron::scheduleEveryHours(24, [this]() {
        this->cronJobFetchHistoric();
    }, false);
    
    spdlog::info("[IngestorPipeline] Scheduled historic data fetch cron job");
}

void IngestorPipeline::cronJobFetchHistoric() {
    spdlog::info("[IngestorPipeline] Cron job triggered: Fetching historic data");
    
    // Get all tracked tokens
    std::vector<std::string> tokens;
    {
        std::shared_lock<std::shared_mutex> lock(dataMutex_);
        for (const auto& [token, _] : tokenDataMap_) {
            tokens.push_back(token);
        }
    }
    
    if (tokens.empty()) {
        spdlog::warn("[IngestorPipeline] No tokens to fetch historic data for");
        return;
    }
    
    fetchHistoricData(tokens, 1);
}

nlohmann::json IngestorPipeline::fetchHistoricData(const std::vector<std::string>& tokens, int daysBack) {
    nlohmann::json stats = {
        {"total_tokens", tokens.size()},
        {"days_back", daysBack},
        {"tokens_processed", 0},
        {"tokens_failed", 0}
    };
    
    if (!storageIngestor_) {
        stats["error"] = "StorageIngestor not available";
        return stats;
    }
    
    // Convert tokens to symbols for historic API
    std::vector<std::string> symbols;
    for (const auto& token : tokens) {
        symbols.push_back(getSymbolName(token));
    }
    
    auto result = storageIngestor_->fetchAndStoreIncremental(symbols, exchange_, daysBack);
    
    // Load the fetched data into memory
    loadCandlesFromDB(tokens, daysBack);
    
    return stats;
}

void IngestorPipeline::loadCandlesFromDB(const std::vector<std::string>& tokens, int daysBack) {
    if (!mongoStorage_ || !mongoStorage_->isConnected()) {
        return;
    }
    
    // Calculate time range
    int64_t now = getCurrentISTTimestamp();
    int64_t startTime = now - (daysBack * 86400);
    
    std::string startISO = unixTimestampToISO(startTime);
    std::string endISO = unixTimestampToISO(now);
    
    for (const auto& token : tokens) {
        std::string symbol = getSymbolName(token);
        
        nlohmann::json filter = {
            {"$or", nlohmann::json::array({
                {{"token", token}},
                {{"symbol", symbol}}
            })}
        };
        
        auto documents = mongoStorage_->queryByTimeRange(
            collectionName_,
            startISO,
            endISO,
            filter
        );
        
        // Group by timeframe and convert to OHLCV
        std::unordered_map<Timeframe, std::vector<OHLCV>> candlesByTF;
        
        for (const auto& doc : documents) {
            if (!doc.contains("timeframe")) continue;
            
            int tfInt = doc["timeframe"].get<int>();
            Timeframe tf = static_cast<Timeframe>(tfInt);
            
            OHLCV candle;
            candle.fromJson(doc);
            candlesByTF[tf].push_back(candle);
        }
        
        // Merge into memory
        for (const auto& [tf, candles] : candlesByTF) {
            mergeHistory(token, tf, candles);
        }
    }
    
    spdlog::info("[IngestorPipeline] Loaded candles from DB for {} tokens", tokens.size());
}

// ==================== Utility Methods ====================

bool IngestorPipeline::isMarketHours() const {
    // TODO: Implement IST timezone check
    // For now, return true (assume always market hours)
    return true;
}

int64_t IngestorPipeline::getCurrentISTTimestamp() const {
    auto now = std::chrono::system_clock::now();
    return std::chrono::duration_cast<std::chrono::seconds>(now.time_since_epoch()).count();
}

nlohmann::json IngestorPipeline::getStatistics() const {
    nlohmann::json stats;
    stats["is_running"] = isRunning_.load();
    stats["total_ticks_received"] = totalTicksReceived_.load();
    stats["total_candles_created"] = totalCandlesCreated_.load();
    stats["total_candles_closed"] = totalCandlesClosed_.load();
    stats["candles_pending_persistence"] = candlesPendingPersistence_.load();
    stats["tokens_tracked"] = tokenDataMap_.size();
    stats["is_healthy"] = isHealthy();
    return stats;
}

} // namespace orchestrator::ingestor::pipeline

