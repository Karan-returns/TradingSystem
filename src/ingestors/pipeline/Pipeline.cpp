#include "Pipeline.h"
#include <algorithm>
#include <iomanip>
#include <sstream>
#include <ctime>
#include <fstream>
#include <chrono>

namespace orchestrator::ingestor::pipeline {

Pipeline::Pipeline(
    std::shared_ptr<orchestrator::interfaces::ingestor::IHistoricIngestor> historicIngestor,
    std::shared_ptr<orchestrator::interfaces::ingestor::ILiveIngestor> liveIngestor,
    std::shared_ptr<::interfaces::ingestor::IAuthenticator> authenticator,
    std::shared_ptr<orchestrator::interfaces::storage::ICandleStorage> candleStorage,
    const std::vector<StockSymbol>& stocks
) : historicIngestor_(std::move(historicIngestor)),
    liveIngestor_(std::move(liveIngestor)),
    authenticator_(std::move(authenticator)),
    candleStorage_(std::move(candleStorage)),
    stocks_(stocks),
    running_(false),
    logger_(orchestrator::common::Logger::get("Pipeline")) {
    
    // Print all stocks passed to constructor
    logger_->info("Pipeline constructor called with {} stocks:", stocks_.size());
    for (size_t i = 0; i < stocks_.size(); ++i) {
        logger_->info("  [{}] Ticker: {}, Exchange: {}, TokenId: {}", 
                     i, stocks_[i].ticker, stocks_[i].exchange, stocks_[i].tokenId);
    }
}

Pipeline::Pipeline(
    std::shared_ptr<orchestrator::interfaces::ingestor::IHistoricIngestor> historicIngestor,
    std::shared_ptr<orchestrator::interfaces::ingestor::ILiveIngestor> liveIngestor,
    std::shared_ptr<::interfaces::ingestor::IAuthenticator> authenticator,
    std::shared_ptr<orchestrator::interfaces::storage::ICandleStorage> candleStorage,
    const std::string& csvFilename
) : historicIngestor_(std::move(historicIngestor)),
    liveIngestor_(std::move(liveIngestor)),
    authenticator_(std::move(authenticator)),
    candleStorage_(std::move(candleStorage)),
    running_(false),
    logger_(orchestrator::common::Logger::get("Pipeline")) {
    
    // Parse CSV file using MarketWatchParser
    logger_->info("Loading stocks from CSV file: {}", csvFilename);
    auto parsedPairs = orchestrator::common::parseMarketWatchCSV(csvFilename);
    
    // Print all parsed pairs
    logger_->info("Received {} parsed pairs from CSV:", parsedPairs.size());
    for (size_t i = 0; i < parsedPairs.size() && i < 20; ++i) {
        logger_->info("  [{}] {} -> {}", i, parsedPairs[i].first, parsedPairs[i].second);
    }
    if (parsedPairs.size() > 20) {
        logger_->info("  ... and {} more pairs", parsedPairs.size() - 20);
    }
    
    // Convert (exchange|tokenId, ticker) pairs to StockSymbol structs
    // Note: ticker is preserved exactly as it appears in CSV (e.g., "RELIANCE.NSE" stays as "RELIANCE.NSE")
    for (const auto& [com, ticker] : parsedPairs) {
        // Extract exchange and tokenId from "exchange|tokenId" format
        size_t pipePos = com.find('|');
        if (pipePos != std::string::npos) {
            std::string exchange = com.substr(0, pipePos);
            std::string tokenId = com.substr(pipePos + 1);
            // Create StockSymbol with exchange, tokenId, and ticker
            // Ticker is used exactly as-is from CSV (no modifications)
            stocks_.emplace_back(exchange, tokenId, ticker);
            spdlog::info("Parsed pair: {} -> ticker: {}", com, ticker);
        } else {
            logger_->warn("Invalid format in CSV: expected 'exchange|tokenId', got: {}", com);
        }
    }
    
    // Sort stocks by ticker for consistent processing order
    std::sort(stocks_.begin(), stocks_.end(), 
        [](const StockSymbol& a, const StockSymbol& b) {
            return a.ticker < b.ticker;
        });
    
    logger_->info("Loaded {} stocks from CSV file (sorted by ticker)", stocks_.size());
}

Pipeline::~Pipeline() {
    stop();
}

void Pipeline::run() {
    if (running_.load()) {
        logger_->warn("Pipeline is already running");
        return;
    }

    running_.store(true);
    logger_->info("Starting pipeline for {} stocks", stocks_.size());

    try {
        // Step 1: Authenticate
        logger_->info("Authenticating...");
        json authJson = authenticator_->authenticate();
        if (authJson.empty()) {
            logger_->error("Authentication failed");
            running_.store(false);
            return;
        }
        logger_->info("Authentication successful");

        // Step 2: Process historic data for each stock
        for (const auto& stock : stocks_) {
            logger_->info("Processing historic data for {} ({}, tokenId: {})", 
                         stock.ticker, stock.exchange, stock.tokenId);

            // Process 1-minute candles
            {
                // Import existing 1-minute candles from storage
                std::vector<orchestrator::common::Candle> existingCandles = 
                    candleStorage_->import(stock.ticker);
                spdlog::info("Existing candles: {}", existingCandles.size());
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
                    // Use "minute" interval with period "1" for 1-minute candles (matching test_enrich_historic format)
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

                // Store in memory
                {
                    std::lock_guard<std::mutex> lock(marketDataMutex_);
                    marketData_1min_[stock.ticker] = std::move(existingCandles);
                }
            }

            // Note: Only processing 1-minute candles for now
            // 1-hour and 1-day candles can be computed from 1-minute candles if needed
        }

        // Step 3: Start live data streaming
        logger_->info("Starting live data stream...");
        
        // Set up callback for live market data
        liveIngestor_->setLiveMarketDataCallback(
            [this](const json& marketData) {
                liveDataQueue_.push(marketData);
            }
        );

        // Extract auth token and user ID from auth JSON
        // The auth response has structure: { "data": [{ "x_authorization": "...", "user_id": "..." }] }
        std::string authToken;
        std::string userId;
        
        if (authJson.contains("data") && authJson["data"].is_array() && !authJson["data"].empty()) {
            const auto& dataArray = authJson["data"];
            if (dataArray[0].is_object()) {
                const auto& dataItem = dataArray[0];
                if (dataItem.contains("x_authorization") && dataItem["x_authorization"].is_string()) {
                    authToken = dataItem["x_authorization"].get<std::string>();
                }
                if (dataItem.contains("user_id") && dataItem["user_id"].is_string()) {
                    userId = dataItem["user_id"].get<std::string>();
                }
            }
        }

        if (authToken.empty() || userId.empty()) {
            logger_->error("Invalid auth JSON - missing x_authorization or user_id in data array");
            logger_->error("Auth JSON structure: {}", authJson.dump(2));
            running_.store(false);
            return;
        }

        // Connect and authenticate live ingestor
        if (!liveIngestor_->connect(authToken, userId)) {
            logger_->error("Failed to connect live ingestor");
            running_.store(false);
            return;
        }

        if (!liveIngestor_->authenticate(authJson)) {
            logger_->error("Failed to authenticate live ingestor");
            running_.store(false);
            return;
        }

        // Subscribe to stocks
        json subscribeJson = generateStockHash();
        if (!liveIngestor_->subscribe(subscribeJson)) {
            logger_->error("Failed to subscribe to live data");
            running_.store(false);
            return;
        }

        // Start live ingestor
        liveIngestor_->start();
        logger_->info("Live data stream started");

        // Step 4: Start background threads
        liveDataProcessorThread_ = std::thread(&Pipeline::processLiveDataQueue, this);
        timeUpdateThread_ = std::thread(&Pipeline::timeUpdateThread, this);

        logger_->info("Pipeline started successfully");

    } catch (const std::exception& e) {
        logger_->error("Exception in pipeline run(): {}", e.what());
        running_.store(false);
        throw;
    }
}

void Pipeline::stop() {
    if (!running_.load()) {
        return;
    }

    logger_->info("Stopping pipeline...");
    running_.store(false);

    // Stop live ingestor
    if (liveIngestor_) {
        liveIngestor_->stop();
    }

    // Join threads
    if (liveDataProcessorThread_.joinable()) {
        liveDataProcessorThread_.join();
    }

    if (timeUpdateThread_.joinable()) {
        timeUpdateThread_.join();
    }

    logger_->info("Pipeline stopped");
}

std::vector<orchestrator::common::Candle> Pipeline::getMarketData(
    const std::string& symbol,
    const std::string& timeframe
) const {
    std::lock_guard<std::mutex> lock(marketDataMutex_);

    if (timeframe == "1min") {
        auto it = marketData_1min_.find(symbol);
        return (it != marketData_1min_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
    } else if (timeframe == "1hour") {
        auto it = marketData_1hour_.find(symbol);
        return (it != marketData_1hour_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
    } else if (timeframe == "1day") {
        auto it = marketData_1day_.find(symbol);
        return (it != marketData_1day_.end()) ? it->second : std::vector<orchestrator::common::Candle>{};
    }

    return {};
}

std::optional<orchestrator::common::Candle> Pipeline::getLiveCandle(
    const std::string& symbol,
    const std::string& timeframe
) const {
    std::lock_guard<std::mutex> lock(liveCandleMutex_);

    if (timeframe == "5min") {
        auto it = liveCandle_5min_.find(symbol);
        return (it != liveCandle_5min_.end()) ? std::make_optional(it->second) : std::nullopt;
    } else if (timeframe == "15min") {
        auto it = liveCandle_15min_.find(symbol);
        return (it != liveCandle_15min_.end()) ? std::make_optional(it->second) : std::nullopt;
    } else if (timeframe == "30min") {
        auto it = liveCandle_30min_.find(symbol);
        return (it != liveCandle_30min_.end()) ? std::make_optional(it->second) : std::nullopt;
    } else if (timeframe == "4hour") {
        auto it = liveCandle_4hour_.find(symbol);
        return (it != liveCandle_4hour_.end()) ? std::make_optional(it->second) : std::nullopt;
    }

    return std::nullopt;
}

int64_t Pipeline::getLastAvailableDate(const std::vector<orchestrator::common::Candle>& candles) const {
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
    for (const auto& candle : candles) {
        // Only consider valid timestamps (reasonable date range)
        if (candle.DT >= minValidTimestamp && candle.DT <= maxValidTimestamp) {
            if (candle.DT > maxTimestamp) {
                maxTimestamp = candle.DT;
            }
        }
    }

    // If no valid timestamps found, return 0
    if (maxTimestamp == 0) {
        logger_->warn("No valid timestamps found in {} candles, returning 0", candles.size());
        return 0;
    }

    return maxTimestamp;
}

int64_t Pipeline::getCurrentTime() const {
    return std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

std::string Pipeline::formatTimestamp(int64_t timestamp) const {
    if (timestamp <= 0) {
        timestamp = getCurrentTime();
    }

    std::time_t time = static_cast<std::time_t>(timestamp);
    std::tm* tm = std::gmtime(&time);
    
    // Use ISO 8601 format: YYYY-MM-DDTHH:MM:SS.000Z
    std::ostringstream oss;
    oss << std::put_time(tm, "%Y-%m-%dT%H:%M:%S.000Z");
    return oss.str();
}

json Pipeline::generateStockHash() const {
    json subscribeJson = json::array();
    
    for (const auto& stock : stocks_) {
        json stockInfo = json::object();
        stockInfo["symbol"] = stock.ticker;
        stockInfo["exchange"] = stock.exchange;
        stockInfo["tokenId"] = stock.tokenId;
        subscribeJson.push_back(stockInfo);
    }

    return subscribeJson;
}

void Pipeline::updateLiveCandle(const json& marketData) {
    try {
        // Extract symbol and price data from JSON
        // Adjust these keys based on your actual API response format
        std::string symbol = marketData.value("symbol", "");
        if (symbol.empty()) {
            symbol = marketData.value("instrument", "");
        }

        if (symbol.empty()) {
            logger_->warn("No symbol found in market data");
            return;
        }

        float ltp = marketData.value("ltp", 0.0f);
        if (ltp == 0.0f) {
            ltp = marketData.value("last_price", 0.0f);
        }

        int64_t volume = marketData.value("volume", 0LL);
        int64_t timestamp = marketData.value("timestamp", getCurrentTime());

        // Update 1-minute candle in memory
        {
            std::lock_guard<std::mutex> lock(marketDataMutex_);
            auto& candles = marketData_1min_[symbol];
            
            // Get current minute timestamp (rounded down)
            int64_t currentMinute = (timestamp / 60) * 60;

            // Find or create candle for current minute
            auto it = std::find_if(candles.rbegin(), candles.rend(),
                [currentMinute](const orchestrator::common::Candle& c) {
                    return c.DT == currentMinute;
                });

            if (it != candles.rend()) {
                // Update existing candle
                it->Close = ltp;
                it->High = std::max(it->High, ltp);
                it->Low = std::min(it->Low, ltp);
                it->Volume += volume;
            } else {
                // Create new candle
                orchestrator::common::Candle newCandle{};
                newCandle.DT = currentMinute;
                newCandle.Open = ltp;
                newCandle.High = ltp;
                newCandle.Low = ltp;
                newCandle.Close = ltp;
                newCandle.Volume = volume;
                candles.push_back(newCandle);
            }
        }

        // Update computed timeframes
        aggregateTimeframe(symbol, 5);
        aggregateTimeframe(symbol, 15);
        aggregateTimeframe(symbol, 30);
        aggregateTimeframe(symbol, 240); // 4 hours

    } catch (const std::exception& e) {
        logger_->error("Error updating live candle: {}", e.what());
    }
}

void Pipeline::aggregateTimeframe(const std::string& symbol, int timeframe) {
    try {
        std::lock_guard<std::mutex> dataLock(marketDataMutex_);
        
        const auto& minCandles = marketData_1min_[symbol];
        if (minCandles.empty()) {
            return;
        }

        // Get the most recent candles for aggregation
        int64_t timeframeSeconds = timeframe * 60;
        int64_t currentTime = getCurrentTime();
        int64_t windowStart = ((currentTime / timeframeSeconds) * timeframeSeconds);

        // Find candles in the current timeframe window
        std::vector<orchestrator::common::Candle> windowCandles;
        for (const auto& candle : minCandles) {
            if (candle.DT >= windowStart && candle.DT < windowStart + timeframeSeconds) {
                windowCandles.push_back(candle);
            }
        }

        if (windowCandles.empty()) {
            return;
        }

        // Aggregate OHLCV
        orchestrator::common::Candle aggregated{};
        aggregated.DT = windowStart;
        aggregated.Open = windowCandles.front().Open;
        aggregated.Close = windowCandles.back().Close;
        aggregated.High = windowCandles[0].High;
        aggregated.Low = windowCandles[0].Low;
        aggregated.Volume = windowCandles[0].Volume;

        for (size_t i = 1; i < windowCandles.size(); ++i) {
            aggregated.High = std::max(aggregated.High, windowCandles[i].High);
            aggregated.Low = std::min(aggregated.Low, windowCandles[i].Low);
            aggregated.Volume += windowCandles[i].Volume;
        }

        // Store in appropriate live candle map
        {
            std::lock_guard<std::mutex> liveLock(liveCandleMutex_);
            
            if (timeframe == 5) {
                liveCandle_5min_[symbol] = aggregated;
            } else if (timeframe == 15) {
                liveCandle_15min_[symbol] = aggregated;
            } else if (timeframe == 30) {
                liveCandle_30min_[symbol] = aggregated;
            } else if (timeframe == 240) {
                liveCandle_4hour_[symbol] = aggregated;
            }
        }

    } catch (const std::exception& e) {
        logger_->error("Error aggregating timeframe {} for {}: {}", timeframe, symbol, e.what());
    }
}

void Pipeline::timeUpdateThread() {
    logger_->info("Time update thread started");

    while (running_.load()) {
        try {
            // Wait for 1 second or until stopped
            std::this_thread::sleep_for(std::chrono::seconds(1));

            if (!running_.load()) {
                break;
            }

            // Periodically finalize completed candles and store them
            // This could be done every minute or based on some other schedule
            int64_t currentTime = getCurrentTime();
            static int64_t lastUpdate = 0;

            // Update every minute
            if (currentTime - lastUpdate >= 60) {
                lastUpdate = currentTime;

                std::lock_guard<std::mutex> lock(marketDataMutex_);
                
                for (const auto& [symbol, candles] : marketData_1min_) {
                    // Find candles that are complete (older than current minute)
                    int64_t currentMinute = (currentTime / 60) * 60;
                    
                    std::vector<orchestrator::common::Candle> completedCandles;
                    for (const auto& candle : candles) {
                        if (candle.DT < currentMinute - 60) { // At least 1 minute old
                            completedCandles.push_back(candle);
                        }
                    }

                    // Store completed candles if any
                    if (!completedCandles.empty()) {
                        // Note: This might cause duplicates if not handled carefully
                        // In production, you'd want to track which candles have been stored
                        logger_->debug("Found {} completed candles for {}", 
                                      completedCandles.size(), symbol);
                    }
                }
            }

        } catch (const std::exception& e) {
            logger_->error("Exception in time update thread: {}", e.what());
        }
    }

    logger_->info("Time update thread stopped");
}

void Pipeline::processLiveDataQueue() {
    logger_->info("Live data processor thread started");

    while (running_.load()) {
        try {
            // Try to pop with timeout (100ms) to avoid busy waiting
            auto marketData = liveDataQueue_.popWithTimeout(std::chrono::milliseconds(100));

            if (marketData.has_value()) {
                updateLiveCandle(marketData.value());
            }
            // If timeout, loop continues and checks running_ flag

        } catch (const std::exception& e) {
            logger_->error("Exception in live data processor thread: {}", e.what());
        }
    }

    logger_->info("Live data processor thread stopped");
}

} // namespace orchestrator::ingestor::pipeline

