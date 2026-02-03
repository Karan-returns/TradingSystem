#include "Pipeline.h"
#include "HistoricDataManager.h"
#include "LiveDataManager.h"
#include <algorithm>
#include <chrono>
#include <cctype>

namespace orchestrator::ingestor::pipeline {

Pipeline::Pipeline(
    std::shared_ptr<orchestrator::interfaces::ingestor::IHistoricIngestor> historicIngestor,
    std::shared_ptr<orchestrator::interfaces::ingestor::ILiveIngestor> liveIngestor,
    std::shared_ptr<::interfaces::ingestor::IAuthenticator> authenticator,
    std::shared_ptr<orchestrator::interfaces::storage::ICandleStorage> candleStorage,
    const std::vector<StockSymbol>& stocks,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_1min,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_1hour,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_1day,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_5min,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_15min,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_30min,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_4hour,
    std::mutex& dataMutex
) : authenticator_(std::move(authenticator)),
    stocks_(stocks),
    running_(false),
    logger_(orchestrator::common::Logger::get("Pipeline")),
    data_1min_(data_1min),
    data_1hour_(data_1hour),
    data_1day_(data_1day),
    data_5min_(data_5min),
    data_15min_(data_15min),
    data_30min_(data_30min),
    data_4hour_(data_4hour),
    dataMutex_(dataMutex) {
    
    // Initialize managers
    historicManager_ = std::make_unique<HistoricDataManager>(
        std::move(historicIngestor),
        candleStorage
    );
    
    liveManager_ = std::make_unique<LiveDataManager>(
        std::move(liveIngestor),
        stocks_
    );
    
    // Create aggregator with callbacks to Pipeline's storage references
    aggregator_ = std::make_unique<orchestrator::common::CandleAggregator>(
        [this](const std::string& symbol, const std::string& timeframe) {
            return this->getCandles(symbol, timeframe);
        },
        [this](const std::string& symbol, const std::string& timeframe, const orchestrator::common::Candle& candle) {
            this->updateCandle(symbol, timeframe, candle);
        }
    );
    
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
    const std::string& csvFilename,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_1min,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_1hour,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_1day,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_5min,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_15min,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_30min,
    std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>& data_4hour,
    std::mutex& dataMutex
) : authenticator_(std::move(authenticator)),
    running_(false),
    logger_(orchestrator::common::Logger::get("Pipeline")),
    data_1min_(data_1min),
    data_1hour_(data_1hour),
    data_1day_(data_1day),
    data_5min_(data_5min),
    data_15min_(data_15min),
    data_30min_(data_30min),
    data_4hour_(data_4hour),
    dataMutex_(dataMutex) {
    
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
    
    // Initialize managers
    historicManager_ = std::make_unique<HistoricDataManager>(
        std::move(historicIngestor),
        candleStorage
    );
    
    liveManager_ = std::make_unique<LiveDataManager>(
        std::move(liveIngestor),
        stocks_
    );
    
    // Create aggregator with callbacks to Pipeline's storage references
    aggregator_ = std::make_unique<orchestrator::common::CandleAggregator>(
        [this](const std::string& symbol, const std::string& timeframe) {
            return this->getCandles(symbol, timeframe);
        },
        [this](const std::string& symbol, const std::string& timeframe, const orchestrator::common::Candle& candle) {
            this->updateCandle(symbol, timeframe, candle);
        }
    );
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

        // Step 2: Process historic data for each stock (delegated to HistoricDataManager)
        for (const auto& stock : stocks_) {
            logger_->info("Processing historic data for {}", stock.ticker);
            auto candles = historicManager_->processStock(stock);
            
            // Generate storage key from exchange|tokenId for efficient live updates
            std::string storageKey = makeStorageKey(stock.exchange, stock.tokenId);
            
            // Store in MarketOrchestrator using exchange|tokenId as key
            storeCandles(storageKey, "1min", candles);
            
            // Initialize aggregator with candles using exchange|tokenId as key
            aggregator_->aggregateFromMinuteCandles(storageKey, candles);
        }

        // Step 3: Start live data streaming (delegated to LiveDataManager)
        if (!liveManager_->start(authJson)) {
            logger_->error("Failed to start live data manager");
            running_.store(false);
            return;
        }

        // Step 4: Start background thread for periodic updates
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

    // Stop live data manager
    if (liveManager_) {
        liveManager_->stop();
    }

    // Join threads
    if (timeUpdateThread_.joinable()) {
        timeUpdateThread_.join();
    }

    logger_->info("Pipeline stopped");
}

std::vector<orchestrator::common::Candle> Pipeline::getMarketData(
    const std::string& symbol,
    const std::string& timeframe
) const {
    // Try to interpret symbol as storage key (exchange|tokenId) first
    // If it contains '|', treat it as storage key directly
    if (symbol.find('|') != std::string::npos) {
        return getCandles(symbol, timeframe);
    }
    
    // Otherwise, treat as ticker and convert to storage key
    std::string storageKey = findStorageKeyFromTicker(symbol);
    if (storageKey.empty()) {
        logger_->warn("Symbol not found for ticker: {}", symbol);
        return {};
    }
    return getCandles(storageKey, timeframe);
}

std::optional<orchestrator::common::Candle> Pipeline::getLiveCandle(
    const std::string& symbol,
    const std::string& timeframe
) const {
    // Try to interpret symbol as storage key (exchange|tokenId) first
    // If it contains '|', treat it as storage key directly
    if (symbol.find('|') != std::string::npos) {
        return aggregator_->getLiveCandle(symbol, timeframe);
    }
    
    // Otherwise, treat as ticker and convert to storage key
    std::string storageKey = findStorageKeyFromTicker(symbol);
    if (storageKey.empty()) {
        logger_->warn("Symbol not found for ticker: {}", symbol);
        return std::nullopt;
    }
    return aggregator_->getLiveCandle(storageKey, timeframe);
}

int64_t Pipeline::getCurrentTime() const {
    return std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::system_clock::now().time_since_epoch()
    ).count();
}

std::string Pipeline::makeStorageKey(const std::string& exchange, const std::string& tokenId) {
    // Normalize exchange to uppercase
    std::string exchangeUpper = exchange;
    std::transform(exchangeUpper.begin(), exchangeUpper.end(), exchangeUpper.begin(), ::toupper);
    return exchangeUpper + "|" + tokenId;
}

std::string Pipeline::findStorageKeyFromTicker(const std::string& ticker) const {
    for (const auto& stock : stocks_) {
        if (stock.ticker == ticker) {
            return makeStorageKey(stock.exchange, stock.tokenId);
        }
    }
    return "";
}

std::string Pipeline::findSymbolFromToken(const std::string& tokenId, const std::string& exchange) const {
    // Normalize exchange to uppercase for comparison
    std::string exchangeUpper = exchange;
    std::transform(exchangeUpper.begin(), exchangeUpper.end(), exchangeUpper.begin(), ::toupper);
    
    for (const auto& stock : stocks_) {
        // Normalize stock exchange to uppercase for comparison
        std::string stockExchangeUpper = stock.exchange;
        std::transform(stockExchangeUpper.begin(), stockExchangeUpper.end(), stockExchangeUpper.begin(), ::toupper);
        
        if (stock.tokenId == tokenId && stockExchangeUpper == exchangeUpper) {
            return stock.ticker;
        }
    }
    
    return "";
}

void Pipeline::processLiveUpdate(const json& marketData) {
    try {
        // Parse the actual JSON format:
        // {
        //   "c": "24825.45",    // close
        //   "e": "nse",         // exchange
        //   "ft": "1770029749", // timestamp
        //   "h": "24942.95",    // high
        //   "l": "24726.85",    // low
        //   "lp": "24799.45",   // last price (LTP)
        //   "o": "24796.50",    // open
        //   "pc": "-0.10",      // price change
        //   "t": "tf",          // type (tick feed)
        //   "tk": "26000"       // token ID
        // }
        
        // Extract token ID and exchange
        std::string tokenId = marketData.value("tk", "");
        std::string exchange = marketData.value("e", "");
        
        if (tokenId.empty() || exchange.empty()) {
            logger_->warn("Missing tokenId or exchange in market data: {}", marketData.dump());
            return;
        }
        
        // Generate storage key directly from exchange|tokenId (no lookup needed!)
        std::string storageKey = makeStorageKey(exchange, tokenId);
        
        // Find ticker for logging purposes only
        std::string ticker = findSymbolFromToken(tokenId, exchange);
        std::string symbolForLog = ticker.empty() ? storageKey : ticker;
        
        // Extract OHLC data - values can be strings or numbers
        float open = 0.0f;
        float high = 0.0f;
        float low = 0.0f;
        float close = 0.0f;
        float ltp = 0.0f;
        
        // Parse values - handle both string and number types
        auto parseFloat = [](const json& j, float defaultVal = 0.0f) -> float {
            if (j.is_string()) {
                try {
                    return std::stof(j.get<std::string>());
                } catch (...) {
                    return defaultVal;
                }
            } else if (j.is_number()) {
                return j.get<float>();
            }
            return defaultVal;
        };
        
        if (marketData.contains("o")) {
            open = parseFloat(marketData["o"]);
        }
        if (marketData.contains("h")) {
            high = parseFloat(marketData["h"]);
        }
        if (marketData.contains("l")) {
            low = parseFloat(marketData["l"]);
        }
        if (marketData.contains("c")) {
            close = parseFloat(marketData["c"]);
        }
        if (marketData.contains("lp")) {
            ltp = parseFloat(marketData["lp"]);
        }
        
        // If LTP is available, use it as the close price
        if (ltp > 0.0f) {
            close = ltp;
        }
        
        // Print live LTP update
        logger_->info("📊 Live LTP Update - Symbol: {}, Token: {}, Exchange: {}, LTP: {:.2f}, O: {:.2f}, H: {:.2f}, L: {:.2f}, C: {:.2f}",
                     symbolForLog, tokenId, exchange, ltp > 0.0f ? ltp : close, open, high, low, close);
        
        // Extract timestamp - ft field contains Unix timestamp
        int64_t timestamp = getCurrentTime(); // Default to current time
        if (marketData.contains("ft")) {
            if (marketData["ft"].is_string()) {
                try {
                    timestamp = std::stoll(marketData["ft"].get<std::string>());
                } catch (...) {
                    timestamp = getCurrentTime();
                }
            } else if (marketData["ft"].is_number()) {
                timestamp = marketData["ft"].get<int64_t>();
            }
        }
        
        // Get current minute timestamp (rounded down)
        int64_t currentMinute = (timestamp / 60) * 60;

        // Get existing candles using storage key (exchange|tokenId) from MarketOrchestrator
        auto candles = getCandles(storageKey, "1min");
        
        // Find or create candle for current minute
        auto it = std::find_if(candles.rbegin(), candles.rend(),
            [currentMinute](const orchestrator::common::Candle& c) {
                return c.DT == currentMinute;
            });

        orchestrator::common::Candle candle;
        if (it != candles.rend()) {
            // Update existing candle with new OHLC data
            candle = *it;
            // Update close with LTP
            candle.Close = close;
            // Update high/low if new values are more extreme
            candle.High = std::max(candle.High, high > 0.0f ? high : close);
            candle.Low = std::min(candle.Low, low > 0.0f ? low : close);
            // Note: Volume is not provided in this format, so we keep existing volume
        } else {
            // Create new candle with OHLC data
            candle.DT = currentMinute;
            candle.Open = open > 0.0f ? open : close;
            candle.High = high > 0.0f ? high : close;
            candle.Low = low > 0.0f ? low : close;
            candle.Close = close;
            candle.Volume = 0; // Volume not available in this format
        }

        // Update in MarketOrchestrator using storage key (exchange|tokenId)
        updateCandle(storageKey, "1min", candle);
        
        // Update aggregator (handles timeframe aggregation) using storage key
        aggregator_->updateMinuteCandle(storageKey, candle);

    } catch (const std::exception& e) {
        logger_->error("Error processing live update: {}", e.what());
        logger_->debug("Market data JSON: {}", marketData.dump());
    }
}

void Pipeline::timeUpdateThread() {
    logger_->info("Time update thread started");

    while (running_.load()) {
        try {
            // Process all available live updates immediately (non-blocking)
            // Use a small timeout to avoid busy waiting but process quickly
            while (auto update = liveManager_->getNextUpdate(std::chrono::milliseconds(10))) {
                processLiveUpdate(update.value());
            }

            // Small sleep to prevent CPU spinning when queue is empty
            std::this_thread::sleep_for(std::chrono::milliseconds(10));

            if (!running_.load()) {
                break;
            }

        } catch (const std::exception& e) {
            logger_->error("Exception in time update thread: {}", e.what());
        }
    }

    logger_->info("Time update thread stopped");
}

void Pipeline::storeCandles(const std::string& symbol, 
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

std::vector<orchestrator::common::Candle> Pipeline::getCandles(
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

void Pipeline::updateCandle(const std::string& symbol,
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

} // namespace orchestrator::ingestor::pipeline

