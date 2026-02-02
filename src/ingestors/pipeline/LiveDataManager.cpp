#include "LiveDataManager.h"
#include <chrono>

namespace orchestrator::ingestor::pipeline {

LiveDataManager::LiveDataManager(
    std::shared_ptr<orchestrator::interfaces::ingestor::ILiveIngestor> liveIngestor,
    const std::vector<StockSymbol>& stocks
) : liveIngestor_(std::move(liveIngestor)),
    stocks_(stocks),
    running_(false),
    logger_(orchestrator::common::Logger::get("LiveDataManager")) {
}

LiveDataManager::~LiveDataManager() {
    stop();
}

bool LiveDataManager::start(const nlohmann::json& authJson) {
    if (running_.load()) {
        logger_->warn("LiveDataManager is already running");
        return false;
    }

    logger_->info("Starting live data stream...");
    
    // Set up callback for live market data
    liveIngestor_->setLiveMarketDataCallback(
        [this](const nlohmann::json& marketData) {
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
        return false;
    }

    // Connect live ingestor (authentication happens automatically in onConnected callback)
    if (!liveIngestor_->connect(authToken, userId)) {
        logger_->error("Failed to connect live ingestor");
        return false;
    }

    // Start live ingestor (this begins the connection process)
    liveIngestor_->start();
    
    // Wait for WebSocket connection to be established
    // The onConnected() callback will automatically send authentication
    logger_->info("Waiting for WebSocket connection to be established...");
    int waitCount = 0;
    const int maxWaitCount = 50; // Wait up to 5 seconds (50 * 100ms)
    while (waitCount < maxWaitCount && !liveIngestor_->isHealthy()) {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        waitCount++;
    }
    
    if (!liveIngestor_->isHealthy()) {
        logger_->error("WebSocket connection not established within timeout");
        return false;
    }
    
    logger_->info("WebSocket connected and authenticated");

    // Subscribe to stocks (connection is now established)
    nlohmann::json subscribeJson = generateStockHash();
    if (!liveIngestor_->subscribe(subscribeJson)) {
        logger_->error("Failed to subscribe to live data");
        return false;
    }
    
    logger_->info("Live data stream started");

    // Queue processing is handled by Pipeline's timeUpdateThread
    running_.store(true);

    return true;
}

void LiveDataManager::stop() {
    if (!running_.load()) {
        return;
    }

    logger_->info("Stopping live data manager...");
    running_.store(false);

    // Stop live ingestor
    if (liveIngestor_) {
        liveIngestor_->stop();
    }

    logger_->info("Live data manager stopped");
}

std::optional<nlohmann::json> LiveDataManager::getNextUpdate(
    std::chrono::milliseconds timeout) {
    return liveDataQueue_.popWithTimeout(timeout);
}

nlohmann::json LiveDataManager::generateStockHash() const {
    // Build subscription string in format: exchange|tokenId#exchange|tokenId#...
    std::string subscriptionKey;
    
    for (size_t i = 0; i < stocks_.size(); ++i) {
        const auto& stock = stocks_[i];
        subscriptionKey += stock.exchange + "|" + stock.tokenId;
        
        // Add # separator between stocks (but not after the last one)
        if (i < stocks_.size() - 1) {
            subscriptionKey += "#";
        }
    }
    
    // Create subscription JSON in format: {"t":"t","k":"exchange|tokenId#exchange|tokenId#..."}
    nlohmann::json subscribeJson = nlohmann::json::object();
    subscribeJson["t"] = "t";
    subscribeJson["k"] = subscriptionKey;

    return subscribeJson;
}


} // namespace orchestrator::ingestor::pipeline

