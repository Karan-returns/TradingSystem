#pragma once

#include <string>
#include <vector>
#include <memory>
#include <atomic>
#include <optional>
#include <chrono>
#include <nlohmann/json.hpp>
#include "../../interfaces/ingestors/ILiveIngestor.h"
#include "../../common/QueueManager.h"
#include "../../common/Logger.h"
#include "HistoricDataManager.h"  // For StockSymbol

namespace orchestrator::ingestor::pipeline {

/**
 * Manages live data streaming, connection, and subscription.
 * Handles WebSocket connection, authentication, and data queue processing.
 */
class LiveDataManager {
public:
    LiveDataManager(
        std::shared_ptr<orchestrator::interfaces::ingestor::ILiveIngestor> liveIngestor,
        const std::vector<StockSymbol>& stocks
    );

    ~LiveDataManager();

    /**
     * Initialize and start live data streaming.
     * @param authJson Authentication JSON containing token and user_id
     * @return true if successfully started
     */
    bool start(const nlohmann::json& authJson);

    /**
     * Stop live data streaming.
     */
    void stop();

    /**
     * Check if running.
     */
    bool isRunning() const { return running_.load(); }

    /**
     * Get next market data update from queue (non-blocking with timeout).
     * @param timeout Timeout duration (default 100ms)
     * @return Optional JSON market data (nullopt if timeout)
     */
    std::optional<nlohmann::json> getNextUpdate(
        std::chrono::milliseconds timeout = std::chrono::milliseconds(100)
    );

private:
    /**
     * Generate stock hash for subscription.
     * Creates a JSON string with stock symbols for live data subscription.
     */
    nlohmann::json generateStockHash() const;

    std::shared_ptr<orchestrator::interfaces::ingestor::ILiveIngestor> liveIngestor_;
    std::vector<StockSymbol> stocks_;
    orchestrator::common::QueueManager<nlohmann::json> liveDataQueue_;
    std::atomic<bool> running_;
    std::shared_ptr<spdlog::logger> logger_;
};

} // namespace orchestrator::ingestor::pipeline

