#pragma once

#include "../../common/WorkerPool.h"
#include "../../interfaces/IStrategy.h"
#include <atomic>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <vector>
#include <nlohmann/json.hpp>

namespace orchestrator::strategy {

enum class MarketEventType {
    Tick,
    Candle
};

struct MarketEvent {
    MarketEventType type;
    nlohmann::json payload;
};

/**
 * Orchestrates one or more strategies using a shared worker pool.
 *
 * Live ingest callbacks should call onMarketData()/onCandle() on the hot path;
 * heavy strategy work runs on worker threads.
 */
class StrategyBuilder {
public:
    StrategyBuilder(std::shared_ptr<common::WorkerPool> workerPool,
                    size_t maxQueueSize = 10000);
    ~StrategyBuilder();

    StrategyBuilder(const StrategyBuilder&) = delete;
    StrategyBuilder& operator=(const StrategyBuilder&) = delete;

    void registerStrategy(std::shared_ptr<interfaces::IStrategy> strategy);
    bool unregisterStrategy(const std::string& name);

    void onMarketData(const nlohmann::json& tick);
    void onCandle(const nlohmann::json& candle);

    void setSignalCallback(interfaces::StrategySignalCallback callback);

    void start();
    void stop();

    size_t strategyCount() const;
    size_t queueSize() const;
    size_t droppedEvents() const;
    bool isRunning() const;

private:
    void enqueueEvent(MarketEventType type, nlohmann::json payload);
    void dispatchEvent(const MarketEvent& event);
    std::vector<std::shared_ptr<interfaces::IStrategy>> snapshotStrategies() const;

    std::shared_ptr<common::WorkerPool> workerPool_;
    size_t maxQueueSize_;

    std::vector<std::shared_ptr<interfaces::IStrategy>> strategies_;
    mutable std::mutex strategiesMutex_;

    interfaces::StrategySignalCallback signalCallback_;
    std::mutex callbackMutex_;

    std::queue<MarketEvent> eventQueue_;
    std::mutex queueMutex_;

    std::atomic<bool> running_{false};
    std::atomic<size_t> queued_{0};
    std::atomic<size_t> dropped_{0};
};

} // namespace orchestrator::strategy
