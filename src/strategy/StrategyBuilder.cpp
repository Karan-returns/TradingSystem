#include "StrategyBuilder.h"
#include <spdlog/spdlog.h>
#include <algorithm>
#include <stdexcept>

namespace orchestrator::strategy {

StrategyBuilder::StrategyBuilder(std::shared_ptr<common::WorkerPool> workerPool,
                                 size_t maxQueueSize)
    : workerPool_(std::move(workerPool)),
      maxQueueSize_(maxQueueSize > 0 ? maxQueueSize : 10000) {
    if (!workerPool_) {
        throw std::invalid_argument("StrategyBuilder requires a non-null WorkerPool");
    }
}

StrategyBuilder::~StrategyBuilder() {
    stop();
}

void StrategyBuilder::registerStrategy(std::shared_ptr<interfaces::IStrategy> strategy) {
    if (!strategy) {
        spdlog::warn("[StrategyBuilder] Ignoring null strategy registration");
        return;
    }

    std::lock_guard<std::mutex> lock(strategiesMutex_);
    for (const auto& existing : strategies_) {
        if (existing && existing->name() == strategy->name()) {
            spdlog::warn("[StrategyBuilder] Strategy '{}' already registered", strategy->name());
            return;
        }
    }

    strategies_.push_back(std::move(strategy));
    spdlog::info("[StrategyBuilder] Registered strategy '{}'", strategies_.back()->name());
}

bool StrategyBuilder::unregisterStrategy(const std::string& name) {
    std::lock_guard<std::mutex> lock(strategiesMutex_);
    const auto it = std::find_if(
        strategies_.begin(),
        strategies_.end(),
        [&name](const std::shared_ptr<interfaces::IStrategy>& strategy) {
            return strategy && strategy->name() == name;
        });

    if (it == strategies_.end()) {
        return false;
    }

    strategies_.erase(it);
    spdlog::info("[StrategyBuilder] Unregistered strategy '{}'", name);
    return true;
}

void StrategyBuilder::onMarketData(const nlohmann::json& tick) {
    enqueueEvent(MarketEventType::Tick, tick);
}

void StrategyBuilder::onCandle(const nlohmann::json& candle) {
    enqueueEvent(MarketEventType::Candle, candle);
}

void StrategyBuilder::setSignalCallback(interfaces::StrategySignalCallback callback) {
    std::lock_guard<std::mutex> lock(callbackMutex_);
    signalCallback_ = std::move(callback);
}

void StrategyBuilder::start() {
    if (running_.exchange(true)) {
        spdlog::warn("[StrategyBuilder] Already running");
        return;
    }

    auto strategies = snapshotStrategies();
    for (const auto& strategy : strategies) {
        if (strategy) {
            strategy->onStart();
        }
    }

    spdlog::info("[StrategyBuilder] Started with {} strategies on {} worker threads",
                 strategies.size(),
                 workerPool_->threadCount());
}

void StrategyBuilder::stop() {
    if (!running_.exchange(false)) {
        return;
    }

    auto strategies = snapshotStrategies();
    for (const auto& strategy : strategies) {
        if (strategy) {
            strategy->onStop();
        }
    }

    {
        std::lock_guard<std::mutex> lock(queueMutex_);
        std::queue<MarketEvent> empty;
        eventQueue_.swap(empty);
        queued_.store(0);
    }

    spdlog::info("[StrategyBuilder] Stopped");
}

size_t StrategyBuilder::strategyCount() const {
    std::lock_guard<std::mutex> lock(strategiesMutex_);
    return strategies_.size();
}

size_t StrategyBuilder::queueSize() const {
    return queued_.load();
}

size_t StrategyBuilder::droppedEvents() const {
    return dropped_.load();
}

bool StrategyBuilder::isRunning() const {
    return running_.load();
}

void StrategyBuilder::enqueueEvent(MarketEventType type, nlohmann::json payload) {
    if (!running_.load()) {
        return;
    }

    MarketEvent event{type, std::move(payload)};

    {
        std::lock_guard<std::mutex> lock(queueMutex_);
        if (eventQueue_.size() >= maxQueueSize_) {
            dropped_.fetch_add(1);
            spdlog::warn("[StrategyBuilder] Event queue full, dropping event");
            return;
        }
        eventQueue_.push(std::move(event));
        queued_.store(eventQueue_.size());
    }

    const bool submitted = workerPool_->submit([this]() {
        MarketEvent nextEvent;
        {
            std::lock_guard<std::mutex> lock(queueMutex_);
            if (eventQueue_.empty()) {
                queued_.store(0);
                return;
            }
            nextEvent = std::move(eventQueue_.front());
            eventQueue_.pop();
            queued_.store(eventQueue_.size());
        }

        dispatchEvent(nextEvent);
    });

    if (!submitted) {
        {
            std::lock_guard<std::mutex> lock(queueMutex_);
            if (!eventQueue_.empty()) {
                eventQueue_.pop();
                queued_.store(eventQueue_.size());
            }
        }
        dropped_.fetch_add(1);
        spdlog::warn("[StrategyBuilder] Worker pool rejected task, dropping event");
    }
}

void StrategyBuilder::dispatchEvent(const MarketEvent& event) {
    const auto strategies = snapshotStrategies();
    for (const auto& strategy : strategies) {
        if (!strategy) {
            continue;
        }

        try {
            if (event.type == MarketEventType::Tick) {
                strategy->onMarketData(event.payload);
            } else {
                strategy->onCandle(event.payload);
            }
        } catch (const std::exception& e) {
            spdlog::error("[StrategyBuilder] Strategy '{}' failed: {}",
                          strategy->name(),
                          e.what());
        }
    }
}

std::vector<std::shared_ptr<interfaces::IStrategy>> StrategyBuilder::snapshotStrategies() const {
    std::lock_guard<std::mutex> lock(strategiesMutex_);
    return strategies_;
}

} // namespace orchestrator::strategy
