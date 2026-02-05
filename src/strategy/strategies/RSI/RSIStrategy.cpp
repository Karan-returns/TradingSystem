#include "RSIStrategy.h"

#include <chrono>
#include <cmath>
#include <spdlog/spdlog.h>

namespace orchestrator::strategies {

RSIStrategy::RSIStrategy(CandleMap& candles,
                         std::string timeframe,
                         int period,
                         std::chrono::milliseconds interval)
    : candles_(candles),
      timeframe_(std::move(timeframe)),
      period_(period),
      interval_(interval) {}

RSIStrategy::~RSIStrategy() {
    stop_.store(true);
    if (worker_.joinable()) {
        worker_.join();
    }
}

void RSIStrategy::calculate(orchestrator::strategy::StrategyManager& /*manager*/) {
    // Start the background thread only once.
    if (started_) {
        return;
    }
    started_ = true;

    worker_ = std::thread([this]() { timerLoop(); });
}

void RSIStrategy::timerLoop() {
    while (!stop_.load()) {
        computeOnce();
        std::this_thread::sleep_for(interval_);
    }
}

void RSIStrategy::computeOnce() {
    std::lock_guard<std::mutex> lock(mutex_);

    for (auto& [symbol, series] : candles_) {
        double value = rsi(series, period_);
        if (!std::isnan(value)) {
            rsiValues_[symbol].push_back(value);
            spdlog::info("RSI [{}] {} = {}", timeframe_, symbol, value);
        }
    }
}

const std::vector<double>& RSIStrategy::getRsiSeries(const std::string& symbol) const {
    std::lock_guard<std::mutex> lock(mutex_);
    static const std::vector<double> empty;
    auto it = rsiValues_.find(symbol);
    if (it == rsiValues_.end()) {
        return empty;
    }
    return it->second;
}

} // namespace orchestrator::strategies


