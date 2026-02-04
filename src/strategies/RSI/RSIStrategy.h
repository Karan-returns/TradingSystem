#pragma once

#include <atomic>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include <chrono>

#include "../../common/Candle.h"
#include "../../interfaces/strategies/IStrategy.h"
#include "RSI.h"

namespace orchestrator::strategy {
class StrategyManager; // Uses the forward declaration from IStrategy
}

namespace orchestrator::strategies {

/**
 * @brief Concrete RSI strategy implementation.
 *
 * This strategy:
 * - Watches candle data for a given timeframe
 * - Every minute, computes RSI for each symbol
 * - Appends the RSI values to an internal vector per symbol
 *
 * Candle storage is provided as an unordered_map:
 *   symbol -> vector<Candle>
 * for a specific timeframe.
 */
class RSIStrategy : public orchestrator::interfaces::strategy::IStrategy {
public:
    using CandleMap = std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>;

    /**
     * @brief Create an RSI strategy.
     *
     * @param candles Reference to candle map for a specific timeframe
     * @param timeframe Human-readable timeframe label (e.g. "1min")
     * @param period RSI period (default 14)
     * @param interval Sleep interval between computations (defaults to 1 minute)
     */
    RSIStrategy(CandleMap& candles,
                std::string timeframe,
                int period = 14,
                std::chrono::milliseconds interval = std::chrono::minutes(1));

    ~RSIStrategy();

    std::string getName() const { return "RSI"; }

    /**
     * @brief Start periodic RSI calculation in a background thread.
     *
     * The provided StrategyManager is not used yet; all required data is
     * taken from the injected CandleMap. Results are stored internally.
     */
    void calculate(orchestrator::strategy::StrategyManager& manager);

    /**
     * @brief Access computed RSI series for a symbol.
     */
    const std::vector<double>& getRsiSeries(const std::string& symbol) const;

private:
    void timerLoop();
    void computeOnce();

    CandleMap& candles_;
    std::string timeframe_;
    int period_;
    std::chrono::milliseconds interval_;

    mutable std::mutex mutex_;
    std::unordered_map<std::string, std::vector<double>> rsiValues_;

    std::atomic<bool> stop_{false};
    std::thread worker_;
    bool started_{false};
};

} // namespace orchestrator::strategies


