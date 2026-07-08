#pragma once

#include <functional>
#include <string>
#include <nlohmann/json.hpp>

namespace orchestrator::interfaces {

using StrategySignalCallback =
    std::function<void(const std::string& strategyName, const nlohmann::json& signal)>;

/**
 * Strategy contract for processing market data and emitting trade signals.
 */
class IStrategy {
public:
    virtual ~IStrategy() = default;

    virtual std::string name() const = 0;

    /**
     * Process a live market tick.
     */
    virtual void onMarketData(const nlohmann::json& tick) = 0;

    /**
     * Process a candle update (OHLCV JSON).
     */
    virtual void onCandle(const nlohmann::json& candle) = 0;

    /**
     * Optional hook invoked when the strategy builder starts.
     */
    virtual void onStart() {}

    /**
     * Optional hook invoked when the strategy builder stops.
     */
    virtual void onStop() {}
};

} // namespace orchestrator::interfaces
