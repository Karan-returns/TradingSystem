#pragma once

#include <string>

namespace orchestrator::strategy {
class StrategyManager;
}

namespace orchestrator::interfaces::strategy {

/**
 * Common interface for all trading strategies.
 *
 * Implementations should encapsulate their own dependencies via
 * constructors and use the provided StrategyManager reference to
 * store or publish calculated values.
 */
class IStrategy {
public:
    virtual ~IStrategy() = default;

    /**
     * Get the name of this strategy.
     */
    virtual std::string getName() const = 0;

    /**
     * Calculate and store strategy values for all stocks and timeframes.
     * Implementations can use any dependencies they captured in their own constructor.
     * @param manager Reference to StrategyManager to store calculated values
     */
    virtual void calculate(orchestrator::strategy::StrategyManager& manager) = 0;
};

} // namespace orchestrator::interfaces::strategy


