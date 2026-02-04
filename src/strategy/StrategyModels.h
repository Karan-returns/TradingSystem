#pragma once

#include <string>

namespace orchestrator::strategy {

/**
 * @brief Context in which a strategy is executed.
 *
 * Extend this struct with whatever information strategies need to know
 * (symbols, timeframes, account, etc.).
 */
struct StrategyExecutionContext {
    std::string symbol;
    std::string timeframe;
    // Add more fields as needed (e.g., account, session id, etc.)
};

/**
 * @brief Request to execute a particular strategy.
 */
struct StrategyRequest {
    std::string name;                 // Strategy name (IStrategy::getName())
    StrategyExecutionContext context; // Execution context
    // Add optional parameters/overrides here if needed
};

/**
 * @brief Metadata describing a registered strategy.
 */
struct StrategyMetadata {
    std::string name;
    std::string type;
    bool enabled{true};
    std::string description;
};

} // namespace orchestrator::strategy


