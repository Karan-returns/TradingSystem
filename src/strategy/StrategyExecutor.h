#pragma once

#include <vector>

#include "StrategyModels.h"
#include "StrategyRegistry.h"

namespace orchestrator::strategy {

class StrategyManager; // Forward declaration – define elsewhere

/**
 * @brief Executes strategy evaluations requested by higher-level components.
 *
 * StrategyExecutor:
 * - Validates requests
 * - Looks up strategies from StrategyRegistry
 * - Calls IStrategy::calculate using the provided manager
 * - Does not return a value; results are persisted via StrategyManager / storage
 */
class StrategyExecutor {
public:
    /**
     * @brief Construct StrategyExecutor with optional StrategyRegistry reference.
     * @param registry StrategyRegistry instance (defaults to singleton)
     */
    explicit StrategyExecutor(StrategyRegistry* registry = nullptr);

    /**
     * @brief Execute a single strategy request.
     *
     * @param request StrategyRequest describing which strategy and context
     * @param manager StrategyManager used by strategies to store results
     *
     * @throws std::invalid_argument if request is malformed
     * @throws std::runtime_error if strategy not found or execution fails
     */
    void execute_strategy(const StrategyRequest& request, StrategyManager& manager);

    /**
     * @brief Execute multiple strategy requests.
     *
     * @param requests Vector of strategy execution requests
     * @param manager StrategyManager used by all executions
     */
    void execute_strategies(const std::vector<StrategyRequest>& requests, StrategyManager& manager);

private:
    StrategyRegistry* registry_;

    void validate_request(const StrategyRequest& request) const;
};

} // namespace orchestrator::strategy


