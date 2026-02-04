#pragma once

namespace orchestrator::strategy {

/**
 * @brief Placeholder StrategyManager implementation.
 *
 * Strategies receive a reference to this manager in their calculate() method.
 * It can be extended later to expose shared state, storage access, etc.
 */
class StrategyManager {
public:
    StrategyManager() = default;
};

} // namespace orchestrator::strategy


