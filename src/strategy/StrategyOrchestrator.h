#pragma once

#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "StrategyExecutor.h"
#include "StrategyManager.h"
#include "StrategyModels.h"

#include "../interfaces/strategies/IStrategy.h"
#include "../factory/StrategyFactory.h"

namespace YAML {
class Node;
} // namespace YAML

namespace orchestrator::strategies {
class RSIStrategy;
} // namespace orchestrator::strategies

namespace orchestrator::strategy {

/**
 * @brief High-level orchestrator for trading strategies.
 *
 * Responsibilities:
 * - Load strategy configurations from YAML
 * - Use StrategyFactory to construct concrete strategies
 * - Register strategies in StrategyRegistry
 * - Execute configured strategies via StrategyExecutor
 */
class StrategyOrchestrator {
public:
    using CandleMap = orchestrator::factory::StrategyFactory::CandleMap;

    StrategyOrchestrator();
    ~StrategyOrchestrator() = default;

    /**
     * @brief Initialize strategies from YAML configuration.
     *
     * Expected YAML fragment:
     *
     * strategies:
     *   - name: RSI_1min
     *     type: rsi
     *     timeframe: 1min
     *     enabled: true
     *     config:
     *       period: 14
     *       interval_ms: 60000
     *
     * @param strategiesConfig YAML node corresponding to the "strategies" sequence.
     * @param candlesMap Mapping from timeframe string (e.g. "1min") to candle maps.
     */
    void initialize_from_config(
        const YAML::Node& strategiesConfig,
        const std::unordered_map<std::string, CandleMap*>& candlesMap
    );

    /**
     * @brief Execute all configured strategies once.
     *
     * For long-running / background strategies (like RSI), this will typically
     * start their internal worker threads.
     */
    void start_all();

    /**
     * @brief Convenience accessor for the RSI strategy instance, if configured.
     *
     * Primarily used by tests to inspect internal RSI state.
     *
     * @return Pointer to RSIStrategy if present, otherwise nullptr.
     */
    orchestrator::strategies::RSIStrategy* getRsiStrategy() const;

private:
    StrategyRegistry* registry_;
    StrategyExecutor executor_;
    std::unique_ptr<StrategyManager> manager_;

    std::vector<StrategyRequest> requests_;

    // Keep shared ownership of strategies we construct so their lifetimes
    // are not tied solely to the registry.
    std::vector<std::shared_ptr<interfaces::strategy::IStrategy>> strategies_;
};

} // namespace orchestrator::strategy




