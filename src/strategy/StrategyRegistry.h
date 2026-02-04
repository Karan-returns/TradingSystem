#pragma once

#include <memory>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "../interfaces/strategies/IStrategy.h"
#include "StrategyModels.h"

namespace YAML {
class Node;
} // namespace YAML

namespace orchestrator::strategy {

/**
 * @brief Thread-safe singleton registry for managing trading strategies.
 *
 * Responsible for:
 * - Registering concrete strategy implementations
 * - Providing lookup by name
 * - Exposing simple metadata for discovery / UI
 */
class StrategyRegistry {
public:
    /**
     * @brief Get the singleton instance of StrategyRegistry.
     */
    static StrategyRegistry& instance();

    /**
     * @brief Register a strategy instance.
     *
     * The strategy name used as key is taken from IStrategy::getName().
     *
     * @throws std::runtime_error if a strategy with the same name already exists.
     */
    void register_strategy(std::shared_ptr<interfaces::strategy::IStrategy> strategy);

    /**
     * @brief Register strategies from YAML configuration.
     *
     * Expected YAML format (example):
     * strategies:
     *   - name: ATR
     *     type: atr
     *     enabled: true
     *     description: "Average True Range strategy"
     *
     * Concrete construction from type + config is intentionally left
     * unimplemented here; this function can be extended later.
     */
    void register_from_config(const YAML::Node& config);

    /**
     * @brief Get a strategy instance by name.
     *
     * @return Shared pointer to strategy, or nullptr if not found.
     */
    std::shared_ptr<interfaces::strategy::IStrategy> get_strategy(const std::string& name) const;

    /**
     * @brief Check if a strategy with the given name is registered.
     */
    bool has_strategy(const std::string& name) const;

    /**
     * @brief Get a list of all registered strategy names.
     */
    std::vector<std::string> list_strategies() const;

    /**
     * @brief Get metadata for all registered strategies.
     */
    std::vector<StrategyMetadata> get_strategy_metadata() const;

    /**
     * @brief Clear all registered strategies (primarily for testing).
     */
    void clear();

private:
    StrategyRegistry() = default;
    ~StrategyRegistry() = default;
    StrategyRegistry(const StrategyRegistry&) = delete;
    StrategyRegistry& operator=(const StrategyRegistry&) = delete;

    // Thread-safe storage: shared_mutex allows concurrent reads, exclusive writes
    mutable std::shared_mutex mutex_;
    std::unordered_map<std::string, std::shared_ptr<interfaces::strategy::IStrategy>> strategies_;
    std::unordered_map<std::string, StrategyMetadata> metadata_;
};

} // namespace orchestrator::strategy


