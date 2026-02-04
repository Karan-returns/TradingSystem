#include "StrategyRegistry.h"

#include <mutex>
#include <stdexcept>

namespace orchestrator::strategy {

StrategyRegistry& StrategyRegistry::instance() {
    static StrategyRegistry registry;
    return registry;
}

void StrategyRegistry::register_strategy(std::shared_ptr<interfaces::strategy::IStrategy> strategy) {
    if (!strategy) {
        throw std::invalid_argument("StrategyRegistry::register_strategy: strategy must not be null");
    }

    const std::string name = strategy->getName();
    if (name.empty()) {
        throw std::invalid_argument("StrategyRegistry::register_strategy: strategy name must not be empty");
    }

    std::unique_lock lock(mutex_);
    if (strategies_.find(name) != strategies_.end()) {
        throw std::runtime_error("StrategyRegistry::register_strategy: strategy with name '" + name + "' already registered");
    }

    strategies_.emplace(name, std::move(strategy));

    // Basic metadata; can be overridden/extended via config later
    StrategyMetadata meta;
    meta.name = name;
    meta.type = name;
    meta.enabled = true;
    meta.description = "";
    metadata_.emplace(name, std::move(meta));
}

void StrategyRegistry::register_from_config(const YAML::Node& config) {
    // YAML-based configuration is not implemented in this build configuration.
    // This stub exists to keep the interface stable without requiring yaml-cpp.
    (void)config;
}

std::shared_ptr<interfaces::strategy::IStrategy> StrategyRegistry::get_strategy(const std::string& name) const {
    std::shared_lock lock(mutex_);
    auto it = strategies_.find(name);
    if (it == strategies_.end()) {
        return nullptr;
    }
    return it->second;
}

bool StrategyRegistry::has_strategy(const std::string& name) const {
    std::shared_lock lock(mutex_);
    return strategies_.find(name) != strategies_.end();
}

std::vector<std::string> StrategyRegistry::list_strategies() const {
    std::shared_lock lock(mutex_);
    std::vector<std::string> names;
    names.reserve(strategies_.size());
    for (const auto& [name, _] : strategies_) {
        names.push_back(name);
    }
    return names;
}

std::vector<StrategyMetadata> StrategyRegistry::get_strategy_metadata() const {
    std::shared_lock lock(mutex_);
    std::vector<StrategyMetadata> result;
    result.reserve(metadata_.size());
    for (const auto& [_, meta] : metadata_) {
        result.push_back(meta);
    }
    return result;
}

void StrategyRegistry::clear() {
    std::unique_lock lock(mutex_);
    strategies_.clear();
    metadata_.clear();
}

} // namespace orchestrator::strategy


