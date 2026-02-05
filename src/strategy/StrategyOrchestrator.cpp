#include "StrategyOrchestrator.h"

#include <stdexcept>

#include <yaml-cpp/yaml.h>

#include "StrategyRegistry.h"
#include "strategies/RSI/RSIStrategy.h"

namespace orchestrator::strategy {

StrategyOrchestrator::StrategyOrchestrator()
    : registry_(&StrategyRegistry::instance()),
      executor_(registry_),
      manager_(std::make_unique<StrategyManager>()) {}

void StrategyOrchestrator::initialize_from_config(
    const YAML::Node& strategiesConfig,
    const std::unordered_map<std::string, CandleMap*>& candlesMap
) {
    if (!strategiesConfig || !strategiesConfig.IsSequence()) {
        throw std::runtime_error(
            "StrategyOrchestrator::initialize_from_config: 'strategies' config must be a sequence");
    }

    requests_.clear();
    strategies_.clear();

    for (const auto& node : strategiesConfig) {
        if (!node.IsMap()) {
            continue;
        }

        // Enabled flag (default: true)
        bool enabled = true;
        if (node["enabled"]) {
            enabled = node["enabled"].as<bool>();
        }
        if (!enabled) {
            continue;
        }

        // Timeframe (default: "1min")
        std::string timeframe = "1min";
        if (node["timeframe"]) {
            timeframe = node["timeframe"].as<std::string>();
        }

        auto it = candlesMap.find(timeframe);
        if (it == candlesMap.end() || it->second == nullptr) {
            throw std::runtime_error(
                "StrategyOrchestrator::initialize_from_config: no candle map for timeframe '" + timeframe + "'");
        }

        // Construct the concrete strategy via factory
        auto strategy = orchestrator::factory::StrategyFactory::create_strategy(
            node,
            *it->second,
            timeframe
        );

        if (!strategy) {
            continue;
        }

        // Register in registry using its logical name
        registry_->register_strategy(strategy);

        // Build request for executor – use strategy's name to match registry key
        StrategyRequest req;
        req.name = strategy->getName();
        req.context.timeframe = timeframe;
        requests_.push_back(std::move(req));

        strategies_.push_back(std::move(strategy));
    }
}

void StrategyOrchestrator::start_all() {
    if (requests_.empty()) {
        return;
    }
    if (!manager_) {
        manager_ = std::make_unique<StrategyManager>();
    }
    executor_.execute_strategies(requests_, *manager_);
}

orchestrator::strategies::RSIStrategy* StrategyOrchestrator::getRsiStrategy() const {
    for (const auto& s : strategies_) {
        if (!s) {
            continue;
        }
        auto* rsi = dynamic_cast<orchestrator::strategies::RSIStrategy*>(s.get());
        if (rsi) {
            return rsi;
        }
    }
    return nullptr;
}

} // namespace orchestrator::strategy




