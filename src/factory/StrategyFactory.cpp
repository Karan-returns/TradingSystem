#include "StrategyFactory.h"

#include <stdexcept>
#include <chrono>
#include <algorithm>
#include <yaml-cpp/yaml.h>

// Strategy implementations
#include "../strategy/strategies/RSI/RSIStrategy.h"

namespace orchestrator::factory {

std::shared_ptr<interfaces::strategy::IStrategy>
StrategyFactory::create_strategy(const YAML::Node &config,
                                 CandleMap& candles,
                                 const std::string& timeframe) {
  if (!config.IsMap() && !config.IsDefined()) {
    throw std::runtime_error("StrategyFactory::create_strategy: config must be a map");
  }

  if (!config["type"]) {
    throw std::runtime_error("StrategyFactory::create_strategy: config must contain 'type' field");
  }

  std::string type = config["type"].as<std::string>();
  YAML::Node strategyConfig = config["config"];

  // Convert to lowercase for case-insensitive matching
  std::transform(type.begin(), type.end(), type.begin(), ::tolower);

  if (type == "rsi") {
    // Extract RSI-specific parameters
    int period = 14; // default
    int intervalMs = 60000; // default 1 minute

    if (strategyConfig && strategyConfig["period"]) {
      period = strategyConfig["period"].as<int>();
    }
    if (strategyConfig && strategyConfig["interval_ms"]) {
      intervalMs = strategyConfig["interval_ms"].as<int>();
    }

    return std::make_shared<orchestrator::strategies::RSIStrategy>(
        candles,
        timeframe,
        period,
        std::chrono::milliseconds(intervalMs)
    );
  }
  // Add more strategy types here as they are implemented
  // else if (type == "atr") { ... }
  // else if (type == "sma") { ... }
  // else if (type == "ema") { ... }
  // else if (type == "bollingerbands") { ... }
  // else if (type == "stochasticoscillator") { ... }
  // else if (type == "pivotindicator") { ... }

  throw std::runtime_error("StrategyFactory::create_strategy: unknown strategy type '" + type + "'");
}

std::vector<std::shared_ptr<interfaces::strategy::IStrategy>>
StrategyFactory::create_strategies(const YAML::Node &config,
                                    const std::unordered_map<std::string, CandleMap*>& candlesMap) {
  std::vector<std::shared_ptr<interfaces::strategy::IStrategy>> strategies;

  if (!config.IsSequence()) {
    throw std::runtime_error("StrategyFactory::create_strategies: config must be a sequence");
  }

  for (const auto& strategyNode : config) {
    if (!strategyNode.IsMap()) {
      continue; // Skip invalid entries
    }

    // Get timeframe, default to "1min" if not specified
    std::string timeframe = "1min";
    if (strategyNode["timeframe"]) {
      timeframe = strategyNode["timeframe"].as<std::string>();
    }

    // Find the corresponding candle map
    auto it = candlesMap.find(timeframe);
    if (it == candlesMap.end() || it->second == nullptr) {
      throw std::runtime_error("StrategyFactory::create_strategies: no candle map found for timeframe '" + timeframe + "'");
    }

    // Create the strategy
    auto strategy = create_strategy(strategyNode, *(it->second), timeframe);
    strategies.push_back(strategy);
  }

  return strategies;
}

} // namespace orchestrator::factory

