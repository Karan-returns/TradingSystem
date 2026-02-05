#pragma once

#include "../interfaces/strategies/IStrategy.h"
#include <memory>
#include <unordered_map>
#include <vector>
#include <string>

#include "../common/Candle.h"

namespace YAML {
class Node;
} // namespace YAML

namespace orchestrator::factory {

/**
 * @brief Static factory class for creating strategy instances from YAML config.
 *
 * Each factory method reads the "type" field from the config node and
 * instantiates the appropriate concrete implementation.
 */
class StrategyFactory {
public:
  using CandleMap = std::unordered_map<std::string, std::vector<orchestrator::common::Candle>>;

  /**
   * @brief Create a strategy from config.
   * @param config YAML node containing "type" and optional "config" sections.
   * @param candles Reference to candle map for the strategy's timeframe.
   * @param timeframe Human-readable timeframe label (e.g. "1min", "5min").
   * @return Shared pointer to IStrategy implementation.
   * @throws std::runtime_error for unknown strategy types or invalid config.
   */
  static std::shared_ptr<interfaces::strategy::IStrategy>
  create_strategy(const YAML::Node &config, 
                 CandleMap& candles,
                 const std::string& timeframe);

  /**
   * @brief Create multiple strategies from a YAML config list.
   * @param config YAML node containing a list of strategy configurations.
   * @param candlesMap Map of timeframe strings to candle map references.
   * @return Vector of shared pointers to IStrategy implementations.
   */
  static std::vector<std::shared_ptr<interfaces::strategy::IStrategy>>
  create_strategies(const YAML::Node &config,
                    const std::unordered_map<std::string, CandleMap*>& candlesMap);
};

} // namespace orchestrator::factory

