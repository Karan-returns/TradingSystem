#include "StrategyExecutor.h"

#include <stdexcept>

#include "../interfaces/strategies/IStrategy.h"

namespace orchestrator::strategy {

StrategyExecutor::StrategyExecutor(StrategyRegistry* registry)
    : registry_(registry ? registry : &StrategyRegistry::instance()) {}

void StrategyExecutor::execute_strategy(const StrategyRequest& request, StrategyManager& manager) {
    validate_request(request);

    if (!registry_) {
        throw std::runtime_error("StrategyExecutor::execute_strategy: registry is null");
    }

    auto strategy = registry_->get_strategy(request.name);
    if (!strategy) {
        throw std::runtime_error("StrategyExecutor::execute_strategy: strategy '" + request.name + "' not found");
    }

    // For now we ignore StrategyExecutionContext; concrete strategies can
    // read any required data via StrategyManager.
    (void)request.context;

    strategy->calculate(manager);
}

void StrategyExecutor::execute_strategies(const std::vector<StrategyRequest>& requests, StrategyManager& manager) {
    for (const auto& req : requests) {
        execute_strategy(req, manager);
    }
}

void StrategyExecutor::validate_request(const StrategyRequest& request) const {
    if (request.name.empty()) {
        throw std::invalid_argument("StrategyExecutor::validate_request: strategy name must not be empty");
    }
}

} // namespace orchestrator::strategy


