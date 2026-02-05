#include <gtest/gtest.h>

#include "orchestrator/MarketOrchestrator.h"
#include "strategy/strategies/RSI/RSIStrategy.h"

#include <chrono>
#include <thread>
using orchestrator::MarketOrchestrator;

TEST(RSIPipelineTest, RunMarketOrchestratorWithRSIStrategy) {
    auto& orchestrator = MarketOrchestrator::getInstance();

    // Run full EnrichMoney pipeline (uses default or env CSV and config)
    bool success = orchestrator.runEnrichMoneyPipeline("test_market_watch.csv");
    ASSERT_TRUE(success) << "Failed to start EnrichMoney pipeline with RSI strategy";

    // Let the pipeline and RSI strategy run briefly
    std::this_thread::sleep_for(std::chrono::seconds(5));

    // If desired, we could add assertions here once RSI values are exposed via the orchestrator.

    orchestrator.stopPipeline();
}

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}


