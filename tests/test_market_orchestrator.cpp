#include <gtest/gtest.h>
#include "../../src/orchestrator/MarketOrchestrator.h"
#include "../../src/common/MarketWatchParser.h"
#include "../../src/ingestors/pipeline/HistoricDataManager.h"
#include "../../src/strategy/strategies/RSI/RSIStrategy.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <signal.h>
#include <atomic>
#include <cstdlib>

using namespace orchestrator;
using orchestrator::common::parseMarketWatchCSV;
using orchestrator::ingestor::pipeline::StockSymbol;

// Global flag for graceful shutdown
std::atomic<bool> g_running{true};

void signalHandler(int signal) {
    std::cout << "\nReceived signal " << signal << ", shutting down...\n";
    g_running.store(false);
}

TEST(MarketOrchestratorTest, RunEnrichMoneyPipeline) {
    std::cout << "\n=== Testing MarketOrchestrator::runEnrichMoneyPipeline() ===\n\n";

    try {
        // Get MarketOrchestrator instance
        auto& orchestrator = MarketOrchestrator::getInstance();
        
        // Get CSV filename from environment or use default
        const char* csvFileEnv = std::getenv("MARKET_WATCH_CSV");
        std::string csvFilename = csvFileEnv ? csvFileEnv : "test_market_watch.csv";

        // Parse CSV and build a list of at most 5 stocks
        auto entries = parseMarketWatchCSV(csvFilename);
        ASSERT_GE(entries.size(), 5u) << "Need at least 5 symbols in market watch CSV";

        std::vector<StockSymbol> stocks;
        stocks.reserve(5);
        for (std::size_t i = 0; i < 5 && i < entries.size(); ++i) {
            const auto& key = entries[i].first;  // "EXCHANGE|TOKENID"
            const auto& ticker = entries[i].second;

            auto pipePos = key.find('|');
            if (pipePos == std::string::npos) {
                continue;
            }
            std::string exchange = key.substr(0, pipePos);
            std::string tokenId = key.substr(pipePos + 1);
            stocks.emplace_back(exchange, tokenId, ticker);
        }

        ASSERT_EQ(stocks.size(), 5u) << "Failed to build 5 valid StockSymbol entries from CSV";
        
        std::cout << "Starting EnrichMoney pipeline with 5 stocks..." << std::endl;
        std::cout << "CSV File: " << csvFilename << std::endl;
        std::cout << "Configuration will be read from environment variables or use defaults\n\n";
        
        // Run the pipeline with only the selected 5 stocks
        bool success = orchestrator.runEnrichMoneyPipeline(stocks);
        
        if (!success) {
            std::cerr << "❌ Failed to start pipeline\n";
            FAIL() << "Pipeline failed to start";
        }
        
        std::cout << "✅ Pipeline started successfully!\n";
        std::cout << "Monitoring for 30 seconds...\n\n";
        
        // Monitor for 30 seconds
        int checkCount = 0;
        const int testDurationSeconds = 3000;
        const int totalChecks = testDurationSeconds / 5;
        
        while (checkCount < totalChecks && g_running.load()) {
            std::this_thread::sleep_for(std::chrono::seconds(5));
            checkCount++;
            
            std::cout << "✓ Pipeline running (" << (checkCount * 5) << "s elapsed)\n";

            // Print RSI status for the first stock so we can see when it starts updating
            auto* rsi = orchestrator.getRsiStrategy();
            if (rsi && !stocks.empty()) {
                std::string storageKey = stocks[0].exchange + "|" + stocks[0].tokenId;
                const auto& rsiSeries = rsi->getRsiSeries(storageKey);
                if (!rsiSeries.empty()) {
                    std::cout << "  RSI for " << storageKey
                              << " count=" << rsiSeries.size()
                              << " latest=" << rsiSeries.back() << "\n";
                } else {
                    std::cout << "  RSI for " << storageKey << " not yet computed\n";
                }
            } else {
                std::cout << "  RSI strategy not initialized yet\n";
            }
        }
        
        // Stop the pipeline
        std::cout << "\nStopping pipeline...\n";
        orchestrator.stopPipeline();
        
        std::cout << "✅ Pipeline stopped successfully\n";
        std::cout << "✅ Test completed\n";
        
        // Test passed
        EXPECT_TRUE(success) << "Pipeline test completed successfully";
        
    } catch (const std::exception& e) {
        std::cerr << "❌ Exception in test: " << e.what() << "\n";
        FAIL() << "Exception: " << e.what();
    }
}

int main(int argc, char **argv) {
    // Setup signal handlers for graceful shutdown
    signal(SIGINT, signalHandler);
    signal(SIGTERM, signalHandler);
    
    // Setup logging
    spdlog::set_level(spdlog::level::info);
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] %v");
    
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

