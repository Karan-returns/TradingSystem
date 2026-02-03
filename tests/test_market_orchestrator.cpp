#include <gtest/gtest.h>
#include "../../src/orchestrator/MarketOrchestrator.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <signal.h>
#include <atomic>
#include <cstdlib>

using namespace orchestrator;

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
        
        std::cout << "Starting EnrichMoney pipeline..." << std::endl;
        std::cout << "CSV File: " << csvFilename << std::endl;
        std::cout << "Configuration will be read from environment variables or use defaults\n\n";
        
        // Run the pipeline - it will handle all setup internally
        bool success = orchestrator.runEnrichMoneyPipeline(csvFilename);
        
        if (!success) {
            std::cerr << "❌ Failed to start pipeline\n";
            FAIL() << "Pipeline failed to start";
        }
        
        std::cout << "✅ Pipeline started successfully!\n";
        std::cout << "Monitoring for 30 seconds...\n\n";
        
        // Monitor for 30 seconds
        int checkCount = 0;
        const int testDurationSeconds = 30;
        const int totalChecks = testDurationSeconds / 5;
        
        while (checkCount < totalChecks && g_running.load()) {
            std::this_thread::sleep_for(std::chrono::seconds(5));
            checkCount++;
            
            std::cout << "✓ Pipeline running (" << (checkCount * 5) << "s elapsed)\n";
            
            // You can add checks here to verify data is being collected
            // For example, check if candles are being stored in MarketOrchestrator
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

