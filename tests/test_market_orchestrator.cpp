#include <gtest/gtest.h>
#include "../../src/orchestrator/MarketOrchestrator.h"
#include "../../src/common/MarketWatchParser.h"
#include "../../src/ingestors/pipeline/HistoricDataManager.h"
#include "../../src/strategy/strategies/RSI/RSIStrategy.h"
#include "../../src/ingestors/authenticators/enrich_auth.h"
#include "../../src/ingestors/historic/EnrichMoney_historic.h"
#include "../../src/ingestors/live/EnrichMoney_live.h"
#include "../../src/ingestors/storage/CandleStorage.h"
#include "../../src/storage/Mongo.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <signal.h>
#include <atomic>
#include <cstdlib>
#include <algorithm>
#include <cctype>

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
        // Read authentication parameters from environment variables (or use defaults)
        const char* mobileEnv = std::getenv("ENRICH_MOBILE");
        const char* partnerCodeEnv = std::getenv("ENRICH_PARTNER_CODE");
        const char* partnerChannelEnv = std::getenv("ENRICH_PARTNER_CHANNEL");
        const char* apiKeyEnv = std::getenv("ENRICH_API_KEY");

        const std::string mobile = mobileEnv ? mobileEnv : "8235806738";
        const std::string partnerCode = partnerCodeEnv ? partnerCodeEnv : "OPTIONBASE";
        const std::string partnerChannel = partnerChannelEnv ? partnerChannelEnv : "GUESTWEB";
        const std::string apiKey = apiKeyEnv ? apiKeyEnv : "7eb664aa35ce463cbdf7b7087ab75b89";

        // Authenticate and build EnrichMoney-specific ingestors and storage
        auto authenticator = std::make_shared<orchestrator::ingestor::auth::AuthEnrichMoney>(
            mobile, partnerCode, partnerChannel, apiKey);
        nlohmann::json authJson = authenticator->authenticate();
        ASSERT_FALSE(authJson.empty()) << "Authentication failed: empty response";

        auto mongo = std::make_shared<orchestrator::storage::Mongo>("mongodb://localhost:27017", "trading_terminal");
        auto candleStorage = std::make_shared<orchestrator::ingestor::storage::CandleStorage>(mongo, "candles");

        auto historicIngestor = std::make_shared<orchestrator::ingestor::historic::EnrichMoneyHistoric>(authJson);

        const std::string host = "orca-cs-streaming.enrichmoney.in";
        const std::string port = "8181";
        const std::string path = "/wscs";

        networking::ReconnectConfig reconnectConfig;
        reconnectConfig.enabled = true;
        reconnectConfig.initialDelay = std::chrono::milliseconds(2000);
        reconnectConfig.backoffMultiplier = 1.5;
        reconnectConfig.maxDelay = std::chrono::milliseconds(30000);
        reconnectConfig.maxAttempts = 0;
        reconnectConfig.heartbeatEnabled = true;
        reconnectConfig.heartbeatInterval = std::chrono::milliseconds(30000);
        reconnectConfig.heartbeatMessage = R"({"t":"h"})";

        nlohmann::json initialAuthHeaders = nlohmann::json::object();
        auto liveIngestor = std::make_shared<orchestrator::ingestor::EnrichMoneyIngestor>(
            host, port, path, initialAuthHeaders, reconnectConfig);

        // Create MarketOrchestrator with injected components
        MarketOrchestrator orchestrator(authenticator, historicIngestor, liveIngestor, candleStorage);

        // Get CSV filename from environment or use default
        const char* csvFileEnv = std::getenv("MARKET_WATCH_CSV");
        std::string csvFilename = csvFileEnv ? csvFileEnv : "test_market_watch.csv";

        // Parse CSV and filter for reliance stock only
        auto entries = parseMarketWatchCSV(csvFilename);
        ASSERT_GE(entries.size(), 1u) << "Need at least 1 symbol in market watch CSV";

        std::vector<StockSymbol> stocks;
        stocks.reserve(1);
        
        // Helper function for case-insensitive comparison
        auto toLower = [](const std::string& str) {
            std::string result = str;
            std::transform(result.begin(), result.end(), result.begin(), ::tolower);
            return result;
        };
        
        // Filter for reliance stock only
        for (const auto& entry : entries) {
            const auto& key = entry.first;  // "EXCHANGE|TOKENID"
            const auto& ticker = entry.second;
            
            // Check if ticker contains "reliance" (case-insensitive)
            if (toLower(ticker).find("reliance") == std::string::npos) {
                continue;
            }

            auto pipePos = key.find('|');
            if (pipePos == std::string::npos) {
                continue;
            }
            std::string exchange = key.substr(0, pipePos);
            std::string tokenId = key.substr(pipePos + 1);
            stocks.emplace_back(exchange, tokenId, ticker);
            break; // Only take the first reliance stock found
        }

        ASSERT_EQ(stocks.size(), 1u) << "Failed to find reliance stock in CSV";
        
        std::cout << "Starting EnrichMoney pipeline with reliance stock..." << std::endl;
        std::cout << "CSV File: " << csvFilename << std::endl;
        std::cout << "Configuration will be read from environment variables or use defaults\n\n";
        
        // Run the pipeline with only reliance stock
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

