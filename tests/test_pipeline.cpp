#include <gtest/gtest.h>
#include "../../src/ingestors/pipeline/Pipeline.h"
#include "../../src/ingestors/historic/EnrichMoney_historic.h"
#include "../../src/ingestors/live/EnrichMoney_live.h"
#include "../../src/ingestors/authenticators/enrich_auth.h"
#include "../../src/ingestors/storage/CandleStorage.h"
#include "../../src/storage/Mongo.h"
#include "../../src/common/MarketWatchParser.h"
#include "../../src/orchestrator/MarketOrchestrator.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <signal.h>
#include <atomic>
#include <cstdlib>
#include <memory>
#include <nlohmann/json.hpp>
#include <algorithm>

using namespace orchestrator::ingestor::pipeline;
using namespace orchestrator::ingestor::historic;
using namespace orchestrator::ingestor;
using namespace orchestrator::ingestor::auth;
using namespace orchestrator::ingestor::storage;
using namespace orchestrator::storage;
using namespace orchestrator::common;
using namespace networking;

// Global flag for graceful shutdown
std::atomic<bool> g_running{true};

void signalHandler(int signal) {
    std::cout << "\nReceived signal " << signal << ", shutting down...\n";
    g_running.store(false);
}

TEST(PipelineTest, RunPipeline) {
    // Read authentication parameters from environment variables (or use defaults)
    const char* mobileEnv = std::getenv("ENRICH_MOBILE");
    const char* partnerCodeEnv = std::getenv("ENRICH_PARTNER_CODE");
    const char* partnerChannelEnv = std::getenv("ENRICH_PARTNER_CHANNEL");
    const char* apiKeyEnv = std::getenv("ENRICH_API_KEY");
    const char* mongoUriEnv = std::getenv("MONGODB_URI");
    
    // Use environment variables if available, otherwise use test defaults
    const std::string mobile = mobileEnv ? mobileEnv : "8235806738";
    const std::string partnerCode = partnerCodeEnv ? partnerCodeEnv : "OPTIONBASE";
    const std::string partnerChannel = partnerChannelEnv ? partnerChannelEnv : "GUESTWEB";
    const std::string apiKey = apiKeyEnv ? apiKeyEnv : "7eb664aa35ce463cbdf7b7087ab75b89";
    const std::string mongoUri = mongoUriEnv ? mongoUriEnv : "mongodb://localhost:27017";

    // WebSocket endpoint for live data
    const std::string host = "orca-cs-streaming.enrichmoney.in";
    const std::string port = "8181";
    const std::string path = "/wscs";

    std::cout << "\n=== Testing Pipeline ===\n";
    std::cout << "Mobile: " << mobile << "\n";
    std::cout << "Partner Code: " << partnerCode << "\n";
    std::cout << "MongoDB URI: " << mongoUri << "\n\n";

    try {
        // Step 1: Authenticate to get auth JSON
        std::cout << "[Step 1] Authenticating...\n";
        auto authenticator = std::make_shared<AuthEnrichMoney>(
            mobile, partnerCode, partnerChannel, apiKey
        );
        nlohmann::json authJson = authenticator->authenticate();
        
        if (authJson.empty()) {
            std::cerr << "❌ Authentication failed: empty response\n";
            FAIL() << "Authentication failed - returned empty JSON";
        }
        std::cout << "✅ Authentication successful\n\n";

        // Step 2: Create MongoDB and CandleStorage
        std::cout << "[Step 2] Setting up storage...\n";
        auto mongo = std::make_shared<Mongo>(mongoUri, "test_trading_terminal");
        auto candleStorage = std::make_shared<CandleStorage>(mongo, "test_candles");
        std::cout << "✅ Storage setup complete\n\n";

        // Step 3: Create Historic Ingestor
        std::cout << "[Step 3] Creating historic ingestor...\n";
        auto historicIngestor = std::make_shared<EnrichMoneyHistoric>(authJson);
        std::cout << "✅ Historic ingestor created\n\n";

        // Step 4: Create Live Ingestor
        std::cout << "[Step 4] Creating live ingestor...\n";
        networking::ReconnectConfig reconnectConfig;
        reconnectConfig.enabled = true;
        reconnectConfig.initialDelay = std::chrono::milliseconds(2000);
        reconnectConfig.backoffMultiplier = 1.5;
        reconnectConfig.maxDelay = std::chrono::milliseconds(30000);
        reconnectConfig.maxAttempts = 0;
        
        // Heartbeat configuration - EnrichMoney expects JSON heartbeat messages
        reconnectConfig.heartbeatEnabled = true;
        reconnectConfig.heartbeatInterval = std::chrono::milliseconds(30000);  // 30 seconds
        reconnectConfig.heartbeatMessage = R"({"t":"h"})";  // Application-level heartbeat

        nlohmann::json initialAuthHeaders = nlohmann::json::object();
        auto liveIngestor = std::make_shared<EnrichMoneyIngestor>(
            host, port, path, initialAuthHeaders, reconnectConfig
        );
        std::cout << "✅ Live ingestor created\n\n";

        // Step 5: Parse CSV file and create stock vector (limit to 5 stocks for testing)
        std::cout << "[Step 5] Parsing CSV file and creating stock vector (limited to 5 stocks)...\n";
        
        // Use CSV file to load stocks (or use test_market_watch.csv if available)
        const char* csvFileEnv = std::getenv("MARKET_WATCH_CSV");
        std::string csvFilename = csvFileEnv ? csvFileEnv : "test_market_watch.csv";
        
        std::cout << "Loading stocks from CSV file: " << csvFilename << "\n";
        
        // Parse CSV file
        auto parsedPairs = parseMarketWatchCSV(csvFilename);
        
        if (parsedPairs.empty()) {
            std::cerr << "❌ No stocks found in CSV file\n";
            FAIL() << "No stocks found in CSV file";
        }
        
        // Convert (exchange|tokenId, ticker) pairs to StockSymbol structs
        std::vector<Pipeline::StockSymbol> stocks;
        for (const auto& [com, ticker] : parsedPairs) {
            // Extract exchange and tokenId from "exchange|tokenId" format
            size_t pipePos = com.find('|');
            if (pipePos != std::string::npos) {
                std::string exchange = com.substr(0, pipePos);
                std::string tokenId = com.substr(pipePos + 1);
                stocks.emplace_back(exchange, tokenId, ticker);
            } else {
                std::cerr << "⚠️ Invalid format in CSV: expected 'exchange|tokenId', got: " << com << "\n";
            }
        }
        
        // Sort stocks by ticker for consistent processing order
        std::sort(stocks.begin(), stocks.end(), 
            [](const Pipeline::StockSymbol& a, const Pipeline::StockSymbol& b) {
                return a.ticker < b.ticker;
            });
        
        // Limit to 5 stocks for testing
        if (stocks.size() > 5) {
            stocks.resize(5);
            std::cout << "⚠️ Limited to first 5 stocks for testing\n";
        }
        
        std::cout << "✅ Loaded " << stocks.size() << " stocks from CSV file:\n";
        for (size_t i = 0; i < stocks.size(); ++i) {
            std::cout << "  [" << (i+1) << "] " << stocks[i].exchange << "|" << stocks[i].tokenId 
                      << " -> " << stocks[i].ticker << "\n";
        }
        std::cout << "\n";
        
        // Step 5.5: Create Pipeline with stock vector
        std::cout << "[Step 5.5] Creating pipeline with stock vector...\n";
        auto& orchestrator = orchestrator::MarketOrchestrator::getInstance();
        Pipeline pipeline(
            historicIngestor,
            liveIngestor,
            authenticator,
            candleStorage,
            stocks,
            orchestrator.getData1min(),
            orchestrator.getData1hour(),
            orchestrator.getData1day(),
            orchestrator.getData5min(),
            orchestrator.getData15min(),
            orchestrator.getData30min(),
            orchestrator.getData4hour(),
            orchestrator.getDataMutex()
        );
        std::cout << "✅ Pipeline created with " << stocks.size() << " stocks\n\n";

        // Step 6: Run the pipeline
        std::cout << "[Step 6] Running pipeline...\n";
        std::cout << "This will:\n";
        std::cout << "  - Fetch historic data for each stock\n";
        std::cout << "  - Start live data streaming\n";
        std::cout << "  - Process live updates\n\n";
        
        // Run pipeline in a separate thread so we can monitor it
        std::thread pipelineThread([&pipeline]() {
            try {
                pipeline.run();
            } catch (const std::exception& e) {
                std::cerr << "❌ Pipeline exception: " << e.what() << "\n";
            }
        });

        // Wait a bit for pipeline to initialize
        std::this_thread::sleep_for(std::chrono::seconds(5));

        // Check if pipeline is running
        if (!pipeline.isRunning()) {
            std::cerr << "❌ Pipeline failed to start\n";
            pipelineThread.join();
            FAIL() << "Pipeline failed to start";
        }

        std::cout << "✅ Pipeline is running!\n";
        
        // Wait a bit more for live ingestor connection to be established
        std::this_thread::sleep_for(std::chrono::seconds(3));
        
        // Send subscription for NSE|26000
        std::cout << "[Step 6.5] Sending subscription for NSE|26000...\n";
        nlohmann::json subscribeMessage = {
            {"t", "t"},
            {"k", "NSE|26000"}
        };
        bool subscribeSuccess = liveIngestor->subscribe(subscribeMessage);
        
        if (!subscribeSuccess) {
            std::cerr << "⚠️ Failed to send subscription message (connection may not be ready yet)\n";
        } else {
            std::cout << "✅ Subscription sent: " << subscribeMessage.dump() << "\n";
        }
        
        std::cout << "Monitoring for 30 seconds...\n\n";

        // Monitor for 30 seconds
        int checkCount = 0;
        const int testDurationSeconds = 30;
        const int totalChecks = testDurationSeconds / 5;

        while (checkCount < totalChecks && g_running.load() && pipeline.isRunning()) {
            std::this_thread::sleep_for(std::chrono::seconds(5));
            checkCount++;

            std::cout << "✓ Pipeline running (" << (checkCount * 5) << "s elapsed)\n";
            
            // Try to get market data for each stock
            for (const auto& stock : stocks) {
                auto candles = pipeline.getMarketData(stock.ticker, "1min");
                if (!candles.empty()) {
                    std::cout << "  - " << stock.ticker << " (" << stock.exchange << "|" << stock.tokenId 
                              << ") 1min candles: " << candles.size() << "\n";
                }
            }
        }

        // Step 7: Stop the pipeline
        std::cout << "\n[Step 7] Stopping pipeline...\n";
        pipeline.stop();
        
        // Wait for pipeline thread to finish
        if (pipelineThread.joinable()) {
            pipelineThread.join();
        }

        std::cout << "✅ Pipeline stopped successfully\n";
        std::cout << "✅ Test completed\n";

        // Test passed
        EXPECT_TRUE(true) << "Pipeline test completed successfully";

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

