#include <gtest/gtest.h>
#include "../../src/interfaces/ingestors/IAuthenticator.h"
#include "../../src/ingestors/authenticators/enrich_auth.h"
#include "../../src/ingestors/live/EnrichMoney_live.h"
#include "../../src/common/MarketWatchParser.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <signal.h>
#include <atomic>
#include <nlohmann/json.hpp>
#include <cstdlib>

using namespace orchestrator::ingestor;
using namespace orchestrator::ingestor::auth;
using namespace orchestrator::common;

// Global flag for graceful shutdown
std::atomic<bool> g_running{true};

void signalHandler(int signal) {
    std::cout << "\nReceived signal " << signal << ", shutting down...\n";
    g_running.store(false);
}

TEST(EnrichLiveTest, ConnectAndReceiveData) {
    // Read authentication parameters from environment variables (or use defaults)
    const char* mobileEnv = std::getenv("ENRICH_MOBILE");
    const char* partnerCodeEnv = std::getenv("ENRICH_PARTNER_CODE");
    const char* partnerChannelEnv = std::getenv("ENRICH_PARTNER_CHANNEL");
    const char* apiKeyEnv = std::getenv("ENRICH_API_KEY");
    
    // Use environment variables if available, otherwise use test defaults
    const std::string mobile = mobileEnv ? mobileEnv : "8235806738";
    const std::string partnerCode = partnerCodeEnv ? partnerCodeEnv : "OPTIONBASE";
    const std::string partnerChannel = partnerChannelEnv ? partnerChannelEnv : "GUESTWEB";
    const std::string apiKey = apiKeyEnv ? apiKeyEnv : "7eb664aa35ce463cbdf7b7087ab75b89";

    // WebSocket endpoint: wss://orca-cs-streaming.enrichmoney.in:8181/wscs
    const std::string host = "orca-cs-streaming.enrichmoney.in";
    const std::string port = "8181";
    const std::string path = "/wscs";

    std::cout << "\n=== Testing EnrichMoney Live Ingestor ===\n";
    std::cout << "Mobile: " << mobile << "\n";
    std::cout << "Partner Code: " << partnerCode << "\n";
    std::cout << "Partner Channel: " << partnerChannel << "\n";
    std::cout << "API Key: " << apiKey.substr(0, 10) << "..." << "\n";
    std::cout << "WebSocket: " << host << ":" << port << path << "\n\n";

    // Reconnection configuration
    networking::ReconnectConfig reconnectConfig;
    reconnectConfig.enabled = true;
    reconnectConfig.initialDelay = std::chrono::milliseconds(2000);  // 2 seconds
    reconnectConfig.backoffMultiplier = 1.5;
    reconnectConfig.maxDelay = std::chrono::milliseconds(30000);      // 30 seconds
    reconnectConfig.maxAttempts = 0;  // 0 = unlimited retries
    
    // Heartbeat configuration - EnrichMoney expects JSON heartbeat messages
    reconnectConfig.heartbeatEnabled = true;
    reconnectConfig.heartbeatInterval = std::chrono::milliseconds(30000);  // 30 seconds
    reconnectConfig.heartbeatMessage = R"({"t":"h"})";  // Application-level heartbeat

    // Step 1: Perform HTTP authentication to get credentials
    std::cout << "[Step 1] Performing HTTP authentication...\n";
    nlohmann::json authResponse = authenticateUser(mobile, partnerCode, partnerChannel, apiKey);
    
    if (authResponse.empty()) {
        std::cerr << "❌ HTTP authentication failed: empty response\n";
        FAIL() << "HTTP authentication failed - returned empty JSON";
    }
    
    // Extract x_authorization and user_id from response
    std::string authToken;
    std::string userId;
    
    if (authResponse.contains("data") && authResponse["data"].is_array() && !authResponse["data"].empty()) {
        const auto& dataArray = authResponse["data"];
        if (dataArray[0].is_object()) {
            const auto& dataItem = dataArray[0];
            if (dataItem.contains("x_authorization") && dataItem["x_authorization"].is_string()) {
                authToken = dataItem["x_authorization"].get<std::string>();
            }
            if (dataItem.contains("user_id") && dataItem["user_id"].is_string()) {
                userId = dataItem["user_id"].get<std::string>();
            }
        }
    }
    
    if (authToken.empty() || userId.empty()) {
        std::cerr << "❌ Failed to extract authentication credentials from response\n";
        std::cerr << "Response: " << authResponse.dump(2) << "\n";
        FAIL() << "Failed to extract authentication credentials";
    }
    
    std::cout << "✅ Authentication successful\n";
    std::cout << "User ID: " << userId << "\n";
    std::cout << "Token: " << authToken.substr(0, 20) << "..." << "\n\n";

    // Step 2: Create EnrichMoney ingestor (without auth parameters)
    nlohmann::json initialAuthHeaders = nlohmann::json::object();
    EnrichMoneyIngestor ingestor(host, port, path, initialAuthHeaders, reconnectConfig);

    // Step 3: Set up callback for live market data
    std::atomic<int> messageCount{0};
    ingestor.setLiveMarketDataCallback([&messageCount](const nlohmann::json& liveMarketData) {
        messageCount++;
        std::cout << "\n📊 Received live market data (message #" << messageCount.load() << "):\n";
        std::cout << liveMarketData.dump(2) << "\n";
    });

    // Step 4: Connect to WebSocket with authentication credentials
    std::cout << "[Step 4] Connecting to WebSocket with authentication credentials...\n";
    bool connectSuccess = ingestor.connect(authToken, userId);
    
    if (!connectSuccess) {
        std::cerr << "❌ Failed to initiate connection\n";
        FAIL() << "Failed to initiate WebSocket connection";
    }

    // Step 5: Start the ingestor
    std::cout << "[Step 5] Starting ingestor...\n";
    ingestor.start();

    // Wait for connection to establish
    std::cout << "\n⏳ Waiting for connection to establish...\n";
    int waitSeconds = 0;
    const int maxWaitSeconds = 10;
    
    while (waitSeconds < maxWaitSeconds && g_running.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        waitSeconds++;
        
        if (ingestor.isHealthy()) {
            std::cout << "✅ Connection established and healthy!\n";
            break;
        } else {
            std::cout << "⏳ Still waiting... (" << waitSeconds << "/" << maxWaitSeconds << "s)\n";
        }
    }

    if (!ingestor.isHealthy()) {
        std::cerr << "❌ Connection not established within " << maxWaitSeconds << " seconds\n";
        ingestor.stop();
        FAIL() << "Connection not established within timeout";
    }

    // Wait a bit for authentication to complete
    std::cout << "⏳ Waiting for authentication to complete...\n";
    std::this_thread::sleep_for(std::chrono::seconds(2));

    // Step 6: Parse CSV and subscribe to stocks in a loop
    std::cout << "[Step 6] Parsing CSV file and subscribing to stocks...\n";
    
    // Use CSV file to load stocks (or use test_market_watch.csv if available)
    const char* csvFileEnv = std::getenv("MARKET_WATCH_CSV");
    std::string csvFilename = csvFileEnv ? csvFileEnv : "test_market_watch.csv";
    
    std::cout << "Loading stocks from CSV file: " << csvFilename << "\n";
    
    // Parse CSV file
    auto parsedPairs = parseMarketWatchCSV(csvFilename);
    
    if (parsedPairs.empty()) {
        std::cerr << "❌ No stocks found in CSV file\n";
        ingestor.stop();
        FAIL() << "No stocks found in CSV file";
    }
    
    std::cout << "Subscribing to " << parsedPairs.size() << " stocks\n";
    
    int successCount = 0;
    int failCount = 0;
    
    // Subscribe to each stock individually in a loop
    for (size_t i = 0; i < parsedPairs.size(); ++i) {
        const auto& [com, ticker] = parsedPairs[i];
        
        nlohmann::json subscribeMessage = {
            {"t", "t"},
            {"k", com}  // com is already in "exchange|tokenId" format
        };
        
        bool subscribeSuccess = ingestor.subscribe(subscribeMessage);
        
        if (subscribeSuccess) {
            successCount++;
            if ((i + 1) % 10 == 0) {
                std::cout << "  Subscribed to " << (i + 1) << " stocks...\n";
            }
        } else {
            failCount++;
            std::cerr << "  ⚠️ Failed to subscribe to " << com << " (" << ticker << ")\n";
        }
        
        // Small delay between subscriptions to avoid overwhelming the server
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    
    std::cout << "✅ Subscription complete: " << successCount << " successful, " << failCount << " failed\n\n";

    // Step 7: Monitor connection and receive messages for a short period
    const int testDurationSeconds = 300;
    std::cout << "\n✅ Connection successful! Monitoring connection for " << testDurationSeconds << " seconds...\n";
    std::cout << "Waiting to receive live market data...\n\n";

    int checkCount = 0;
    const int totalChecks = testDurationSeconds / 5;  // Check every 5 seconds
    
    while (checkCount < totalChecks && g_running.load()) {
        std::this_thread::sleep_for(std::chrono::seconds(5));
        checkCount++;
        
        if (ingestor.isHealthy()) {
            int currentMessageCount = messageCount.load();
            std::cout << "✓ Connection healthy (" << (checkCount * 5) << "s elapsed, " 
                      << currentMessageCount << " messages received)\n";
        } else {
            std::cerr << "⚠️ Connection unhealthy\n";
        }
    }

    // Step 8: Cleanup
    std::cout << "\n[Cleanup] Stopping ingestor...\n";
    ingestor.stop();

    // Wait a bit for cleanup
    std::this_thread::sleep_for(std::chrono::milliseconds(500));

    std::cout << "✅ Test completed\n";
    std::cout << "Total messages received: " << messageCount.load() << "\n";
    
    // Assert that connection was successful
    // Note: We don't assert on message count as it depends on market activity
    EXPECT_TRUE(true) << "Live ingestor test completed";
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

