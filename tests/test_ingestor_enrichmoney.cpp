#include "../src/providers/Ingestor/livedata/EnrichMoney_live.h"
#include "../src/providers/Ingestor/authenticators/AuthEnrichMoney.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <signal.h>
#include <atomic>
#include <nlohmann/json.hpp>

using namespace orchestrator::ingestor;

// Global flag for graceful shutdown
std::atomic<bool> g_running{true};

void signalHandler(int signal) {
  std::cout << "\nReceived signal " << signal << ", shutting down...\n";
  g_running.store(false);
}

int main() {
  // Setup signal handlers for graceful shutdown
  signal(SIGINT, signalHandler);
  signal(SIGTERM, signalHandler);

  // Setup logging
  spdlog::set_level(spdlog::level::debug);
  spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] %v");

  // Authentication parameters
  const std::string mobile = "8235806738";
  const std::string partnerCode = "OPTIONBASE";
  const std::string partnerChannel = "GUESTWEB";
  const std::string apiKey = "7eb664aa35ce463cbdf7b7087ab75b89";

  // WebSocket endpoint: wss://orca-cs-streaming.enrichmoney.in:8181/wscs
  const std::string host = "orca-cs-streaming.enrichmoney.in";
  const std::string port = "8181";
  const std::string path = "/wscs";

  std::cout << "=== Testing EnrichMoney Ingestor ===\n";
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

  // Step 1: Perform HTTP authentication to get credentials
  std::cout << "[Step 1] Performing HTTP authentication...\n";
  nlohmann::json authResponse = auth::authenticateUser(mobile, partnerCode, partnerChannel, apiKey);
  
  if (authResponse.empty()) {
    std::cerr << "❌ HTTP authentication failed: empty response\n";
    return 1;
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
    return 1;
  }
  
  std::cout << "✅ Authentication successful\n";
  std::cout << "User ID: " << userId << "\n";
  std::cout << "Token: " << authToken.substr(0, 20) << "..." << "\n\n";

  // Step 2: Create EnrichMoney ingestor (without auth parameters)
  nlohmann::json initialAuthHeaders = nlohmann::json::object();
  EnrichMoneyIngestor ingestor(host, port, path, initialAuthHeaders, reconnectConfig);

  // Step 3: Set up callback for live market data
  ingestor.setLiveMarketDataCallback([](const nlohmann::json& liveMarketData) {
    std::cout << "\n📊 Received live market data:\n";
    std::cout << liveMarketData.dump(2) << "\n";
  });

  // Step 4: Connect to WebSocket with authentication credentials
  std::cout << "[Step 4] Connecting to WebSocket with authentication credentials...\n";
  bool connectSuccess = ingestor.connect(authToken, userId);
  
  if (!connectSuccess) {
    std::cerr << "❌ Failed to initiate connection\n";
    return 1;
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
    return 1;
  }

  // Step 6: Main loop - keep connection alive and monitor health
  std::cout << "\n✅ Connection successful! Monitoring connection...\n";
  std::cout << "Press Ctrl+C to exit\n\n";

  int checkCount = 0;
  while (g_running.load()) {
    std::this_thread::sleep_for(std::chrono::seconds(5));
    
    if (ingestor.isHealthy()) {
      if (++checkCount % 6 == 0) {  // Print every 30 seconds
        std::cout << "✓ Connection healthy (" << (checkCount * 5) << "s elapsed)\n";
      }
    } else {
      std::cerr << "⚠️ Connection unhealthy\n";
    }
  }

  // Step 7: Cleanup
  std::cout << "\n[Cleanup] Stopping ingestor...\n";
  ingestor.stop();

  // Wait a bit for cleanup
  std::this_thread::sleep_for(std::chrono::milliseconds(500));

  std::cout << "✅ Test completed\n";
  return 0;
}

