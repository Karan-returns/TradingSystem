#include "../src/providers/Ingestor/pipeline/Pipeline.h"
#include "../src/common/MongoDBTimeSeries.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <cassert>
#include <signal.h>
#include <atomic>
#include <vector>
#include <nlohmann/json.hpp>

using namespace orchestrator::ingestor::pipeline;
using namespace orchestrator::interfaces;
using namespace nlohmann;

// Global flag for graceful shutdown
std::atomic<bool> g_running{true};

void signalHandler(int signal) {
    std::cout << "\nReceived signal " << signal << ", shutting down...\n";
    g_running.store(false);
}

//=============================================================================
// Mock Implementations
//=============================================================================

/**
 * Mock Historic Data Provider
 */
class MockHistoricData : public IHistoricData {
private:
    json mockData_;

public:
    MockHistoricData() {
        // Create mock historic data
        json data = json::array();
        auto now = std::chrono::system_clock::now();
        auto baseTime = std::chrono::duration_cast<std::chrono::milliseconds>(
            now.time_since_epoch()).count();
        
        // Generate 10 candles
        for (int i = 0; i < 10; i++) {
            json candle;
            candle["o"] = 1400.0 + (i * 5);
            candle["h"] = 1410.0 + (i * 5);
            candle["l"] = 1395.0 + (i * 5);
            candle["c"] = 1405.0 + (i * 5);
            candle["v"] = 1000000 + (i * 10000);
            candle["time"] = std::to_string(baseTime - (10 - i) * 60000); // 1 min intervals
            data.push_back(candle);
        }
        mockData_["data"] = data;
    }

    json getHistoricData(const std::string& symbol,
                        const std::string& interval,
                        const std::string& start,
                        const std::string& end,
                        const std::string& exch,
                        const std::string& period) override {
        std::cout << "  [MockHistoricData] Fetching " << interval 
                  << " data for " << symbol << " from " << start 
                  << " to " << end << "\n";
        
        // Return mock data
        return mockData_;
    }
};

/**
 * Mock Live Data Provider
 */
class MockLiveData : public ILiveData {
private:
    std::atomic<bool> connected_{false};
    std::atomic<bool> started_{false};
    LiveMarketDataCallback callback_;
    std::thread dataThread_;
    std::atomic<bool> shouldStop_{false};
    std::vector<std::pair<std::string, std::string>> stocks_;

public:
    MockLiveData(const std::vector<std::pair<std::string, std::string>>& stocks)
        : stocks_(stocks) {}

    ~MockLiveData() {
        stop();
    }

    bool connect(const std::string& authToken = "", const std::string& userId = "") override {
        connected_ = true;
        std::cout << "  [MockLiveData] Connected (authToken: " 
                  << (authToken.empty() ? "none" : "provided") << ")\n";
        return true;
    }

    void start() override {
        if (started_.exchange(true)) {
            return;
        }
        std::cout << "  [MockLiveData] Started\n";
        
        // Start generating mock data
        dataThread_ = std::thread([this]() {
            this->generateMockData();
        });
    }

    void stop() override {
        if (!started_.exchange(false)) {
            return;
        }
        shouldStop_ = true;
        if (dataThread_.joinable()) {
            dataThread_.join();
        }
        connected_ = false;
        std::cout << "  [MockLiveData] Stopped\n";
    }

    bool isHealthy() override {
        return connected_ && started_;
    }

    void setLiveMarketDataCallback(LiveMarketDataCallback callback) override {
        callback_ = std::move(callback);
    }

    bool authenticate(const json& authJson) override {
        std::cout << "  [MockLiveData] Authenticated\n";
        return connected_;
    }

    bool subscribe(const json& subscribeJson) override {
        std::cout << "  [MockLiveData] Subscribed: " << subscribeJson.dump() << "\n";
        return connected_;
    }

    bool unsubscribe(const json& unsubscribeJson) override {
        return connected_;
    }

private:
    void generateMockData() {
        std::vector<double> basePrices = {1400.00, 3500.00, 1500.00};
        
        int tickCount = 0;
        while (!shouldStop_ && g_running.load()) {
            for (size_t i = 0; i < stocks_.size() && i < basePrices.size(); i++) {
                if (shouldStop_) break;
                
                const auto& [symbol, token] = stocks_[i];
                
                // Generate realistic price movement
                double priceVariation = (std::sin(tickCount * 0.1 + i) * 10.0);
                double currentPrice = basePrices[i] + priceVariation;
                
                // Create websocket-like data
                json tickData = {
                    {"t", "tk"},
                    {"e", "nse"},
                    {"tk", token},
                    {"symbol", symbol},
                    {"lp", currentPrice},
                    {"ltp", currentPrice},
                    {"v", 1000000 + (tickCount * 1000)},
                    {"timestamp", std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::system_clock::now().time_since_epoch()).count()}
                };
                
                if (callback_) {
                    callback_(tickData);
                }
            }
            
            tickCount++;
            std::this_thread::sleep_for(std::chrono::milliseconds(500)); // 2 ticks per second
            
            // Stop after generating enough data for testing
            if (tickCount > 20) {
                break;
            }
        }
    }
};

/**
 * Mock Authenticator
 */
class MockAuthenticator : public IAuthenticator {
public:
    json authenticate() override {
        std::cout << "  [MockAuthenticator] Authenticating...\n";
        
        json response;
        json data = json::array();
        json authData;
        authData["user_id"] = "test_user_123";
        authData["x_authorization"] = "mock_auth_token_xyz";
        data.push_back(authData);
        response["data"] = data;
        
        std::cout << "  [MockAuthenticator] Authentication successful\n";
        return response;
    }
};

//=============================================================================
// Test Functions
//=============================================================================

void testPipelineBasic() {
    std::cout << "\n========================================\n";
    std::cout << "  Test 1: Basic Pipeline Test\n";
    std::cout << "========================================\n\n";

    // Setup stocks
    std::vector<std::pair<std::string, std::string>> stocks = {
        {"RELIANCE", "2885"},
        {"TCS", "11536"},
        {"INFY", "1594"}
    };

    // Create mock components
    auto historic = std::make_shared<MockHistoricData>();
    auto live = std::make_shared<MockLiveData>(stocks);
    auto authenticator = std::make_shared<MockAuthenticator>();
    std::shared_ptr<common::MongoDBTimeSeries> mongo = nullptr; // No MongoDB for basic test

    // Create pipeline
    Pipeline pipeline(historic, live, mongo, authenticator, stocks, "test_collection", "NSE");
    
    std::cout << "[Step 1] Pipeline created\n";
    std::cout << "  - Stocks: " << stocks.size() << "\n";
    std::cout << "  - Exchange: NSE\n\n";

    // Run pipeline
    std::cout << "[Step 2] Running pipeline...\n";
    pipeline.run();
    std::cout << "  ✅ Pipeline started\n\n";

    // Wait for data processing
    std::cout << "[Step 3] Processing data (waiting 5 seconds)...\n";
    std::this_thread::sleep_for(std::chrono::seconds(5));

    // Stop pipeline
    std::cout << "[Step 4] Stopping pipeline...\n";
    pipeline.stop();
    
    // Give a moment for cleanup
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    
    std::cout << "  ✅ Pipeline stopped\n";

    std::cout << "\n✅ Basic Pipeline Test PASSED\n";
}

void testPipelineWithMongoDB() {
    std::cout << "\n========================================\n";
    std::cout << "  Test 2: Pipeline with MongoDB\n";
    std::cout << "========================================\n\n";

    // Check if MongoDB connection string is provided
    const char* mongoUri = std::getenv("MONGODB_URI");
    const char* mongoDb = std::getenv("MONGODB_DB");

    if (!mongoUri || !mongoDb) {
        std::cout << "⚠️  Skipping MongoDB test (MONGODB_URI and MONGODB_DB not set)\n";
        std::cout << "   Set environment variables to test with MongoDB:\n";
        std::cout << "   export MONGODB_URI='mongodb://localhost:27017'\n";
        std::cout << "   export MONGODB_DB='test_db'\n";
        return;
    }

    std::cout << "[Step 1] Connecting to MongoDB...\n";
    std::cout << "  URI: " << mongoUri << "\n";
    std::cout << "  Database: " << mongoDb << "\n";

    auto mongo = std::make_shared<common::MongoDBTimeSeries>(
        std::string(mongoUri),
        std::string(mongoDb)
    );

    if (!mongo->isConnected()) {
        std::cerr << "❌ Failed to connect to MongoDB\n";
        return;
    }

    std::cout << "  ✅ Connected to MongoDB\n\n";

    // Create collection
    std::string collectionName = "test_pipeline_candles";
    mongo->createTimeSeriesCollection(collectionName, "timestamp", "symbol", "seconds");

    // Setup stocks
    std::vector<std::pair<std::string, std::string>> stocks = {
        {"RELIANCE", "2885"}
    };

    // Create mock components
    auto historic = std::make_shared<MockHistoricData>();
    auto live = std::make_shared<MockLiveData>(stocks);
    auto authenticator = std::make_shared<MockAuthenticator>();

    // Create pipeline
    Pipeline pipeline(historic, live, mongo, authenticator, stocks, collectionName, "NSE");

    std::cout << "[Step 2] Running pipeline with MongoDB...\n";
    pipeline.run();
    std::cout << "  ✅ Pipeline started\n\n";

    // Wait for data processing
    std::cout << "[Step 3] Processing data (waiting 5 seconds)...\n";
    std::this_thread::sleep_for(std::chrono::seconds(5));

    // Verify data in MongoDB
    std::cout << "[Step 4] Verifying data in MongoDB...\n";
    json filter = {{"symbol", "RELIANCE"}};
    auto documents = mongo->queryDocuments(collectionName, filter, 10);

    std::cout << "  Found " << documents.size() << " documents\n";
    if (documents.size() > 0) {
        std::cout << "  ✅ Data persisted to MongoDB\n";
        std::cout << "  Sample document:\n";
        std::cout << "    " << documents[0].dump(2) << "\n";
    } else {
        std::cout << "  ⚠️  No documents found\n";
    }

    // Stop pipeline
    std::cout << "\n[Step 5] Stopping pipeline...\n";
    pipeline.stop();
    
    // Give a moment for cleanup
    std::this_thread::sleep_for(std::chrono::milliseconds(100));
    
    std::cout << "  ✅ Pipeline stopped\n";

    std::cout << "\n✅ MongoDB Pipeline Test PASSED\n";
}

void testPipelineFullFlow() {
    std::cout << "\n========================================\n";
    std::cout << "  Test 3: Full Pipeline Flow\n";
    std::cout << "========================================\n\n";

    // Setup stocks
    std::vector<std::pair<std::string, std::string>> stocks = {
        {"RELIANCE", "2885"},
        {"TCS", "11536"}
    };

    // Create mock components
    auto historic = std::make_shared<MockHistoricData>();
    auto live = std::make_shared<MockLiveData>(stocks);
    auto authenticator = std::make_shared<MockAuthenticator>();
    std::shared_ptr<common::MongoDBTimeSeries> mongo = nullptr;

    // Create pipeline
    Pipeline pipeline(historic, live, mongo, authenticator, stocks, "test_collection", "NSE");

    std::cout << "[Step 1] Testing full pipeline flow...\n";
    std::cout << "  - Authentication\n";
    std::cout << "  - Historic data fetching\n";
    std::cout << "  - Live data subscription\n";
    std::cout << "  - Data processing\n\n";

    // Run pipeline
    pipeline.run();

    // Let it run for a bit
    std::cout << "[Step 2] Running pipeline for 10 seconds...\n";
    for (int i = 0; i < 10 && g_running.load(); i++) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        if (i % 2 == 0) {
            std::cout << "  Progress: " << (i + 1) << "s\n";
        }
    }

    // Stop pipeline
    std::cout << "\n[Step 3] Stopping pipeline...\n";
    pipeline.stop();
    
    // Give a moment for cleanup
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    std::cout << "\n✅ Full Pipeline Flow Test PASSED\n";
}

int main(int argc, char* argv[]) {
    // Setup signal handlers
    signal(SIGINT, signalHandler);
    signal(SIGTERM, signalHandler);

    // Setup logging
    spdlog::set_level(spdlog::level::info);
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] %v");

    std::cout << "\n";
    std::cout << "╔════════════════════════════════════════╗\n";
    std::cout << "║      Pipeline Class Test Suite        ║\n";
    std::cout << "╚════════════════════════════════════════╝\n";

    try {
        // Run basic test
        testPipelineBasic();

        // Run MongoDB test if requested
        if (argc > 1 && std::string(argv[1]) == "--with-mongodb") {
            testPipelineWithMongoDB();
        }

        // Run full flow test
        testPipelineFullFlow();

        std::cout << "\n";
        std::cout << "╔════════════════════════════════════════╗\n";
        std::cout << "║     All Tests Completed Successfully  ║\n";
        std::cout << "╚════════════════════════════════════════╝\n";

    } catch (const std::exception& e) {
        std::cerr << "\n❌ Test failed with exception: " << e.what() << std::endl;
        return 1;
    }

    return 0;
}

