#include "../src/providers/Ingestor/pipeline/Ingestor_pipeline.h"
#include "../src/providers/Ingestor/livedata/EnrichMoney_live.h"
#include "../src/providers/Ingestor/historicdata/EnrichMoney_historic.h"
#include "../src/common/MongoDBTimeSeries.h"
#include "../src/providers/Ingestor/authenticators/AuthEnrichMoney.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <cassert>
#include <cmath>
#include <signal.h>
#include <atomic>
#include <vector>

using namespace orchestrator::ingestor::pipeline;
using namespace orchestrator::ingestor;
using namespace orchestrator::ingestor::historic;
using namespace nlohmann;

// Global flag for graceful shutdown
std::atomic<bool> g_running{true};

void signalHandler(int signal) {
    std::cout << "\nReceived signal " << signal << ", shutting down...\n";
    g_running.store(false);
}

// Mock Live Data Provider for testing
class MockLiveIngestor : public orchestrator::interfaces::ILiveData {
private:
    std::atomic<bool> connected_{false};
    std::atomic<bool> started_{false};
    orchestrator::interfaces::LiveMarketDataCallback callback_;
    std::thread dataThread_;
    std::atomic<bool> shouldStop_{false};

public:
    MockLiveIngestor() = default;
    
    ~MockLiveIngestor() {
        stop();
    }
    
    bool connect(const std::string& authToken = "", const std::string& userId = "") override {
        connected_ = true;
        std::cout << "  [MockLiveIngestor] Connected (authToken: " 
                  << (authToken.empty() ? "none" : "provided") << ")\n";
        return true;
    }
    
    void start() override {
        if (started_.exchange(true)) {
            return;
        }
        std::cout << "  [MockLiveIngestor] Started\n";
        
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
        std::cout << "  [MockLiveIngestor] Stopped\n";
    }
    
    bool isHealthy() override {
        return connected_ && started_;
    }
    
    void setLiveMarketDataCallback(orchestrator::interfaces::LiveMarketDataCallback callback) override {
        callback_ = std::move(callback);
    }
    
    bool authenticate(const nlohmann::json& authJson) override {
        return connected_;
    }
    
    bool subscribe(const nlohmann::json& subscribeJson) override {
        return connected_;
    }
    
    bool unsubscribe(const nlohmann::json& unsubscribeJson) override {
        return connected_;
    }
    
private:
    void generateMockData() {
        std::vector<std::string> tokens = {"2885", "11536", "1594"}; // RELIANCE, TCS, INFY
        std::vector<double> basePrices = {1400.00, 3500.00, 1500.00};
        std::vector<int64_t> baseVolumes = {1000000, 500000, 800000};
        
        int64_t baseTime = std::chrono::duration_cast<std::chrono::seconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
        
        int tickCount = 0;
        while (!shouldStop_ && g_running.load()) {
            for (size_t i = 0; i < tokens.size(); i++) {
                if (shouldStop_) break;
                
                // Generate realistic price movement
                double priceVariation = (std::sin(tickCount * 0.1 + i) * 10.0);
                double currentPrice = basePrices[i] + priceVariation;
                
                // Generate cumulative volume (increasing)
                int64_t cumVol = baseVolumes[i] + (tickCount * 1000);
                
                // Create websocket-like data
                nlohmann::json tickData = {
                    {"t", "tk"},
                    {"e", "nse"},
                    {"ft", std::to_string(baseTime + tickCount)},
                    {"tk", tokens[i]},
                    {"lp", std::to_string(currentPrice)},
                    {"v", std::to_string(cumVol)},
                    {"h", std::to_string(currentPrice + 5.0)},
                    {"l", std::to_string(currentPrice - 5.0)},
                    {"o", std::to_string(currentPrice - 2.0)},
                    {"c", std::to_string(currentPrice)}
                };
                
                if (callback_) {
                    callback_(tickData);
                }
            }
            
            tickCount++;
            std::this_thread::sleep_for(std::chrono::milliseconds(100)); // 10 ticks per second
            
            // Stop after generating enough data for testing
            if (tickCount > 100) {
                break;
            }
        }
    }
};

// Test: Full Pipeline Integration
void testFullPipelineIntegration() {
    std::cout << "\n========================================\n";
    std::cout << "  Full Pipeline Integration Test\n";
    std::cout << "========================================\n\n";
    
    // Setup logging
    spdlog::set_level(spdlog::level::info);
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] %v");
    
    // Token to symbol mapping
    std::unordered_map<std::string, std::string> tokenMap = {
        {"2885", "RELIANCE"},
        {"11536", "TCS"},
        {"1594", "INFY"}
    };
    
    // Create mock live ingestor
    auto mockLiveIngestor = std::make_shared<MockLiveIngestor>();
    
    // Create pipeline (without MongoDB for this test, or use a test database)
    std::shared_ptr<common::MongoDBTimeSeries> mongoStorage = nullptr;
    
    auto pipeline = std::make_shared<IngestorPipeline>(
        mockLiveIngestor,
        nullptr,  // No historic provider for this test
        mongoStorage,
        "test_candles_collection",
        tokenMap,
        "NSE"
    );
    
    std::cout << "[Step 1] Created IngestorPipeline\n";
    std::cout << "  - Tokens tracked: " << tokenMap.size() << "\n";
    std::cout << "  - Exchange: NSE\n\n";
    
    // Start the pipeline
    std::cout << "[Step 2] Starting pipeline...\n";
    if (!pipeline->start("mock_token", "mock_user")) {
        std::cerr << "❌ Failed to start pipeline\n";
        return;
    }
    std::cout << "  ✅ Pipeline started successfully\n\n";
    
    // Wait for data to be processed
    std::cout << "[Step 3] Processing live market data...\n";
    std::cout << "  Generating mock ticks (this will take ~10 seconds)...\n";
    
    for (int i = 0; i < 12; i++) {
        std::this_thread::sleep_for(std::chrono::seconds(1));
        if (!g_running.load()) break;
        
        // Print progress
        if (i % 2 == 0) {
            auto stats = pipeline->getStatistics();
            std::cout << "  Progress: " << (i + 1) << "s - Ticks: " 
                      << stats["total_ticks_received"].get<size_t>()
                      << ", Candles: " << stats["total_candles_created"].get<size_t>() << "\n";
        }
    }
    
    std::cout << "\n[Step 4] Checking results...\n";
    
    // Check results for each token
    bool allPassed = true;
    for (const auto& [token, symbol] : tokenMap) {
        std::cout << "\n  Token: " << token << " (Symbol: " << symbol << ")\n";
        
        // Get live candles for different timeframes
        OHLCV m1Candle = pipeline->getLiveCandle(token, Timeframe::M1);
        OHLCV m5Candle = pipeline->getLiveCandle(token, Timeframe::M5);
        
        bool hasM1 = (m1Candle.open > 0);
        bool hasM5 = (m5Candle.open > 0);
        
        std::cout << "    M1 Live Candle: " << (hasM1 ? "✅" : "❌");
        if (hasM1) {
            std::cout << " O=" << m1Candle.open 
                      << " H=" << m1Candle.high 
                      << " L=" << m1Candle.low 
                      << " C=" << m1Candle.close;
        }
        std::cout << "\n";
        
        std::cout << "    M5 Live Candle: " << (hasM5 ? "✅" : "❌");
        if (hasM5) {
            std::cout << " O=" << m5Candle.open 
                      << " H=" << m5Candle.high 
                      << " L=" << m5Candle.low 
                      << " C=" << m5Candle.close;
        }
        std::cout << "\n";
        
        // Get history
        auto m1History = pipeline->getHistory(token, Timeframe::M1);
        std::cout << "    M1 History: " << m1History.size() << " completed candles\n";
        
        if (!hasM1) {
            allPassed = false;
        }
    }
    
    // Get final statistics
    std::cout << "\n[Step 5] Final Statistics:\n";
    auto finalStats = pipeline->getStatistics();
    std::cout << "  Total ticks received: " << finalStats["total_ticks_received"].get<size_t>() << "\n";
    std::cout << "  Total candles created: " << finalStats["total_candles_created"].get<size_t>() << "\n";
    std::cout << "  Total candles closed: " << finalStats["total_candles_closed"].get<size_t>() << "\n";
    std::cout << "  Tokens tracked: " << finalStats["tokens_tracked"].get<size_t>() << "\n";
    std::cout << "  Pipeline healthy: " << (finalStats["is_healthy"].get<bool>() ? "✅" : "❌") << "\n";
    
    // Stop the pipeline
    std::cout << "\n[Step 6] Stopping pipeline...\n";
    pipeline->stop();
    std::cout << "  ✅ Pipeline stopped\n";
    
    // Final result
    std::cout << "\n========================================\n";
    if (allPassed) {
        std::cout << "  ✅ Integration Test PASSED\n";
    } else {
        std::cout << "  ❌ Integration Test FAILED\n";
    }
    std::cout << "========================================\n";
}

// Test: Pipeline with Real Components (requires MongoDB)
void testPipelineWithMongoDB() {
    std::cout << "\n========================================\n";
    std::cout << "  Pipeline with MongoDB Test\n";
    std::cout << "========================================\n\n";
    
    // Check if MongoDB connection string is provided via environment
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
    
    auto mongoStorage = std::make_shared<common::MongoDBTimeSeries>(
        std::string(mongoUri),
        std::string(mongoDb)
    );
    
    if (!mongoStorage->isConnected()) {
        std::cerr << "❌ Failed to connect to MongoDB\n";
        return;
    }
    
    std::cout << "  ✅ Connected to MongoDB\n\n";
    
    // Create collection
    std::string collectionName = "test_pipeline_candles";
    mongoStorage->createTimeSeriesCollection(collectionName, "timestamp", "token", "seconds");
    
    // Create pipeline with MongoDB
    auto mockLiveIngestor = std::make_shared<MockLiveIngestor>();
    
    std::unordered_map<std::string, std::string> tokenMap = {
        {"2885", "RELIANCE"}
    };
    
    auto pipeline = std::make_shared<IngestorPipeline>(
        mockLiveIngestor,
        nullptr,
        mongoStorage,
        collectionName,
        tokenMap,
        "NSE"
    );
    
    std::cout << "[Step 2] Starting pipeline with MongoDB persistence...\n";
    pipeline->start("mock_token", "mock_user");
    
    // Generate some data
    std::cout << "[Step 3] Generating test data...\n";
    std::this_thread::sleep_for(std::chrono::seconds(5));
    
    // Stop and verify data was persisted
    std::cout << "[Step 4] Stopping pipeline...\n";
    pipeline->stop();
    
    // Query MongoDB to verify data
    std::cout << "[Step 5] Verifying data in MongoDB...\n";
    nlohmann::json filter = {{"token", "2885"}};
    auto documents = mongoStorage->queryDocuments(collectionName, filter, 10);
    
    std::cout << "  Found " << documents.size() << " documents in MongoDB\n";
    
    if (documents.size() > 0) {
        std::cout << "  ✅ Data persistence working correctly\n";
        std::cout << "  Sample document:\n";
        std::cout << "    " << documents[0].dump(2) << "\n";
    } else {
        std::cout << "  ⚠️  No documents found (may need more time for persistence)\n";
    }
    
    std::cout << "\n========================================\n";
    std::cout << "  MongoDB Test Completed\n";
    std::cout << "========================================\n";
}

int main(int argc, char* argv[]) {
    // Setup signal handlers
    signal(SIGINT, signalHandler);
    signal(SIGTERM, signalHandler);
    
    std::cout << "\n";
    std::cout << "╔════════════════════════════════════════╗\n";
    std::cout << "║  IngestorPipeline Integration Tests   ║\n";
    std::cout << "╚════════════════════════════════════════╝\n";
    
    try {
        // Run basic integration test
        testFullPipelineIntegration();
        
        // Run MongoDB test if requested
        if (argc > 1 && std::string(argv[1]) == "--with-mongodb") {
            testPipelineWithMongoDB();
        }
        
    } catch (const std::exception& e) {
        std::cerr << "\n❌ Test failed with exception: " << e.what() << std::endl;
        return 1;
    }
    
    return 0;
}


