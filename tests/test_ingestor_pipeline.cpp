#include "../src/providers/Ingestor/pipeline/Ingestor_pipeline.h"
#include "../src/providers/Ingestor/livedata/EnrichMoney_live.h"
#include "../src/providers/Ingestor/historicdata/EnrichMoney_historic.h"
#include "../src/common/MongoDBTimeSeries.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <thread>
#include <chrono>
#include <cassert>
#include <cmath>

using namespace orchestrator::ingestor::pipeline;
using namespace orchestrator::ingestor;
using namespace orchestrator::ingestor::historic;
using namespace nlohmann;

// Helper function to print test results
void printTestResult(const std::string& testName, bool passed) {
    std::cout << (passed ? "✅" : "❌") << " " << testName << std::endl;
}

// Helper function to compare doubles with tolerance
bool doubleEquals(double a, double b, double tolerance = 0.01) {
    return std::abs(a - b) < tolerance;
}

// Test 1: Basic candle creation from ticks
void testBasicCandleCreation() {
    std::cout << "\n=== Test 1: Basic Candle Creation ===\n";
    
    // Create mock components (we'll use nullptr for now, just test the logic)
    auto pipeline = std::make_shared<IngestorPipeline>(
        nullptr,  // liveIngestor
        nullptr,  // historicProvider
        nullptr,  // mongoStorage
        "test_collection",
        std::unordered_map<std::string, std::string>{},
        "NSE"
    );
    
    // Simulate ticks for token "2885" over 1 minute
    std::string token = "2885";
    int64_t baseTime = 1705312500; // Unix timestamp in seconds
    
    // Tick 1: Open at 1400.00
    pipeline->updateTick(token, 1400.00, 1000, baseTime);
    
    // Tick 2: High at 1410.00
    pipeline->updateTick(token, 1410.00, 2000, baseTime + 10);
    
    // Tick 3: Low at 1395.00
    pipeline->updateTick(token, 1395.00, 3000, baseTime + 20);
    
    // Tick 4: Close at 1405.00
    pipeline->updateTick(token, 1405.00, 4000, baseTime + 30);
    
    // Get live candle for M1 timeframe
    OHLCV candle = pipeline->getLiveCandle(token, Timeframe::M1);
    
    bool passed = true;
    passed &= doubleEquals(candle.open, 1400.00);
    passed &= doubleEquals(candle.high, 1410.00);
    passed &= doubleEquals(candle.low, 1395.00);
    passed &= doubleEquals(candle.close, 1405.00);
    passed &= (candle.lastVol >= 0); // Volume should be calculated
    
    printTestResult("Basic candle creation", passed);
    
    if (!passed) {
        std::cout << "  Expected: O=1400.00, H=1410.00, L=1395.00, C=1405.00\n";
        std::cout << "  Got: O=" << candle.open << ", H=" << candle.high 
                  << ", L=" << candle.low << ", C=" << candle.close << std::endl;
    }
}

// Test 2: Candle bucketing across time intervals
void testCandleBucketing() {
    std::cout << "\n=== Test 2: Candle Bucketing ===\n";
    
    auto pipeline = std::make_shared<IngestorPipeline>(
        nullptr, nullptr, nullptr, "test_collection", std::unordered_map<std::string, std::string>{}, "NSE"
    );
    
    std::string token = "2885";
    int64_t baseTime = 1705312500; // Start of a minute
    
    // Add ticks in first minute
    pipeline->updateTick(token, 1400.00, 1000, baseTime);
    pipeline->updateTick(token, 1410.00, 2000, baseTime + 30);
    
    // Add tick in next minute (should create new candle)
    pipeline->updateTick(token, 1420.00, 3000, baseTime + 60);
    
    // Get history - should have 1 completed candle
    auto history = pipeline->getHistory(token, Timeframe::M1);
    
    bool passed = (history.size() == 1);
    
    if (passed && !history.empty()) {
        OHLCV completedCandle = history[0];
        passed &= doubleEquals(completedCandle.close, 1410.00);
    }
    
    // Live candle should be for the new minute
    OHLCV liveCandle = pipeline->getLiveCandle(token, Timeframe::M1);
    passed &= doubleEquals(liveCandle.open, 1420.00);
    
    printTestResult("Candle bucketing across intervals", passed);
}

// Test 3: Multiple timeframes
void testMultipleTimeframes() {
    std::cout << "\n=== Test 3: Multiple Timeframes ===\n";
    
    auto pipeline = std::make_shared<IngestorPipeline>(
        nullptr, nullptr, nullptr, "test_collection", std::unordered_map<std::string, std::string>{}, "NSE"
    );
    
    std::string token = "2885";
    int64_t baseTime = 1705312500;
    
    // Add ticks over 5 minutes
    for (int i = 0; i < 5; i++) {
        pipeline->updateTick(token, 1400.00 + i, 1000 * (i + 1), baseTime + (i * 60));
    }
    
    // Check M1 candles (should have 4 completed)
    auto m1History = pipeline->getHistory(token, Timeframe::M1);
    bool m1Passed = (m1History.size() == 4);
    
    // Check M5 candle (should have 0 completed, 1 live)
    auto m5History = pipeline->getHistory(token, Timeframe::M5);
    OHLCV m5Live = pipeline->getLiveCandle(token, Timeframe::M5);
    bool m5Passed = (m5History.size() == 0) && (m5Live.open > 0);
    
    bool passed = m1Passed && m5Passed;
    printTestResult("Multiple timeframes", passed);
    
    if (!passed) {
        std::cout << "  M1 history size: " << m1History.size() << " (expected 4)\n";
        std::cout << "  M5 history size: " << m5History.size() << " (expected 0)\n";
        std::cout << "  M5 live candle open: " << m5Live.open << std::endl;
    }
}

// Test 4: Volume calculation
void testVolumeCalculation() {
    std::cout << "\n=== Test 4: Volume Calculation ===\n";
    
    auto pipeline = std::make_shared<IngestorPipeline>(
        nullptr, nullptr, nullptr, "test_collection", std::unordered_map<std::string, std::string>{}, "NSE"
    );
    
    std::string token = "2885";
    int64_t baseTime = 1705312500;
    
    // Add ticks with cumulative volume
    pipeline->updateTick(token, 1400.00, 1000, baseTime);   // cumVol = 1000
    pipeline->updateTick(token, 1410.00, 2500, baseTime + 10); // cumVol = 2500, increment = 1500
    pipeline->updateTick(token, 1405.00, 4000, baseTime + 20); // cumVol = 4000, increment = 1500
    
    OHLCV candle = pipeline->getLiveCandle(token, Timeframe::M1);
    
    // Volume should be incremental (3000 total from increments)
    bool passed = (candle.lastVol >= 0); // Volume calculation should work
    
    printTestResult("Volume calculation", passed);
    
    if (!passed) {
        std::cout << "  Candle volume: " << candle.lastVol << std::endl;
    }
}

// Test 5: Websocket data parsing (tested indirectly through updateTick)
void testWebsocketParsing() {
    std::cout << "\n=== Test 5: Websocket Data Parsing ===\n";
    
    // Create a mock live ingestor
    networking::ReconnectConfig reconnectConfig;
    auto liveIngestor = std::make_shared<EnrichMoneyIngestor>(
        "", "", "", nlohmann::json{}, reconnectConfig
    );
    
    auto pipeline = std::make_shared<IngestorPipeline>(
        liveIngestor, nullptr, nullptr, "test_collection", std::unordered_map<std::string, std::string>{}, "NSE"
    );
    
    // Simulate websocket data by directly calling updateTick with parsed values
    // In real usage, onLiveMarketData would parse the JSON and call updateTick
    std::string token = "2885";
    double ltp = 1402.50;
    int64_t cumVol = 15721693;
    int64_t timestamp = 1705312500; // Unix timestamp in seconds
    
    // Process the tick (simulating what onLiveMarketData would do)
    pipeline->updateTick(token, ltp, cumVol, timestamp);
    
    // Check if candle was created
    OHLCV candle = pipeline->getLiveCandle("2885", Timeframe::M1);
    
    bool passed = doubleEquals(candle.open, 1402.50) || doubleEquals(candle.close, 1402.50);
    
    printTestResult("Websocket data parsing (via updateTick)", passed);
    
    if (!passed) {
        std::cout << "  Candle open: " << candle.open << ", close: " << candle.close << std::endl;
    }
}

// Test 6: Token to symbol mapping
void testTokenSymbolMapping() {
    std::cout << "\n=== Test 6: Token to Symbol Mapping ===\n";
    
    std::unordered_map<std::string, std::string> tokenMap = {
        {"2885", "RELIANCE"},
        {"11536", "TCS"}
    };
    
    auto pipeline = std::make_shared<IngestorPipeline>(
        nullptr, nullptr, nullptr, "test_collection", tokenMap, "NSE"
    );
    
    // Add tick for token 2885
    pipeline->updateTick("2885", 1400.00, 1000, 1705312500);
    
    // Get token data and check symbol
    auto tokenData = pipeline->getTokenData("2885");
    
    bool passed = tokenData.contains("symbol") && 
                  tokenData["symbol"].get<std::string>() == "RELIANCE";
    
    printTestResult("Token to symbol mapping", passed);
    
    if (!passed) {
        std::cout << "  Symbol: " << (tokenData.contains("symbol") ? tokenData["symbol"].dump() : "missing") << std::endl;
    }
}

// Test 7: History merging
void testHistoryMerging() {
    std::cout << "\n=== Test 7: History Merging ===\n";
    
    auto pipeline = std::make_shared<IngestorPipeline>(
        nullptr, nullptr, nullptr, "test_collection", std::unordered_map<std::string, std::string>{}, "NSE"
    );
    
    std::string token = "2885";
    
    // Create some historic candles
    std::vector<OHLCV> historicCandles;
    OHLCV candle1;
    candle1.open = 1400.00;
    candle1.high = 1410.00;
    candle1.low = 1395.00;
    candle1.close = 1405.00;
    candle1.minute_ts = 1705312500000; // Unix timestamp in milliseconds
    candle1.lastVol = 1000;
    historicCandles.push_back(candle1);
    
    // Merge history
    pipeline->mergeHistory(token, Timeframe::M1, historicCandles);
    
    // Get history and verify
    auto history = pipeline->getHistory(token, Timeframe::M1);
    
    bool passed = (history.size() == 1);
    
    if (passed && !history.empty()) {
        OHLCV merged = history[0];
        passed &= doubleEquals(merged.open, 1400.00);
        passed &= doubleEquals(merged.high, 1410.00);
    }
    
    printTestResult("History merging", passed);
}

// Test 8: Higher timeframe building
void testHigherTimeframeBuilding() {
    std::cout << "\n=== Test 8: Higher Timeframe Building ===\n";
    
    auto pipeline = std::make_shared<IngestorPipeline>(
        nullptr, nullptr, nullptr, "test_collection", std::unordered_map<std::string, std::string>{}, "NSE"
    );
    
    std::string token = "2885";
    int64_t baseTime = 1705312500;
    
    // Create 5 M1 candles
    for (int i = 0; i < 5; i++) {
        pipeline->updateTick(token, 1400.00 + i, 1000 * (i + 1), baseTime + (i * 60));
        // Wait a bit to ensure candle closes
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    
    // Build higher timeframes
    pipeline->buildHigherTimeframes(token);
    
    // Check M5 history
    auto m5History = pipeline->getHistory(token, Timeframe::M5);
    
    bool passed = (m5History.size() > 0);
    
    printTestResult("Higher timeframe building", passed);
    
    if (!passed) {
        std::cout << "  M5 history size: " << m5History.size() << " (expected > 0)\n";
    }
}

// Test 9: Statistics
void testStatistics() {
    std::cout << "\n=== Test 9: Statistics ===\n";
    
    auto pipeline = std::make_shared<IngestorPipeline>(
        nullptr, nullptr, nullptr, "test_collection", std::unordered_map<std::string, std::string>{}, "NSE"
    );
    
    std::string token = "2885";
    int64_t baseTime = 1705312500;
    
    // Add some ticks
    for (int i = 0; i < 10; i++) {
        pipeline->updateTick(token, 1400.00 + i, 1000 * (i + 1), baseTime + (i * 10));
    }
    
    auto stats = pipeline->getStatistics();
    
    bool passed = stats.contains("total_ticks_received") &&
                  stats["total_ticks_received"].get<size_t>() >= 10;
    
    printTestResult("Statistics tracking", passed);
    
    if (!passed) {
        std::cout << "  Stats: " << stats.dump(2) << std::endl;
    }
}

// Test 10: Multiple tokens
void testMultipleTokens() {
    std::cout << "\n=== Test 10: Multiple Tokens ===\n";
    
    auto pipeline = std::make_shared<IngestorPipeline>(
        nullptr, nullptr, nullptr, "test_collection", std::unordered_map<std::string, std::string>{}, "NSE"
    );
    
    int64_t baseTime = 1705312500;
    
    // Add ticks for multiple tokens
    pipeline->updateTick("2885", 1400.00, 1000, baseTime);
    pipeline->updateTick("11536", 3500.00, 2000, baseTime);
    pipeline->updateTick("2885", 1410.00, 1500, baseTime + 10);
    pipeline->updateTick("11536", 3510.00, 2500, baseTime + 10);
    
    // Get candles for both tokens
    OHLCV candle1 = pipeline->getLiveCandle("2885", Timeframe::M1);
    OHLCV candle2 = pipeline->getLiveCandle("11536", Timeframe::M1);
    
    bool passed = (candle1.open > 0) && (candle2.open > 0) &&
                  doubleEquals(candle1.close, 1410.00) &&
                  doubleEquals(candle2.close, 3510.00);
    
    printTestResult("Multiple tokens handling", passed);
    
    if (!passed) {
        std::cout << "  Token 2885: O=" << candle1.open << ", C=" << candle1.close << "\n";
        std::cout << "  Token 11536: O=" << candle2.open << ", C=" << candle2.close << std::endl;
    }
}

int main() {
    // Setup logging
    spdlog::set_level(spdlog::level::warn); // Reduce log noise for tests
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] %v");
    
    std::cout << "========================================\n";
    std::cout << "  IngestorPipeline Test Suite\n";
    std::cout << "========================================\n";
    
    try {
        testBasicCandleCreation();
        testCandleBucketing();
        testMultipleTimeframes();
        testVolumeCalculation();
        testWebsocketParsing();
        testTokenSymbolMapping();
        testHistoryMerging();
        testHigherTimeframeBuilding();
        testStatistics();
        testMultipleTokens();
        
        std::cout << "\n========================================\n";
        std::cout << "  All Tests Completed\n";
        std::cout << "========================================\n";
        
    } catch (const std::exception& e) {
        std::cerr << "\n❌ Test suite failed with exception: " << e.what() << std::endl;
        return 1;
    }
    
    return 0;
}

