#include <gtest/gtest.h>
#include "../../src/storage/Mongo.h"
#include "../../src/ingestors/storage/CandleStorage.h"
#include "../../src/common/Candle.h"
#include <spdlog/spdlog.h>
#include <memory>
#include <vector>
#include <algorithm>
#include <cstdlib>
#include <chrono>
#include <sstream>

using namespace orchestrator::storage;
using namespace orchestrator::ingestor::storage;
using namespace orchestrator::common;

/**
 * Test case to verify MongoDB storage functionality.
 * Pushes candles to MongoDB and retrieves them to verify they match.
 */
TEST(MongoTest, PushAndRetrieveCandles) {
    // Skip test if MongoDB is not available (optional environment check)
    const char* mongoUri = std::getenv("MONGODB_URI");
    std::string connectionUri = mongoUri ? mongoUri : "mongodb://localhost:27017";
    
    // Create MongoDB instance
    auto mongo = std::make_shared<Mongo>(connectionUri, "test_trading_terminal");
    
    // Create CandleStorage instance
    CandleStorage candleStorage(mongo, "test_candles");
    
    // Create test candles
    // Candle struct: Volume, Close, Low, Open, DT, High
    std::vector<Candle> testCandles = {
        {1000, 151.0f, 149.0f, 150.5f, 1704067200, 152.0f},  // Volume, Close, Low, Open, DT, High
        {2000, 152.5f, 150.5f, 151.0f, 1704067260, 153.5f},
        {1500, 153.0f, 151.5f, 152.5f, 1704067320, 154.0f},
        {1800, 154.5f, 152.0f, 153.0f, 1704067380, 155.0f},
        {2200, 155.0f, 153.5f, 154.5f, 1704067440, 156.0f}
    };
    
    // Use unique stock name for each test run to avoid conflicts with previous test data
    auto now = std::chrono::system_clock::now();
    auto timestamp = std::chrono::duration_cast<std::chrono::milliseconds>(
        now.time_since_epoch()).count();
    std::ostringstream oss;
    oss << "TEST_STOCK_" << timestamp;
    const std::string testStock = oss.str();
    
    // Push candles to MongoDB
    bool pushResult = candleStorage.mongopush(testStock, testCandles);
    ASSERT_TRUE(pushResult) << "Failed to push candles to MongoDB";
    
    // Retrieve candles from MongoDB
    std::vector<Candle> retrievedCandles = candleStorage.import(testStock);
    
    // Verify we retrieved the same number of candles
    ASSERT_EQ(testCandles.size(), retrievedCandles.size()) 
        << "Number of retrieved candles does not match pushed candles";
    
    // Sort both vectors by timestamp for comparison (in case order differs)
    auto sortByTimestamp = [](const Candle& a, const Candle& b) {
        return a.DT < b.DT;
    };
    
    std::sort(testCandles.begin(), testCandles.end(), sortByTimestamp);
    std::sort(retrievedCandles.begin(), retrievedCandles.end(), sortByTimestamp);
    
    // Compare each candle
    for (size_t i = 0; i < testCandles.size(); ++i) {
        const Candle& original = testCandles[i];
        const Candle& retrieved = retrievedCandles[i];
        
        EXPECT_EQ(original.DT, retrieved.DT) 
            << "Timestamp mismatch at index " << i;
        EXPECT_FLOAT_EQ(original.Open, retrieved.Open) 
            << "Open price mismatch at index " << i;
        EXPECT_FLOAT_EQ(original.High, retrieved.High) 
            << "High price mismatch at index " << i;
        EXPECT_FLOAT_EQ(original.Low, retrieved.Low) 
            << "Low price mismatch at index " << i;
        EXPECT_FLOAT_EQ(original.Close, retrieved.Close) 
            << "Close price mismatch at index " << i;
        EXPECT_EQ(original.Volume, retrieved.Volume) 
            << "Volume mismatch at index " << i;
    }
    
    // If we get here, all candles matched
    SUCCEED() << "Successfully pushed and retrieved " << testCandles.size() 
              << " candles. All data matches!";
}

int main(int argc, char **argv) {
    // Set spdlog to error level to reduce test output noise
    spdlog::set_level(spdlog::level::err);
    
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

