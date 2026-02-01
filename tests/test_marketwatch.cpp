#include <gtest/gtest.h>
#include "common/MarketWatchDownloader.h"
#include "common/MarketWatchParser.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <algorithm>

using namespace orchestrator::common;

TEST(MarketWatchTest, DownloadAndParse) {
    // Set logging level
    spdlog::set_level(spdlog::level::info);
    
    std::cout << "\n=== Testing Market Watch Downloader and Parser ===\n\n";
    
    // Test 1: Download CSV
    std::cout << "[Step 1] Downloading market watch CSV...\n";
    const std::string filename = "test_market_watch.csv";
    bool downloadSuccess = downloadMarketWatchCSV(filename);
    
    if (!downloadSuccess) {
        std::cout << "❌ Download failed\n";
        FAIL() << "Failed to download market watch CSV";
    }
    
    std::cout << "✅ Download successful: " << filename << "\n\n";
    
    // Test 2: Parse CSV
    std::cout << "[Step 2] Parsing market watch CSV...\n";
    auto results = parseMarketWatchCSV(filename);
    
    std::cout << "✅ Parsed " << results.size() << " entries\n\n";
    
    // Print first 10 entries
    std::cout << "[Step 3] Sample entries (first 10):\n";
    std::cout << "Format: exchange|tokenId -> ticker\n";
    std::cout << "----------------------------------------\n";
    
    size_t count = std::min(static_cast<size_t>(10), results.size());
    for (size_t i = 0; i < count; ++i) {
        std::cout << "  " << results[i].first << " -> " << results[i].second << "\n";
    }
    
    if (results.size() > 10) {
        std::cout << "  ... and " << (results.size() - 10) << " more entries\n";
    }
    
    std::cout << "\n✅ Test completed successfully!\n";
    std::cout << "Total entries: " << results.size() << "\n";
    
    // Verify we got some results
    EXPECT_GT(results.size(), 0) << "Expected at least one parsed entry";
}

int main(int argc, char **argv) {
    // Set spdlog to info level to see output
    spdlog::set_level(spdlog::level::info);
    
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

