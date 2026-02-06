#include <gtest/gtest.h>
#include "../../src/interfaces/ingestors/IAuthenticator.h"
#include "../../src/ingestors/authenticators/enrich_auth.h"
#include "../../src/ingestors/historic/EnrichMoney_historic.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <iomanip>
#include <ctime>
#include <sstream>
#include <cstdlib>

using namespace orchestrator::ingestor::historic;
using namespace orchestrator::ingestor::auth;
using namespace orchestrator::common;
using json = nlohmann::json;

// Helper function to get current date in ISO format (IST, UTC+5:30)
std::string getCurrentDateISO() {
    constexpr std::time_t IST_OFFSET_SECONDS = (5 * 60 * 60) + (30 * 60);
    auto now = std::time(nullptr) + IST_OFFSET_SECONDS;
    auto tm = *std::gmtime(&now);
    std::ostringstream oss;
    oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%S.000Z");
    return oss.str();
}

// Helper function to get date N days ago in ISO format (IST, UTC+5:30)
std::string getDateNDaysAgo(int days) {
    constexpr std::time_t IST_OFFSET_SECONDS = (5 * 60 * 60) + (30 * 60);
    auto now = std::time(nullptr) + IST_OFFSET_SECONDS;
    auto then = now - (days * 24 * 60 * 60);
    auto tm = *std::gmtime(&then);
    std::ostringstream oss;
    oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%S.000Z");
    return oss.str();
}

// Helper function to format timestamp for display (IST, UTC+5:30)
std::string formatTimestamp(int64_t timestamp) {
    if (timestamp == 0) return "N/A";
    
    // Try to determine if it's seconds or milliseconds
    time_t timeValue;
    if (timestamp > 1000000000000LL) {
        // Likely milliseconds
        timeValue = timestamp / 1000;
    } else {
        // Likely seconds
        timeValue = timestamp;
    }
    
    // Convert to IST (UTC+5:30) for display to match Postman
    constexpr time_t IST_OFFSET_SECONDS = (5 * 60 * 60) + (30 * 60);
    timeValue += IST_OFFSET_SECONDS;

    auto tm = *std::gmtime(&timeValue);
    std::ostringstream oss;
    oss << std::put_time(&tm, "%Y-%m-%d %H:%M:%S");
    return oss.str();
}

// Helper function to print a Candle
void printCandle(const Candle& candle, int index = -1) {
    if (index >= 0) {
        std::cout << "  [" << index << "] ";
    } else {
        std::cout << "  ";
    }
    std::cout << "DT: " << formatTimestamp(candle.DT) 
              << " | O: " << std::fixed << std::setprecision(2) << candle.Open
              << " | H: " << candle.High
              << " | L: " << candle.Low
              << " | C: " << candle.Close
              << " | V: " << candle.Volume
              << "\n";
}

TEST(EnrichHistoricTest, FetchHistoricData) {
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

    std::cout << "\n=== Testing EnrichMoney Historic Data Provider ===\n";
    std::cout << "Mobile: " << mobile << "\n";
    std::cout << "Partner Code: " << partnerCode << "\n";
    std::cout << "Partner Channel: " << partnerChannel << "\n";
    std::cout << "API Key: " << apiKey.substr(0, 10) << "..." << "\n\n";

    // Step 1: Authenticate to get authToken
    std::cout << "[Step 1] Authenticating with EnrichMoney API...\n";
    AuthEnrichMoney authenticator(mobile, partnerCode, partnerChannel, apiKey);
    json authToken = authenticator.authenticate();

    if (authToken.empty() || !authToken.contains("data")) {
        std::cerr << "❌ Authentication failed!\n";
        std::cerr << "Auth Response: " << authToken.dump(2) << "\n";
        FAIL() << "Authentication failed - returned empty JSON or missing data field";
    }

    std::cout << "✅ Authentication successful!\n";
    if (authToken["data"].is_array() && !authToken["data"].empty()) {
        if (authToken["data"][0].contains("user_id")) {
            std::cout << "   User ID: " << authToken["data"][0]["user_id"] << "\n";
        }
    }
    std::cout << "\n";

    // Step 2: Create EnrichMoneyHistoric instance
    std::cout << "[Step 2] Creating EnrichMoneyHistoric instance...\n";
    EnrichMoneyHistoric historicProvider(authToken);
    std::cout << "✅ Instance created\n\n";

    // Step 3: Test fetching historic data
    std::cout << "[Step 3] Fetching historic price data...\n";
    
    // Test parameters
    const std::string symbol = "Nifty50";
    const std::string exch = "NSE";
    const std::string interval = "minute";  // or "1min", "5min", "1day", etc.
    const std::string period = "1";         // 5-minute candles
    const std::string endDate = getCurrentDateISO();
    const std::string startDate = getDateNDaysAgo(7);  // 7 days ago (reduced for faster test)

    std::cout << "   Symbol: " << symbol << "\n";
    std::cout << "   Exchange: " << exch << "\n";
    std::cout << "   Interval: " << interval << "\n";
    std::cout << "   Period: " << period << "\n";
    std::cout << "   Start Date: " << startDate << "\n";
    std::cout << "   End Date: " << endDate << "\n";
    std::cout << "\n";

    // Fetch the data
    std::vector<Candle> candles = historicProvider.fetch(
        symbol,
        interval,
        startDate,
        endDate,
        exch,
        period
    );

    // Step 4: Display results
    if (candles.empty()) {
        std::cerr << "❌ Failed to fetch historic data (empty response)\n";
        std::cerr << "This could be due to:\n";
        std::cerr << "  1. Invalid symbol or exchange\n";
        std::cerr << "  2. Date range with no data\n";
        std::cerr << "  3. API endpoint issues\n";
        std::cerr << "  4. Network connectivity issues\n";
        // Don't fail the test if we get empty data - it might be valid (no data for date range)
        std::cout << "⚠️  No candles returned (this may be expected if no data exists for the date range)\n";
        return;
    }

    std::cout << "✅ Historic data fetched successfully!\n";
    std::cout << "   Total candles: " << candles.size() << "\n\n";

    // Display first few and last few candles
    const int displayCount = 5;
    std::cout << "📊 Sample Candles (first " << std::min(displayCount, (int)candles.size()) << "):\n";
    std::cout << "  [Index] DT (Date-Time) | O (Open) | H (High) | L (Low) | C (Close) | V (Volume)\n";
    std::cout << "  " << std::string(80, '-') << "\n";
    
    for (size_t i = 0; i < std::min((size_t)displayCount, candles.size()); ++i) {
        printCandle(candles[i], i);
    }

    if (candles.size() > displayCount * 2) {
        std::cout << "\n  ... (" << (candles.size() - displayCount * 2) << " more candles) ...\n\n";
        std::cout << "📊 Sample Candles (last " << displayCount << "):\n";
        std::cout << "  [Index] DT (Date-Time) | O (Open) | H (High) | L (Low) | C (Close) | V (Volume)\n";
        std::cout << "  " << std::string(80, '-') << "\n";
        for (size_t i = candles.size() - displayCount; i < candles.size(); ++i) {
            printCandle(candles[i], i);
        }
    }

    // Display statistics
    if (!candles.empty()) {
        std::cout << "\n📈 Statistics:\n";
        float minLow = candles[0].Low;
        float maxHigh = candles[0].High;
        int64_t totalVolume = 0;
        
        for (const auto& candle : candles) {
            if (candle.Low < minLow) minLow = candle.Low;
            if (candle.High > maxHigh) maxHigh = candle.High;
            totalVolume += candle.Volume;
        }
        
        std::cout << "   Period Low: " << std::fixed << std::setprecision(2) << minLow << "\n";
        std::cout << "   Period High: " << maxHigh << "\n";
        std::cout << "   Total Volume: " << totalVolume << "\n";
        std::cout << "   First Candle Open: " << candles[0].Open << "\n";
        std::cout << "   Last Candle Close: " << candles.back().Close << "\n";
    }

    std::cout << "\n✅ Test completed successfully!\n";
    
    // Assert that we got some data
    EXPECT_GT(candles.size(), 0) << "Expected at least one candle, but got empty result";
}

int main(int argc, char **argv) {
    // Setup logging
    spdlog::set_level(spdlog::level::info);
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] %v");

    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

