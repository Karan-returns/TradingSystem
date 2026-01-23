#include "../src/providers/Ingestor/historicdata/EnrichMoney_historic.h"
#include "../src/providers/Ingestor/authenticators/AuthEnrichMoney.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <iomanip>
#include <ctime>
#include <sstream>

using namespace orchestrator::ingestor::historic;
using namespace orchestrator::ingestor::auth;
using json = nlohmann::json;

// Helper function to get current date in ISO format
std::string getCurrentDateISO() {
    auto now = std::time(nullptr);
    auto tm = *std::gmtime(&now);
    std::ostringstream oss;
    oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%S.000Z");
    return oss.str();
}

// Helper function to get date N days ago in ISO format
std::string getDateNDaysAgo(int days) {
    auto now = std::time(nullptr);
    auto then = now - (days * 24 * 60 * 60);
    auto tm = *std::gmtime(&then);
    std::ostringstream oss;
    oss << std::put_time(&tm, "%Y-%m-%dT%H:%M:%S.000Z");
    return oss.str();
}

void printJsonPretty(const json& j, const std::string& title = "") {
    if (!title.empty()) {
        std::cout << "\n" << title << ":\n";
        std::cout << std::string(title.length() + 1, '=') << "\n";
    }
    std::cout << j.dump(2) << "\n";
}

int main() {
    // Setup logging
    spdlog::set_level(spdlog::level::info);
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] %v");

    // Authentication parameters (same as other tests)
    const std::string mobile = "8235806738";
    const std::string partnerCode = "OPTIONBASE";
    const std::string partnerChannel = "GUESTWEB";
    const std::string apiKey = "7eb664aa35ce463cbdf7b7087ab75b89";

    std::cout << "=== Testing EnrichMoney Historic Data Provider ===\n";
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
        printJsonPretty(authToken, "Auth Response");
        return 1;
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
    const std::string period = "5";         // 5-minute candles
    const std::string endDate = getCurrentDateISO();
    const std::string startDate = getDateNDaysAgo(30);  // 30 days ago

    std::cout << "   Symbol: " << symbol << "\n";
    std::cout << "   Exchange: " << exch << "\n";
    std::cout << "   Interval: " << interval << "\n";
    std::cout << "   Period: " << period << "\n";
    std::cout << "   Start Date: " << startDate << "\n";
    std::cout << "   End Date: " << endDate << "\n";
    std::cout << "\n";

    // Fetch the data
    json historicData = historicProvider.getHistoricData(
        symbol,
        interval,
        startDate,
        endDate,
        exch,
        period
    );

    // Step 4: Display results
    if (historicData.empty()) {
        std::cerr << "❌ Failed to fetch historic data (empty response)\n";
        return 1;
    }

    std::cout << "✅ Historic data fetched successfully!\n";
    
    // Check if response contains error
    if (historicData.contains("message")) {
        std::cerr << "⚠️ API returned message: " << historicData["message"] << "\n";
        printJsonPretty(historicData, "Response");
        return 1;
    }

    // Display response summary
    printJsonPretty(historicData, "Historic Data Response");

    // Try to extract and display some statistics if available
    if (historicData.is_object() || historicData.is_array()) {
        std::cout << "\n📊 Response Summary:\n";
        if (historicData.is_array()) {
            std::cout << "   Total records: " << historicData.size() << "\n";
            if (!historicData.empty() && historicData[0].is_object()) {
                std::cout << "   Sample record keys: ";
                bool first = true;
                for (auto& [key, value] : historicData[0].items()) {
                    if (!first) std::cout << ", ";
                    std::cout << key;
                    first = false;
                }
                std::cout << "\n";
            }
        } else if (historicData.is_object()) {
            std::cout << "   Response keys: ";
            bool first = true;
            for (auto& [key, value] : historicData.items()) {
                if (!first) std::cout << ", ";
                std::cout << key;
                first = false;
            }
            std::cout << "\n";
        }
    }

    std::cout << "\n✅ Test completed successfully!\n";
    return 0;
}

