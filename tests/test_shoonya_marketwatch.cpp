#include <iostream>
#include <cstdlib>
#include <string>
#include <algorithm>
#include <cctype>
#include <nlohmann/json.hpp>
#include "../../src/oms/marketwatch/ShoonyaMarketWatch.h"
#include <spdlog/spdlog.h>

using namespace orchestrator::oms::marketwatch;

int main(int argc, char **argv) {
    // Setup logging
    spdlog::set_level(spdlog::level::info);
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] %v");

    std::cout << "\n=== Shoonya MarketWatch API Test ===\n\n";

    // Read parameters from environment variables
    const char* uidEnv = std::getenv("SHOONYA_UID");
    const char* sessionTokenEnv = std::getenv("SHOONYA_SESSION_TOKEN");
    const char* wlnameEnv = std::getenv("SHOONYA_WLNAME");
    
    // Check required environment variables
    if (!uidEnv || !sessionTokenEnv) {
        std::cerr << "❌ Missing required environment variables!\n";
        std::cerr << "\nRequired variables:\n";
        std::cerr << "  SHOONYA_UID            - User ID\n";
        std::cerr << "  SHOONYA_SESSION_TOKEN - Session token (susertoken from login)\n";
        std::cerr << "\nOptional variables:\n";
        std::cerr << "  SHOONYA_WLNAME         - Watchlist name (default: \"1\")\n";
        std::cerr << "\nTo use .env file:\n";
        std::cerr << "  source .env\n";
        std::cerr << "  # After authentication, set:\n";
        std::cerr << "  export SHOONYA_SESSION_TOKEN='your_session_token'\n";
        std::cerr << "  ./test_shoonya_marketwatch\n\n";
        std::cerr << "Or set variables manually:\n";
        std::cerr << "  export SHOONYA_UID='FN182960'\n";
        std::cerr << "  export SHOONYA_SESSION_TOKEN='ecb81375be544fc67f54...'\n";
        std::cerr << "  export SHOONYA_WLNAME='1'\n";
        std::cerr << "  ./test_shoonya_marketwatch\n\n";
        return 1;
    }
    
    const std::string uid = uidEnv;
    const std::string sessionToken = sessionTokenEnv;
    const std::string wlname = wlnameEnv ? wlnameEnv : "1";

    std::cout << "Configuration:\n";
    std::cout << "  UID:           " << uid << "\n";
    std::cout << "  Watchlist:     " << wlname << "\n";
    std::cout << "  Session Token: " << sessionToken.substr(0, 20) << "..." << "\n";
    std::cout << "\n";

    // Create MarketWatch client
    std::cout << "Creating Shoonya MarketWatch client...\n";
    ShoonyaMarketWatch marketWatch(sessionToken);

    // Get market watch data
    std::cout << "Fetching market watch data...\n";
    std::cout << "Endpoint: https://api.shoonya.com/NorenWClientTP/MarketWatch\n\n";
    
    nlohmann::json result = marketWatch.getMarketWatch(uid, wlname);

    // Print results
    std::cout << "\n" << std::string(60, '=') << "\n";
    std::cout << "MarketWatch Response:\n";
    std::cout << std::string(60, '=') << "\n\n";

    if (result.empty()) {
        std::cerr << "❌ Request failed - returned empty JSON\n";
        std::cerr << "\nPossible reasons:\n";
        std::cerr << "  1. Network connectivity issues\n";
        std::cerr << "  2. Invalid session token (may have expired)\n";
        std::cerr << "  3. Invalid UID or watchlist name\n";
        std::cerr << "  4. API endpoint issues\n";
        std::cerr << "  5. Check the logs above for detailed error messages\n";
        return 1;
    }

    // Pretty print the JSON response
    std::cout << result.dump(2) << "\n\n";

    // Check for common response fields
    if (result.contains("stat")) {
        std::string stat;
        if (result["stat"].is_string()) {
            stat = result["stat"].get<std::string>();
        } else {
            stat = result["stat"].dump();
        }
        // Check if status indicates success (case-insensitive)
        std::string statLower = stat;
        std::transform(statLower.begin(), statLower.end(), statLower.begin(), ::tolower);
        // Remove quotes if present
        statLower.erase(std::remove(statLower.begin(), statLower.end(), '"'), statLower.end());
        if (statLower == "ok") {
            std::cout << "✅ Request successful!\n\n";
            
            // Print some common fields if they exist
            if (result.contains("request_time")) {
                std::cout << "Request Time: " << result["request_time"].get<std::string>() << "\n";
            }
            if (result.contains("values") && result["values"].is_array()) {
                std::cout << "Market Watch Entries: " << result["values"].size() << "\n";
            }
        } else {
            std::cerr << "⚠️  Request returned status: " << stat << "\n";
            if (result.contains("emsg")) {
                std::cerr << "Error message: " << result["emsg"].get<std::string>() << "\n";
            }
        }
    } else {
        std::cout << "⚠️  Response received but no 'stat' field found\n";
    }

    std::cout << "\n" << std::string(60, '=') << "\n";
    return 0;
}

