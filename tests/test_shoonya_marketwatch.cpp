#include "../src/oms/shoonya/marketwatch/MarketWatchShoonya.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <cstdlib>

using namespace orchestrator::oms::shoonya::marketwatch;
using json = nlohmann::json;

// Helper function to print test results
void printTestResult(const std::string& testName, bool passed) {
    std::cout << (passed ? "✅" : "❌") << " " << testName << std::endl;
}

// Test 1: Constructor initialization
void testConstructor() {
    std::cout << "\n[Test 1] Testing constructor initialization...\n";
    
    MarketWatchShoonya mw("TEST_UID", "TEST_JKEY");
    
    bool passed = true;
    printTestResult("Constructor initialization", passed);
}

// Test 2: Get MarketWatch (integration test)
void testGetMarketWatch(const std::string& uid, const std::string& jKey, 
                        const std::string& wlname) {
    std::cout << "\n[Test 2] Testing getMarketWatch...\n";
    
    if (uid.empty() || jKey.empty()) {
        std::cout << "  ⚠️  Skipping - credentials not provided\n";
        std::cout << "     Set environment variables: SHOONYA_UID, SHOONYA_JKEY, SHOONYA_WLNAME (optional)\n";
        return;
    }
    
    MarketWatchShoonya mw(uid, jKey);
    
    std::string watchlistName = wlname.empty() ? "1" : wlname;
    std::cout << "  Requesting MarketWatch for watchlist: " << watchlistName << "\n";
    
    json response = mw.getMarketWatch(watchlistName);
    
    bool passed = !response.empty();
    
    if (passed) {
        std::cout << "  ✅ Response received\n";
        std::cout << "  Response: " << response.dump(2) << "\n";
    } else {
        std::cerr << "  ❌ Empty response\n";
    }
    
    printTestResult("Get MarketWatch", passed);
}

int main(int argc, char* argv[]) {
    // Setup logging
    spdlog::set_level(spdlog::level::info);
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] %v");
    
    std::cout << "========================================\n";
    std::cout << "  MarketWatchShoonya Test Suite\n";
    std::cout << "========================================\n";
    
    // Get credentials from environment variables or command line arguments
    std::string uid, jKey, wlname;
    
    // Try environment variables first
    const char* env_uid = std::getenv("SHOONYA_UID");
    const char* env_jkey = std::getenv("SHOONYA_JKEY");
    const char* env_wlname = std::getenv("SHOONYA_WLNAME");
    
    if (env_uid) uid = env_uid;
    if (env_jkey) jKey = env_jkey;
    if (env_wlname) wlname = env_wlname;
    
    // Try command line arguments (format: uid jKey [wlname])
    if (argc >= 3) {
        uid = argv[1];
        jKey = argv[2];
        if (argc >= 4) {
            wlname = argv[3];
        }
    }
    
    try {
        // Unit tests
        testConstructor();
        
        // Integration test
        testGetMarketWatch(uid, jKey, wlname);
        
        std::cout << "\n========================================\n";
        std::cout << "  All Tests Completed\n";
        std::cout << "========================================\n";
        
    } catch (const std::exception& e) {
        std::cerr << "\n❌ Test suite failed with exception: " << e.what() << std::endl;
        return 1;
    }
    
    return 0;
}
