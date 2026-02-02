#include <iostream>
#include <cstdlib>
#include <string>
#include <algorithm>
#include <cctype>
#include <nlohmann/json.hpp>
#include "../../src/oms/authenticators/shoonya_auth.h"
#include <spdlog/spdlog.h>

using namespace orchestrator::oms::auth;

int main(int argc, char **argv) {
    // Setup logging
    spdlog::set_level(spdlog::level::info);
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] %v");

    std::cout << "\n=== Shoonya OMS Authentication Test ===\n\n";

    // Read authentication parameters from environment variables
    const char* uidEnv = std::getenv("SHOONYA_UID");
    const char* passwordEnv = std::getenv("SHOONYA_PASSWORD");
    const char* factor2Env = std::getenv("SHOONYA_FACTOR2");
    const char* vcEnv = std::getenv("SHOONYA_VC");
    const char* apiKeyEnv = std::getenv("SHOONYA_API_KEY");
    const char* imeiEnv = std::getenv("SHOONYA_IMEI");
    const char* apkversionEnv = std::getenv("SHOONYA_APKVERSION");
    const char* sourceEnv = std::getenv("SHOONYA_SOURCE");
    
    // Check required environment variables
    if (!uidEnv || !passwordEnv || !factor2Env || !vcEnv || !apiKeyEnv) {
        std::cerr << "❌ Missing required environment variables!\n";
        std::cerr << "\nRequired variables:\n";
        std::cerr << "  SHOONYA_UID       - User ID\n";
        std::cerr << "  SHOONYA_PASSWORD  - Plain text password (will be hashed with SHA256)\n";
        std::cerr << "  SHOONYA_FACTOR2   - Second factor (e.g., TOTP)\n";
        std::cerr << "  SHOONYA_VC        - Vendor code\n";
        std::cerr << "  SHOONYA_API_KEY   - Plain text API key (will be hashed as SHA256(uid|apiKey))\n";
        std::cerr << "\nOptional variables:\n";
        std::cerr << "  SHOONYA_IMEI      - IMEI/Device identifier (default: DESKTOP123)\n";
        std::cerr << "  SHOONYA_APKVERSION - APK version (default: 1.0.0)\n";
        std::cerr << "  SHOONYA_SOURCE    - Source identifier (default: API)\n";
        std::cerr << "\nTo use .env file:\n";
        std::cerr << "  source .env\n";
        std::cerr << "  ./test_shoonya_auth\n\n";
        std::cerr << "Or set variables manually:\n";
        std::cerr << "  export SHOONYA_UID='FN182960'\n";
        std::cerr << "  export SHOONYA_PASSWORD='your_password'\n";
        std::cerr << "  export SHOONYA_FACTOR2='your_totp'\n";
        std::cerr << "  export SHOONYA_VC='FN182960_U'\n";
        std::cerr << "  export SHOONYA_API_KEY='your_api_key'\n";
        std::cerr << "  export SHOONYA_IMEI='abc1234'\n";
        std::cerr << "  ./test_shoonya_auth\n\n";
        return 1;
    }
    
    const std::string uid = uidEnv;
    const std::string password = passwordEnv;
    const std::string factor2 = factor2Env;
    const std::string vc = vcEnv;
    const std::string apiKey = apiKeyEnv;
    const std::string imei = imeiEnv ? imeiEnv : "DESKTOP123";
    const std::string apkversion = apkversionEnv ? apkversionEnv : "1.0.0";
    const std::string source = sourceEnv ? sourceEnv : "API";

    std::cout << "Configuration:\n";
    std::cout << "  UID:        " << uid << "\n";
    std::cout << "  VC:         " << vc << "\n";
    std::cout << "  Factor2:    " << factor2 << "\n";
    std::cout << "  IMEI:       " << imei << "\n";
    std::cout << "  APK Version: " << apkversion << "\n";
    std::cout << "  Source:     " << source << "\n";
    std::cout << "  Password:   " << std::string(password.length(), '*') << " (will be hashed)\n";
    std::cout << "  API Key:    " << apiKey.substr(0, 10) << "..." << " (will be hashed as SHA256(uid|apiKey))\n";
    std::cout << "\n";

    // Create authenticator (it will compute SHA256 hashes internally)
    std::cout << "Creating Shoonya authenticator...\n";
    std::cout << "  Computing SHA256(password)...\n";
    std::cout << "  Computing SHA256(uid|apiKey)...\n";
    AuthShoonya authenticator(uid, password, factor2, vc, apiKey, imei, apkversion, source);

    // Perform authentication
    std::cout << "Performing authentication...\n";
    std::cout << "Endpoint: https://api.shoonya.com/NorenWClientTP/QuickAuth\n\n";
    
    nlohmann::json result = authenticator.authenticate();

    // Print results
    std::cout << "\n" << std::string(60, '=') << "\n";
    std::cout << "Authentication Response:\n";
    std::cout << std::string(60, '=') << "\n\n";

    if (result.empty()) {
        std::cerr << "❌ Authentication failed - returned empty JSON\n";
        std::cerr << "\nPossible reasons:\n";
        std::cerr << "  1. Network connectivity issues\n";
        std::cerr << "  2. Invalid credentials\n";
        std::cerr << "  3. API endpoint issues\n";
        std::cerr << "  4. Check the logs above for detailed error messages\n";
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
            std::cout << "✅ Authentication successful!\n\n";
            
            // Print some common fields if they exist
            if (result.contains("susertoken")) {
                std::cout << "Session Token: " << result["susertoken"].get<std::string>().substr(0, 20) << "...\n";
            }
            if (result.contains("uid")) {
                std::cout << "User ID: " << result["uid"].get<std::string>() << "\n";
            }
            if (result.contains("actid")) {
                std::cout << "Account ID: " << result["actid"].get<std::string>() << "\n";
            }
        } else {
            std::cerr << "⚠️  Authentication returned status: " << stat << "\n";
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

