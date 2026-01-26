#include "../src/oms/shoonya/login/AuthShoonya.h"
#include "../src/interfaces/oms/IomsLogin.h"
#include <spdlog/spdlog.h>
#include <iostream>
#include <cassert>
#include <cstring>
#include <cstdlib>

using namespace orchestrator::oms::shoonya::auth;
using namespace orchestrator::interfaces::oms;
using json = nlohmann::json;

// Helper function to print test results
void printTestResult(const std::string& testName, bool passed) {
    std::cout << (passed ? "✅" : "❌") << " " << testName << std::endl;
}

// Test 1: Constructor initialization
void testConstructor() {
    std::cout << "\n[Test 1] Testing constructor initialization...\n";
    
    AuthShoonya auth("TEST_UID", "TEST_PWD", "123456", "TEST_UID_U", "TEST_APPKEY", "DESKTOP123", "test_cookie");
    
    bool passed = true;
    
    // Test initial state
    if (auth.isAuthenticated()) {
        std::cerr << "  ❌ Should not be authenticated initially\n";
        passed = false;
    }
    
    if (!auth.getAuthToken().empty()) {
        std::cerr << "  ❌ Auth token should be empty initially\n";
        passed = false;
    }
    
    printTestResult("Constructor initialization", passed);
}

// Test 2: IomsLogin interface implementation
void testIomsLoginInterface() {
    std::cout << "\n[Test 2] Testing IomsLogin interface implementation...\n";
    
    AuthShoonya auth("TEST_UID", "TEST_PWD", "123456", "TEST_UID_U", "TEST_APPKEY");
    
    // Test that AuthShoonya implements IomsLogin
    IomsLogin* loginInterface = &auth;
    bool passed = (loginInterface != nullptr);
    
    if (passed) {
        // Test that methods are accessible through interface
        bool isAuth = loginInterface->isAuthenticated();
        std::string token = loginInterface->getAuthToken();
        passed = (!isAuth && token.empty()); // Should be false and empty initially
    }
    
    printTestResult("IomsLogin interface implementation", passed);
}

// Test 3: Authentication state tracking (without actual login)
void testAuthenticationState() {
    std::cout << "\n[Test 3] Testing authentication state tracking...\n";
    
    AuthShoonya auth("TEST_UID", "TEST_PWD", "123456", "TEST_UID_U", "TEST_APPKEY");
    
    bool passed = true;
    
    // Initially should not be authenticated
    if (auth.isAuthenticated()) {
        std::cerr << "  ❌ Should not be authenticated initially\n";
        passed = false;
    }
    
    // Token should be empty initially
    if (!auth.getAuthToken().empty()) {
        std::cerr << "  ❌ Token should be empty initially\n";
        passed = false;
    }
    
    printTestResult("Authentication state tracking", passed);
}

// Test 4: Constructor with default parameters
void testConstructorDefaults() {
    std::cout << "\n[Test 4] Testing constructor with default parameters...\n";
    
    // Test with minimal parameters (imei and cookie should use defaults)
    AuthShoonya auth1("TEST_UID", "TEST_PWD", "123456", "TEST_UID_U", "TEST_APPKEY");
    
    // Test with custom imei
    AuthShoonya auth2("TEST_UID", "TEST_PWD", "123456", "TEST_UID_U", "TEST_APPKEY", "CUSTOM_IMEI");
    
    // Test with cookie
    AuthShoonya auth3("TEST_UID", "TEST_PWD", "123456", "TEST_UID_U", "TEST_APPKEY", "DESKTOP123", "test_cookie_value");
    
    bool passed = true;
    
    // All should be in unauthenticated state initially
    if (auth1.isAuthenticated() || auth2.isAuthenticated() || auth3.isAuthenticated()) {
        std::cerr << "  ❌ All instances should be unauthenticated initially\n";
        passed = false;
    }
    
    printTestResult("Constructor with default parameters", passed);
}

// Test 5: Actual login attempt (integration test)
// This requires valid credentials - will be skipped if credentials not provided
void testActualLogin(const std::string& uid, const std::string& pwd, 
                     const std::string& factor2, const std::string& vc,
                     const std::string& appkey, const std::string& cookie = "") {
    std::cout << "\n[Test 5] Testing actual login (integration test)...\n";
    
    if (uid.empty() || pwd.empty() || factor2.empty() || vc.empty() || appkey.empty()) {
        std::cout << "  ⚠️  Skipping - credentials not provided\n";
        std::cout << "     Set environment variables or pass as arguments:\n";
        std::cout << "     SHOONYA_UID, SHOONYA_PWD, SHOONYA_FACTOR2, SHOONYA_VC, SHOONYA_APPKEY\n";
        return;
    }
    
    AuthShoonya auth(uid, pwd, factor2, vc, appkey, "DESKTOP123", cookie);
    
    std::cout << "  Attempting login with UID: " << uid << "\n";
    
    // Test login() method (IomsLogin interface)
    json response = auth.login();
    
    bool passed = true;
    
    if (response.empty()) {
        std::cerr << "  ❌ Login returned empty response\n";
        passed = false;
    } else {
        std::cout << "  Response received: " << response.dump(2) << "\n";
        
        // Check if authentication was successful
        if (auth.isAuthenticated()) {
            std::string token = auth.getAuthToken();
            if (!token.empty()) {
                std::cout << "  ✅ Login successful! Token: " << token.substr(0, 20) << "...\n";
            } else {
                std::cout << "  ⚠️  Authenticated but no token extracted\n";
            }
        } else {
            // Check response for error status
            if (response.contains("stat") && response["stat"] == "Not_Ok") {
                std::cerr << "  ❌ Login failed: " << (response.contains("emsg") ? response["emsg"].get<std::string>() : "Unknown error") << "\n";
                passed = false;
            } else {
                std::cerr << "  ❌ Login failed - not authenticated\n";
                passed = false;
            }
        }
    }
    
    // Test authenticate() method (IAuthenticator interface) - should work the same
    if (passed) {
        AuthShoonya auth2(uid, pwd, factor2, vc, appkey, "DESKTOP123", cookie);
        json authResponse = auth2.authenticate();
        
        if (auth2.isAuthenticated() && !auth2.getAuthToken().empty()) {
            std::cout << "  ✅ authenticate() method also works correctly\n";
        } else {
            std::cerr << "  ❌ authenticate() method failed\n";
            passed = false;
        }
    }
    
    printTestResult("Actual login (integration test)", passed);
}

// Test 6: Legacy free function
void testLegacyFunction(const std::string& uid, const std::string& pwd,
                        const std::string& factor2, const std::string& vc,
                        const std::string& appkey) {
    std::cout << "\n[Test 6] Testing legacy authenticateShoonya function...\n";
    
    if (uid.empty() || pwd.empty() || factor2.empty() || vc.empty() || appkey.empty()) {
        std::cout << "  ⚠️  Skipping - credentials not provided\n";
        return;
    }
    
    json response = authenticateShoonya(uid, pwd, factor2, vc, appkey);
    
    bool passed = !response.empty();
    
    if (passed) {
        std::cout << "  ✅ Legacy function returned response\n";
        if (response.contains("stat")) {
            std::cout << "  Status: " << response["stat"].get<std::string>() << "\n";
        }
    } else {
        std::cerr << "  ❌ Legacy function returned empty response\n";
    }
    
    printTestResult("Legacy authenticateShoonya function", passed);
}

// Test 7: Multiple login attempts
void testMultipleLoginAttempts(const std::string& uid, const std::string& pwd,
                                const std::string& factor2, const std::string& vc,
                                const std::string& appkey) {
    std::cout << "\n[Test 7] Testing multiple login attempts...\n";
    
    if (uid.empty() || pwd.empty() || factor2.empty() || vc.empty() || appkey.empty()) {
        std::cout << "  ⚠️  Skipping - credentials not provided\n";
        return;
    }
    
    AuthShoonya auth(uid, pwd, factor2, vc, appkey);
    
    // First login
    json response1 = auth.login();
    bool firstSuccess = auth.isAuthenticated();
    std::string token1 = auth.getAuthToken();
    
    // Second login (should work again)
    json response2 = auth.login();
    bool secondSuccess = auth.isAuthenticated();
    std::string token2 = auth.getAuthToken();
    
    bool passed = firstSuccess && secondSuccess;
    
    if (passed) {
        std::cout << "  ✅ Multiple login attempts successful\n";
        if (token1 == token2) {
            std::cout << "  ✅ Tokens match (same session)\n";
        } else {
            std::cout << "  ℹ️  Tokens differ (new session created)\n";
        }
    } else {
        std::cerr << "  ❌ Multiple login attempts failed\n";
    }
    
    printTestResult("Multiple login attempts", passed);
}

// Test 8: SHA256 hashing utilities
void testSHA256Hashing() {
    std::cout << "\n[Test 8] Testing SHA256 hashing utilities...\n";
    
    // Test password hashing
    std::string password = "Govind@18";
    std::string pwdHash = AuthShoonya::hashPassword(password);
    
    // Test appkey hashing
    std::string uid = "FA383825";
    std::string apiKey = "5f6718aec13a824d6b9d765e82e01c92";
    std::string appkeyHash = AuthShoonya::hashAppKey(uid, apiKey);
    
    bool passed = true;
    
    // Verify hashes are not empty and are 64 characters (SHA256 hex = 64 chars)
    if (pwdHash.empty() || pwdHash.length() != 64) {
        std::cerr << "  ❌ Password hash is invalid (length: " << pwdHash.length() << ")\n";
        passed = false;
    } else {
        std::cout << "  ✅ Password hash computed: " << pwdHash.substr(0, 16) << "...\n";
    }
    
    if (appkeyHash.empty() || appkeyHash.length() != 64) {
        std::cerr << "  ❌ AppKey hash is invalid (length: " << appkeyHash.length() << ")\n";
        passed = false;
    } else {
        std::cout << "  ✅ AppKey hash computed: " << appkeyHash.substr(0, 16) << "...\n";
    }
    
    // Test that same input produces same hash
    std::string pwdHash2 = AuthShoonya::hashPassword(password);
    if (pwdHash != pwdHash2) {
        std::cerr << "  ❌ Password hash is not deterministic\n";
        passed = false;
    }
    
    std::string appkeyHash2 = AuthShoonya::hashAppKey(uid, apiKey);
    if (appkeyHash != appkeyHash2) {
        std::cerr << "  ❌ AppKey hash is not deterministic\n";
        passed = false;
    }
    
    printTestResult("SHA256 hashing utilities", passed);
}

// Test 9: Login with plain credentials (using convenience constructor)
void testLoginWithPlainCredentials(const std::string& uid, const std::string& plainPassword,
                                  const std::string& factor2, const std::string& vc,
                                  const std::string& apiKey) {
    std::cout << "\n[Test 9] Testing login with plain credentials (auto-hashing)...\n";
    
    if (uid.empty() || plainPassword.empty() || factor2.empty() || vc.empty() || apiKey.empty()) {
        std::cout << "  ⚠️  Skipping - credentials not provided\n";
        std::cout << "     Set environment variables:\n";
        std::cout << "     SHOONYA_UID, SHOONYA_PLAIN_PWD, SHOONYA_FACTOR2, SHOONYA_VC, SHOONYA_APIKEY\n";
        return;
    }
    
    // Use convenience constructor that automatically computes SHA256 hashes
    AuthShoonya auth = AuthShoonya::createWithPlainCredentials(
        uid, plainPassword, factor2, vc, apiKey);
    
    std::cout << "  Attempting login with plain credentials (auto-hashed)...\n";
    
    json response = auth.login();
    
    bool passed = true;
    
    if (response.empty()) {
        std::cerr << "  ❌ Login returned empty response\n";
        passed = false;
    } else {
        std::cout << "  Response received: " << response.dump(2) << "\n";
        
        if (auth.isAuthenticated()) {
            std::string token = auth.getAuthToken();
            if (!token.empty()) {
                std::cout << "  ✅ Login successful with plain credentials! Token: " 
                         << token.substr(0, 20) << "...\n";
            } else {
                std::cout << "  ⚠️  Authenticated but no token extracted\n";
            }
        } else {
            if (response.contains("stat") && response["stat"] == "Not_Ok") {
                std::cerr << "  ❌ Login failed: " 
                         << (response.contains("emsg") ? response["emsg"].get<std::string>() : "Unknown error") 
                         << "\n";
                passed = false;
            } else {
                std::cerr << "  ❌ Login failed - not authenticated\n";
                passed = false;
            }
        }
    }
    
    printTestResult("Login with plain credentials (auto-hashing)", passed);
}

int main(int argc, char* argv[]) {
    // Setup logging
    spdlog::set_level(spdlog::level::info);
    spdlog::set_pattern("[%Y-%m-%d %H:%M:%S.%e] [%^%l%$] %v");
    
    std::cout << "========================================\n";
    std::cout << "  AuthShoonya Test Suite\n";
    std::cout << "========================================\n";
    
    // Get credentials from environment variables or command line arguments
    std::string uid, pwd, factor2, vc, appkey, cookie;
    std::string plainPassword, apiKey;  // For plain credential tests
    
    // Try environment variables first
    const char* env_uid = std::getenv("SHOONYA_UID");
    const char* env_pwd = std::getenv("SHOONYA_PWD");
    const char* env_factor2 = std::getenv("SHOONYA_FACTOR2");
    const char* env_vc = std::getenv("SHOONYA_VC");
    const char* env_appkey = std::getenv("SHOONYA_APPKEY");
    const char* env_cookie = std::getenv("SHOONYA_COOKIE");
    const char* env_plain_pwd = std::getenv("SHOONYA_PLAIN_PWD");
    const char* env_apikey = std::getenv("SHOONYA_APIKEY");
    
    if (env_uid) uid = env_uid;
    if (env_pwd) pwd = env_pwd;
    if (env_factor2) factor2 = env_factor2;
    if (env_vc) vc = env_vc;
    if (env_appkey) appkey = env_appkey;
    if (env_cookie) cookie = env_cookie;
    if (env_plain_pwd) plainPassword = env_plain_pwd;
    if (env_apikey) apiKey = env_apikey;
    
    // Try command line arguments (format: uid pwd factor2 vc appkey [cookie])
    if (argc >= 6) {
        uid = argv[1];
        pwd = argv[2];
        factor2 = argv[3];
        vc = argv[4];
        appkey = argv[5];
        if (argc >= 7) {
            cookie = argv[6];
        }
    }
    
    try {
        // Unit tests (don't require credentials)
        testConstructor();
        testIomsLoginInterface();
        testAuthenticationState();
        testConstructorDefaults();
        testSHA256Hashing();
        
        // Integration tests (require credentials)
        testActualLogin(uid, pwd, factor2, vc, appkey, cookie);
        testLegacyFunction(uid, pwd, factor2, vc, appkey);
        testMultipleLoginAttempts(uid, pwd, factor2, vc, appkey);
        testLoginWithPlainCredentials(uid, plainPassword, factor2, vc, apiKey);
        
        std::cout << "\n========================================\n";
        std::cout << "  All Tests Completed\n";
        std::cout << "========================================\n";
        
    } catch (const std::exception& e) {
        std::cerr << "\n❌ Test suite failed with exception: " << e.what() << std::endl;
        return 1;
    }
    
    return 0;
}

