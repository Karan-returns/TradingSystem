#include <gtest/gtest.h>
#include "../../src/ingestors/authenticators/enrich_auth.h"
#include <nlohmann/json.hpp>
#include <cstdlib>
#include <string>

using namespace orchestrator::ingestor::auth;

TEST(EnrichAuthTest, AuthenticateTest) {
    // Read authentication parameters from environment variables
    const char* mobileEnv = std::getenv("ENRICH_MOBILE");
    const char* partnerCodeEnv = std::getenv("ENRICH_PARTNER_CODE");
    const char* partnerChannelEnv = std::getenv("ENRICH_PARTNER_CHANNEL");
    const char* apiKeyEnv = std::getenv("ENRICH_API_KEY");
    
    // Check if all required environment variables are set
    ASSERT_NE(mobileEnv, nullptr) << "ENRICH_MOBILE environment variable not set";
    ASSERT_NE(partnerCodeEnv, nullptr) << "ENRICH_PARTNER_CODE environment variable not set";
    ASSERT_NE(partnerChannelEnv, nullptr) << "ENRICH_PARTNER_CHANNEL environment variable not set";
    ASSERT_NE(apiKeyEnv, nullptr) << "ENRICH_API_KEY environment variable not set";
    
    const std::string mobile = mobileEnv;
    const std::string partnerCode = partnerCodeEnv;
    const std::string partnerChannel = partnerChannelEnv;
    const std::string apiKey = apiKeyEnv;
    
    AuthEnrichMoney authenticator(mobile, partnerCode, partnerChannel, apiKey);
    nlohmann::json result = authenticator.authenticate();
    std::string result_str = result.dump();

    std::cout << "Authentication result: " << result_str << std::endl;
    // Check if authentication was successful
    ASSERT_FALSE(result.empty()) 
        << "Authentication failed - returned empty JSON. "
        << "This could be due to:\n"
        << "  1. Network connectivity issues (check if api.enrichmoney.in is reachable)\n"
        << "  2. Invalid credentials (check ENRICH_MOBILE, ENRICH_PARTNER_CODE, etc.)\n"
        << "  3. API endpoint issues\n"
        << "Check the logs above for detailed error messages.";
    
    // If we get here, authentication was successful
    // Verify the response has expected structure
    EXPECT_TRUE(result.is_object()) << "Authentication response should be a JSON object";
}

int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

