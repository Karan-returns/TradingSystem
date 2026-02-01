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
    
    EXPECT_FALSE(result.empty()) << "Authentication should return a non-empty JSON response";
}

int main(int argc, char **argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}

