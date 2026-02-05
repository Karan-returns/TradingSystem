#include <gtest/gtest.h>

#include "orchestrator/MarketOrchestrator.h"
#include "strategy/strategies/RSI/RSIStrategy.h"
#include "ingestors/authenticators/enrich_auth.h"
#include "ingestors/historic/EnrichMoney_historic.h"
#include "ingestors/live/EnrichMoney_live.h"
#include "ingestors/storage/CandleStorage.h"
#include "storage/Mongo.h"
#include "common/MarketWatchParser.h"
#include "ingestors/pipeline/HistoricDataManager.h"

#include <chrono>
#include <thread>

using orchestrator::MarketOrchestrator;
using orchestrator::common::parseMarketWatchCSV;
using orchestrator::ingestor::pipeline::StockSymbol;

TEST(RSIPipelineTest, RunMarketOrchestratorWithRSIStrategy) {
    // Read authentication parameters from environment variables (or use defaults)
    const char* mobileEnv = std::getenv("ENRICH_MOBILE");
    const char* partnerCodeEnv = std::getenv("ENRICH_PARTNER_CODE");
    const char* partnerChannelEnv = std::getenv("ENRICH_PARTNER_CHANNEL");
    const char* apiKeyEnv = std::getenv("ENRICH_API_KEY");

    const std::string mobile = mobileEnv ? mobileEnv : "8235806738";
    const std::string partnerCode = partnerCodeEnv ? partnerCodeEnv : "OPTIONBASE";
    const std::string partnerChannel = partnerChannelEnv ? partnerChannelEnv : "GUESTWEB";
    const std::string apiKey = apiKeyEnv ? apiKeyEnv : "7eb664aa35ce463cbdf7b7087ab75b89";

    // Build EnrichMoney components
    auto authenticator = std::make_shared<orchestrator::ingestor::auth::AuthEnrichMoney>(
        mobile, partnerCode, partnerChannel, apiKey);
    nlohmann::json authJson = authenticator->authenticate();
    ASSERT_FALSE(authJson.empty()) << "Authentication failed: empty response";

    auto mongo = std::make_shared<orchestrator::storage::Mongo>("mongodb://localhost:27017", "trading_terminal");
    auto candleStorage = std::make_shared<orchestrator::ingestor::storage::CandleStorage>(mongo, "candles");

    auto historicIngestor = std::make_shared<orchestrator::ingestor::historic::EnrichMoneyHistoric>(authJson);

    const std::string host = "orca-cs-streaming.enrichmoney.in";
    const std::string port = "8181";
    const std::string path = "/wscs";

    networking::ReconnectConfig reconnectConfig;
    reconnectConfig.enabled = true;
    reconnectConfig.initialDelay = std::chrono::milliseconds(2000);
    reconnectConfig.backoffMultiplier = 1.5;
    reconnectConfig.maxDelay = std::chrono::milliseconds(30000);
    reconnectConfig.maxAttempts = 0;
    reconnectConfig.heartbeatEnabled = true;
    reconnectConfig.heartbeatInterval = std::chrono::milliseconds(30000);
    reconnectConfig.heartbeatMessage = R"({"t":"h"})";

    nlohmann::json initialAuthHeaders = nlohmann::json::object();
    auto liveIngestor = std::make_shared<orchestrator::ingestor::EnrichMoneyIngestor>(
        host, port, path, initialAuthHeaders, reconnectConfig);

    // Create MarketOrchestrator with injected components
    MarketOrchestrator orchestrator(authenticator, historicIngestor, liveIngestor, candleStorage);

    // Load CSV and build list of exactly 5 stocks
    const char* csvFileEnv = std::getenv("MARKET_WATCH_CSV");
    std::string csvFilename = csvFileEnv ? csvFileEnv : "test_market_watch.csv";

    auto entries = parseMarketWatchCSV(csvFilename);
    ASSERT_GE(entries.size(), 5u) << "Need at least 5 symbols in market watch CSV";

    std::vector<StockSymbol> stocks;
    stocks.reserve(5);
    for (std::size_t i = 0; i < 5 && i < entries.size(); ++i) {
        const auto& key = entries[i].first;  // "EXCHANGE|TOKENID"
        const auto& ticker = entries[i].second;

        auto pipePos = key.find('|');
        if (pipePos == std::string::npos) {
            continue;
        }
        std::string exchange = key.substr(0, pipePos);
        std::string tokenId = key.substr(pipePos + 1);
        stocks.emplace_back(exchange, tokenId, ticker);
    }

    ASSERT_EQ(stocks.size(), 5u) << "Failed to build 5 valid StockSymbol entries from CSV";

    // Run EnrichMoney pipeline with only the selected 5 stocks
    bool success = orchestrator.runEnrichMoneyPipeline(stocks);
    ASSERT_TRUE(success) << "Failed to start EnrichMoney pipeline with RSI strategy";

    // Let the pipeline and RSI strategy run briefly
    std::this_thread::sleep_for(std::chrono::seconds(140000));

    orchestrator.stopPipeline();
}

int main(int argc, char** argv) {
    ::testing::InitGoogleTest(&argc, argv);
    return RUN_ALL_TESTS();
}


