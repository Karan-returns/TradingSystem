#include "MarketOrchestrator.h"
#include "../ingestors/pipeline/Pipeline.h"
#include "../ingestors/authenticators/enrich_auth.h"
#include "../ingestors/historic/EnrichMoney_historic.h"
#include "../ingestors/live/EnrichMoney_live.h"
#include "../ingestors/storage/CandleStorage.h"
#include "../storage/Mongo.h"
#include "../common/Logger.h"
#include "../strategy/StrategyExecutor.h"
#include "../strategy/StrategyManager.h"
#include "../strategy/StrategyModels.h"
#include "../strategy/StrategyRegistry.h"
#include "../strategy/strategies/RSI/RSIStrategy.h"
#include <cstdlib>
#include <chrono>
#include <thread>

namespace orchestrator {

MarketOrchestrator& MarketOrchestrator::getInstance() {
    static MarketOrchestrator instance;
    return instance;
}

bool MarketOrchestrator::runEnrichMoneyPipeline(
    const std::string& csvFilename,
    const std::string& mobile,
    const std::string& partnerCode,
    const std::string& partnerChannel,
    const std::string& apiKey,
    const std::string& mongoUri,
    const std::string& mongoDbName,
    const std::string& mongoCollectionName
) {
    auto logger = orchestrator::common::Logger::get("MarketOrchestrator");
    
    // Stop existing pipeline if running
    if (pipeline_) {
        logger->warn("Stopping existing pipeline before starting new one");
        stopPipeline();
    }

    try {
        // Read configuration from environment variables or use provided/default values
        const char* mobileEnv = std::getenv("ENRICH_MOBILE");
        const char* partnerCodeEnv = std::getenv("ENRICH_PARTNER_CODE");
        const char* partnerChannelEnv = std::getenv("ENRICH_PARTNER_CHANNEL");
        const char* apiKeyEnv = std::getenv("ENRICH_API_KEY");
        const char* mongoUriEnv = std::getenv("MONGODB_URI");
        const char* csvFileEnv = std::getenv("MARKET_WATCH_CSV");

        const std::string finalMobile = !mobile.empty() ? mobile : (mobileEnv ? mobileEnv : "8235806738");
        const std::string finalPartnerCode = !partnerCode.empty() ? partnerCode : (partnerCodeEnv ? partnerCodeEnv : "OPTIONBASE");
        const std::string finalPartnerChannel = !partnerChannel.empty() ? partnerChannel : (partnerChannelEnv ? partnerChannelEnv : "GUESTWEB");
        const std::string finalApiKey = !apiKey.empty() ? apiKey : (apiKeyEnv ? apiKeyEnv : "7eb664aa35ce463cbdf7b7087ab75b89");
        const std::string finalMongoUri = !mongoUri.empty() ? mongoUri : (mongoUriEnv ? mongoUriEnv : "mongodb://localhost:27017");
        const std::string finalCsvFilename = !csvFilename.empty() ? csvFilename : (csvFileEnv ? csvFileEnv : "test_market_watch.csv");

        logger->info("Starting EnrichMoney pipeline with configuration:");
        logger->info("  CSV File: {}", finalCsvFilename);
        logger->info("  Mobile: {}", finalMobile);
        logger->info("  Partner Code: {}", finalPartnerCode);
        logger->info("  MongoDB URI: {}", finalMongoUri);

        // Step 1: Authenticate
        logger->info("Authenticating...");
        auto authenticator = std::make_shared<orchestrator::ingestor::auth::AuthEnrichMoney>(
            finalMobile, finalPartnerCode, finalPartnerChannel, finalApiKey
        );
        nlohmann::json authJson = authenticator->authenticate();
        
        if (authJson.empty()) {
            logger->error("Authentication failed: empty response");
            return false;
        }
        logger->info("Authentication successful");

        // Step 2: Create MongoDB and CandleStorage
        logger->info("Setting up storage...");
        auto mongo = std::make_shared<orchestrator::storage::Mongo>(finalMongoUri, mongoDbName);
        auto candleStorage = std::make_shared<orchestrator::ingestor::storage::CandleStorage>(mongo, mongoCollectionName);
        logger->info("Storage setup complete");

        // Step 3: Create Historic Ingestor
        logger->info("Creating historic ingestor...");
        auto historicIngestor = std::make_shared<orchestrator::ingestor::historic::EnrichMoneyHistoric>(authJson);
        logger->info("Historic ingestor created");

        // Step 4: Create Live Ingestor
        logger->info("Creating live ingestor...");
        const std::string host = "orca-cs-streaming.enrichmoney.in";
        const std::string port = "8181";
        const std::string path = "/wscs";

        networking::ReconnectConfig reconnectConfig;
        reconnectConfig.enabled = true;
        reconnectConfig.initialDelay = std::chrono::milliseconds(2000);
        reconnectConfig.backoffMultiplier = 1.5;
        reconnectConfig.maxDelay = std::chrono::milliseconds(30000);
        reconnectConfig.maxAttempts = 0;
        
        // Heartbeat configuration - EnrichMoney expects JSON heartbeat messages
        reconnectConfig.heartbeatEnabled = true;
        reconnectConfig.heartbeatInterval = std::chrono::milliseconds(30000);  // 30 seconds
        reconnectConfig.heartbeatMessage = R"({"t":"h"})";  // Application-level heartbeat

        nlohmann::json initialAuthHeaders = nlohmann::json::object();
        auto liveIngestor = std::make_shared<orchestrator::ingestor::EnrichMoneyIngestor>(
            host, port, path, initialAuthHeaders, reconnectConfig
        );
        logger->info("Live ingestor created");

        // Step 5: Create Pipeline with CSV file
        logger->info("Creating pipeline from CSV file: {}", finalCsvFilename);
        pipeline_ = std::make_unique<orchestrator::ingestor::pipeline::Pipeline>(
            historicIngestor,
            liveIngestor,
            authenticator,
            candleStorage,
            finalCsvFilename,
            getData1min(),
            getData1hour(),
            getData1day(),
            getData5min(),
            getData15min(),
            getData30min(),
            getData4hour(),
            getDataMutex()
        );
        logger->info("Pipeline created");

        // Step 6: Run the pipeline
        logger->info("Running pipeline...");
        pipeline_->run();
        
        // Wait a bit to check if pipeline started successfully
        std::this_thread::sleep_for(std::chrono::milliseconds(500));
        
        if (!pipeline_->isRunning()) {
            logger->error("Pipeline failed to start");
            pipeline_.reset();
            return false;
        }

        logger->info("Pipeline started successfully");

        // Step 7: Initialize strategy infrastructure and start RSI strategy
        logger->info("Initializing RSI strategy...");

        // Create StrategyManager and StrategyExecutor if not already present
        if (!strategyManager_) {
            strategyManager_ = std::make_unique<orchestrator::strategy::StrategyManager>();
        }
        if (!strategyExecutor_) {
            strategyExecutor_ = std::make_unique<orchestrator::strategy::StrategyExecutor>();
        }

        // Create RSI strategy on the 1-minute data map
        using CandleMap = orchestrator::strategies::RSIStrategy::CandleMap;
        CandleMap& data1min = reinterpret_cast<CandleMap&>(getData1min());

        rsiStrategy_ = std::make_unique<orchestrator::strategies::RSIStrategy>(
            data1min,
            "1min"
        );

        // Register RSI strategy in the registry
        orchestrator::strategy::StrategyRegistry::instance().register_strategy(
            std::shared_ptr<orchestrator::interfaces::strategy::IStrategy>(rsiStrategy_.get(),
                                                                           [](orchestrator::interfaces::strategy::IStrategy*) {
                                                                               // no-op deleter, lifetime managed by MarketOrchestrator
                                                                           })
        );

        // Execute RSI strategy via executor (starts its background thread)
        orchestrator::strategy::StrategyRequest req;
        req.name = "RSI";
        req.context.timeframe = "1min";
        strategyExecutor_->execute_strategy(req, *strategyManager_);

        logger->info("RSI strategy initialized and started");
        return true;

    } catch (const std::exception& e) {
        logger->error("Exception in runEnrichMoneyPipeline: {}", e.what());
        pipeline_.reset();
        return false;
    }
}

void MarketOrchestrator::stopPipeline() {
    auto logger = orchestrator::common::Logger::get("MarketOrchestrator");
    
    if (pipeline_) {
        logger->info("Stopping pipeline...");
        pipeline_->stop();
        pipeline_.reset();
        logger->info("Pipeline stopped");
    } else {
        logger->warn("No pipeline to stop");
    }
}

bool MarketOrchestrator::runEnrichMoneyPipeline(
    const std::vector<orchestrator::ingestor::pipeline::StockSymbol>& stocks,
    const std::string& mobile,
    const std::string& partnerCode,
    const std::string& partnerChannel,
    const std::string& apiKey,
    const std::string& mongoUri,
    const std::string& mongoDbName,
    const std::string& mongoCollectionName
) {
    auto logger = orchestrator::common::Logger::get("MarketOrchestrator");

    // Stop existing pipeline if running
    if (pipeline_) {
        logger->warn("Stopping existing pipeline before starting new one");
        stopPipeline();
    }

    try {
        // Read configuration from environment variables or use provided/default values
        const char* mobileEnv = std::getenv("ENRICH_MOBILE");
        const char* partnerCodeEnv = std::getenv("ENRICH_PARTNER_CODE");
        const char* partnerChannelEnv = std::getenv("ENRICH_PARTNER_CHANNEL");
        const char* apiKeyEnv = std::getenv("ENRICH_API_KEY");
        const char* mongoUriEnv = std::getenv("MONGODB_URI");

        const std::string finalMobile = !mobile.empty() ? mobile : (mobileEnv ? mobileEnv : "8235806738");
        const std::string finalPartnerCode = !partnerCode.empty() ? partnerCode : (partnerCodeEnv ? partnerCodeEnv : "OPTIONBASE");
        const std::string finalPartnerChannel = !partnerChannel.empty() ? partnerChannel : (partnerChannelEnv ? partnerChannelEnv : "GUESTWEB");
        const std::string finalApiKey = !apiKey.empty() ? apiKey : (apiKeyEnv ? apiKeyEnv : "7eb664aa35ce463cbdf7b7087ab75b89");
        const std::string finalMongoUri = !mongoUri.empty() ? mongoUri : (mongoUriEnv ? mongoUriEnv : "mongodb://localhost:27017");

        logger->info("Starting EnrichMoney pipeline with explicit stock list:");
        logger->info("  Stocks count: {}", stocks.size());
        logger->info("  Mobile: {}", finalMobile);
        logger->info("  Partner Code: {}", finalPartnerCode);
        logger->info("  MongoDB URI: {}", finalMongoUri);

        // Step 1: Authenticate
        logger->info("Authenticating...");
        auto authenticator = std::make_shared<orchestrator::ingestor::auth::AuthEnrichMoney>(
            finalMobile, finalPartnerCode, finalPartnerChannel, finalApiKey
        );
        nlohmann::json authJson = authenticator->authenticate();

        if (authJson.empty()) {
            logger->error("Authentication failed: empty response");
            return false;
        }
        logger->info("Authentication successful");

        // Step 2: Create MongoDB and CandleStorage
        logger->info("Setting up storage...");
        auto mongo = std::make_shared<orchestrator::storage::Mongo>(finalMongoUri, mongoDbName);
        auto candleStorage = std::make_shared<orchestrator::ingestor::storage::CandleStorage>(mongo, mongoCollectionName);
        logger->info("Storage setup complete");

        // Step 3: Create Historic Ingestor
        logger->info("Creating historic ingestor...");
        auto historicIngestor = std::make_shared<orchestrator::ingestor::historic::EnrichMoneyHistoric>(authJson);
        logger->info("Historic ingestor created");

        // Step 4: Create Live Ingestor
        logger->info("Creating live ingestor...");
        const std::string host = "orca-cs-streaming.enrichmoney.in";
        const std::string port = "8181";
        const std::string path = "/wscs";

        networking::ReconnectConfig reconnectConfig;
        reconnectConfig.enabled = true;
        reconnectConfig.initialDelay = std::chrono::milliseconds(2000);
        reconnectConfig.backoffMultiplier = 1.5;
        reconnectConfig.maxDelay = std::chrono::milliseconds(30000);
        reconnectConfig.maxAttempts = 0;

        // Heartbeat configuration - EnrichMoney expects JSON heartbeat messages
        reconnectConfig.heartbeatEnabled = true;
        reconnectConfig.heartbeatInterval = std::chrono::milliseconds(30000);  // 30 seconds
        reconnectConfig.heartbeatMessage = R"({"t":"h"})";  // Application-level heartbeat

        nlohmann::json initialAuthHeaders = nlohmann::json::object();
        auto liveIngestor = std::make_shared<orchestrator::ingestor::EnrichMoneyIngestor>(
            host, port, path, initialAuthHeaders, reconnectConfig
        );
        logger->info("Live ingestor created");

        // Step 5: Create Pipeline with explicit stock list
        logger->info("Creating pipeline with explicit stock list");
        pipeline_ = std::make_unique<orchestrator::ingestor::pipeline::Pipeline>(
            historicIngestor,
            liveIngestor,
            authenticator,
            candleStorage,
            stocks,
            getData1min(),
            getData1hour(),
            getData1day(),
            getData5min(),
            getData15min(),
            getData30min(),
            getData4hour(),
            getDataMutex()
        );
        logger->info("Pipeline created");

        // Step 6: Run the pipeline
        logger->info("Running pipeline...");
        pipeline_->run();

        // Wait a bit to check if pipeline started successfully
        std::this_thread::sleep_for(std::chrono::milliseconds(500));

        if (!pipeline_->isRunning()) {
            logger->error("Pipeline failed to start");
            pipeline_.reset();
            return false;
        }

        logger->info("Pipeline started successfully");

        // Step 7: Initialize strategy infrastructure and start RSI strategy
        logger->info("Initializing RSI strategy...");

        if (!strategyManager_) {
            strategyManager_ = std::make_unique<orchestrator::strategy::StrategyManager>();
        }
        if (!strategyExecutor_) {
            strategyExecutor_ = std::make_unique<orchestrator::strategy::StrategyExecutor>();
        }

        using CandleMap = orchestrator::strategies::RSIStrategy::CandleMap;
        CandleMap& data1min = reinterpret_cast<CandleMap&>(getData1min());

        rsiStrategy_ = std::make_unique<orchestrator::strategies::RSIStrategy>(
            data1min,
            "1min"
        );

        orchestrator::strategy::StrategyRegistry::instance().register_strategy(
            std::shared_ptr<orchestrator::interfaces::strategy::IStrategy>(rsiStrategy_.get(),
                                                                           [](orchestrator::interfaces::strategy::IStrategy*) {
                                                                               // no-op deleter
                                                                           })
        );

        orchestrator::strategy::StrategyRequest req;
        req.name = "RSI";
        req.context.timeframe = "1min";
        strategyExecutor_->execute_strategy(req, *strategyManager_);

        logger->info("RSI strategy initialized and started");
        return true;

    } catch (const std::exception& e) {
        logger->error("Exception in runEnrichMoneyPipeline(stocks): {}", e.what());
        pipeline_.reset();
        return false;
    }
}

} // namespace orchestrator
