#include "MarketOrchestrator.h"

#include "../ingestors/pipeline/Pipeline.h"
#include "../common/Logger.h"
#include "../strategy/StrategyOrchestrator.h"
#include "../factory/StrategyFactory.h"

#include <yaml-cpp/yaml.h>
#include <cstdlib>
#include <chrono>
#include <thread>

namespace orchestrator {

MarketOrchestrator::MarketOrchestrator(
    std::shared_ptr<::interfaces::ingestor::IAuthenticator> authenticator,
    std::shared_ptr<orchestrator::interfaces::ingestor::IHistoricIngestor> historicIngestor,
    std::shared_ptr<orchestrator::interfaces::ingestor::ILiveIngestor> liveIngestor,
    std::shared_ptr<orchestrator::interfaces::storage::ICandleStorage> candleStorage
)
    : authenticator_(std::move(authenticator)),
      historicIngestor_(std::move(historicIngestor)),
      liveIngestor_(std::move(liveIngestor)),
      candleStorage_(std::move(candleStorage)) {}

MarketOrchestrator::~MarketOrchestrator() = default;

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
        const char* csvFileEnv = std::getenv("MARKET_WATCH_CSV");
        const std::string finalCsvFilename = !csvFilename.empty() ? csvFilename : (csvFileEnv ? csvFileEnv : "test_market_watch.csv");

        logger->info("Starting EnrichMoney pipeline with configuration:");
        logger->info("  CSV File: {}", finalCsvFilename);

        if (!authenticator_ || !historicIngestor_ || !liveIngestor_ || !candleStorage_) {
            logger->error("Ingestor dependencies are not initialized");
            return false;
        }

        // Create Pipeline with CSV file using injected ingestors
        logger->info("Creating pipeline from CSV file: {}", finalCsvFilename);
        pipeline_ = std::make_unique<orchestrator::ingestor::pipeline::Pipeline>(
            historicIngestor_,
            liveIngestor_,
            authenticator_,
            candleStorage_,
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

        // Step 7: Initialize strategy orchestrator from config and start strategies
        logger->info("Initializing strategies from config...");

        if (!strategyOrchestrator_) {
            strategyOrchestrator_ = std::make_unique<orchestrator::strategy::StrategyOrchestrator>();
        }

        using CandleMap = orchestrator::factory::StrategyFactory::CandleMap;
        std::unordered_map<std::string, CandleMap*> candleMaps;
        candleMaps["1min"]  = reinterpret_cast<CandleMap*>(&getData1min());
        candleMaps["1hour"] = reinterpret_cast<CandleMap*>(&getData1hour());
        candleMaps["1day"]  = reinterpret_cast<CandleMap*>(&getData1day());
        candleMaps["5min"]  = reinterpret_cast<CandleMap*>(&getData5min());
        candleMaps["15min"] = reinterpret_cast<CandleMap*>(&getData15min());
        candleMaps["30min"] = reinterpret_cast<CandleMap*>(&getData30min());
        candleMaps["4hour"] = reinterpret_cast<CandleMap*>(&getData4hour());

        YAML::Node config = YAML::LoadFile("config/agent_config.yaml");
        if (config["strategies"]) {
            strategyOrchestrator_->initialize_from_config(config["strategies"], candleMaps);
            strategyOrchestrator_->start_all();
            logger->info("Strategies initialized and started from config");
        } else {
            logger->warn("No 'strategies' section found in agent_config.yaml; skipping strategy initialization");
        }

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
        if (!authenticator_ || !historicIngestor_ || !liveIngestor_ || !candleStorage_) {
            logger->error("Ingestor dependencies are not initialized");
            return false;
        }

        logger->info("Starting EnrichMoney pipeline with explicit stock list:");
        logger->info("  Stocks count: {}", stocks.size());

        // Create Pipeline with explicit stock list using injected ingestors
        logger->info("Creating pipeline with explicit stock list");
        pipeline_ = std::make_unique<orchestrator::ingestor::pipeline::Pipeline>(
            historicIngestor_,
            liveIngestor_,
            authenticator_,
            candleStorage_,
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

        // Step 7: Initialize strategy orchestrator from config and start strategies
        logger->info("Initializing strategies from config...");

        if (!strategyOrchestrator_) {
            strategyOrchestrator_ = std::make_unique<orchestrator::strategy::StrategyOrchestrator>();
        }

        using CandleMap = orchestrator::factory::StrategyFactory::CandleMap;
        std::unordered_map<std::string, CandleMap*> candleMaps;
        candleMaps["1min"]  = reinterpret_cast<CandleMap*>(&getData1min());
        candleMaps["1hour"] = reinterpret_cast<CandleMap*>(&getData1hour());
        candleMaps["1day"]  = reinterpret_cast<CandleMap*>(&getData1day());
        candleMaps["5min"]  = reinterpret_cast<CandleMap*>(&getData5min());
        candleMaps["15min"] = reinterpret_cast<CandleMap*>(&getData15min());
        candleMaps["30min"] = reinterpret_cast<CandleMap*>(&getData30min());
        candleMaps["4hour"] = reinterpret_cast<CandleMap*>(&getData4hour());

        YAML::Node config = YAML::LoadFile("config/agent_config.yaml");
        if (config["strategies"]) {
            strategyOrchestrator_->initialize_from_config(config["strategies"], candleMaps);
            strategyOrchestrator_->start_all();
            logger->info("Strategies initialized and started from config");
        } else {
            logger->warn("No 'strategies' section found in agent_config.yaml; skipping strategy initialization");
        }

        return true;

    } catch (const std::exception& e) {
        logger->error("Exception in runEnrichMoneyPipeline(stocks): {}", e.what());
        pipeline_.reset();
        return false;
    }
}

orchestrator::strategies::RSIStrategy* MarketOrchestrator::getRsiStrategy() {
    return strategyOrchestrator_
        ? strategyOrchestrator_->getRsiStrategy()
        : nullptr;
}

} // namespace orchestrator
